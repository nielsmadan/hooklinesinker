use crate::normalize::HookEnvironment;
use crate::processes::{local_hostname, wait_with_deadline};
use crate::protocol::{GitIdentity, StatusEvent, TerminalIdentity, TmuxIdentity};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const COMMAND_TIMEOUT: Duration = Duration::from_millis(250);
const COMMAND_OUTPUT_CAP: u64 = 1024 * 1024;

// Apps launched from Finder get launchd's PATH, which leaves out Homebrew.
const FALLBACK_BIN_DIRS: [&str; 3] = ["/opt/homebrew/bin", "/usr/local/bin", "/usr/bin"];

#[allow(
    clippy::literal_string_with_formatting_args,
    reason = "tmux expands its own format expressions"
)]
pub(crate) const TMUX_PANES_FORMAT: &str =
    "#{pane_id},#{session_attached},#{session_group_attached},#{session_id},#{session_name}";

pub(crate) const TMUX_CLIENTS_FORMAT: &str = concat!(
    "#{session_id},#{client_activity},#{client_created},",
    "#{I/e:KITTY_WINDOW_ID},#{I/e:KITTY_PID},#{I/e:ITERM_SESSION_ID},",
    "#{I/e:WEZTERM_PANE},#{I/e:KITTY_LISTEN_ON}",
);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum TmuxAttachment {
    Detached,
    Unknown,
    Attached,
}

struct PaneReport {
    attachment: TmuxAttachment,
    directly_attached: bool,
    session_id: String,
    session_name: Option<String>,
}

struct ClientReport {
    activity: u64,
    created: u64,
    terminal: Option<TerminalIdentity>,
}

impl ClientReport {
    const fn rank(&self) -> (bool, u64, u64) {
        (self.terminal.is_some(), self.activity, self.created)
    }
}

#[derive(Default)]
struct TmuxReports {
    panes: HashMap<String, Vec<PaneReport>>,
    clients: HashMap<String, ClientReport>,
}

impl TmuxReports {
    fn select_pane<'a>(&self, reports: &'a [PaneReport]) -> Option<&'a PaneReport> {
        reports.iter().max_by_key(|report| {
            (
                report.attachment,
                self.clients.get(&report.session_id).map(ClientReport::rank),
                report.directly_attached,
            )
        })
    }

    fn displayed_terminal(
        &self,
        report: &PaneReport,
        inherited: Option<TerminalIdentity>,
        session_terminal: impl FnOnce(&str) -> Option<TerminalIdentity>,
    ) -> Option<TerminalIdentity> {
        match report.attachment {
            TmuxAttachment::Detached => None,
            TmuxAttachment::Unknown => inherited,
            TmuxAttachment::Attached => self
                .clients
                .get(&report.session_id)
                .and_then(|client| client.terminal.clone())
                // Per-client environment formats arrived in tmux 3.8.
                .or_else(|| session_terminal(&report.session_id))
                .or(inherited),
        }
    }
}

pub(crate) trait EnvSource {
    fn var(&self, name: &str) -> Option<String>;
    fn command_output(&self, program: &str, args: &[&str]) -> Option<String>;
    fn command_output_until(
        &self,
        program: &str,
        args: &[&str],
        deadline: Instant,
    ) -> Option<String> {
        if Instant::now() >= deadline {
            return None;
        }
        self.command_output(program, args)
    }
    fn local_hostname(&self) -> String;
}

pub(crate) struct SystemEnv;

impl EnvSource for SystemEnv {
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }

    fn command_output(&self, program: &str, args: &[&str]) -> Option<String> {
        self.command_output_until(program, args, Instant::now() + COMMAND_TIMEOUT)
    }

    fn command_output_until(
        &self,
        program: &str,
        args: &[&str],
        deadline: Instant,
    ) -> Option<String> {
        let now = Instant::now();
        if now >= deadline {
            return None;
        }
        let child = spawn_with_fallback(program, args).ok()?;
        let effective_deadline = (now + COMMAND_TIMEOUT).min(deadline);
        let output = wait_with_deadline(child, effective_deadline, COMMAND_OUTPUT_CAP).ok()??;
        output
            .status
            .success()
            .then(|| String::from_utf8(output.stdout).ok())
            .flatten()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    fn local_hostname(&self) -> String {
        local_hostname()
    }
}

fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.is_empty())
}

fn spawn_with_fallback(program: &str, args: &[&str]) -> io::Result<Child> {
    let spawn = |path: &str| {
        Command::new(path)
            .args(args)
            // Without -S, tmux follows the caller's $TMUX instead of the default server.
            .env_remove("TMUX")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
    };
    match spawn(program) {
        Err(e) if e.kind() == io::ErrorKind::NotFound && !program.contains('/') => {
            FALLBACK_BIN_DIRS
                .iter()
                .find_map(|dir| spawn(&format!("{dir}/{program}")).ok())
                .ok_or(e)
        }
        result => result,
    }
}

fn deadline_expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|limit| Instant::now() >= limit)
}

fn command_output(
    env: &dyn EnvSource,
    program: &str,
    args: &[&str],
    deadline: Option<Instant>,
) -> Option<String> {
    if deadline_expired(deadline) {
        return None;
    }
    deadline.map_or_else(
        || env.command_output(program, args),
        |limit| env.command_output_until(program, args, limit),
    )
}

#[cfg(test)]
pub(crate) fn gather_environment(env: &dyn EnvSource, cwd: String) -> HookEnvironment {
    let inherited = detect_terminal(|name| env.var(name));
    let (tmux, terminal) = detect_tmux_until(env, inherited, None);
    let git = detect_git_until(env, &cwd, None);
    HookEnvironment {
        terminal,
        tmux,
        git,
        ..gather_host_environment_until(env, cwd, None)
    }
}

pub(crate) fn gather_environment_until(
    env: &(dyn EnvSource + Sync),
    cwd: String,
    deadline: Option<Instant>,
) -> HookEnvironment {
    let inherited = detect_terminal(|name| env.var(name));
    if deadline_expired(deadline) {
        return HookEnvironment {
            terminal: inherited,
            tmux: tmux_env_identity(env),
            git: None,
            ..gather_host_environment_until(env, cwd, deadline)
        };
    }
    let (tmux, terminal, git) = if nonempty(env.var("TMUX_PANE")).is_some() && !cwd.is_empty() {
        std::thread::scope(|scope| {
            let git_handle = std::thread::Builder::new()
                .spawn_scoped(scope, || detect_git_until(env, &cwd, deadline))
                .ok();
            let (tmux, terminal) = detect_tmux_until(env, inherited, deadline);
            let git = git_handle.map_or_else(
                || detect_git_until(env, &cwd, deadline),
                |handle| {
                    handle
                        .join()
                        .unwrap_or_else(|err| std::panic::resume_unwind(err))
                },
            );
            (tmux, terminal, git)
        })
    } else {
        let (tmux, terminal) = detect_tmux_until(env, inherited, deadline);
        let git = detect_git_until(env, &cwd, deadline);
        (tmux, terminal, git)
    };
    HookEnvironment {
        terminal,
        tmux,
        git,
        ..gather_host_environment_until(env, cwd, deadline)
    }
}

#[cfg(test)]
pub(crate) fn gather_server_environment(env: &dyn EnvSource, cwd: String) -> HookEnvironment {
    gather_server_environment_until(env, cwd, None)
}

pub(crate) fn gather_server_environment_until(
    env: &dyn EnvSource,
    cwd: String,
    deadline: Option<Instant>,
) -> HookEnvironment {
    let git = detect_git_until(env, &cwd, deadline);
    HookEnvironment {
        git,
        ..gather_host_environment_until(env, cwd, deadline)
    }
}

fn gather_host_environment_until(
    env: &dyn EnvSource,
    cwd: String,
    deadline: Option<Instant>,
) -> HookEnvironment {
    HookEnvironment {
        codex_home: nonempty(env.var("CODEX_HOME"))
            .map(std::path::PathBuf::from)
            .or_else(|| nonempty(env.var("HOME")).map(|home| Path::new(&home).join(".codex"))),
        remote_host: detect_remote_host_until(env, deadline),
        host: env.local_hostname(),
        cwd,
        ..HookEnvironment::default()
    }
}

fn detect_terminal(var: impl Fn(&str) -> Option<String>) -> Option<TerminalIdentity> {
    if let Some(session_id) = nonempty(var("KITTY_WINDOW_ID")) {
        return Some(TerminalIdentity {
            session_id: Some(session_id),
            terminal_type: Some("kitty".into()),
            kitty_listen_on: nonempty(var("KITTY_LISTEN_ON")),
            kitty_pid: nonempty(var("KITTY_PID")),
        });
    }
    if let Some(session_id) = nonempty(var("ITERM_SESSION_ID")) {
        return Some(TerminalIdentity {
            session_id: Some(session_id),
            terminal_type: Some("iterm2".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        });
    }
    if let Some(session_id) = nonempty(var("WEZTERM_PANE")) {
        return Some(TerminalIdentity {
            session_id: Some(session_id),
            terminal_type: Some("wezterm".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        });
    }
    None
}

fn tmux_env_identity(env: &dyn EnvSource) -> Option<TmuxIdentity> {
    let pane = nonempty(env.var("TMUX_PANE"))?;
    let socket = env
        .var("TMUX")
        .as_deref()
        .and_then(tmux_socket)
        .map(str::to_string);
    Some(TmuxIdentity {
        pane: Some(pane),
        session_name: None,
        socket,
    })
}

fn detect_tmux_until(
    env: &dyn EnvSource,
    inherited: Option<TerminalIdentity>,
    deadline: Option<Instant>,
) -> (Option<TmuxIdentity>, Option<TerminalIdentity>) {
    let Some(mut identity) = tmux_env_identity(env) else {
        return (None, inherited);
    };
    if deadline_expired(deadline) {
        return (Some(identity), inherited);
    }
    let socket = identity.socket.as_deref();
    let pane = identity.pane.as_deref().unwrap_or_default();
    let reports = try_list_tmux(env, socket, deadline).unwrap_or_default();
    let report = reports
        .panes
        .get(pane)
        .and_then(|panes| reports.select_pane(panes));
    // Pane ids are per server, so without $TMUX the default server may not own this pane.
    let terminal = match (socket, report) {
        (Some(socket), Some(report)) => reports.displayed_terminal(report, inherited, |id| {
            session_terminal(env, Some(socket), id, deadline)
        }),
        _ => inherited,
    };
    identity.session_name = report.and_then(|report| report.session_name.clone());
    (Some(identity), terminal)
}

fn tmux_output(
    env: &dyn EnvSource,
    socket: Option<&str>,
    command: &[&str],
    deadline: Option<Instant>,
) -> Option<String> {
    let mut args = Vec::new();
    if let Some(socket) = socket {
        args.extend(["-S", socket]);
    }
    args.extend(command);
    command_output(env, "tmux", &args, deadline)
}

fn session_terminal(
    env: &dyn EnvSource,
    socket: Option<&str>,
    session_id: &str,
    deadline: Option<Instant>,
) -> Option<TerminalIdentity> {
    if !session_id
        .strip_prefix('$')
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return None;
    }
    let output = tmux_output(
        env,
        socket,
        &["show-environment", "-t", session_id],
        deadline,
    )?;
    detect_terminal(|name| {
        output.lines().find_map(|line| {
            let (key, value) = line.split_once('=')?;
            (key == name).then(|| value.to_string())
        })
    })
}

pub(crate) fn refresh_tmux_terminals(
    env: &dyn EnvSource,
    sessions: Vec<StatusEvent>,
) -> Vec<StatusEvent> {
    let sockets: BTreeSet<Option<&str>> = sessions
        .iter()
        .filter_map(rechecked_tmux)
        .map(|tmux| tmux.socket.as_deref())
        .collect();
    let reports: BTreeMap<Option<String>, TmuxReports> = sockets
        .into_iter()
        .map(|socket| (socket.map(str::to_string), list_tmux(env, socket)))
        .collect();
    let mut session_terminals = HashMap::new();
    sessions
        .into_iter()
        .map(|status| recheck_terminal(env, status, &reports, &mut session_terminals))
        .collect()
}

fn rechecked_tmux(status: &StatusEvent) -> Option<&TmuxIdentity> {
    status.tmux.as_ref().filter(|tmux| tmux.pane.is_some())
}

pub(crate) fn matches_tmux_socket(status: &StatusEvent, socket: &str) -> bool {
    status
        .tmux
        .as_ref()
        .is_some_and(|tmux| tmux.pane.is_some() && tmux.socket.as_deref() == Some(socket))
}

pub(crate) struct TmuxSocketReports {
    reports: TmuxReports,
}

impl TmuxSocketReports {
    pub(crate) fn refresh_status_until(
        &self,
        env: &dyn EnvSource,
        socket: &str,
        status: StatusEvent,
        session_terminals: &mut HashMap<String, Option<TerminalIdentity>>,
        deadline: Option<Instant>,
    ) -> Option<StatusEvent> {
        let tmux = status.tmux.as_ref()?;
        if tmux.socket.as_deref() != Some(socket) {
            return None;
        }
        let panes = tmux
            .pane
            .as_deref()
            .and_then(|pane| self.reports.panes.get(pane))?;
        let report = self.reports.select_pane(panes)?;
        if report.attachment == TmuxAttachment::Unknown {
            return None;
        }
        let terminal = self
            .reports
            .displayed_terminal(report, status.terminal, |id| {
                session_terminals
                    .entry(id.to_string())
                    .or_insert_with(|| session_terminal(env, Some(socket), id, deadline))
                    .clone()
            });
        Some(StatusEvent { terminal, ..status })
    }
}

pub(crate) fn query_tmux_socket_until(
    env: &dyn EnvSource,
    socket: &str,
    deadline: Option<Instant>,
) -> Option<TmuxSocketReports> {
    try_list_tmux(env, Some(socket), deadline).map(|reports| TmuxSocketReports { reports })
}

fn list_tmux(env: &dyn EnvSource, socket: Option<&str>) -> TmuxReports {
    try_list_tmux(env, socket, None).unwrap_or_default()
}

fn try_list_tmux(
    env: &dyn EnvSource,
    socket: Option<&str>,
    deadline: Option<Instant>,
) -> Option<TmuxReports> {
    let output = tmux_output(
        env,
        socket,
        &[
            "list-panes",
            "-a",
            "-F",
            TMUX_PANES_FORMAT,
            ";",
            "list-clients",
            "-F",
            TMUX_CLIENTS_FORMAT,
        ],
        deadline,
    )?;
    let mut reports = TmuxReports::default();
    for line in output.lines() {
        if line.starts_with('%')
            && let Some((pane, report)) = line.split_once(',')
        {
            reports
                .panes
                .entry(pane.into())
                .or_default()
                .push(parse_pane_report(report));
        } else if line.starts_with('$')
            && let Some((session_id, client)) = parse_client_report(line)
            && reports
                .clients
                .get(&session_id)
                .is_none_or(|current| client.rank() >= current.rank())
        {
            reports.clients.insert(session_id, client);
        }
    }
    Some(reports)
}

fn recheck_terminal(
    env: &dyn EnvSource,
    status: StatusEvent,
    reports: &BTreeMap<Option<String>, TmuxReports>,
    session_terminals: &mut HashMap<(String, String), Option<TerminalIdentity>>,
) -> StatusEvent {
    let Some(tmux) = status.tmux.as_ref() else {
        return status;
    };
    let Some(reports) = reports.get(&tmux.socket) else {
        return status;
    };
    let Some(panes) = tmux
        .pane
        .as_deref()
        .and_then(|pane| reports.panes.get(pane))
    else {
        return status;
    };
    // Without a socket, the default server's answer counts only if it names the same session.
    let identified = tmux.socket.is_some()
        || panes
            .iter()
            .any(|pane| pane.session_name.is_some() && pane.session_name == tmux.session_name);
    if !identified {
        return status;
    }
    let Some(report) = reports.select_pane(panes) else {
        return status;
    };
    // Separate tmux servers can reuse both pane IDs and session names.
    let terminal = match (tmux.socket.as_deref(), report.attachment) {
        (None, TmuxAttachment::Detached) => None,
        (None, TmuxAttachment::Attached | TmuxAttachment::Unknown) => status.terminal,
        (Some(socket), _) => reports.displayed_terminal(report, status.terminal, |id| {
            session_terminals
                .entry((socket.to_string(), id.to_string()))
                .or_insert_with(|| session_terminal(env, Some(socket), id, None))
                .clone()
        }),
    };
    StatusEvent { terminal, ..status }
}

fn tmux_socket(tmux_var: &str) -> Option<&str> {
    tmux_var
        .split(',')
        .next()
        .filter(|socket| !socket.is_empty())
}

fn parse_pane_report(output: &str) -> PaneReport {
    let mut fields = output.splitn(4, ',');
    let attached = fields.next().and_then(|field| field.parse::<u32>().ok());
    let group_attached = fields.next().and_then(|field| {
        if field.is_empty() {
            Some(0)
        } else {
            field.parse::<u32>().ok()
        }
    });
    let session_id = fields.next().unwrap_or_default().to_string();
    let session_name = fields
        .next()
        .filter(|name| !name.is_empty())
        .map(str::to_string);
    let attachment = match (attached, group_attached) {
        (Some(attached), Some(group)) if attached > 0 || group > 0 => TmuxAttachment::Attached,
        (Some(_), Some(_)) => TmuxAttachment::Detached,
        _ => TmuxAttachment::Unknown,
    };
    PaneReport {
        attachment,
        directly_attached: attached.is_some_and(|count| count > 0),
        session_id,
        session_name,
    }
}

fn parse_client_report(output: &str) -> Option<(String, ClientReport)> {
    let mut fields = output.splitn(8, ',');
    let session_id = fields.next()?.to_string();
    let activity = fields.next()?.parse().ok()?;
    let created = fields.next()?.parse().ok()?;
    let kitty_window = fields.next()?;
    let kitty_pid = fields.next()?;
    let iterm = fields.next()?;
    let wezterm = fields.next()?;
    let kitty_listen = fields.next()?;
    let terminal = detect_terminal(|name| {
        let value = match name {
            "KITTY_WINDOW_ID" => kitty_window,
            "KITTY_PID" => kitty_pid,
            "ITERM_SESSION_ID" => iterm,
            "WEZTERM_PANE" => wezterm,
            "KITTY_LISTEN_ON" => kitty_listen,
            _ => return None,
        };
        Some(value.to_string())
    });
    Some((
        session_id,
        ClientReport {
            activity,
            created,
            terminal,
        },
    ))
}

fn detect_git_until(
    env: &dyn EnvSource,
    cwd: &str,
    deadline: Option<Instant>,
) -> Option<GitIdentity> {
    if cwd.is_empty() || deadline_expired(deadline) {
        return None;
    }
    let toplevel = command_output(
        env,
        "git",
        &["-C", cwd, "rev-parse", "--show-toplevel"],
        deadline,
    )?;
    let repo = Path::new(&toplevel)
        .file_name()
        .and_then(|n| n.to_str())
        .map(str::to_string);
    let branch = command_output(
        env,
        "git",
        &["-C", cwd, "rev-parse", "--abbrev-ref", "HEAD"],
        deadline,
    );
    Some(GitIdentity { branch, repo })
}

fn detect_remote_host_until(env: &dyn EnvSource, deadline: Option<Instant>) -> Option<String> {
    nonempty(env.var("SSH_CONNECTION"))?;
    let user = nonempty(env.var("USER")).or_else(|| nonempty(env.var("LOGNAME")))?;
    let hostname = nonempty(env.var("HOSTNAME"))
        .or_else(|| command_output(env, "hostname", &["-s"], deadline))
        .unwrap_or_else(|| env.local_hostname());
    let short = hostname.split('.').next().unwrap_or(&hostname);
    Some(format!("{user}@{short}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pane_report_with_no_clients_is_detached() {
        let report = parse_pane_report("0,,$0,juggler-case");
        assert_eq!(report.attachment, TmuxAttachment::Detached);
        assert_eq!(report.session_name.as_deref(), Some("juggler-case"));
        assert_eq!(
            parse_pane_report("0,0,$0,w").attachment,
            TmuxAttachment::Detached
        );
    }

    #[test]
    fn pane_report_with_a_client_is_attached() {
        let report = parse_pane_report("1,,$0,work");
        assert_eq!(report.attachment, TmuxAttachment::Attached);
        assert_eq!(report.session_name.as_deref(), Some("work"));
    }

    #[test]
    fn grouped_session_viewed_through_a_sibling_is_attached() {
        assert_eq!(
            parse_pane_report("0,1,$0,work").attachment,
            TmuxAttachment::Attached
        );
    }

    #[test]
    fn unparseable_counts_are_unknown_but_keep_the_session_name() {
        let report = parse_pane_report("x,,$0,work");
        assert_eq!(report.attachment, TmuxAttachment::Unknown);
        assert_eq!(report.session_name.as_deref(), Some("work"));
        let unknown = parse_pane_report("garbage");
        assert_eq!(unknown.attachment, TmuxAttachment::Unknown);
        assert_eq!(unknown.session_name, None);
    }

    #[test]
    fn session_names_may_contain_commas() {
        assert_eq!(
            parse_pane_report("0,,$0,a,b").session_name.as_deref(),
            Some("a,b")
        );
    }

    #[test]
    fn tmux_socket_is_the_first_field_of_the_tmux_variable() {
        assert_eq!(
            tmux_socket("/private/tmp/tmux-501/default,123,4"),
            Some("/private/tmp/tmux-501/default")
        );
        assert_eq!(tmux_socket(""), None);
        assert_eq!(tmux_socket(",1,2"), None);
    }
}
