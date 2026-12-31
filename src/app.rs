#[path = "cli.rs"]
mod cli;

use crate::consumers::ConsumerStore;
use crate::environment::{self, EnvSource, SystemEnv};
use crate::hooks::{HookManager, HookRoots, HookState, HookStatus};
use crate::ingest::{self, IngestContext, RefreshContext};
use crate::install::{
    ExecutableChoice, ExecutableSource, InstallRoots, InstalledVersion, Installer, UninstallOutcome,
};
use crate::paths;
use crate::processes::{SystemProcessLiveness, SystemProcessLookup};
use crate::protocol::{
    Agent, Capability, Consumer, ConsumersResponse, DoctorCheck, DoctorResponse, PROTOCOL_VERSION,
    ProtocolResponse, SessionsRefreshTmuxResponse, SessionsResetResponse, SessionsResponse,
    SessionsRetainResponse, VersionResponse,
};
use crate::sinks::UreqHttpClient;
use crate::state::{
    AttemptNumber, HealthKind, HealthProblem, LedgerFailureCause, ResetOutcome, SessionsEnvelope,
    StatusStore,
};
use clap::Parser;
use cli::{Cli, Command, HooksCommand, SessionsCommand};
use std::io::{self, Write};

macro_rules! stdoutln {
    ($($arg:tt)*) => {
        write_stdout(format_args!($($arg)*))
    };
}

pub fn run() {
    let cli = Cli::parse();

    match cli.command {
        Command::Version { json } => print_version(json),
        Command::Ingest { agent, event } => run_ingest(agent, &event),
        Command::Sessions {
            json,
            command: Some(SessionsCommand::Reset),
        } => run_sessions_reset(json),
        Command::Sessions {
            json,
            command: Some(SessionsCommand::Retain { binding_id }),
        } => run_sessions_retain(&binding_id, json),
        Command::Sessions {
            json,
            command: Some(SessionsCommand::RefreshTmux { socket }),
        } => run_sessions_refresh_tmux(&socket, json),
        Command::Sessions {
            json,
            command: None,
        } => run_sessions(json),
        Command::Consumers { json } => run_consumers(json),
        Command::Doctor { json } => run_doctor(json),
        Command::Install {
            consumer,
            sink,
            no_sink,
            executable,
            no_executable,
        } => run_install(
            &consumer,
            sink.as_deref(),
            no_sink,
            executable.as_deref(),
            no_executable,
        ),
        Command::Uninstall { consumer } => run_uninstall(&consumer),
        Command::Hooks { command } => run_hooks(command),
    }
}

fn open_installer() -> io::Result<Installer> {
    Installer::open(InstallRoots {
        data: paths::data_root()?,
        state: paths::state_root()?,
    })
}

fn hook_manager(installer: &Installer) -> io::Result<HookManager> {
    let executables = installer.hook_executables()?;
    Ok(
        HookManager::new(HookRoots::from_env(executables.active.path)?)
            .with_prior_executables(executables.prior),
    )
}

fn print_version(json: bool) {
    if json {
        print_json(&VersionResponse {
            protocol: PROTOCOL_VERSION,
            version: env!("CARGO_PKG_VERSION").to_string(),
        });
    } else {
        stdoutln!(
            "hooklinesinker {} (protocol {})",
            env!("CARGO_PKG_VERSION"),
            PROTOCOL_VERSION
        );
    }
}

// Older binaries ignore this variable, which a flag would not allow.
const INGEST_ATTEMPT_ENV: &str = "HOOKLINESINKER_INGEST_ATTEMPT";

fn print_ledger_receipt(receipt: ingest::LedgerReceipt) {
    let ledger = match receipt {
        Ok(()) => "accepted",
        Err(LedgerFailureCause::Busy) => "busy",
        Err(LedgerFailureCause::Error) => "error",
    };
    let mut stdout = io::stdout();
    let _ = writeln!(stdout, "{{\"ledger\":\"{ledger}\"}}");
    let _ = stdout.flush();
}

// Other hosts read hook stdout as their own protocol, so an inherited variable must not reach them.
fn numbered_attempt(agent: Agent, event: &str) -> Option<ingest::NumberedAttempt<'static>> {
    if agent != Agent::Pi || !matches!(event, "agent_settled" | "session_compact_idle") {
        return None;
    }
    let value = std::env::var(INGEST_ATTEMPT_ENV).ok()?;
    Some(ingest::NumberedAttempt {
        number: AttemptNumber::parse(&value)?,
        send_receipt: &print_ledger_receipt,
    })
}

fn run_ingest(agent: Agent, event: &str) {
    let deadline = std::time::Instant::now() + ingest::INGEST_BUDGET;
    ingest_telemetry(agent, event, deadline);
    if let Some(response) = crate::events::native_hook_response(agent, event) {
        stdoutln!("{response}");
    }
}

fn ingest_telemetry(agent: Agent, event: &str, deadline: std::time::Instant) {
    let state_root = match paths::state_root() {
        Ok(state_root) => state_root,
        Err(e) => {
            eprintln!("ingest problem: invalid state root: {e}");
            return;
        }
    };
    let store = match StatusStore::open(&state_root) {
        Ok(store) => store.with_deadline(deadline),
        Err(e) => {
            eprintln!("ingest problem: failed to open state store: {e}");
            return;
        }
    };

    let input = match ingest::read_capped(&mut io::stdin(), 1_048_576) {
        Ok(input) => input,
        Err(e) => {
            let message = format!("stdin read failed: {e}");
            let known_event = crate::normalize::known_hook_event(agent, event);
            let _ = store.record_health(HealthProblem::new(
                HealthKind::Ingest {
                    agent: Some(agent),
                    event: known_event.map(str::to_string),
                    failure: None,
                },
                message.clone(),
            ));
            let source = known_event.map_or_else(
                || agent.as_str().to_string(),
                |known| format!("{} {known}", agent.as_str()),
            );
            eprintln!("ingest problem: {source}: {message}");
            return;
        }
    };

    let consumers = match ConsumerStore::open(&state_root) {
        Ok(consumers) => Some(consumers),
        Err(e) => {
            let _ = store.record_health(HealthProblem::new(
                HealthKind::SinkFanout,
                format!("failed to open consumer store: {e}"),
            ));
            None
        }
    };

    let liveness = SystemProcessLookup::new();
    let http_client = UreqHttpClient::new();
    let hook_pid = std::process::id();
    let ctx = IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: consumers.as_ref(),
        http_client: &http_client,
        now: crate::processes::Timestamp::now(),
    };
    let outcome = ingest::handle_ingest_with_env(
        &ctx,
        agent,
        event,
        &input,
        hook_pid,
        numbered_attempt(agent, event),
        |native, probe_deadline| {
            crate::normalize::opencode_server_cwd_value(agent, native).map_or_else(
                || {
                    let cwd = std::env::current_dir()
                        .ok()
                        .and_then(|p| p.to_str().map(str::to_string))
                        .unwrap_or_default();
                    let project_dir = std::env::var(if agent == Agent::Cursor {
                        "CURSOR_PROJECT_DIR"
                    } else {
                        "DEVIN_PROJECT_DIR"
                    })
                    .ok();
                    let cwd = crate::normalize::effective_hook_cwd_value(
                        agent,
                        native,
                        cwd,
                        project_dir.as_deref(),
                    );
                    let mut env =
                        environment::gather_environment_until(&SystemEnv, cwd, probe_deadline);
                    env.project_dir = project_dir;
                    env
                },
                |cwd| environment::gather_server_environment_until(&SystemEnv, cwd, probe_deadline),
            )
        },
    );
    // Agent hosts ignore hook stderr, so this surfaces the failure to a human running the
    // command by hand without touching ingest's exit-0 contract.
    if let Some(problem) = outcome.problem {
        eprintln!("ingest problem: {problem}");
    }
}

pub(crate) fn sessions_response(
    envelope: SessionsEnvelope,
    env: &dyn EnvSource,
) -> SessionsResponse<HealthProblem> {
    SessionsResponse {
        protocol: PROTOCOL_VERSION,
        sessions: environment::refresh_tmux_terminals(env, envelope.sessions),
        problems: envelope.problems,
    }
}

fn run_sessions(json: bool) {
    // JSON always prints the envelope and exits 0, even on store open/read failure; plain text
    // exits 0 when the store was read (even with health problems) and exits 1 if opening or
    // reading failed.
    let mut answered = true;
    let envelope = match paths::state_root().and_then(StatusStore::open) {
        Ok(store) => match store.read_sessions_envelope(&SystemProcessLiveness) {
            Ok(envelope) => envelope,
            Err(e) => {
                answered = false;
                SessionsEnvelope {
                    sessions: Vec::new(),
                    problems: vec![HealthProblem::new(
                        HealthKind::Other,
                        format!("failed to read running sessions: {e}"),
                    )],
                }
            }
        },
        Err(e) => {
            answered = false;
            SessionsEnvelope {
                sessions: Vec::new(),
                problems: vec![HealthProblem::new(
                    HealthKind::Other,
                    format!("failed to open state store: {e}"),
                )],
            }
        }
    };
    if json {
        print_json(&sessions_response(envelope, &SystemEnv));
        return;
    }
    if answered {
        if envelope.sessions.is_empty() {
            stdoutln!("no running sessions");
        } else {
            for session in envelope.sessions {
                stdoutln!(
                    "{}\t{}\t{}\t{}",
                    session.agent.as_str(),
                    session.session.id,
                    session.phase.as_str(),
                    session.session.cwd
                );
            }
        }
    }
    for problem in &envelope.problems {
        eprintln!("problem: {}", problem.message);
    }
    if !answered {
        std::process::exit(1);
    }
}

fn run_sessions_reset(json: bool) {
    let (removed, problems) = match reset_ledger() {
        Ok(outcome) => (Some(outcome.removed), outcome.problems),
        Err(problem) => (None, vec![problem]),
    };
    for problem in &problems {
        eprintln!("problem: {problem}");
    }
    let failed = !problems.is_empty();
    if json {
        print_json(&SessionsResetResponse {
            protocol: PROTOCOL_VERSION,
            removed: removed.unwrap_or(0),
            problems,
        });
    } else if let Some(removed) = removed {
        let noun = if removed == 1 { "record" } else { "records" };
        stdoutln!("removed {removed} session {noun}");
    }
    if failed {
        std::process::exit(1);
    }
}

fn run_sessions_retain(binding_id: &str, json: bool) {
    let (retained, problems) = match retain_binding(binding_id) {
        Ok(()) => (true, Vec::new()),
        Err(problem) => (false, vec![problem]),
    };
    for problem in &problems {
        eprintln!("problem: {problem}");
    }
    if json {
        print_json(&SessionsRetainResponse {
            protocol: PROTOCOL_VERSION,
            binding_id: binding_id.to_string(),
            retained,
            problems,
        });
    } else if retained {
        stdoutln!("retained binding {binding_id}");
    }
    if !retained {
        std::process::exit(1);
    }
}

fn run_sessions_refresh_tmux(socket: &str, json: bool) {
    let outcome = refresh_tmux_ledger(socket);
    for problem in &outcome.problems {
        eprintln!("problem: {problem}");
    }
    if json {
        print_json(&SessionsRefreshTmuxResponse {
            protocol: PROTOCOL_VERSION,
            socket: socket.to_string(),
            refreshed: outcome.refreshed,
            problems: outcome.problems,
        });
    } else if !outcome.failed {
        let noun = if outcome.refreshed == 1 {
            "session"
        } else {
            "sessions"
        };
        stdoutln!("refreshed {} {noun}", outcome.refreshed);
    }
    if outcome.failed {
        std::process::exit(1);
    }
}

fn refresh_tmux_ledger(socket: &str) -> ingest::RefreshTmuxOutcome {
    if socket.is_empty() {
        return ingest::RefreshTmuxOutcome {
            refreshed: 0,
            problems: vec!["tmux socket path is empty".to_string()],
            failed: true,
        };
    }
    let deadline = std::time::Instant::now() + ingest::INGEST_BUDGET;
    let root = match paths::state_root() {
        Ok(root) => root,
        Err(e) => {
            return ingest::RefreshTmuxOutcome {
                refreshed: 0,
                problems: vec![format!("failed to locate the state store: {e}")],
                failed: true,
            };
        }
    };
    let store = match StatusStore::open(&root) {
        Ok(store) => store.with_deadline(deadline),
        Err(e) => {
            return ingest::RefreshTmuxOutcome {
                refreshed: 0,
                problems: vec![format!(
                    "failed to open state store {}: {e}",
                    root.display()
                )],
                failed: true,
            };
        }
    };
    let consumers = match ConsumerStore::open(&root) {
        Ok(consumers) => consumers,
        Err(e) => {
            let message = format!("failed to open consumer store: {e}");
            let mut problems = vec![message.clone()];
            if let Err(health_err) =
                store.record_health(HealthProblem::new(HealthKind::SinkFanout, message))
            {
                problems.push(format!("failed to record health problems: {health_err}"));
            }
            return ingest::RefreshTmuxOutcome {
                refreshed: 0,
                problems,
                failed: false,
            };
        }
    };
    let http_client = UreqHttpClient::new();
    let ctx = RefreshContext {
        store: &store,
        liveness: &SystemProcessLiveness,
        consumers: Some(&consumers),
        http_client: &http_client,
        now: crate::processes::Timestamp::now(),
    };
    ingest::refresh_tmux_sessions(&ctx, &SystemEnv, socket)
}

fn retain_binding(binding_id: &str) -> Result<(), String> {
    let root = paths::state_root().map_err(|e| format!("failed to locate the state store: {e}"))?;
    let store = StatusStore::open(&root)
        .map_err(|e| format!("failed to open state store {}: {e}", root.display()))?;
    store
        .retain(binding_id, &SystemProcessLiveness)
        .map_err(|e| e.to_string())
}

fn reset_ledger() -> Result<ResetOutcome, String> {
    let root = paths::state_root().map_err(|e| format!("failed to locate the state store: {e}"))?;
    let store = StatusStore::open(&root)
        .map_err(|e| format!("failed to open state store {}: {e}", root.display()))?;
    let consumers = ConsumerStore::open(&root)
        .inspect_err(|e| {
            let _ = store.record_health(HealthProblem::new(
                HealthKind::SinkFanout,
                format!("failed to open consumer store: {e}"),
            ));
        })
        .ok();
    let liveness = SystemProcessLookup::new();
    let http_client = UreqHttpClient::new();
    let ctx = IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: consumers.as_ref(),
        http_client: &http_client,
        now: crate::processes::Timestamp::now(),
    };
    ingest::reset_sessions(&ctx).map_err(|e| e.to_string())
}

fn run_consumers(json: bool) {
    let mut answered = true;
    let (consumers, problems) = match paths::state_root().and_then(ConsumerStore::open) {
        Ok(store) => match store.snapshot() {
            Ok(snapshot) => snapshot.into_parts(),
            Err(e) => {
                answered = false;
                (Vec::new(), vec![format!("failed to list consumers: {e}")])
            }
        },
        Err(e) => {
            answered = false;
            (
                Vec::new(),
                vec![format!("failed to open consumer store: {e}")],
            )
        }
    };
    if json {
        print_json(&ConsumersResponse {
            protocol: PROTOCOL_VERSION,
            consumers,
            problems,
        });
        return;
    }
    if answered {
        if consumers.is_empty() {
            stdoutln!("no registered consumers");
        } else {
            for consumer in consumers {
                let sink = consumer.sink.as_deref().unwrap_or("poll");
                stdoutln!(
                    "{}\tprotocol {}\t{}\t{sink}",
                    consumer.name,
                    consumer.protocol,
                    consumer
                        .capabilities
                        .iter()
                        .map(|capability| capability.as_str())
                        .collect::<Vec<_>>()
                        .join(",")
                );
            }
        }
    }
    for problem in &problems {
        eprintln!("problem: {problem}");
    }
    if !answered {
        std::process::exit(1);
    }
}

fn run_install(
    consumer_name: &str,
    sink: Option<&str>,
    no_sink: bool,
    executable: Option<&std::path::Path>,
    no_executable: bool,
) {
    let mut registered_sink = None;
    let result = (|| -> io::Result<InstalledVersion> {
        let installer = open_installer()?;
        let consumers = ConsumerStore::open(paths::state_root()?)?;
        // Consumers re-run install on every startup, so an omitted --sink keeps the
        // registered one rather than silently downgrading a push consumer to polling.
        let resolved = match (sink, no_sink) {
            (Some(sink), _) => Some(sink.to_string()),
            (None, true) => None,
            (None, false) => consumers.get(consumer_name)?.and_then(|c| c.sink),
        };
        registered_sink.clone_from(&resolved);
        let consumer = Consumer::new(consumer_name, vec![Capability::Status], resolved)?;
        let executable = match (executable, no_executable) {
            (Some(path), _) => ExecutableChoice::Declare(std::path::absolute(path)?),
            (None, true) => ExecutableChoice::Private,
            (None, false) => ExecutableChoice::Keep,
        };
        installer.install_current(&consumers, &consumer, &executable)
    })();
    match result {
        Ok(installed) => {
            let sink = registered_sink.as_deref().unwrap_or("poll");
            stdoutln!(
                "registered consumer {consumer_name} (active version {}, protocol {}, sink {sink}, executable {})",
                installed.active_version,
                installed.protocol_major,
                installed.executable.display()
            );
            if executable.is_some()
                && let Some(uid) = installed.owner_uid
            {
                stdoutln!("declared executable owner {}", executable_owner_label(uid));
            }
        }
        Err(e) => {
            eprintln!("failed to register consumer {consumer_name}: {e}");
            std::process::exit(1);
        }
    }
}

fn run_uninstall(consumer_name: &str) {
    let result = (|| -> io::Result<UninstallOutcome> {
        let installer = open_installer()?;
        let consumers = ConsumerStore::open(paths::state_root()?)?;
        installer.uninstall_consumer_with(&consumers, consumer_name, |binary_path| {
            HookRoots::from_env(binary_path).map(HookManager::new)
        })
    })();
    match result {
        Ok(outcome) if outcome.was_last_consumer => {
            stdoutln!(
                "removed consumer {consumer_name} (last consumer; hooks and active binary removed)"
            );
            for leftover in &outcome.leftover_hooks {
                eprintln!("problem: {leftover}");
            }
        }
        Ok(_) => {
            stdoutln!("removed consumer {consumer_name}");
        }
        Err(e) => {
            eprintln!("failed to remove consumer {consumer_name}: {e}");
            std::process::exit(1);
        }
    }
}

fn run_hooks(command: HooksCommand) {
    match command {
        HooksCommand::Install { agent } => run_hooks_install(agent),
        HooksCommand::Status { agent, json } => run_hooks_status(agent, json),
        HooksCommand::Uninstall { agent } => run_hooks_uninstall(agent),
    }
}

fn run_hooks_install(agent: Agent) {
    let result = (|| -> io::Result<HookStatus> {
        let installer = open_installer()?;
        let Some(active) = installer.active_version_summary()? else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no active hooklinesinker installation; run install --consumer NAME first",
            ));
        };
        if active.protocol_major != PROTOCOL_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "active executable {} speaks protocol {}, incompatible with protocol {PROTOCOL_VERSION}",
                    active.executable.display(),
                    active.protocol_major
                ),
            ));
        }
        let hooks = HookManager::new(HookRoots::from_env(active.executable)?)
            .with_prior_executables(installer.read_history()?)
            .with_native_hook_support(agent);
        hooks.install(agent)
    })();
    match result {
        Ok(status) if status.state == HookState::Installed => print_hook_status_human(&status),
        Ok(status) => {
            let reason = status
                .reason
                .map_or_default(|reason| format!(" ({reason})"));
            eprintln!(
                "failed to install {} hooks: resulting state is {}{reason} ({})",
                agent.as_str(),
                status.state.as_str(),
                status.path.display()
            );
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("failed to install {} hooks: {e}", agent.as_str());
            std::process::exit(1);
        }
    }
}

fn run_hooks_uninstall(agent: Agent) {
    match with_hook_manager(|hooks| hooks.uninstall(agent)) {
        Ok(status) if status.state == HookState::Missing => print_hook_status_human(&status),
        Ok(status) => {
            let reason = status
                .reason
                .map_or_default(|reason| format!(" ({reason})"));
            eprintln!(
                "failed to uninstall {} hooks: resulting state is {}{reason} ({})",
                agent.as_str(),
                status.state.as_str(),
                status.path.display()
            );
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("failed to uninstall {} hooks: {e}", agent.as_str());
            std::process::exit(1);
        }
    }
}

fn run_hooks_status(agent: Agent, json: bool) {
    match with_hook_manager(|hooks| hooks.with_native_hook_support(agent).status(agent)) {
        Ok(status) if json => print_hook_status_json(&status),
        Ok(status) => print_hook_status_human(&status),
        Err(e) => {
            eprintln!("failed to read {} hook status: {e}", agent.as_str());
            std::process::exit(1);
        }
    }
}

fn with_hook_manager(
    f: impl FnOnce(HookManager) -> io::Result<HookStatus>,
) -> io::Result<HookStatus> {
    let installer = open_installer()?;
    let hooks = hook_manager(&installer)?;
    f(hooks)
}

fn print_hook_status_json(status: &HookStatus) {
    print_json(&ProtocolResponse {
        protocol: PROTOCOL_VERSION,
        payload: status,
    });
}

fn print_hook_status_human(status: &HookStatus) {
    let reason = status
        .reason
        .map_or_default(|reason| format!(" ({reason})"));
    stdoutln!(
        "[{}] {}{reason}: {}",
        status.agent.as_str(),
        status.state.as_str(),
        status.path.display()
    );
}

fn parse_problems_check<T>(
    name: &str,
    store_label: &str,
    store: Result<&T, String>,
    parse_problems: impl FnOnce(&T) -> io::Result<Vec<String>>,
) -> DoctorCheck {
    let problems = match store {
        Ok(store) => {
            parse_problems(store).map_err(|e| format!("failed to read {store_label}: {e}"))
        }
        Err(e) => Err(format!("failed to open {store_label}: {e}")),
    };
    match problems {
        Ok(problems) if problems.is_empty() => DoctorCheck {
            name: name.to_string(),
            ok: true,
            detail: "none".to_string(),
        },
        Ok(problems) => DoctorCheck {
            name: name.to_string(),
            ok: false,
            detail: problems.join("; "),
        },
        Err(detail) => DoctorCheck {
            name: name.to_string(),
            ok: false,
            detail,
        },
    }
}

fn run_doctor(json: bool) {
    let DoctorStores {
        permissions,
        status_store,
        consumer_store,
        installer,
    } = open_doctor_stores();
    let checks = vec![
        DoctorCheck {
            name: "version".to_string(),
            ok: true,
            detail: format!(
                "hooklinesinker {} (protocol {})",
                env!("CARGO_PKG_VERSION"),
                PROTOCOL_VERSION
            ),
        },
        permissions,
        doctor_active_executable(&installer),
        doctor_active_version(&installer),
        parse_problems_check(
            "consumer_parse_problems",
            "consumer store",
            consumer_store.as_ref().map_err(ToString::to_string),
            ConsumerStore::parse_problems,
        ),
        doctor_hook_status(&installer),
        parse_problems_check(
            "status_parse_problems",
            "status store",
            status_store.as_ref().map_err(ToString::to_string),
            StatusStore::parse_problems,
        ),
        doctor_dead_records(&status_store),
        doctor_last_sink_error(&status_store),
        doctor_sink_state(&status_store, &consumer_store),
        doctor_recent_ingest_problems(&status_store),
    ];
    let fatal = checks.iter().any(|check| !check.ok);

    let exit_code = i32::from(fatal);

    if json {
        print_json(&DoctorResponse {
            protocol: PROTOCOL_VERSION,
            version: env!("CARGO_PKG_VERSION").to_string(),
            checks,
            exit_code,
        });
    } else {
        for check in &checks {
            let status = if check.ok { "ok" } else { "fail" };
            stdoutln!("[{status}] {}: {}", check.name, check.detail);
        }
    }

    std::process::exit(exit_code);
}

fn print_json(value: &impl serde::Serialize) {
    stdoutln!(
        "{}",
        serde_json::to_string(value).expect("wire response always serializes")
    );
}

fn write_stdout(args: std::fmt::Arguments<'_>) {
    let mut stdout = io::stdout().lock();
    if let Err(e) = writeln!(stdout, "{args}") {
        if e.kind() == io::ErrorKind::BrokenPipe {
            std::process::exit(0);
        }
        eprintln!("failed to write stdout: {e}");
        std::process::exit(1);
    }
}

struct DoctorStores {
    permissions: DoctorCheck,
    status_store: io::Result<StatusStore>,
    consumer_store: io::Result<ConsumerStore>,
    installer: io::Result<Installer>,
}

fn open_doctor_stores() -> DoctorStores {
    let state_root = paths::state_root();
    let data_root = paths::data_root();
    let permissions = permissions_check(&state_root, &data_root);

    let (status_store, consumer_store) = match &state_root {
        Ok(state_root) => (
            StatusStore::open(state_root),
            ConsumerStore::open(state_root),
        ),
        Err(e) => {
            let detail = format!("invalid state root: {e}");
            (
                Err(io::Error::new(io::ErrorKind::InvalidInput, detail.clone())),
                Err(io::Error::new(io::ErrorKind::InvalidInput, detail)),
            )
        }
    };

    let installer = match (data_root, state_root) {
        (Ok(data), Ok(state)) => Installer::open(InstallRoots { data, state }),
        (Err(e), _) | (_, Err(e)) => Err(e),
    };

    DoctorStores {
        permissions,
        status_store,
        consumer_store,
        installer,
    }
}

#[cfg(unix)]
fn check_private_root_permissions(root: &std::path::Path) -> (bool, String) {
    use std::os::unix::fs::PermissionsExt;
    match std::fs::symlink_metadata(root) {
        Ok(metadata) if metadata.file_type().is_symlink() => (
            false,
            format!("{} is a symlink, expected a 0700 directory", root.display()),
        ),
        Ok(metadata) if !metadata.file_type().is_dir() => (
            false,
            format!(
                "{} is not a directory, expected a 0700 directory",
                root.display()
            ),
        ),
        Ok(metadata) if metadata.permissions().mode() & 0o777 == 0o700 => {
            (true, format!("{} is 0700", root.display()))
        }
        Ok(metadata) => (
            false,
            format!(
                "{} is {:o}, expected 0700",
                root.display(),
                metadata.permissions().mode() & 0o777
            ),
        ),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            (true, format!("{} does not exist yet", root.display()))
        }
        Err(e) => (false, format!("failed to inspect {}: {e}", root.display())),
    }
}

#[cfg(unix)]
fn permissions_check(
    state_root: &io::Result<std::path::PathBuf>,
    data_root: &io::Result<std::path::PathBuf>,
) -> DoctorCheck {
    let mut results = Vec::new();
    match state_root {
        Ok(root) => results.push(check_private_root_permissions(root)),
        Err(e) => results.push((false, format!("invalid state root: {e}"))),
    }
    match data_root {
        Ok(root) if state_root.as_ref().ok() != Some(root) => {
            results.push(check_private_root_permissions(root));
        }
        Ok(_) => {}
        Err(e) => results.push((false, format!("invalid data root: {e}"))),
    }
    let ok = results.iter().all(|(root_ok, _)| *root_ok);
    let detail = if ok {
        results
            .into_iter()
            .map(|(_, detail)| detail)
            .collect::<Vec<_>>()
            .join("; ")
    } else {
        results
            .into_iter()
            .filter_map(|(root_ok, detail)| (!root_ok).then_some(detail))
            .collect::<Vec<_>>()
            .join("; ")
    };
    DoctorCheck {
        name: "permissions".to_string(),
        ok,
        detail,
    }
}

#[cfg(not(unix))]
fn permissions_check(
    state_root: &io::Result<std::path::PathBuf>,
    data_root: &io::Result<std::path::PathBuf>,
) -> DoctorCheck {
    let mut errors = Vec::new();
    if let Err(e) = state_root {
        errors.push(format!("invalid state root: {e}"));
    }
    if let Err(e) = data_root {
        errors.push(format!("invalid data root: {e}"));
    }
    if !errors.is_empty() {
        return DoctorCheck {
            name: "permissions".to_string(),
            ok: false,
            detail: errors.join("; "),
        };
    }
    DoctorCheck {
        name: "permissions".to_string(),
        ok: true,
        detail: "permission checks apply only on unix".to_string(),
    }
}

fn doctor_hook_status(installer: &io::Result<Installer>) -> DoctorCheck {
    match installer {
        Ok(installer) => {
            let hooks = match hook_manager(installer) {
                Ok(hooks) => hooks.with_native_hook_support(Agent::Claude),
                Err(e) => {
                    return DoctorCheck {
                        name: "hook_status".to_string(),
                        ok: false,
                        detail: format!("failed to resolve hook roots: {e}"),
                    };
                }
            };
            let mut summaries = Vec::new();
            let mut problems = Vec::new();
            for agent in Agent::ALL {
                match hooks.status(agent) {
                    Ok(status) => {
                        summaries.push(format!("{}={}", agent.as_str(), status.state.as_str()));
                        if matches!(status.state, HookState::Drifted | HookState::Unsupported) {
                            let reason = status
                                .reason
                                .map_or_default(|reason| format!(" ({reason})"));
                            problems.push(format!(
                                "{} hooks are {}{reason} at {}",
                                agent.as_str(),
                                status.state.as_str(),
                                status.path.display()
                            ));
                        }
                    }
                    Err(e) => {
                        problems.push(format!("{} hook status failed: {e}", agent.as_str()));
                    }
                }
            }
            DoctorCheck {
                name: "hook_status".to_string(),
                ok: problems.is_empty(),
                detail: if problems.is_empty() {
                    summaries.join(", ")
                } else {
                    problems.join("; ")
                },
            }
        }
        Err(e) => DoctorCheck {
            name: "hook_status".to_string(),
            ok: false,
            detail: format!("failed to prepare hook installer: {e}"),
        },
    }
}

fn doctor_dead_records(status_store: &io::Result<StatusStore>) -> DoctorCheck {
    let name = "dead_records".to_string();
    match status_store {
        Ok(store) => match store.dead_records(&SystemProcessLiveness) {
            Ok(count) => DoctorCheck {
                name,
                ok: true,
                detail: count.to_string(),
            },
            Err(e) => DoctorCheck {
                name,
                ok: false,
                detail: format!("failed to count dead records: {e}"),
            },
        },
        Err(e) => DoctorCheck {
            name,
            ok: false,
            detail: format!("state store unavailable: {e}"),
        },
    }
}

fn executable_owner_label(uid: u32) -> String {
    #[cfg(unix)]
    if let Ok(users) = sysinfo::Users::new_with_refreshed_list()
        && let Some(user) = users.iter().find(|user| **user.id() == uid)
    {
        return format!("{} (UID {uid})", user.name());
    }
    format!("UID {uid}")
}

fn doctor_active_executable(installer: &io::Result<Installer>) -> DoctorCheck {
    let name = "active_executable".to_string();
    match installer
        .as_ref()
        .map_err(ToString::to_string)
        .and_then(|i| i.active_executable().map_err(|e| e.to_string()))
    {
        Ok(active) => match active.source {
            ExecutableSource::Declared(owner_uid) => {
                let (ok, detail) = match crate::install::check_declared(&active.path, owner_uid) {
                    Ok(()) => (
                        true,
                        owner_uid.map_or_default(|uid| {
                            format!(", owner {}", executable_owner_label(uid))
                        }),
                    ),
                    Err(error) => (false, format!(", but {error}")),
                };
                DoctorCheck {
                    name,
                    ok,
                    detail: format!(
                        "{} (declared with install --executable{detail})",
                        active.path.display()
                    ),
                }
            }
            ExecutableSource::Private => match std::fs::symlink_metadata(&active.path) {
                Ok(_) if crate::install::is_executable_file(&active.path) => DoctorCheck {
                    name,
                    ok: true,
                    detail: format!(
                        "{} (private copy; no executable declared)",
                        active.path.display()
                    ),
                },
                Ok(_) => DoctorCheck {
                    name,
                    ok: false,
                    detail: format!(
                        "{} (private copy is missing or not executable)",
                        active.path.display()
                    ),
                },
                Err(e) if e.kind() == io::ErrorKind::NotFound => DoctorCheck {
                    name,
                    ok: true,
                    detail: format!(
                        "{} (private copy; no executable declared)",
                        active.path.display()
                    ),
                },
                Err(e) => DoctorCheck {
                    name,
                    ok: false,
                    detail: format!(
                        "{} (failed to inspect private executable: {e})",
                        active.path.display()
                    ),
                },
            },
        },
        Err(e) => DoctorCheck {
            name,
            ok: false,
            detail: format!("failed to resolve the active executable: {e}"),
        },
    }
}

fn doctor_active_version(installer: &io::Result<Installer>) -> DoctorCheck {
    match installer
        .as_ref()
        .map_err(ToString::to_string)
        .and_then(|i| i.active_version_summary().map_err(|e| e.to_string()))
    {
        Ok(Some(version)) if version.protocol_major != PROTOCOL_VERSION => DoctorCheck {
            name: "active_version_target".to_string(),
            ok: false,
            detail: format!(
                "v{} (protocol {}, incompatible with protocol {PROTOCOL_VERSION})",
                version.active_version, version.protocol_major
            ),
        },
        Ok(Some(version)) => DoctorCheck {
            name: "active_version_target".to_string(),
            ok: true,
            detail: format!(
                "v{} (protocol {})",
                version.active_version, version.protocol_major
            ),
        },
        Ok(None) => DoctorCheck {
            name: "active_version_target".to_string(),
            ok: true,
            detail: "not installed".to_string(),
        },
        Err(e) => DoctorCheck {
            name: "active_version_target".to_string(),
            ok: false,
            detail: format!("failed to read active version: {e}"),
        },
    }
}

// Dropped hook events are only visible in the health log, so doctor has to read it or a
// push consumer never learns its status stopped updating.
fn doctor_recent_ingest_problems(status_store: &io::Result<StatusStore>) -> DoctorCheck {
    let name = "ingest_problems".to_string();
    match status_store {
        Ok(store) => match store.health_problems() {
            Ok(problems) => {
                let now = crate::processes::Timestamp::now();
                let recent: Vec<&str> = problems
                    .iter()
                    .filter(|p| {
                        (p.is_ingest_failure()
                            || matches!(p.kind, HealthKind::Sweep | HealthKind::Other))
                            && p.is_recent_problem(now)
                            && !p.is_retried()
                    })
                    .map(|p| p.message.as_str())
                    .collect();
                if recent.is_empty() {
                    DoctorCheck {
                        name,
                        ok: true,
                        detail: "none".to_string(),
                    }
                } else {
                    DoctorCheck {
                        name,
                        ok: false,
                        detail: format!("{} recent: {}", recent.len(), recent.join("; ")),
                    }
                }
            }
            Err(e) => DoctorCheck {
                name,
                ok: false,
                detail: format!("failed to read health problems: {e}"),
            },
        },
        Err(e) => DoctorCheck {
            name,
            ok: false,
            detail: format!("state store unavailable: {e}"),
        },
    }
}

// Sinks are best-effort, so an unreachable one is reported here without failing doctor.
fn doctor_sink_state(
    status_store: &io::Result<StatusStore>,
    consumer_store: &io::Result<ConsumerStore>,
) -> DoctorCheck {
    let name = "sink_state".to_string();
    let states = match status_store {
        Ok(store) => store.sink_states(),
        Err(e) => {
            return DoctorCheck {
                name,
                ok: false,
                detail: format!("state store unavailable: {e}"),
            };
        }
    };
    let registered = consumer_store
        .as_ref()
        .ok()
        .and_then(|store| store.snapshot().ok())
        .map(|snapshot| snapshot.registrations);
    match states {
        Ok(states) => {
            let failing: Vec<String> = states
                .iter()
                .filter(|(_, state)| state.is_failing())
                .filter(|(consumer, state)| {
                    registered.as_ref().is_none_or(|registered| {
                        registered.iter().any(|registration| {
                            &registration.consumer.name == *consumer && state.matches(registration)
                        })
                    })
                })
                .map(|(consumer, state)| state.describe(consumer))
                .collect();
            DoctorCheck {
                name,
                ok: true,
                detail: if failing.is_empty() {
                    "no failing sinks".to_string()
                } else {
                    failing.join("; ")
                },
            }
        }
        Err(e) => DoctorCheck {
            name,
            ok: false,
            detail: format!("failed to read sink states: {e}"),
        },
    }
}

fn doctor_last_sink_error(status_store: &io::Result<StatusStore>) -> DoctorCheck {
    match status_store {
        Ok(store) => match store.health_problems() {
            Ok(problems) => DoctorCheck {
                name: "last_sink_error".to_string(),
                ok: true,
                detail: problems
                    .iter()
                    .rev()
                    .find(|p| p.is_sink_failure())
                    .map_or_else(|| "none".to_string(), |p| p.message.clone()),
            },
            Err(e) => DoctorCheck {
                name: "last_sink_error".to_string(),
                ok: false,
                detail: format!("failed to read health problems: {e}"),
            },
        },
        Err(e) => DoctorCheck {
            name: "last_sink_error".to_string(),
            ok: false,
            detail: format!("state store unavailable: {e}"),
        },
    }
}
