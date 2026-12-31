use crate::agents::{EventSource, SubagentSource, profile};
use crate::children::{ChildLiveness, child_key};
use crate::details::{
    DetailKind, Details, EventTraits, Field, HookScope, StopActivity, effort_field, percent_field,
    problem_field, text_field,
};
use crate::events::{DetailRole, EventAction, EventLookup, native_event_lookup, native_event_role};
use crate::lifecycle::{OPENCODE_PLUGIN_UNLOADED, subagent_id};
use crate::processes::now_rfc3339;
use crate::protocol::{
    Activity, Agent, GitIdentity, PROTOCOL_VERSION, Phase, ProcessIdentity, SessionIdentity,
    StatusEvent, TerminalIdentity, TmuxIdentity,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::io;

#[derive(Clone, Debug, Default)]
pub(crate) struct HookEnvironment {
    pub codex_home: Option<std::path::PathBuf>,
    pub cwd: String,
    pub project_dir: Option<String>,
    pub host: String,
    pub terminal: Option<TerminalIdentity>,
    pub tmux: Option<TmuxIdentity>,
    pub git: Option<GitIdentity>,
    pub remote_host: Option<String>,
}

#[derive(Deserialize, Default)]
struct NativeEvent {
    session_id: Option<String>,
    transcript_path: Option<String>,
    #[serde(default, deserialize_with = "lenient_text")]
    tool_name: Option<String>,
    cwd: Option<String>,
    notification_type: Option<String>,
    #[serde(
        default,
        rename = "background_tasks",
        deserialize_with = "background_work"
    )]
    background_work: bool,
}

const CHILD_WORK_TYPES: &[&str] = &[
    "subagent",
    "workflow",
    "teammate",
    "MCP task",
    "cloud session",
];

fn background_work<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(live_child_count(&value) > 0)
}

fn lenient_text<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(match serde_json::Value::deserialize(deserializer)? {
        serde_json::Value::String(text) => Some(text),
        _ => None,
    })
}

fn is_child_work_entry(task: &serde_json::Map<String, serde_json::Value>) -> bool {
    task.get("type")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|task_type| CHILD_WORK_TYPES.contains(&task_type))
}

fn live_child_count(value: &serde_json::Value) -> usize {
    let Some(tasks) = value.as_array() else {
        return 0;
    };
    tasks
        .iter()
        .filter(|task| {
            let Some(task) = task.as_object() else {
                return false;
            };
            is_child_work_entry(task) && task_is_live(task)
        })
        .count()
}

fn task_is_live(task: &serde_json::Map<String, serde_json::Value>) -> bool {
    match task.get("status") {
        None => true,
        Some(serde_json::Value::String(status)) => status == "running" || status == "pending",
        Some(_) => false,
    }
}

const MAX_TASK_ID_BYTES: usize = 64;
const MAX_STOP_ACTIVITY_IDS: usize = 10;

// Only `id` values from live `shell` tasks and from `session_crons` objects are locally
// actionable and safe to publish; every other field of either array is discarded.
fn claude_stop_activity(native: &serde_json::Value) -> StopActivity {
    let tasks = native
        .get("background_tasks")
        .and_then(serde_json::Value::as_array);
    let crons = native
        .get("session_crons")
        .and_then(serde_json::Value::as_array);
    let background_task_ids =
        tasks.map_or_default(|tasks| shell_task_ids(tasks, MAX_STOP_ACTIVITY_IDS));
    // Shell IDs are selected first, so whatever of the shared budget they leave is all
    // the wakeup list may take.
    let scheduled_wakeup_ids = crons.map_or_default(|crons| {
        wakeup_ids(crons, MAX_STOP_ACTIVITY_IDS - background_task_ids.len())
    });
    StopActivity {
        background_tasks: tasks.map(|tasks| count_live_background_tasks(tasks)),
        scheduled_wakeups: crons.map(|crons| u32::try_from(crons.len()).unwrap_or(u32::MAX)),
        background_task_ids,
        scheduled_wakeup_ids,
    }
}

// A root Claude turn-end's background task list is the only reliable evidence that a
// tracked child disappeared; absent or malformed lists carry none, and a non-object
// entry counts as anonymous live work because it cannot be identified.
fn child_liveness_value(native: &serde_json::Value) -> Option<ChildLiveness> {
    let tasks = native
        .get("background_tasks")
        .and_then(serde_json::Value::as_array)?;
    let mut liveness = ChildLiveness::default();
    for task in tasks {
        let Some(object) = task.as_object() else {
            liveness.anonymous_live = true;
            continue;
        };
        if !is_child_work_entry(object) {
            continue;
        }
        let id = object
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.trim().is_empty());
        match (id, task_is_live(object)) {
            (Some(id), true) => {
                let key = child_key(id);
                liveness.listed.insert(key.clone());
                liveness.live.insert(key);
            }
            (Some(id), false) => {
                liveness.listed.insert(child_key(id));
            }
            (None, true) => liveness.anonymous_live = true,
            (None, false) => {}
        }
    }
    Some(liveness)
}

fn count_live_background_tasks(tasks: &[serde_json::Value]) -> u32 {
    let live = tasks
        .iter()
        .filter(|task| {
            let Some(task) = task.as_object() else {
                return false;
            };
            let is_background_type = task
                .get("type")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|t| !CHILD_WORK_TYPES.contains(&t));
            is_background_type && task_is_live(task)
        })
        .count();
    u32::try_from(live).unwrap_or(u32::MAX)
}

// Collects at most `limit` valid IDs, so a large array never allocates one string per
// eligible entry before the shared cap trims the list.
fn shell_task_ids(tasks: &[serde_json::Value], limit: usize) -> Vec<String> {
    let mut ids = Vec::with_capacity(limit);
    for task in tasks {
        if ids.len() == limit {
            break;
        }
        let Some(object) = task.as_object() else {
            continue;
        };
        let is_live_shell = object.get("type").and_then(serde_json::Value::as_str) == Some("shell")
            && task_is_live(object);
        if !is_live_shell {
            continue;
        }
        if let Some(id) = publishable_id(object.get("id")) {
            ids.push(id);
        }
    }
    ids
}

fn wakeup_ids(crons: &[serde_json::Value], limit: usize) -> Vec<String> {
    let mut ids = Vec::with_capacity(limit);
    for cron in crons {
        if ids.len() == limit {
            break;
        }
        if let Some(id) = cron
            .as_object()
            .and_then(|cron| publishable_id(cron.get("id")))
        {
            ids.push(id);
        }
    }
    ids
}

fn publishable_id(id: Option<&serde_json::Value>) -> Option<String> {
    let id = id.and_then(serde_json::Value::as_str)?;
    let bytes = id.as_bytes();
    let plain_token = (1..=MAX_TASK_ID_BYTES).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
    plain_token.then(|| id.to_string())
}

fn compacts(phase: Phase, event: &str, native: &serde_json::Value) -> bool {
    phase == Phase::Compacting
        || event == "SessionStart"
            && matches!(
                native.get("source").and_then(serde_json::Value::as_str),
                Some("clear" | "compact")
            )
}

fn tool_field(role: DetailRole, native: &serde_json::Value) -> Field<String> {
    match role {
        DetailRole::ToolStart => text_field(native.get("tool_name")),
        DetailRole::ToolEnd => Field::Clear,
        DetailRole::TurnStart | DetailRole::Plain => Field::Keep,
    }
}

fn antigravity_problem(event: &str, native: &serde_json::Value) -> Field<String> {
    match (
        event,
        native
            .get("terminationReason")
            .and_then(serde_json::Value::as_str),
    ) {
        ("PreInvocation", _) => Field::Clear,
        ("Stop", Some("ERROR")) => {
            let error = native
                .get("error")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let error = error.to_ascii_lowercase();
            let rate_limited = [
                "error 429,",
                "http 429",
                "429 too many requests",
                "status: resource_exhausted",
                "quota_exhausted",
                "quota limit reached",
                "insufficient_quota",
                "quota exhausted",
                "rate_limit_exceeded",
                "rate limit exceeded",
            ]
            .into_iter()
            .any(|marker| error.contains(marker));
            Field::Set(if rate_limited { "rate_limit" } else { "error" }.into())
        }
        _ => Field::Keep,
    }
}

fn agent_details(agent: Agent, event: &str, native: &serde_json::Value) -> Details {
    let text = |key: &str| text_field(native.get(key));
    let failure = |key: &str| match event {
        "StopFailure" => problem_field(native.get(key)),
        _ => Field::Keep,
    };
    let interrupted = || Field::Set("interrupted".into());
    match agent {
        Agent::Claude => Details {
            model: match event {
                "SessionStart" => text("model"),
                "PostModelSwitch" => text("to_model"),
                _ => Field::Keep,
            },
            effort: effort_field(native.get("effort")),
            permission_mode: text("permission_mode"),
            title: text("session_title"),
            problem: failure("error"),
            ..Details::default()
        },
        Agent::Codex => Details {
            model: text("model"),
            permission_mode: text("permission_mode"),
            problem: if event == "Interrupt" {
                interrupted()
            } else {
                Field::Keep
            },
            ..Details::default()
        },
        Agent::Droid => Details {
            permission_mode: text("permission_mode"),
            ..Details::default()
        },
        Agent::Qwen => Details {
            model: text("model"),
            permission_mode: text("permission_mode"),
            problem: failure("error"),
            context_percent: if event == "Stop" {
                percent_field(native.get("context_usage"), 100.0)
            } else {
                Field::Keep
            },
            ..Details::default()
        },
        Agent::Kimi => Details {
            model: text("model"),
            title: text("session_title"),
            problem: if event == "Interrupt" {
                interrupted()
            } else {
                failure("error_type")
            },
            ..Details::default()
        },
        Agent::Pi => Details {
            model: text("model"),
            effort: text("effort"),
            title: text("session_title"),
            context_percent: percent_field(native.get("context_percent"), 1.0),
            problem: problem_field(native.get("problem")),
            ..Details::default()
        },
        Agent::Antigravity => Details {
            model: text("modelName"),
            problem: antigravity_problem(event, native),
            ..Details::default()
        },
        Agent::Cursor => Details {
            model: match (text("model_id"), text("model")) {
                (Field::Set(value), _) | (_, Field::Set(value)) => Field::Set(value),
                (Field::Clear, _) | (_, Field::Clear) => Field::Clear,
                (Field::Keep, Field::Keep) => Field::Keep,
            },
            problem: if event == "stop" {
                match native.get("status").and_then(serde_json::Value::as_str) {
                    Some("aborted") => interrupted(),
                    Some("error") => Field::Set("error".into()),
                    _ => Field::Keep,
                }
            } else {
                Field::Keep
            },
            ..Details::default()
        },
        Agent::Opencode | Agent::Kilo | Agent::Devin | Agent::Goose | Agent::Copilot => {
            Details::default()
        }
    }
}

fn read_details(
    agent: Agent,
    event: &str,
    native: &serde_json::Value,
    phase: Phase,
    role: DetailRole,
) -> Details {
    let details = agent_details(agent, event, native);
    Details {
        tool: tool_field(role, native),
        context_percent: if compacts(phase, event, native) {
            Field::Clear
        } else {
            details.context_percent
        },
        ..details
    }
}

fn read_traits(
    agent: Agent,
    event: &str,
    native: &serde_json::Value,
    kind: DetailKind,
    role: DetailRole,
) -> EventTraits {
    let reports_tasks = profile(agent).subagent_source == SubagentSource::BackgroundTasks;
    let subagent_origin = !matches!(agent, Agent::Devin | Agent::Copilot | Agent::Cursor)
        && subagent_id(native).is_some();
    // The Stop-payload derivations below share this gate so counts and liveness cannot
    // drift apart.
    let claude_turn_end =
        agent == Agent::Claude && matches!(event, "Stop" | "StopFailure") && !subagent_origin;
    EventTraits {
        kind,
        turn_start: role == DetailRole::TurnStart,
        scope: if agent == Agent::Opencode && server_directory(native).is_some() {
            HookScope::OpenCodeServer
        } else {
            HookScope::Standard
        },
        preserve_permission: matches!(agent, Agent::Devin | Agent::Copilot)
            && matches!(role, DetailRole::ToolStart | DetailRole::ToolEnd),
        subagent_origin,
        live_background_children: native
            .get("background_tasks")
            .filter(|tasks| reports_tasks && tasks.is_array())
            .map(|tasks| u32::try_from(live_child_count(tasks)).unwrap_or(u32::MAX)),
        stop_activity: claude_turn_end.then(|| claude_stop_activity(native)),
        child_liveness: claude_turn_end
            .then(|| child_liveness_value(native))
            .flatten(),
    }
}

enum MappedAction {
    Update(Phase),
    Remove,
    Annotate,
    Refresh,
    RefreshOrCreate(Phase),
    Ignore,
    Unrecognized,
}

// Sessionless events may reach terminal-keyed sinks but cannot enter the ledger; the variant
// enforces this across ingestion paths.
#[allow(
    clippy::large_enum_variant,
    reason = "immediately unpacked in ingest without heap allocation"
)]
#[derive(Debug)]
pub(crate) enum Normalized {
    Recordable(StatusEvent, Details, EventTraits),
    ForwardOnly(StatusEvent),
    Ignored,
    Unrecognized,
}

impl Normalized {
    #[cfg(test)]
    pub(crate) fn into_event(self) -> Option<StatusEvent> {
        match self {
            Self::Recordable(event, ..) | Self::ForwardOnly(event) => Some(event),
            Self::Ignored | Self::Unrecognized => None,
        }
    }
}

const fn native_action(lookup: EventLookup) -> MappedAction {
    match lookup {
        EventLookup::Mapped(EventAction::Update(phase)) => MappedAction::Update(phase),
        EventLookup::Mapped(EventAction::Remove) => MappedAction::Remove,
        EventLookup::Mapped(EventAction::Annotate) => MappedAction::Annotate,
        EventLookup::Mapped(EventAction::Refresh) => MappedAction::Refresh,
        EventLookup::Unmapped => MappedAction::Ignore,
        EventLookup::Unrecognized => MappedAction::Unrecognized,
    }
}

// Diagnostics echo an event name only when this build's lookup already recognizes it.
pub(crate) fn known_hook_event(agent: Agent, event: &str) -> Option<&str> {
    let known = !matches!(
        map_event(agent, event, None, None, false).0,
        MappedAction::Unrecognized
    ) || (agent == Agent::Opencode && OPENCODE_SERVER_EVENTS.contains(&event));
    known.then_some(event)
}

fn map_event(
    agent: Agent,
    event: &str,
    tool_name: Option<&str>,
    notification_type: Option<&str>,
    background_work: bool,
) -> (MappedAction, DetailRole) {
    use MappedAction::{Annotate, Remove, Unrecognized, Update};
    match profile(agent).event_source {
        EventSource::Pi => {
            let action = match event {
                "session_start" | "agent_settled" | "session_compact_idle" => Update(Phase::Idle),
                "agent_start" | "session_compact_working" | "permission_resolved" => {
                    Update(Phase::Working)
                }
                "permission_prompt" => Update(Phase::Permission),
                "session_before_compact" => Update(Phase::Compacting),
                "session_info_changed" | "model_select" | "thinking_level_select" => Annotate,
                "session_shutdown" => Remove,
                _ => Unrecognized,
            };
            let role = if event == "agent_start" {
                DetailRole::TurnStart
            } else {
                DetailRole::Plain
            };
            (action, role)
        }
        EventSource::OpenCode => {
            let action = match event {
                "session.created"
                | "session.status.idle"
                | "session.idle"
                | "session.error"
                | "tui.session.select" => Update(Phase::Idle),
                "session.status.busy" | "session.status.retry" => Update(Phase::Working),
                "permission.asked" => Update(Phase::Permission),
                "session.compacted" | "session.compaction.completed" if agent == Agent::Kilo => {
                    Annotate
                }
                "session.status.offline" if agent == Agent::Kilo => Update(Phase::Working),
                "session.status.scheduled" if agent == Agent::Kilo => Update(Phase::Idle),
                "session.compaction.started" if agent == Agent::Opencode => {
                    Update(Phase::Compacting)
                }
                "session.compacted" => Update(Phase::Compacting),
                "session.deleted" | "server.instance.disposed" => Remove,
                _ => Unrecognized,
            };
            (action, DetailRole::Plain)
        }
        EventSource::Native => (
            native_action(native_event_lookup(
                agent,
                event,
                tool_name,
                notification_type,
                background_work,
            )),
            native_event_role(agent, event),
        ),
    }
}

fn invalid_native_event(detail: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid native event JSON{detail}"),
    )
}

const fn needs_canonical_native(agent: Agent) -> bool {
    matches!(
        agent,
        Agent::Devin | Agent::Goose | Agent::Copilot | Agent::Antigravity | Agent::Cursor
    )
}

pub(crate) fn canonical_native_value(
    agent: Agent,
    event: &str,
    mut native: serde_json::Value,
) -> io::Result<serde_json::Value> {
    if !needs_canonical_native(agent) {
        return Ok(native);
    }
    if agent == Agent::Cursor {
        let id = native
            .get("conversation_id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| invalid_native_event(": Cursor requires a nonempty conversation_id"))?;
        if native
            .get("session_id")
            .is_some_and(|other| other.as_str() != Some(id))
        {
            return Err(invalid_native_event(
                ": conflicting Cursor session identity",
            ));
        }
        native["session_id"] = serde_json::Value::String(id.to_string());
    }
    if agent == Agent::Antigravity {
        if !native.is_object() {
            return Err(invalid_native_event(": expected an object"));
        }
        for (source, target) in [
            ("conversationId", "session_id"),
            ("transcriptPath", "transcript_path"),
        ] {
            let value = native
                .get(source)
                .cloned()
                .ok_or_else(|| invalid_native_event(": missing Antigravity identity"))?;
            if !value.is_string() || native.get(target).is_some_and(|other| other != &value) {
                return Err(invalid_native_event(": invalid Antigravity identity"));
            }
            native[target] = value;
        }
        if event == "Stop"
            && native
                .get("fullyIdle")
                .and_then(serde_json::Value::as_bool)
                .is_none()
        {
            return Err(invalid_native_event(": Stop requires boolean fullyIdle"));
        }
        if let Some(tool) = native.pointer("/toolCall/name").cloned() {
            native["tool_name"] = tool;
        }
        native.as_object_mut().unwrap().remove("cwd");
    }
    if agent == Agent::Copilot {
        for (source, target) in [
            ("sessionId", "session_id"),
            ("toolName", "tool_name"),
            ("parentAgentId", "parent_agent_id"),
            ("agentType", "agent_type"),
        ] {
            if let Some(value) = native.get(source).cloned() {
                if native.get(target).is_some_and(|other| other != &value) {
                    return Err(invalid_native_event(": conflicting native field spellings"));
                }
                native[target] = value;
            }
        }
    }
    if native
        .get("session_id")
        .and_then(serde_json::Value::as_str)
        .is_none_or(|id| id.trim().is_empty())
    {
        return Err(invalid_native_event(
            ": native host requires a nonempty session_id",
        ));
    }
    if agent == Agent::Goose {
        native.as_object_mut().unwrap().remove("cwd");
        match native.get("working_dir").cloned() {
            None | Some(serde_json::Value::Null) => {}
            Some(serde_json::Value::String(cwd)) if cwd.is_empty() => {}
            Some(cwd @ serde_json::Value::String(_)) => native["cwd"] = cwd,
            Some(_) => return Err(invalid_native_event(": working_dir must be a string")),
        }
    }
    Ok(native)
}

#[cfg(test)]
pub(crate) fn canonical_native_input(agent: Agent, event: &str, input: &str) -> io::Result<String> {
    if !needs_canonical_native(agent) {
        return Ok(input.to_string());
    }
    let native: serde_json::Value =
        serde_json::from_str(input).map_err(|_| invalid_native_event(": expected an object"))?;
    let canonical = canonical_native_value(agent, event, native)?;
    if matches!(
        agent,
        Agent::Goose | Agent::Copilot | Agent::Antigravity | Agent::Cursor
    ) {
        serde_json::to_string(&canonical).map_err(io::Error::other)
    } else {
        Ok(input.to_string())
    }
}

pub(crate) fn effective_hook_cwd_value(
    agent: Agent,
    native: &serde_json::Value,
    launch_cwd: String,
    project_dir: Option<&str>,
) -> String {
    if agent == Agent::Cursor {
        return native
            .get("cwd")
            .and_then(serde_json::Value::as_str)
            .filter(|cwd| std::path::Path::new(cwd).is_absolute())
            .or_else(|| project_dir.filter(|cwd| std::path::Path::new(cwd).is_absolute()))
            .or_else(|| {
                native
                    .get("workspace_roots")
                    .and_then(serde_json::Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(serde_json::Value::as_str)
                    .find(|cwd| std::path::Path::new(cwd).is_absolute())
            })
            .map_or(launch_cwd, str::to_string);
    }
    if agent == Agent::Antigravity {
        let workspaces: Vec<_> = native
            .get("workspacePaths")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .filter(|path| std::path::Path::new(path).is_absolute())
            .collect();
        if workspaces
            .iter()
            .any(|workspace| std::path::Path::new(&launch_cwd).starts_with(workspace))
        {
            return launch_cwd;
        }
        return workspaces
            .first()
            .map_or(launch_cwd, |path| (*path).to_string());
    }
    if agent == Agent::Goose {
        return native
            .get("working_dir")
            .and_then(serde_json::Value::as_str)
            .filter(|cwd| !cwd.is_empty())
            .map_or(launch_cwd, str::to_string);
    }
    if !matches!(agent, Agent::Devin | Agent::Copilot) {
        return launch_cwd;
    }
    native
        .get("cwd")
        .and_then(serde_json::Value::as_str)
        .filter(|cwd| !cwd.is_empty())
        .or_else(|| {
            project_dir
                .filter(|cwd| agent == Agent::Devin && std::path::Path::new(cwd).is_absolute())
        })
        .map_or(launch_cwd, str::to_string)
}

#[cfg(test)]
pub(crate) fn effective_hook_cwd(
    agent: Agent,
    input: &str,
    launch_cwd: String,
    project_dir: Option<&str>,
) -> String {
    if !matches!(
        agent,
        Agent::Cursor | Agent::Antigravity | Agent::Goose | Agent::Devin | Agent::Copilot
    ) {
        return launch_cwd;
    }
    let native: serde_json::Value = serde_json::from_str(input).unwrap_or_default();
    effective_hook_cwd_value(agent, &native, launch_cwd, project_dir)
}

fn server_directory(input: &serde_json::Value) -> Option<&str> {
    (input
        .get("server_managed")
        .and_then(serde_json::Value::as_bool)
        == Some(true))
    .then(|| {
        input
            .get("cwd")
            .and_then(serde_json::Value::as_str)
            .filter(|cwd| std::path::Path::new(cwd).is_absolute())
            .unwrap_or_default()
    })
}

pub(crate) fn opencode_server_cwd_value(
    agent: Agent,
    native: &serde_json::Value,
) -> Option<String> {
    (agent == Agent::Opencode)
        .then(|| server_directory(native).map(str::to_string))
        .flatten()
}

#[cfg(test)]
pub(crate) fn opencode_server_cwd(agent: Agent, input: &str) -> Option<String> {
    if agent != Agent::Opencode {
        return None;
    }
    let native: serde_json::Value = serde_json::from_str(input).ok()?;
    opencode_server_cwd_value(agent, &native)
}

// OpenCode server hook events, shared with the diagnostic vocabulary check.
pub(crate) const OPENCODE_SERVER_EVENTS: &[&str] = &[
    "session.inbox.delivered",
    "session.moved",
    OPENCODE_PLUGIN_UNLOADED,
    "session.execution.interrupted",
];

fn map_server_event(
    event: &str,
    input: &serde_json::Value,
) -> io::Result<Option<(MappedAction, DetailRole)>> {
    use MappedAction::{RefreshOrCreate, Remove, Update};
    if !OPENCODE_SERVER_EVENTS.contains(&event) {
        return Ok(None);
    }
    Ok(Some(match event {
        "session.inbox.delivered" | "session.moved" => {
            let phase = input
                .get("phase")
                .and_then(|value| Phase::deserialize(value).ok())
                .filter(|phase| *phase != Phase::Unknown)
                .ok_or_else(|| {
                    invalid_native_event(": OpenCode delivery or move requires a phase")
                })?;
            if event == "session.inbox.delivered" {
                (RefreshOrCreate(phase), DetailRole::TurnStart)
            } else {
                (Update(phase), DetailRole::Plain)
            }
        }
        OPENCODE_PLUGIN_UNLOADED => (Remove, DetailRole::Plain),
        "session.execution.interrupted" => (Update(Phase::Idle), DetailRole::Plain),
        _ => return Ok(None),
    }))
}

fn session_cwd(
    agent: Agent,
    input: &serde_json::Value,
    native_cwd: Option<String>,
    server_cwd: Option<&str>,
    env: &HookEnvironment,
) -> String {
    capped(server_cwd.map_or_else(
        || {
            match agent {
                Agent::Cursor => effective_hook_cwd_value(
                    agent,
                    input,
                    env.cwd.clone(),
                    env.project_dir.as_deref(),
                ),
                Agent::Antigravity => effective_hook_cwd_value(agent, input, env.cwd.clone(), None),
                _ => native_cwd
                    .filter(|cwd| !cwd.is_empty())
                    .unwrap_or_else(|| env.cwd.clone()),
            }
        },
        str::to_string,
    ))
}

fn session_id(value: Option<String>) -> String {
    value
        .map(capped)
        .filter(|id| !id.trim().is_empty())
        .unwrap_or_default()
}

pub(crate) struct PreparedEvent {
    native: serde_json::Value,
    session_id: String,
    transcript_path: Option<String>,
    native_cwd: Option<String>,
    phase: Phase,
    running: bool,
    details: Details,
    traits: EventTraits,
}

impl PreparedEvent {
    pub(crate) const fn native(&self) -> &serde_json::Value {
        &self.native
    }

    pub(crate) const fn session_id(&self) -> &str {
        self.session_id.as_str()
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "immediately unpacked in ingest without heap allocation"
)]
pub(crate) enum PreNormalize {
    Ready(PreparedEvent),
    Ignored,
    Unrecognized,
}

fn prepare_canonical_value(
    agent: Agent,
    event: &str,
    input: serde_json::Value,
) -> io::Result<PreNormalize> {
    if agent == Agent::Cursor
        && input
            .get("parent_tool_call_id")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|id| !id.trim().is_empty())
    {
        return Ok(PreNormalize::Ignored);
    }
    if agent == Agent::Copilot
        && ["parent_agent_id", "agent_type"].iter().any(|key| {
            input
                .get(key)
                .and_then(serde_json::Value::as_str)
                .is_some_and(|text| !text.trim().is_empty())
        })
    {
        return Ok(PreNormalize::Ignored);
    }
    let native = NativeEvent::deserialize(&input)
        .map_err(|_| invalid_native_event(": a known field has the wrong type"))?;

    let server_cwd = server_directory(&input).filter(|_| agent == Agent::Opencode);
    let mapped = server_cwd
        .map(|_| map_server_event(event, &input))
        .transpose()?
        .flatten();
    let (mut action, role) = mapped.unwrap_or_else(|| {
        map_event(
            agent,
            event,
            native.tool_name.as_deref(),
            native.notification_type.as_deref(),
            native.background_work,
        )
    });
    if agent == Agent::Antigravity && event == "Stop" {
        let idle = input
            .get("fullyIdle")
            .and_then(serde_json::Value::as_bool)
            .ok_or_else(|| invalid_native_event(": Stop requires boolean fullyIdle"))?;
        action = MappedAction::Update(if idle { Phase::Idle } else { Phase::Working });
    }
    let (phase, running, kind) = match action {
        MappedAction::Ignore => return Ok(PreNormalize::Ignored),
        MappedAction::Unrecognized => return Ok(PreNormalize::Unrecognized),
        MappedAction::Update(phase) => (phase, true, DetailKind::Status),
        MappedAction::Annotate => (Phase::Unknown, true, DetailKind::Annotation),
        MappedAction::Refresh => (Phase::Unknown, true, DetailKind::Refresh),
        MappedAction::RefreshOrCreate(phase) => (phase, true, DetailKind::RefreshOrCreate),
        MappedAction::Remove => (Phase::Idle, false, DetailKind::Status),
    };
    let session_id = session_id(native.session_id);
    if session_id.trim().is_empty() && kind != DetailKind::Status {
        return Ok(PreNormalize::Ignored);
    }
    let details = read_details(agent, event, &input, phase, role);
    let traits = read_traits(agent, event, &input, kind, role);
    Ok(PreNormalize::Ready(PreparedEvent {
        native: input,
        session_id,
        transcript_path: native.transcript_path,
        native_cwd: native.cwd,
        phase,
        running,
        details,
        traits,
    }))
}

pub(crate) fn prepare_native_value(
    agent: Agent,
    event: &str,
    value: serde_json::Value,
) -> io::Result<PreNormalize> {
    let canonical = canonical_native_value(agent, event, value)?;
    prepare_canonical_value(agent, event, canonical)
}

pub(crate) fn prepare_native_input(
    agent: Agent,
    event: &str,
    input: &str,
) -> io::Result<PreNormalize> {
    let value: serde_json::Value = serde_json::from_str(input).map_err(|e| {
        if needs_canonical_native(agent) {
            invalid_native_event(": expected an object")
        } else {
            invalid_native_event(&format!(" at line {} column {}", e.line(), e.column()))
        }
    })?;
    prepare_native_value(agent, event, value)
}

pub(crate) fn finish_normalize(
    prepared: PreparedEvent,
    agent: Agent,
    event: &str,
    env: &HookEnvironment,
    process: Option<ProcessIdentity>,
) -> Normalized {
    let server_cwd = server_directory(&prepared.native).filter(|_| agent == Agent::Opencode);
    let cwd = session_cwd(
        agent,
        &prepared.native,
        prepared.native_cwd,
        server_cwd,
        env,
    );
    let host = process
        .as_ref()
        .map_or_else(|| env.host.clone(), |p| p.host.clone());
    let binding_id = binding_id(agent, &prepared.session_id, &host, process.as_ref());
    let (terminal, tmux) = if server_cwd.is_some() {
        (None, None)
    } else {
        (env.terminal.clone(), env.tmux.clone())
    };
    let git = if server_cwd.is_none() || (!cwd.is_empty() && env.cwd == cwd) {
        env.git.clone()
    } else {
        None
    };

    let status = StatusEvent {
        protocol: PROTOCOL_VERSION,
        binding_id,
        agent,
        event: event.to_string(),
        phase: prepared.phase,
        running: prepared.running,
        observed_at: now_rfc3339(),
        last_prompt_at: None,
        awaiting_user: false,
        revision: None,
        session: SessionIdentity {
            id: prepared.session_id,
            cwd,
            transcript_path: prepared.transcript_path.map(capped),
            title: None,
            model: None,
            effort: None,
            permission_mode: None,
        },
        process,
        terminal,
        tmux,
        git,
        remote_host: env.remote_host.clone(),
        activity: Activity::default(),
    };
    classified(status, prepared.details, prepared.traits)
}

#[cfg(test)]
pub(crate) fn normalize(
    agent: Agent,
    event: &str,
    input: &str,
    env: &HookEnvironment,
    process: Option<ProcessIdentity>,
) -> io::Result<Normalized> {
    let value: serde_json::Value = serde_json::from_str(input).map_err(|e| {
        invalid_native_event(&format!(" at line {} column {}", e.line(), e.column()))
    })?;
    match prepare_canonical_value(agent, event, value)? {
        PreNormalize::Ready(prepared) => Ok(finish_normalize(prepared, agent, event, env, process)),
        PreNormalize::Ignored => Ok(Normalized::Ignored),
        PreNormalize::Unrecognized => Ok(Normalized::Unrecognized),
    }
}

fn classified(status: StatusEvent, details: Details, traits: EventTraits) -> Normalized {
    if !status.session.id.trim().is_empty() {
        Normalized::Recordable(status, details, traits)
    } else if traits.kind != DetailKind::Status {
        Normalized::Ignored
    } else {
        Normalized::ForwardOnly(status)
    }
}

// Every distinct session id becomes its own ledger file, and each record is re-parsed under
// the store lock on every ingest, so an agent must not be able to grow either without bound.
const MAX_FIELD_BYTES: usize = 4096;

pub(crate) fn capped(mut value: String) -> String {
    if value.len() > MAX_FIELD_BYTES {
        let mut end = MAX_FIELD_BYTES;
        while end > 0 && !value.is_char_boundary(end) {
            end -= 1;
        }
        value.truncate(end);
    }
    value
}

fn binding_id(
    agent: Agent,
    session_id: &str,
    host: &str,
    process: Option<&ProcessIdentity>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(agent.as_str().as_bytes());
    hasher.update([0u8]);
    hasher.update(session_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(host.as_bytes());
    hasher.update([0u8]);
    if let Some(p) = process {
        hasher.update(p.pid.to_string().as_bytes());
        hasher.update([0u8]);
        hasher.update(p.started_at.as_bytes());
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        write!(hex, "{byte:02x}").expect("writing to String cannot fail");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_hook_event_covers_native_and_adapter_vocabularies() {
        assert_eq!(
            known_hook_event(Agent::Claude, "SessionStart"),
            Some("SessionStart")
        );
        assert_eq!(
            known_hook_event(Agent::Copilot, "PermissionRequest"),
            Some("PermissionRequest")
        );
        assert_eq!(
            known_hook_event(Agent::Copilot, "notification"),
            Some("notification")
        );
        assert_eq!(
            known_hook_event(Agent::Pi, "agent_settled"),
            Some("agent_settled")
        );
        assert_eq!(
            known_hook_event(Agent::Pi, "session_start"),
            Some("session_start")
        );
        assert_eq!(
            known_hook_event(Agent::Opencode, "session.status.busy"),
            Some("session.status.busy")
        );
        assert_eq!(
            known_hook_event(Agent::Kilo, "session.status.scheduled"),
            Some("session.status.scheduled")
        );
        // OpenCode server-only hooks resolve through the server vocabulary.
        assert_eq!(
            known_hook_event(Agent::Opencode, "session.inbox.delivered"),
            Some("session.inbox.delivered")
        );
        assert_eq!(
            known_hook_event(Agent::Opencode, OPENCODE_PLUGIN_UNLOADED),
            Some(OPENCODE_PLUGIN_UNLOADED)
        );

        // Unknown to one harness, and arbitrary arguments, stay unknown.
        assert_eq!(known_hook_event(Agent::Claude, "session.status.busy"), None);
        assert_eq!(known_hook_event(Agent::Pi, "SessionStart"), None);
        assert_eq!(known_hook_event(Agent::Copilot, "PermissionDenied"), None);
        assert_eq!(known_hook_event(Agent::Pi, ""), None);
        assert_eq!(known_hook_event(Agent::Opencode, ""), None);
    }

    #[test]
    fn cursor_conversation_identity_is_required_and_generation_independent() {
        let normalize_cursor = |generation: &str| {
            let raw = serde_json::json!({"conversation_id":"chat", "generation_id":generation,
                "session_id":"chat", "tool_name":"Shell", "model":"auto", "model_id":"model-id"})
            .to_string();
            let canonical = canonical_native_input(Agent::Cursor, "preToolUse", &raw).unwrap();
            let Normalized::Recordable(event, details, traits) = normalize(
                Agent::Cursor,
                "preToolUse",
                &canonical,
                &env(),
                Some(process(1)),
            )
            .unwrap() else {
                panic!("recordable");
            };
            assert_eq!(event.session.id, "chat");
            assert_eq!(event.phase, Phase::Working);
            assert_eq!(details.tool, Field::Set("Shell".into()));
            assert_eq!(details.model, Field::Set("model-id".into()));
            assert!(!traits.preserve_permission);
            event.binding_id
        };
        assert_eq!(normalize_cursor("turn-1"), normalize_cursor("turn-2"));
        for raw in [
            "{}",
            "[]",
            r#"{"session_id":"chat"}"#,
            r#"{"conversation_id":" "}"#,
            r#"{"conversation_id":5}"#,
            r#"{"conversation_id":"chat","session_id":"other"}"#,
            r#"{"conversation_id":"chat","session_id":null}"#,
        ] {
            assert!(
                canonical_native_input(Agent::Cursor, "sessionStart", raw).is_err(),
                "{raw}"
            );
        }
    }

    #[test]
    fn cursor_cwd_precedence_is_shared_with_environment_collection() {
        for (raw, project, expected) in [
            (
                r#"{"cwd":"/native","workspace_roots":["/workspace"]}"#,
                Some("/project"),
                "/native",
            ),
            (
                r#"{"workspace_roots":["/workspace"]}"#,
                Some("/project"),
                "/project",
            ),
            (
                r#"{"cwd":"","workspace_roots":[null,"relative","/workspace"]}"#,
                None,
                "/workspace",
            ),
            ("{}", Some("relative"), "/launch"),
            ("{}", None, "/launch"),
        ] {
            let cwd = effective_hook_cwd(Agent::Cursor, raw, "/launch".into(), project);
            assert_eq!(cwd, expected);
            let mut input: serde_json::Value = serde_json::from_str(raw).unwrap();
            input["conversation_id"] = "chat".into();
            let input =
                canonical_native_input(Agent::Cursor, "sessionStart", &input.to_string()).unwrap();
            let env = HookEnvironment {
                cwd,
                project_dir: project.map(str::to_string),
                ..env()
            };
            let Normalized::Recordable(event, _, _) =
                normalize(Agent::Cursor, "sessionStart", &input, &env, None).unwrap()
            else {
                panic!("recordable");
            };
            assert_eq!(event.session.cwd, expected);
            let direct_env = HookEnvironment {
                cwd: "/launch".into(),
                project_dir: project.map(str::to_string),
                ..env
            };
            let Normalized::Recordable(direct_event, _, _) =
                normalize(Agent::Cursor, "sessionStart", &input, &direct_env, None).unwrap()
            else {
                panic!("recordable");
            };
            assert_eq!(direct_event.session.cwd, expected);
        }
    }

    #[test]
    fn only_claude_root_stop_events_report_activity() {
        let input = serde_json::json!({
            "session_id": "s",
            "background_tasks": [{"id": "sh1", "type": "shell", "status": "running"}],
            "session_crons": [{"id": "cron-1"}]
        });
        for (agent, event) in [
            (Agent::Claude, "UserPromptSubmit"),
            (Agent::Claude, "PreToolUse"),
            (Agent::Claude, "SessionStart"),
            (Agent::Claude, "Interrupt"),
            (Agent::Codex, "Stop"),
            (Agent::Qwen, "StopFailure"),
        ] {
            let (_, traits) = read_of(agent, event, &input);
            assert_eq!(traits.stop_activity, None, "{agent:?} {event}");
        }

        let child_stop = serde_json::json!({
            "session_id": "s",
            "agent_id": "child",
            "background_tasks": [{"id": "sh1", "type": "shell", "status": "running"}],
            "session_crons": [{"id": "cron-1"}]
        });
        let (_, traits) = read_of(Agent::Claude, "Stop", &child_stop);
        assert!(traits.subagent_origin);
        assert_eq!(traits.stop_activity, None);
    }

    #[test]
    fn missing_or_malformed_stop_arrays_report_unknown() {
        for input in [
            serde_json::json!({"session_id": "s"}),
            serde_json::json!({"session_id": "s", "background_tasks": null, "session_crons": null}),
            serde_json::json!({"session_id": "s", "background_tasks": "x", "session_crons": {}}),
            serde_json::json!({"session_id": "s", "background_tasks": {}, "session_crons": 3}),
        ] {
            let (_, traits) = read_of(Agent::Claude, "Stop", &input);
            let report = traits
                .stop_activity
                .unwrap_or_else(|| panic!("{input} still reports unknown activity"));
            assert_eq!(report.background_tasks, None, "{input}");
            assert_eq!(report.scheduled_wakeups, None, "{input}");
            assert_eq!(report.background_task_ids, Vec::<String>::new(), "{input}");
            assert_eq!(report.scheduled_wakeup_ids, Vec::<String>::new(), "{input}");
        }

        let empty =
            serde_json::json!({"session_id": "s", "background_tasks": [], "session_crons": []});
        let (_, traits) = read_of(Agent::Claude, "Stop", &empty);
        let report = traits.stop_activity.expect("arrays are present");
        assert_eq!(report.background_tasks, Some(0));
        assert_eq!(report.scheduled_wakeups, Some(0));
    }

    #[test]
    fn published_ids_are_plain_tokens_capped_across_both_lists() {
        let mut tasks: Vec<serde_json::Value> = (1..=8)
            .map(|n| serde_json::json!({"id": format!("sh{n}"), "type": "shell", "status": "running"}))
            .collect();
        tasks.push(serde_json::json!({"id": "sh9", "type": "shell"}));
        tasks.push(serde_json::json!({"id": "invalid id", "type": "shell", "status": "running"}));
        tasks.push(serde_json::json!({"id": "-lead", "type": "shell", "status": "running"}));
        tasks.push(serde_json::json!({"id": "a".repeat(65), "type": "shell", "status": "running"}));
        tasks.push(serde_json::json!({"id": "", "type": "shell", "status": "running"}));
        tasks.push(serde_json::json!({"id": "un_qu-al1", "type": "shell", "status": "pending"}));
        tasks.push(serde_json::json!({"id": 9, "type": "shell", "status": "running"}));
        tasks.push(serde_json::json!({"id": "gr\u{00f6}n", "type": "shell", "status": "running"}));
        let input = serde_json::json!({
            "session_id": "s",
            "background_tasks": tasks,
            "session_crons": [
                {"id": "cron-1"},
                {"id": "cron-2"},
                {"id": "cron-3"},
                {"id": "bad cron"},
                {"id": null}
            ]
        });
        let (_, traits) = read_of(Agent::Claude, "Stop", &input);
        let report = traits.stop_activity.expect("Stop reports its activity");
        // Counts stay independent of ID validation: sixteen live shell tasks
        // and five cron entries.
        assert_eq!(report.background_tasks, Some(16));
        assert_eq!(report.scheduled_wakeups, Some(5));
        assert_eq!(
            report.background_task_ids,
            vec![
                "sh1",
                "sh2",
                "sh3",
                "sh4",
                "sh5",
                "sh6",
                "sh7",
                "sh8",
                "sh9",
                "un_qu-al1"
            ]
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
        );
        // The ten-ID cap is spent on shell IDs, so no wakeup ID is published.
        assert_eq!(report.scheduled_wakeup_ids, Vec::<String>::new());
    }

    #[test]
    fn published_ids_share_the_cap_between_the_shell_and_wakeup_lists() {
        let tasks: Vec<serde_json::Value> = (1..=8)
            .map(|n| {
                serde_json::json!({"id": format!("sh{n}"), "type": "shell", "status": "running"})
            })
            .collect();
        let crons: Vec<serde_json::Value> = (1..=3)
            .map(|n| serde_json::json!({"id": format!("cron-{n}")}))
            .collect();
        let input = serde_json::json!({
            "session_id": "s",
            "background_tasks": tasks,
            "session_crons": crons
        });
        let (_, traits) = read_of(Agent::Claude, "Stop", &input);
        let report = traits.stop_activity.expect("Stop reports its activity");
        assert_eq!(report.background_tasks, Some(8));
        assert_eq!(report.scheduled_wakeups, Some(3));
        // Eight shell IDs leave two of the ten-ID budget, so only the first two
        // wakeups are published, in source order.
        assert_eq!(
            report.background_task_ids,
            (1..=8).map(|n| format!("sh{n}")).collect::<Vec<_>>()
        );
        assert_eq!(
            report.scheduled_wakeup_ids,
            vec!["cron-1".to_string(), "cron-2".to_string()]
        );
    }

    fn env() -> HookEnvironment {
        HookEnvironment {
            cwd: "/tmp/project".into(),
            host: "test-host".into(),
            ..Default::default()
        }
    }

    fn process(pid: u32) -> ProcessIdentity {
        ProcessIdentity {
            pid,
            started_at: "2026-09-04T00:00:00Z".into(),
            host: "test-host".into(),
        }
    }

    #[test]
    fn antigravity_canonical_fields_and_workspace_selection() {
        let raw = include_str!("../tests/fixtures/antigravity-stop.json");
        let input = canonical_native_input(Agent::Antigravity, "Stop", raw).unwrap();
        let value: serde_json::Value = serde_json::from_str(&input).unwrap();
        assert_eq!(value["session_id"], "antigravity-conversation");
        assert_eq!(value["tool_name"], "run_command");
        assert_eq!(value["transcript_path"], value["transcriptPath"]);
        for (cwd, expected) in [
            ("/work/second/sub", "/work/second/sub"),
            ("/work/firstly", "/work/first"),
            ("/elsewhere", "/work/first"),
        ] {
            assert_eq!(
                effective_hook_cwd(Agent::Antigravity, raw, cwd.into(), None),
                expected
            );
        }
        let normalized = normalize(Agent::Antigravity, "Stop", &input, &env(), None).unwrap();
        assert_eq!(normalized.into_event().unwrap().phase, Phase::Working);
        for raw in [
            "null",
            "[]",
            r#"{"conversationId":false}"#,
            r#"{"conversationId":"id","session_id":"different","transcriptPath":"/log"}"#,
        ] {
            assert!(canonical_native_input(Agent::Antigravity, "Stop", raw).is_err());
        }
    }

    #[test]
    fn binding_id_differs_by_process_but_matches_for_identical_identity() {
        let a = binding_id(Agent::Claude, "s", "host", Some(&process(1)));
        let b = binding_id(Agent::Claude, "s", "host", Some(&process(2)));
        let c = binding_id(Agent::Claude, "s", "host", Some(&process(1)));
        assert_ne!(a, b);
        assert_eq!(a, c);
    }

    #[test]
    fn events_outside_the_agent_vocabulary_are_reported_as_unrecognized() {
        let result = normalize(
            Agent::Claude,
            "SubagentStop",
            "{}",
            &env(),
            Some(process(1)),
        )
        .unwrap();
        assert!(matches!(result, Normalized::Unrecognized));
    }

    #[test]
    fn invalid_json_is_an_error() {
        let result = normalize(
            Agent::Claude,
            "PreToolUse",
            "{not json",
            &env(),
            Some(process(1)),
        );
        assert!(result.is_err());
    }

    #[test]
    fn cwd_falls_back_to_the_environment_when_native_json_omits_it() {
        let normalized = normalize(
            Agent::Claude,
            "SessionStart",
            "{}",
            &env(),
            Some(process(1)),
        )
        .unwrap();
        let Normalized::ForwardOnly(event) = normalized else {
            panic!("an event without a session id is forward-only");
        };
        assert_eq!(event.session.cwd, "/tmp/project");
    }

    #[test]
    fn an_installed_hook_with_no_mapped_phase_is_ignored_not_unrecognized() {
        let result = normalize(
            Agent::Droid,
            "Notification",
            r#"{"session_id":"s","notification_type":"something_new"}"#,
            &env(),
            Some(process(1)),
        )
        .unwrap();
        assert!(matches!(result, Normalized::Ignored));
    }

    #[test]
    fn binding_id_is_stable_across_binary_versions() {
        // Binding IDs name persisted ledger files; a change here orphans every live record.
        assert_eq!(
            binding_id(Agent::Claude, "session-1", "host-1", Some(&process(42))),
            "7ce3e1e5c3d5d9269f5d961538ec85a5edee83eb521793c129d3aba09f1a150a"
        );
    }

    #[test]
    fn compaction_events_clear_the_context_percent() {
        for (agent, event, input) in [
            (Agent::Claude, "PreCompact", r#"{"session_id":"s"}"#),
            (
                Agent::Claude,
                "SessionStart",
                r#"{"session_id":"s","source":"clear"}"#,
            ),
            (
                Agent::Codex,
                "SessionStart",
                r#"{"session_id":"s","source":"compact"}"#,
            ),
            (Agent::Pi, "session_before_compact", r#"{"session_id":"s"}"#),
        ] {
            let Normalized::Recordable(_, details, _) =
                normalize(agent, event, input, &env(), Some(process(1))).unwrap()
            else {
                panic!("{event} is recordable");
            };
            assert_eq!(details.context_percent, Field::Clear, "{agent:?} {event}");
        }
        let Normalized::Recordable(_, details, _) = normalize(
            Agent::Claude,
            "SessionStart",
            r#"{"session_id":"s","source":"startup"}"#,
            &env(),
            Some(process(1)),
        )
        .unwrap() else {
            panic!("SessionStart is recordable");
        };
        assert_eq!(details, Details::default());
    }

    #[test]
    fn annotations_map_to_their_own_action() {
        assert!(matches!(
            native_action(EventLookup::Mapped(EventAction::Annotate)),
            MappedAction::Annotate
        ));
    }

    #[test]
    fn sessionless_annotations_are_ignored() {
        let Normalized::ForwardOnly(status) = normalize(
            Agent::Claude,
            "SessionStart",
            "{}",
            &env(),
            Some(process(1)),
        )
        .unwrap() else {
            panic!("a sessionless status is forward-only");
        };
        let traits = |kind| EventTraits {
            kind,
            ..EventTraits::default()
        };
        for kind in [DetailKind::Annotation, DetailKind::Refresh] {
            assert!(matches!(
                classified(status.clone(), Details::default(), traits(kind)),
                Normalized::Ignored
            ));
        }
        assert!(matches!(
            classified(
                status.clone(),
                Details::default(),
                traits(DetailKind::Status)
            ),
            Normalized::ForwardOnly(_)
        ));
        let session = SessionIdentity {
            id: "s".into(),
            ..status.session.clone()
        };
        assert!(matches!(
            classified(
                StatusEvent { session, ..status },
                Details::default(),
                traits(DetailKind::Annotation)
            ),
            Normalized::Recordable(
                _,
                _,
                EventTraits {
                    kind: DetailKind::Annotation,
                    ..
                }
            )
        ));
    }

    fn read_of(agent: Agent, event: &str, input: &serde_json::Value) -> (Details, EventTraits) {
        let Normalized::Recordable(_, details, traits) =
            normalize(agent, event, &input.to_string(), &env(), Some(process(1))).unwrap()
        else {
            panic!("{agent:?} {event} is recordable");
        };
        (details, traits)
    }

    fn details_of(agent: Agent, event: &str, input: &serde_json::Value) -> Details {
        read_of(agent, event, input).0
    }

    type Reset = fn(&mut Details, &mut EventTraits);
    type WrongTypeCase = (
        Agent,
        &'static str,
        serde_json::Value,
        Vec<(&'static str, Reset)>,
    );

    fn claude_wrong_type_cases() -> Vec<WrongTypeCase> {
        vec![
            (
                Agent::Claude,
                "SessionStart",
                serde_json::json!({"session_id": "s", "model": "m", "effort": {"level": "high"},
                    "permission_mode": "plan", "session_title": "t", "agent_id": "a",
                    "background_tasks": []}),
                vec![
                    ("model", |d, _| d.model = Field::Keep),
                    ("effort", |d, _| d.effort = Field::Keep),
                    ("permission_mode", |d, _| d.permission_mode = Field::Keep),
                    ("session_title", |d, _| d.title = Field::Keep),
                    ("agent_id", |_, t| t.subagent_origin = false),
                    ("background_tasks", |_, t| t.live_background_children = None),
                ],
            ),
            (
                Agent::Claude,
                "PreToolUse",
                serde_json::json!({"session_id": "s", "tool_name": "Bash", "effort": "low"}),
                vec![
                    ("tool_name", |d, _| d.tool = Field::Keep),
                    ("effort", |d, _| d.effort = Field::Keep),
                ],
            ),
            (
                Agent::Claude,
                "PostModelSwitch",
                serde_json::json!({"session_id": "s", "to_model": "m", "effort": "low"}),
                vec![
                    ("to_model", |d, _| d.model = Field::Keep),
                    ("effort", |d, _| d.effort = Field::Keep),
                ],
            ),
            (
                Agent::Claude,
                "StopFailure",
                serde_json::json!({"session_id": "s", "error": "rate_limit", "effort": "low"}),
                vec![
                    ("error", |d, _| d.problem = Field::Keep),
                    ("effort", |d, _| d.effort = Field::Keep),
                ],
            ),
        ]
    }

    fn other_wrong_type_cases() -> Vec<WrongTypeCase> {
        vec![
            (
                Agent::Codex,
                "PreToolUse",
                serde_json::json!({"session_id": "s", "model": "m", "permission_mode": "default",
                    "tool_name": "Bash"}),
                vec![
                    ("model", |d, _| d.model = Field::Keep),
                    ("permission_mode", |d, _| d.permission_mode = Field::Keep),
                    ("tool_name", |d, _| d.tool = Field::Keep),
                ],
            ),
            (
                Agent::Qwen,
                "PreToolUse",
                serde_json::json!({"session_id": "s", "tool_name": "run_shell_command"}),
                vec![("tool_name", |d, _| d.tool = Field::Keep)],
            ),
            (
                Agent::Droid,
                "PreToolUse",
                serde_json::json!({"session_id": "s", "permission_mode": "auto", "tool_name": "Execute"}),
                vec![
                    ("permission_mode", |d, _| d.permission_mode = Field::Keep),
                    ("tool_name", |d, _| d.tool = Field::Keep),
                ],
            ),
            (
                Agent::Qwen,
                "Stop",
                serde_json::json!({"session_id": "s", "model": "m", "permission_mode": "yolo",
                    "context_usage": 0.5}),
                vec![
                    ("model", |d, _| d.model = Field::Keep),
                    ("permission_mode", |d, _| d.permission_mode = Field::Keep),
                    ("context_usage", |d, _| d.context_percent = Field::Keep),
                ],
            ),
            (
                Agent::Qwen,
                "StopFailure",
                serde_json::json!({"session_id": "s", "model": "m", "error": "Boom"}),
                vec![
                    ("model", |d, _| d.model = Field::Keep),
                    ("error", |d, _| d.problem = Field::Keep),
                ],
            ),
            (
                Agent::Kimi,
                "StopFailure",
                serde_json::json!({"session_id": "s", "model": "m", "session_title": "t",
                    "error_type": "Boom"}),
                vec![
                    ("model", |d, _| d.model = Field::Keep),
                    ("session_title", |d, _| d.title = Field::Keep),
                    ("error_type", |d, _| d.problem = Field::Keep),
                ],
            ),
            (
                Agent::Kimi,
                "PreToolUse",
                serde_json::json!({"session_id": "s", "tool_name": "Shell", "model": "m"}),
                vec![
                    ("tool_name", |d, _| d.tool = Field::Keep),
                    ("model", |d, _| d.model = Field::Keep),
                ],
            ),
            (
                Agent::Pi,
                "agent_settled",
                serde_json::json!({"session_id": "s", "model": "m", "effort": "high",
                    "session_title": "t", "context_percent": 40, "problem": "interrupted"}),
                vec![
                    ("model", |d, _| d.model = Field::Keep),
                    ("effort", |d, _| d.effort = Field::Keep),
                    ("session_title", |d, _| d.title = Field::Keep),
                    ("context_percent", |d, _| d.context_percent = Field::Keep),
                    ("problem", |d, _| d.problem = Field::Keep),
                ],
            ),
        ]
    }

    #[test]
    fn a_wrong_typed_detail_is_skipped_and_the_other_details_survive() {
        let cases = claude_wrong_type_cases()
            .into_iter()
            .chain(other_wrong_type_cases());
        for (agent, event, valid, keys) in cases {
            let baseline = read_of(agent, event, &valid);
            for (key, reset) in keys {
                let numeric = matches!(key, "context_usage" | "context_percent");
                for wrong in [
                    serde_json::json!(true),
                    if numeric {
                        serde_json::json!("7")
                    } else {
                        serde_json::json!(7)
                    },
                    serde_json::json!({"level": 3}),
                    if key == "background_tasks" {
                        serde_json::json!("x")
                    } else {
                        serde_json::json!([1])
                    },
                    if numeric {
                        serde_json::json!("1.5")
                    } else {
                        serde_json::json!(1.5)
                    },
                ] {
                    let mut input = valid.clone();
                    input[key] = wrong;
                    let mut expected = baseline.clone();
                    reset(&mut expected.0, &mut expected.1);
                    assert_eq!(
                        read_of(agent, event, &input),
                        expected,
                        "{agent:?} {event} {key}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_pi_context_percent_on_a_post_compaction_event_is_kept() {
        let details = details_of(
            Agent::Pi,
            "session_compact_idle",
            &serde_json::json!({"session_id": "s", "context_percent": 12}),
        );
        assert_eq!(details.context_percent, Field::Set(12));
    }

    #[test]
    fn a_wrong_typed_tool_name_still_records_the_phase() {
        let normalized = normalize(
            Agent::Claude,
            "PreToolUse",
            r#"{"session_id":"s","tool_name":{"a":1}}"#,
            &env(),
            Some(process(1)),
        )
        .unwrap();
        let Normalized::Recordable(event, details, _) = normalized else {
            panic!("recordable");
        };
        assert_eq!(event.phase, Phase::Working);
        assert_eq!(details.tool, Field::Keep);
    }

    #[test]
    fn turn_starts_follow_each_agents_prompt_event() {
        for (agent, event, expected) in [
            (Agent::Claude, "UserPromptSubmit", true),
            (Agent::Codex, "UserPromptSubmit", true),
            (Agent::Droid, "UserPromptSubmit", true),
            (Agent::Qwen, "UserPromptSubmit", true),
            (Agent::Kimi, "TurnStarted", true),
            (Agent::Kimi, "UserPromptSubmit", false),
            (Agent::Pi, "agent_start", true),
            (Agent::Pi, "session_compact_working", false),
            (Agent::Opencode, "session.status.busy", false),
            (Agent::Kilo, "session.status.busy", false),
            (Agent::Claude, "PreToolUse", false),
            (Agent::Claude, "Stop", false),
        ] {
            let (_, traits) = read_of(agent, event, &serde_json::json!({"session_id": "s"}));
            assert_eq!(traits.turn_start, expected, "{agent:?} {event}");
        }
    }

    #[test]
    fn a_droid_tool_end_refreshes_the_tool_without_a_phase() {
        let Normalized::Recordable(event, details, traits) = normalize(
            Agent::Droid,
            "PostToolUse",
            r#"{"session_id":"s","tool_name":"Execute"}"#,
            &env(),
            Some(process(1)),
        )
        .unwrap() else {
            panic!("a Droid PostToolUse with a session is recordable");
        };
        assert_eq!(event.phase, Phase::Unknown);
        assert_eq!(details.tool, Field::Clear);
        assert_eq!(traits.kind, DetailKind::Refresh);
    }

    #[test]
    fn tool_roles_come_from_each_agents_event_table() {
        for (agent, event, expected) in [
            (
                Agent::Claude,
                "PermissionRequest",
                Field::Set("Bash".into()),
            ),
            (Agent::Qwen, "PostToolUseFailure", Field::Clear),
            (Agent::Kimi, "PreToolUse", Field::Set("Bash".into())),
            (Agent::Codex, "Stop", Field::Keep),
            (Agent::Pi, "agent_start", Field::Keep),
        ] {
            let details = details_of(
                agent,
                event,
                &serde_json::json!({"session_id": "s", "tool_name": "Bash"}),
            );
            assert_eq!(details.tool, expected, "{agent:?} {event}");
        }
    }
    #[test]
    fn devin_canonicalization_validates_identity_and_preserves_metadata() {
        let input =
            r#"{"session_id":"s","prompt_id":"turn-1","source":"resume","tool_name":"exec"}"#;
        let canonical = canonical_native_input(Agent::Devin, "PreToolUse", input).unwrap();
        assert_eq!(canonical, input);
        let Normalized::Recordable(event, details, traits) =
            normalize(Agent::Devin, "PreToolUse", &canonical, &env(), None).unwrap()
        else {
            panic!("valid Devin input must be recordable");
        };
        assert_eq!(event.session.id, "s");
        assert_eq!(event.phase, Phase::Working);
        assert_eq!(details.tool, Field::Set("exec".into()));
        assert!(traits.preserve_permission);
        assert!(canonical_native_input(Agent::Devin, "Stop", r#"{"session_id":false}"#).is_err());
    }

    #[test]
    fn devin_project_directory_precedes_hook_launch_directory() {
        for (agent, input, project, expected) in [
            (Agent::Devin, "{}", Some("/project"), "/project"),
            (
                Agent::Devin,
                r#"{"cwd":"/payload"}"#,
                Some("/project"),
                "/payload",
            ),
            (Agent::Devin, "{}", Some("relative"), "/launch"),
            (Agent::Devin, "{}", None, "/launch"),
            (Agent::Claude, "{}", Some("/project"), "/launch"),
        ] {
            assert_eq!(
                effective_hook_cwd(agent, input, "/launch".into(), project),
                expected
            );
        }
    }
    #[test]
    fn goose_canonicalization_maps_only_native_working_directory() {
        let input = include_str!("../tests/fixtures/goose-tool.json");
        let canonical = canonical_native_input(Agent::Goose, "PreToolUse", input).unwrap();
        let Normalized::Recordable(event, details, _) = normalize(
            Agent::Goose,
            "PreToolUse",
            &canonical,
            &env(),
            Some(process(1)),
        )
        .unwrap() else {
            panic!("recordable");
        };
        assert_eq!(event.session.id, "goose-session");
        assert_eq!(event.session.cwd, "/work/goose-project");
        assert_eq!(details.tool, Field::Set("developer__shell".into()));
        assert_eq!(
            effective_hook_cwd(Agent::Goose, input, "/launch".into(), None),
            "/work/goose-project"
        );
        for invalid in [
            r#"{"session_id":false}"#,
            r#"{"session_id":"s","working_dir":3}"#,
        ] {
            assert!(canonical_native_input(Agent::Goose, "Stop", invalid).is_err());
        }
    }
    #[test]
    fn copilot_canonicalization_is_scoped_and_validates_identity() {
        for input in [
            include_str!("../tests/fixtures/copilot-pretool.json"),
            r#"{"sessionId":"copilot-session","toolName":"Bash","cwd":"/work/copilot-project"}"#,
        ] {
            let canonical = canonical_native_input(Agent::Copilot, "PreToolUse", input).unwrap();
            let Normalized::Recordable(event, details, traits) =
                normalize(Agent::Copilot, "PreToolUse", &canonical, &env(), None).unwrap()
            else {
                panic!("recordable")
            };
            assert_eq!(event.session.id, "copilot-session");
            assert_eq!(event.session.cwd, "/work/copilot-project");
            assert_eq!(details.tool, Field::Set("Bash".into()));
            assert!(traits.preserve_permission);
        }
        let input = include_str!("../tests/fixtures/copilot-notification.json");
        let canonical = canonical_native_input(Agent::Copilot, "notification", input).unwrap();
        let event = normalize(Agent::Copilot, "notification", &canonical, &env(), None)
            .unwrap()
            .into_event()
            .unwrap();
        assert_eq!(event.phase, Phase::Permission);
        assert_eq!(
            canonical_native_input(Agent::Claude, "SessionStart", input).unwrap(),
            input
        );
        for input in [
            "[]",
            "{}",
            r#"{"sessionId":false}"#,
            r#"{"sessionId":" "}"#,
            r#"{"sessionId":"one","session_id":"two"}"#,
        ] {
            assert!(canonical_native_input(Agent::Copilot, "Stop", input).is_err());
        }
        assert_eq!(
            effective_hook_cwd(
                Agent::Copilot,
                r#"{"cwd":"/project"}"#,
                "/launch".into(),
                Some("/devin")
            ),
            "/project"
        );
    }

    #[test]
    fn whitespace_only_session_ids_are_never_recordable() {
        let padded_past_cap = format!("{}x", " ".repeat(MAX_FIELD_BYTES + 16));
        for (agent, event) in [
            (Agent::Claude, "SessionStart"),
            (Agent::Codex, "SessionStart"),
            (Agent::Droid, "SessionStart"),
            (Agent::Qwen, "SessionStart"),
            (Agent::Kimi, "SessionStart"),
            (Agent::Opencode, "session.created"),
            (Agent::Kilo, "session.created"),
            (Agent::Pi, "session_start"),
        ] {
            let Normalized::ForwardOnly(empty_event) =
                normalize(agent, event, "{}", &env(), Some(process(1))).unwrap()
            else {
                panic!("{agent:?} empty session_id should be forward-only");
            };
            for blank in ["   ", "\t\n", padded_past_cap.as_str()] {
                let input = serde_json::json!({"session_id": blank}).to_string();
                let Normalized::ForwardOnly(status) =
                    normalize(agent, event, &input, &env(), Some(process(1))).unwrap()
                else {
                    panic!("{agent:?} whitespace-only session_id must not be recordable");
                };
                assert!(status.session.id.is_empty(), "{agent:?}");
                assert_eq!(status.binding_id, empty_event.binding_id, "{agent:?}");
            }
        }
        for (agent, event) in [(Agent::Pi, "model_select"), (Agent::Droid, "PostToolUse")] {
            let result = normalize(
                agent,
                event,
                r#"{"session_id":" \t\n "}"#,
                &env(),
                Some(process(1)),
            )
            .unwrap();
            assert!(matches!(result, Normalized::Ignored), "{agent:?} {event}");
        }
        let Normalized::ForwardOnly(mut blank_status) = normalize(
            Agent::Claude,
            "SessionStart",
            "{}",
            &env(),
            Some(process(1)),
        )
        .unwrap() else {
            panic!("forward-only");
        };
        blank_status.session.id = " \t\n".into();
        assert!(matches!(
            classified(
                blank_status.clone(),
                Details::default(),
                EventTraits::default()
            ),
            Normalized::ForwardOnly(_)
        ));
        assert!(matches!(
            classified(
                blank_status,
                Details::default(),
                EventTraits {
                    kind: DetailKind::Annotation,
                    ..EventTraits::default()
                }
            ),
            Normalized::Ignored
        ));
        for (agent, event, raw) in [
            (Agent::Devin, "Stop", r#"{"session_id":"\t\n"}"#),
            (Agent::Goose, "Stop", r#"{"session_id":"   "}"#),
            (Agent::Copilot, "Stop", r#"{"sessionId":"\t"}"#),
            (
                Agent::Antigravity,
                "Stop",
                r#"{"conversationId":"  ","transcriptPath":"/log","fullyIdle":true}"#,
            ),
            (Agent::Cursor, "sessionStart", r#"{"conversation_id":"\n"}"#),
        ] {
            assert!(
                canonical_native_input(agent, event, raw).is_err(),
                "{agent:?} should reject blank session_id"
            );
        }
    }

    #[test]
    fn empty_native_cwd_and_goose_working_dir_variants_align_with_effective_hook_cwd() {
        for (agent, event) in [
            (Agent::Claude, "SessionStart"),
            (Agent::Devin, "PreToolUse"),
            (Agent::Copilot, "PreToolUse"),
        ] {
            let raw = r#"{"session_id":"s","cwd":""}"#;
            let canonical = canonical_native_input(agent, event, raw).unwrap();
            let env = HookEnvironment {
                cwd: "/launch".into(),
                ..env()
            };
            let Normalized::Recordable(status, _, _) =
                normalize(agent, event, &canonical, &env, Some(process(1))).unwrap()
            else {
                panic!("{agent:?} recordable");
            };
            assert_eq!(status.session.cwd, "/launch", "{agent:?}");
        }
        for (raw, expected) in [
            (r#"{"session_id":"s","working_dir":null}"#, "/launch"),
            (r#"{"session_id":"s","working_dir":""}"#, "/launch"),
            (r#"{"session_id":"s","cwd":"/stray"}"#, "/launch"),
            (
                r#"{"session_id":"s","working_dir":null,"cwd":"/stray"}"#,
                "/launch",
            ),
            (
                r#"{"session_id":"s","working_dir":"","cwd":"/stray"}"#,
                "/launch",
            ),
            (
                r#"{"session_id":"s","working_dir":"/work/goose","cwd":"/stray"}"#,
                "/work/goose",
            ),
        ] {
            assert_eq!(
                effective_hook_cwd(Agent::Goose, raw, "/launch".into(), None),
                expected,
                "{raw}"
            );
            let canonical = canonical_native_input(Agent::Goose, "PreToolUse", raw).unwrap();
            let env = HookEnvironment {
                cwd: "/launch".into(),
                ..env()
            };
            let Normalized::Recordable(status, _, _) = normalize(
                Agent::Goose,
                "PreToolUse",
                &canonical,
                &env,
                Some(process(1)),
            )
            .unwrap() else {
                panic!("recordable: {raw}");
            };
            assert_eq!(status.session.cwd, expected, "{raw}");
        }
    }

    #[test]
    fn cursor_model_falls_back_when_model_id_is_null_empty_or_wrong_type() {
        for (payload, expected) in [
            (
                serde_json::json!({"session_id":"s","model_id":"claude-4","model":"auto"}),
                Field::Set("claude-4".into()),
            ),
            (
                serde_json::json!({"session_id":"s","model_id":null,"model":"auto"}),
                Field::Set("auto".into()),
            ),
            (
                serde_json::json!({"session_id":"s","model_id":"","model":"auto"}),
                Field::Set("auto".into()),
            ),
            (
                serde_json::json!({"session_id":"s","model_id":" \u{200b} ","model":"auto"}),
                Field::Set("auto".into()),
            ),
            (
                serde_json::json!({"session_id":"s","model_id":42,"model":"auto"}),
                Field::Set("auto".into()),
            ),
            (
                serde_json::json!({"session_id":"s","model":"auto"}),
                Field::Set("auto".into()),
            ),
            (
                serde_json::json!({"session_id":"s","model_id":null}),
                Field::Clear,
            ),
            (
                serde_json::json!({"session_id":"s","model_id":"","model":""}),
                Field::Clear,
            ),
            (
                serde_json::json!({"session_id":"s","model":null}),
                Field::Clear,
            ),
            (serde_json::json!({"session_id":"s"}), Field::Keep),
            (
                serde_json::json!({"session_id":"s","model_id":42}),
                Field::Keep,
            ),
        ] {
            let details = details_of(Agent::Cursor, "sessionStart", &payload);
            assert_eq!(details.model, expected, "{payload}");
        }
    }

    #[test]
    fn opencode_server_cwd_matches_value_and_sessionless_annotations_ignore_before_env() {
        let server = r#"{"server_managed":true,"cwd":"/work/repo"}"#;
        let value: serde_json::Value = serde_json::from_str(server).unwrap();
        assert_eq!(
            opencode_server_cwd(Agent::Opencode, server),
            Some("/work/repo".into())
        );
        assert_eq!(
            opencode_server_cwd_value(Agent::Opencode, &value),
            Some("/work/repo".into())
        );
        assert_eq!(opencode_server_cwd(Agent::Claude, server), None);
        assert!(matches!(
            prepare_native_input(Agent::Pi, "model_select", r#"{"session_id":"  "}"#).unwrap(),
            PreNormalize::Ignored
        ));
    }
}
