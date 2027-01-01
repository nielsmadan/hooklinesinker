use crate as hooklinesinker;
use hooklinesinker::consumers::ConsumerStore;
use hooklinesinker::environment::{self, EnvSource};
use hooklinesinker::hooks::{HookManager, HookRoots, HookState};
use hooklinesinker::ingest;
use hooklinesinker::install::{Candidate, InstallRoots, Installer, SemVer};
use hooklinesinker::normalize::{HookEnvironment, Normalized, normalize};
use hooklinesinker::processes::{ProcessLiveness, ProcessLookup};
use hooklinesinker::protocol::{
    Activity, Agent, Capability, Consumer, PROTOCOL_VERSION, Phase, ProcessIdentity,
    SessionIdentity, StatusEvent, TerminalIdentity, TmuxIdentity,
};
use hooklinesinker::sinks::{HttpClient, SinkFanout};
use hooklinesinker::state::{HealthKind, HealthProblem, StatusStore};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

#[path = "loopback.rs"]
mod loopback;

fn temp_home() -> (PathBuf, TempDir) {
    let dir = tempfile::Builder::new()
        .prefix("hooklinesinker-test-")
        .tempdir()
        .unwrap();
    (dir.path().join("root"), dir)
}

fn store() -> (StatusStore, TempDir) {
    let (root, dir) = temp_home();
    (StatusStore::open(root).unwrap(), dir)
}

fn ledger_files(root: &std::path::Path) -> usize {
    std::fs::read_dir(root.join("status")).map_or(0, |entries| {
        entries
            .filter_map(Result::ok)
            .filter(|entry| entry.path().extension().is_some_and(|e| e == "json"))
            .count()
    })
}

fn consumer_store() -> (ConsumerStore, TempDir) {
    let (root, dir) = temp_home();
    (ConsumerStore::open(root).unwrap(), dir)
}

fn consumer(name: &str, capabilities: &[&str], sink: Option<&str>) -> Consumer {
    Consumer {
        name: name.to_string(),
        protocol: PROTOCOL_VERSION,
        capabilities: capabilities
            .iter()
            .map(|capability| match *capability {
                "status" => Capability::Status,
                other => panic!("unsupported test capability {other}"),
            })
            .collect(),
        sink: sink.map(str::to_string),
    }
}

fn status_event() -> StatusEvent {
    status("fanout-session", 4200, 42)
}

type RecordedCall = (String, Vec<u8>);

#[derive(Clone, Default)]
struct RecordingHttpClient {
    calls: Arc<Mutex<Vec<RecordedCall>>>,
}

impl RecordingHttpClient {
    fn urls(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(url, _)| url.clone())
            .collect()
    }

    fn bodies(&self) -> Vec<serde_json::Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| serde_json::from_slice(body).unwrap())
            .collect()
    }
}

impl HttpClient for RecordingHttpClient {
    fn post_json(&self, url: &str, body: &[u8], _: std::time::Duration) -> Result<u16, String> {
        self.calls
            .lock()
            .unwrap()
            .push((url.to_string(), body.to_vec()));
        Ok(200)
    }
}

struct FailingHttpClient;

impl HttpClient for FailingHttpClient {
    fn post_json(&self, _url: &str, _body: &[u8], _: std::time::Duration) -> Result<u16, String> {
        Err("connection refused".to_string())
    }
}

struct SweptFailingHttpClient;

impl HttpClient for SweptFailingHttpClient {
    fn post_json(&self, _url: &str, body: &[u8], _: std::time::Duration) -> Result<u16, String> {
        let event: serde_json::Value = serde_json::from_slice(body).unwrap();
        if event["event"] == "swept" {
            Err("connection refused".to_string())
        } else {
            Ok(200)
        }
    }
}

#[derive(Default)]
struct CountingHttpClient {
    calls: std::sync::atomic::AtomicUsize,
    fail: std::sync::atomic::AtomicBool,
    events: Mutex<Vec<String>>,
}

impl HttpClient for CountingHttpClient {
    fn post_json(&self, _url: &str, body: &[u8], _: std::time::Duration) -> Result<u16, String> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let event: serde_json::Value = serde_json::from_slice(body).unwrap();
        self.events
            .lock()
            .unwrap()
            .push(event["event"].as_str().unwrap().to_string());
        if self.fail.load(Ordering::Relaxed) {
            Err("timeout: receive response".to_string())
        } else {
            Ok(200)
        }
    }
}

fn ingest(
    ctx: &ingest::IngestContext,
    agent: Agent,
    event: &str,
    input: &str,
    hook_pid: u32,
) -> ingest::IngestOutcome {
    ingest::handle_ingest(ctx, agent, event, input, &test_environment(), hook_pid)
}

fn status(session_id: &str, pid: u32, started_at: u64) -> StatusEvent {
    StatusEvent {
        protocol: PROTOCOL_VERSION,
        binding_id: test_binding_id(&format!("{session_id}-{pid}-{started_at}")),
        agent: Agent::Claude,
        event: "PreToolUse".into(),
        phase: Phase::Working,
        running: true,
        observed_at: "2026-09-04T00:00:00Z".into(),
        last_prompt_at: None,
        awaiting_user: false,
        revision: None,
        session: SessionIdentity {
            id: session_id.into(),
            cwd: "/tmp".into(),
            transcript_path: None,
            title: None,
            model: None,
            effort: None,
            permission_mode: None,
        },
        process: Some(ProcessIdentity {
            pid,
            started_at: started_at.to_string(),
            host: "test-host".into(),
        }),
        terminal: None,
        tmux: None,
        git: None,
        remote_host: None,
        activity: Activity::default(),
    }
}

fn test_binding_id(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut id = String::with_capacity(digest.len() * 2);
    for byte in digest {
        write!(id, "{byte:02x}").unwrap();
    }
    id
}

struct AllAlive;

impl ProcessLiveness for AllAlive {
    fn process_is_alive(&self, _identity: &ProcessIdentity) -> bool {
        true
    }
}

impl ProcessLookup for AllAlive {
    fn owner_of(&self, _hook_pid: u32, _agent: Agent) -> Option<ProcessIdentity> {
        None
    }
}

const fn all_alive() -> AllAlive {
    AllAlive
}

struct FakeProcessLookup {
    owner: Option<ProcessIdentity>,
    nearest: Option<(Agent, ProcessIdentity)>,
    alive: Mutex<HashMap<u32, String>>,
}

impl FakeProcessLookup {
    fn new() -> Self {
        Self {
            owner: None,
            nearest: None,
            alive: Mutex::new(HashMap::new()),
        }
    }

    fn with_owner(identity: ProcessIdentity) -> Self {
        Self {
            owner: Some(identity),
            nearest: None,
            alive: Mutex::new(HashMap::new()),
        }
    }

    fn set_alive(&self, pid: u32, started_at: &str) {
        self.alive
            .lock()
            .unwrap()
            .insert(pid, started_at.to_string());
    }

    fn set_dead(&self, pid: u32) {
        self.alive.lock().unwrap().remove(&pid);
    }
}

impl ProcessLiveness for FakeProcessLookup {
    fn process_is_alive(&self, identity: &ProcessIdentity) -> bool {
        self.alive
            .lock()
            .unwrap()
            .get(&identity.pid)
            .is_some_and(|started_at| started_at == &identity.started_at)
    }
}

impl ProcessLookup for FakeProcessLookup {
    fn owner_of(&self, _hook_pid: u32, _agent: Agent) -> Option<ProcessIdentity> {
        self.owner.clone()
    }

    fn nearest_agent(&self, _hook_pid: u32) -> Option<(Agent, ProcessIdentity)> {
        self.nearest.clone()
    }
}

struct FakeEnvSource {
    vars: HashMap<String, String>,
    commands: HashMap<(String, Vec<String>), String>,
    calls: Mutex<Vec<String>>,
    hostname: String,
}

impl FakeEnvSource {
    fn new() -> Self {
        Self {
            vars: HashMap::new(),
            commands: HashMap::new(),
            calls: Mutex::new(Vec::new()),
            hostname: "test-host".into(),
        }
    }

    fn with_var(mut self, key: &str, value: &str) -> Self {
        self.vars.insert(key.to_string(), value.to_string());
        self
    }

    fn with_command(mut self, program: &str, args: &[&str], output: &str) -> Self {
        self.commands.insert(
            (
                program.to_string(),
                args.iter().map(ToString::to_string).collect(),
            ),
            output.to_string(),
        );
        self
    }

    fn calls_to(&self, program: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|called| called.as_str() == program)
            .count()
    }
}

impl EnvSource for FakeEnvSource {
    fn var(&self, name: &str) -> Option<String> {
        self.vars.get(name).cloned()
    }

    fn command_output(&self, program: &str, args: &[&str]) -> Option<String> {
        self.calls.lock().unwrap().push(program.to_string());
        let key = (
            program.to_string(),
            args.iter().map(ToString::to_string).collect(),
        );
        self.commands.get(&key).cloned()
    }

    fn local_hostname(&self) -> String {
        self.hostname.clone()
    }
}

fn test_environment() -> HookEnvironment {
    HookEnvironment {
        cwd: "/tmp/project".into(),
        host: "test-host".into(),
        ..Default::default()
    }
}

fn test_process() -> ProcessIdentity {
    ProcessIdentity {
        pid: 4242,
        started_at: "2026-09-04T00:00:00Z".into(),
        host: "test-host".into(),
    }
}

fn normalize_for_test(agent: Agent, event: &str, native: &str) -> StatusEvent {
    match normalized_for_test(agent, event, native) {
        Normalized::Recordable(event, ..) | Normalized::ForwardOnly(event) => event,
        Normalized::Ignored | Normalized::Unrecognized => {
            panic!("{agent:?} {event} should map to a status event")
        }
    }
}

fn normalized_for_test(agent: Agent, event: &str, native: &str) -> Normalized {
    normalize(
        agent,
        event,
        native,
        &test_environment(),
        Some(test_process()),
    )
    .expect("normalize should succeed")
}

const fn generic_native_json() -> &'static str {
    r#"{"session_id":"generic-session"}"#
}

#[test]
fn claude_pre_tool_use_becomes_working_without_tool_payload() {
    let native = include_str!("fixtures/claude-start.json");
    let event = normalize_for_test(Agent::Claude, "PreToolUse", native);
    assert_eq!(event.phase, Phase::Working);
    assert_eq!(event.session.id, "claude-session");
    let encoded = serde_json::to_value(event).unwrap();
    assert!(encoded.pointer("/tool_input").is_none());
    assert!(encoded.pointer("/tool_result").is_none());
}

#[test]
fn two_processes_for_one_session_remain_two_bindings() {
    let first = status("same-session", 100, 10);
    let second = status("same-session", 200, 20);
    let (store, _store_dir) = store();
    store.record(&first).unwrap();
    store.record(&second).unwrap();
    assert_eq!(store.running(&all_alive()).unwrap().len(), 2);
}

#[test]
fn codex_stop_fixture_normalizes_to_idle_and_running() {
    let native = include_str!("fixtures/codex-stop.json");
    let event = normalize_for_test(Agent::Codex, "Stop", native);
    assert_eq!(event.phase, Phase::Idle);
    assert!(event.running);
    assert_eq!(event.session.id, "codex-session");
}

#[test]
fn codex_interrupt_keeps_the_session_live_and_pushes_idle_to_consumers() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let input = include_str!("fixtures/codex-interrupt.json");

    ingest(&ctx, Agent::Codex, "UserPromptSubmit", input, 1);
    let working = store.sessions_envelope(&liveness).sessions;
    assert_eq!(working.len(), 1);
    assert_eq!(working[0].phase, Phase::Working);

    ingest(&ctx, Agent::Codex, "Interrupt", input, 1);
    let interrupted = store.sessions_envelope(&liveness).sessions;
    assert_eq!(interrupted.len(), 1);
    assert_eq!(interrupted[0].binding_id, working[0].binding_id);
    assert_eq!(interrupted[0].phase, Phase::Idle);
    assert_eq!(interrupted[0].event, "Interrupt");
    assert!(interrupted[0].running);
    assert_eq!(interrupted[0].session.id, "codex-session");

    let bodies = client.bodies();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[1]["phase"], "idle");
    assert_eq!(bodies[1]["event"], "Interrupt");
    assert_eq!(bodies[1]["running"], true);
    assert_eq!(bodies[1]["bindingId"], working[0].binding_id);

    ingest(&ctx, Agent::Codex, "UserPromptSubmit", input, 1);
    let resumed = store.sessions_envelope(&liveness).sessions;
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].binding_id, working[0].binding_id);
    assert_eq!(resumed[0].phase, Phase::Working);
}

#[test]
fn opencode_busy_fixture_normalizes_to_working() {
    let native = include_str!("fixtures/opencode-busy.json");
    let event = normalize_for_test(Agent::Opencode, "session.status.busy", native);
    assert_eq!(event.phase, Phase::Working);
    assert_eq!(event.session.id, "opencode-session");
}

#[test]
fn pi_settled_fixture_normalizes_to_idle() {
    let native = include_str!("fixtures/pi-settled.json");
    let event = normalize_for_test(Agent::Pi, "agent_settled", native);
    assert_eq!(event.phase, Phase::Idle);
    assert_eq!(event.session.id, "pi-session");
}

#[test]
fn droid_notification_permission_prompt_fixture_normalizes_to_permission() {
    let native = include_str!("fixtures/droid-notification.json");
    let event = normalize_for_test(Agent::Droid, "Notification", native);
    assert_eq!(event.phase, Phase::Permission);
    assert_eq!(event.session.id, "droid-session");
}

#[test]
fn qwen_post_tool_use_failure_fixture_normalizes_to_working() {
    let native = include_str!("fixtures/qwen-failure.json");
    let event = normalize_for_test(Agent::Qwen, "PostToolUseFailure", native);
    assert_eq!(event.phase, Phase::Working);
    assert_eq!(event.session.id, "qwen-session");
}

#[test]
fn kimi_turn_started_fixture_normalizes_to_working() {
    let native = include_str!("fixtures/kimi-turn-started.json");
    let event = normalize_for_test(Agent::Kimi, "TurnStarted", native);
    assert_eq!(event.phase, Phase::Working);
    assert_eq!(event.session.id, "kimi-session");
}

#[test]
fn every_normalized_phase_maps_correctly() {
    let cases = [
        (Agent::Claude, "SessionStart", Phase::Idle),
        (Agent::Claude, "Stop", Phase::Idle),
        (Agent::Claude, "StopFailure", Phase::Idle),
        (Agent::Claude, "UserPromptSubmit", Phase::Working),
        (Agent::Claude, "PreToolUse", Phase::Working),
        (Agent::Claude, "PostToolUse", Phase::Working),
        (Agent::Claude, "PostToolUseFailure", Phase::Working),
        (Agent::Claude, "SubagentStart", Phase::Working),
        (Agent::Claude, "PermissionRequest", Phase::Permission),
        (Agent::Claude, "PreCompact", Phase::Compacting),
        (Agent::Codex, "SessionStart", Phase::Idle),
        (Agent::Codex, "Stop", Phase::Idle),
        (Agent::Codex, "UserPromptSubmit", Phase::Working),
        (Agent::Codex, "PreToolUse", Phase::Working),
        (Agent::Codex, "PostToolUse", Phase::Working),
        (Agent::Codex, "PostCompact", Phase::Working),
        (Agent::Codex, "PermissionRequest", Phase::Permission),
        (Agent::Codex, "PreCompact", Phase::Compacting),
        (Agent::Codex, "SubagentStart", Phase::Working),
        (Agent::Codex, "SubagentStop", Phase::Idle),
        (Agent::Opencode, "session.created", Phase::Idle),
        (Agent::Opencode, "session.status.idle", Phase::Idle),
        (Agent::Opencode, "session.idle", Phase::Idle),
        (Agent::Opencode, "session.error", Phase::Idle),
        (Agent::Opencode, "session.status.busy", Phase::Working),
        (Agent::Opencode, "session.status.retry", Phase::Working),
        (Agent::Opencode, "permission.asked", Phase::Permission),
        (Agent::Opencode, "session.compacted", Phase::Compacting),
        (Agent::Pi, "session_start", Phase::Idle),
        (Agent::Pi, "agent_settled", Phase::Idle),
        (Agent::Pi, "session_compact_idle", Phase::Idle),
        (Agent::Pi, "agent_start", Phase::Working),
        (Agent::Pi, "session_compact_working", Phase::Working),
        (Agent::Pi, "permission_resolved", Phase::Working),
        (Agent::Pi, "permission_prompt", Phase::Permission),
        (Agent::Pi, "session_before_compact", Phase::Compacting),
        (Agent::Droid, "SessionStart", Phase::Idle),
        (Agent::Droid, "Stop", Phase::Idle),
        (Agent::Droid, "UserPromptSubmit", Phase::Working),
        (Agent::Droid, "PreToolUse", Phase::Working),
        (Agent::Droid, "PreCompact", Phase::Compacting),
        (Agent::Qwen, "SessionStart", Phase::Idle),
        (Agent::Qwen, "Stop", Phase::Idle),
        (Agent::Qwen, "StopFailure", Phase::Idle),
        (Agent::Qwen, "UserPromptSubmit", Phase::Working),
        (Agent::Qwen, "PreToolUse", Phase::Working),
        (Agent::Qwen, "PostToolUse", Phase::Working),
        (Agent::Qwen, "PostToolUseFailure", Phase::Working),
        (Agent::Qwen, "PermissionDenied", Phase::Working),
        (Agent::Qwen, "PostCompact", Phase::Working),
        (Agent::Qwen, "PermissionRequest", Phase::Permission),
        (Agent::Qwen, "PreCompact", Phase::Compacting),
        (Agent::Kimi, "SessionStart", Phase::Idle),
        (Agent::Kimi, "Stop", Phase::Idle),
        (Agent::Kimi, "StopFailure", Phase::Idle),
        (Agent::Kimi, "Interrupt", Phase::Idle),
        (Agent::Kimi, "TurnStarted", Phase::Working),
        (Agent::Kimi, "UserPromptSubmit", Phase::Working),
        (Agent::Kimi, "PreToolUse", Phase::Working),
        (Agent::Kimi, "PostToolUse", Phase::Working),
        (Agent::Kimi, "PostToolUseFailure", Phase::Working),
        (Agent::Kimi, "PermissionResult", Phase::Working),
        (Agent::Kimi, "PostCompact", Phase::Working),
        (Agent::Kimi, "PermissionRequest", Phase::Permission),
        (Agent::Kimi, "PreCompact", Phase::Compacting),
    ];
    for (agent, event, phase) in cases {
        let result = normalize_for_test(agent, event, generic_native_json());
        assert_eq!(result.phase, phase, "{agent:?} {event}");
        assert!(result.running, "{agent:?} {event}");
    }
}

#[test]
fn removal_events_end_the_binding() {
    let cases = [
        (Agent::Claude, "SessionEnd"),
        (Agent::Codex, "SessionEnd"),
        (Agent::Opencode, "session.deleted"),
        (Agent::Opencode, "server.instance.disposed"),
        (Agent::Pi, "session_shutdown"),
        (Agent::Droid, "SessionEnd"),
        (Agent::Qwen, "SessionEnd"),
        (Agent::Kimi, "SessionEnd"),
    ];
    for (agent, event) in cases {
        let result = normalize_for_test(agent, event, generic_native_json());
        assert!(!result.running, "{agent:?} {event}");
    }
}

#[test]
fn codex_stop_remains_idle_and_running_rather_than_ending() {
    let result = normalize_for_test(Agent::Codex, "Stop", generic_native_json());
    assert_eq!(result.phase, Phase::Idle);
    assert!(result.running);
}

#[test]
fn claude_subagent_stop_is_outside_the_installed_vocabulary() {
    // Never installed; a hand-wired SubagentStop must stay unrecognized so a child finishing
    // cannot mark its still-working parent idle.
    let result = normalized_for_test(Agent::Claude, "SubagentStop", generic_native_json());
    assert!(matches!(result, Normalized::Unrecognized));
}

#[test]
fn claude_stop_with_background_agents_stays_working() {
    let cases = [
        r#"{"session_id":"s","background_tasks":[{"type":"subagent","status":"running"}]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"workflow","status":"pending"}]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"teammate"}]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"MCP task","status":"running"}]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"cloud session","status":"pending"}]}"#,
        r#"{"session_id":"s","background_tasks":[
            {"id":"sh1","type":"shell","status":"running","command":"echo hi"},
            {"id":"sa1","type":"subagent","status":"running","description":"explore the repo","agent_type":"general-purpose"}
        ]}"#,
    ];
    for native in cases {
        let result = normalize_for_test(Agent::Claude, "Stop", native);
        assert_eq!(result.phase, Phase::Working, "{native}");
        assert!(result.running, "{native}");
    }
}

#[test]
fn claude_stop_without_background_agents_settles_idle() {
    let cases = [
        r#"{"session_id":"s","background_tasks":[]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"shell"}]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"monitor"}]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"subagents"}]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":"subagent","status":"completed"}]}"#,
        r#"{"session_id":"s"}"#,
        r#"{"session_id":"s","session_crons":[{"id":"c1","schedule":"* * * * *"}]}"#,
    ];
    for native in cases {
        let result = normalize_for_test(Agent::Claude, "Stop", native);
        assert_eq!(result.phase, Phase::Idle, "{native}");
        assert!(result.running, "{native}");
    }
}

#[test]
fn claude_stop_tolerates_malformed_background_tasks() {
    let cases = [
        r#"{"session_id":"s","background_tasks":"x"}"#,
        r#"{"session_id":"s","background_tasks":[1]}"#,
        r#"{"session_id":"s","background_tasks":[{"type":3}]}"#,
        r#"{"session_id":"s","background_tasks":{}}"#,
    ];
    for native in cases {
        match normalized_for_test(Agent::Claude, "Stop", native) {
            Normalized::Recordable(event, ..) | Normalized::ForwardOnly(event) => {
                assert_eq!(event.phase, Phase::Idle, "{native}");
            }
            other => panic!("{native} should normalize, got {other:?}"),
        }
    }
}

#[test]
fn claude_stop_failure_ignores_background_tasks() {
    let native =
        r#"{"session_id":"s","background_tasks":[{"type":"subagent","status":"running"}]}"#;
    let result = normalize_for_test(Agent::Claude, "StopFailure", native);
    assert_eq!(result.phase, Phase::Idle);
    assert!(result.running);
}

#[test]
fn background_task_descriptions_never_reach_sinks_or_the_ledger() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let liveness = all_alive();
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let input = r#"{
        "session_id": "claude-bg-session",
        "background_tasks": [
            {"id": "t1", "type": "subagent", "status": "running", "description": "private-desc", "agent_type": "general-purpose"},
            {"id": "t2", "type": "shell", "status": "running", "command": "private-cmd"}
        ],
        "session_crons": [
            {"id": "c1", "schedule": "private-schedule", "recurring": true, "prompt": "private-prompt"}
        ]
    }"#;

    ingest(&ctx, Agent::Claude, "Stop", input, 1);

    for (_, body) in client.calls.lock().unwrap().iter() {
        let text = String::from_utf8_lossy(body);
        assert!(!text.contains("private-desc"), "{text}");
        assert!(!text.contains("private-cmd"), "{text}");
        assert!(!text.contains("private-schedule"), "{text}");
        assert!(!text.contains("private-prompt"), "{text}");
        assert!(!text.contains("description"), "{text}");
        assert!(!text.contains("command"), "{text}");
        let event: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            event["activity"]["backgroundTaskIds"],
            serde_json::json!(["t2"])
        );
        assert_eq!(
            event["activity"]["scheduledWakeupIds"],
            serde_json::json!(["c1"])
        );
    }

    let status_dir = root.join("status");
    for entry in std::fs::read_dir(&status_dir).unwrap() {
        let contents = std::fs::read_to_string(entry.unwrap().path()).unwrap();
        assert!(!contents.contains("private-desc"), "{contents}");
        assert!(!contents.contains("private-cmd"), "{contents}");
        assert!(!contents.contains("private-schedule"), "{contents}");
        assert!(!contents.contains("private-prompt"), "{contents}");
        assert!(contents.contains("\"t2\""), "{contents}");
        assert!(contents.contains("\"c1\""), "{contents}");
    }
}

const MIXED_STOP_ACTIVITY: &str = r#"{
    "session_id": "s",
    "background_tasks": [
        {"id": "sh1", "type": "shell", "status": "running"},
        {"id": "sh2", "type": "shell", "status": "completed"},
        {"id": "m1", "type": "monitor", "status": "running"},
        {"id": "f1", "type": "future-type", "status": "pending"},
        {"type": "shell"},
        {"id": "c2", "type": "subagent", "status": "running"},
        {"id": "w1", "type": "workflow"},
        {"id": "x1", "type": 3, "status": "running"},
        "not-a-task",
        {"id": "sh3", "type": "shell", "status": 3}
    ],
    "session_crons": [
        {"id": "cron-1"},
        {"id": "cron-2"},
        "not-a-cron"
    ]
}"#;

#[test]
fn claude_stop_reports_background_work_and_wakeups_until_the_next_turn() {
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step("Stop", MIXED_STOP_ACTIVITY),
            step("PostToolUse", r#"{"session_id":"s","tool_name":"Bash"}"#),
            step("UserPromptSubmit", r#"{"session_id":"s"}"#),
        ],
    );
    assert_eq!(bodies.len(), 3);
    // Live child entries keep the aggregate phase working, exactly as before.
    assert_eq!(bodies[0]["phase"], "working");
    assert_eq!(bodies[0]["activity"]["subagents"], 2);
    assert_eq!(bodies[0]["activity"]["backgroundTasks"], 4);
    assert_eq!(bodies[0]["activity"]["scheduledWakeups"], 3);
    assert_eq!(
        bodies[0]["activity"]["backgroundTaskIds"],
        serde_json::json!(["sh1"])
    );
    assert_eq!(
        bodies[0]["activity"]["scheduledWakeupIds"],
        serde_json::json!(["cron-1", "cron-2"])
    );
    // An unrelated event keeps the last stop values.
    assert_eq!(bodies[1]["activity"]["backgroundTasks"], 4);
    assert_eq!(bodies[1]["activity"]["scheduledWakeups"], 3);
    assert_eq!(
        bodies[1]["activity"]["backgroundTaskIds"],
        serde_json::json!(["sh1"])
    );
    assert_eq!(
        bodies[1]["activity"]["scheduledWakeupIds"],
        serde_json::json!(["cron-1", "cron-2"])
    );
    // The next root turn start clears both counts and ID lists to unknown.
    for field in [
        "backgroundTasks",
        "scheduledWakeups",
        "backgroundTaskIds",
        "scheduledWakeupIds",
    ] {
        assert!(bodies[2]["activity"].get(field).is_none(), "{field}");
    }
}

#[test]
fn claude_shell_work_and_wakeups_settle_idle_while_naming_the_pending_work() {
    let shell_only = r#"{
        "session_id": "s",
        "background_tasks": [{"id": "baiz86poe", "type": "shell", "status": "running"}],
        "session_crons": [{"id": "4e98ff06"}]
    }"#;
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step("Stop", shell_only),
            step(
                "StopFailure",
                r#"{"session_id":"s","error":"rate_limit","background_tasks":[],"session_crons":[]}"#,
            ),
        ],
    );
    // No live child work, so the session settles idle while the shell task and the
    // wakeup stay explainable — both stop forms carry the fields.
    assert_eq!(bodies[0]["phase"], "idle");
    assert_eq!(bodies[0]["activity"]["backgroundTasks"], 1);
    assert_eq!(bodies[0]["activity"]["scheduledWakeups"], 1);
    assert_eq!(
        bodies[0]["activity"]["backgroundTaskIds"],
        serde_json::json!(["baiz86poe"])
    );
    assert_eq!(
        bodies[0]["activity"]["scheduledWakeupIds"],
        serde_json::json!(["4e98ff06"])
    );
    // A later stop with present empty arrays reports zero and omits the ID lists.
    assert_eq!(bodies[1]["phase"], "idle");
    assert_eq!(bodies[1]["activity"]["backgroundTasks"], 0);
    assert_eq!(bodies[1]["activity"]["scheduledWakeups"], 0);
    for field in ["backgroundTaskIds", "scheduledWakeupIds"] {
        assert!(bodies[1]["activity"].get(field).is_none(), "{field}");
    }
}

#[test]
fn claude_stop_without_the_arrays_returns_the_fields_to_unknown() {
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step(
                "Stop",
                r#"{"session_id":"s","background_tasks":[{"id":"sh1","type":"shell"}],"session_crons":[{"id":"cron-1"}]}"#,
            ),
            step("Stop", r#"{"session_id":"s"}"#),
        ],
    );
    assert_eq!(bodies[0]["activity"]["backgroundTasks"], 1);
    assert_eq!(bodies[0]["activity"]["scheduledWakeups"], 1);
    // Missing arrays mean unknown, not the previous stop's values and not zero.
    for field in [
        "backgroundTasks",
        "scheduledWakeups",
        "backgroundTaskIds",
        "scheduledWakeupIds",
    ] {
        assert!(bodies[1]["activity"].get(field).is_none(), "{field}");
    }
}

#[test]
fn claude_stop_publishes_at_most_ten_ids_with_shell_ids_first() {
    let tasks: Vec<serde_json::Value> = (1..=11)
        .map(|n| serde_json::json!({"id": format!("sh{n}"), "type": "shell", "status": "running"}))
        .collect();
    let input = serde_json::json!({
        "session_id": "s",
        "background_tasks": tasks,
        "session_crons": [{"id": "cron-1"}, {"id": "cron-2"}]
    })
    .to_string();
    let bodies = forwarded_bodies(Agent::Claude, &[step("Stop", &input)]);
    // The counts are independent of the cap; the ID budget is spent on shell IDs first.
    assert_eq!(bodies[0]["activity"]["backgroundTasks"], 11);
    assert_eq!(bodies[0]["activity"]["scheduledWakeups"], 2);
    assert_eq!(
        bodies[0]["activity"]["backgroundTaskIds"],
        serde_json::json!([
            "sh1", "sh2", "sh3", "sh4", "sh5", "sh6", "sh7", "sh8", "sh9", "sh10"
        ])
    );
    assert!(bodies[0]["activity"].get("scheduledWakeupIds").is_none());
}

#[test]
fn other_agents_keep_claude_background_fields_off_the_wire() {
    let bodies = forwarded_bodies(
        Agent::Codex,
        &[
            step("Stop", MIXED_STOP_ACTIVITY),
            step("StopFailure", MIXED_STOP_ACTIVITY),
        ],
    );
    for body in &bodies {
        for field in [
            "backgroundTasks",
            "scheduledWakeups",
            "backgroundTaskIds",
            "scheduledWakeupIds",
        ] {
            assert!(body["activity"].get(field).is_none(), "{field} in {body}");
        }
        assert!(!body.to_string().contains("sh1"));
        assert!(!body.to_string().contains("cron-1"));
    }
}

#[test]
fn droid_notification_type_selects_the_right_phase() {
    let cases = [
        ("permission_prompt", Phase::Permission),
        ("elicitation_dialog", Phase::Permission),
        ("idle_prompt", Phase::Idle),
    ];
    for (notification_type, phase) in cases {
        let native = format!(r#"{{"session_id":"s","notification_type":"{notification_type}"}}"#);
        let event = normalize_for_test(Agent::Droid, "Notification", &native);
        assert_eq!(event.phase, phase, "{notification_type}");
    }
}

#[test]
fn droid_notification_auth_success_is_ignored() {
    let native = r#"{"session_id":"s","notification_type":"auth_success"}"#;
    let result = normalized_for_test(Agent::Droid, "Notification", native);
    // Any notification_type outside permission_prompt/elicitation_dialog/idle_prompt is ignored,
    // not unrecognized.
    assert!(matches!(result, Normalized::Ignored));
}

#[test]
fn droid_subagent_stop_is_outside_the_installed_vocabulary() {
    let result = normalized_for_test(Agent::Droid, "SubagentStop", generic_native_json());
    assert!(matches!(result, Normalized::Unrecognized));
}

#[test]
fn qwen_notification_type_selects_the_right_phase() {
    let cases = [
        ("permission_prompt", Phase::Permission),
        ("idle_prompt", Phase::Idle),
    ];
    for (notification_type, phase) in cases {
        let native = format!(r#"{{"session_id":"s","notification_type":"{notification_type}"}}"#);
        let event = normalize_for_test(Agent::Qwen, "Notification", &native);
        assert_eq!(event.phase, phase, "{notification_type}");
    }
}

#[test]
fn qwen_notification_auth_success_is_ignored() {
    let native = r#"{"session_id":"s","notification_type":"auth_success"}"#;
    let result = normalized_for_test(Agent::Qwen, "Notification", native);
    assert!(matches!(result, Normalized::Ignored));
}

#[test]
fn qwen_session_delete_is_not_tracked_since_it_names_a_different_sessions_id() {
    let result = normalized_for_test(
        Agent::Qwen,
        "SessionDelete",
        r#"{"deleted_session_id":"some-other-session"}"#,
    );
    assert!(matches!(result, Normalized::Unrecognized));
}

#[test]
fn qwen_unregistered_events_are_reported_as_unrecognized() {
    let events = [
        "MessageDisplay",
        "TodoCreated",
        "TodoCompleted",
        "SubagentStart",
        "SubagentStop",
    ];
    for event in events {
        let result = normalized_for_test(Agent::Qwen, event, generic_native_json());
        assert!(matches!(result, Normalized::Unrecognized), "{event}");
    }
}

#[test]
fn kimi_unregistered_events_are_reported_as_unrecognized() {
    let events = [
        "UserPromptQueued",
        "TaskStarted",
        "Notification",
        "SubagentStart",
        "SubagentStop",
        "SessionHeartbeat",
    ];
    for event in events {
        let result = normalized_for_test(Agent::Kimi, event, generic_native_json());
        assert!(matches!(result, Normalized::Unrecognized), "{event}");
    }
}

#[test]
fn unknown_events_are_reported_as_unrecognized() {
    let result = normalized_for_test(Agent::Claude, "TotallyUnknownEvent", generic_native_json());
    assert!(matches!(result, Normalized::Unrecognized));
}

#[test]
fn claude_ask_user_question_reports_a_wait_before_tool_use() {
    for (tool, before, permission) in [
        (
            Some("AskUserQuestion"),
            Phase::Permission,
            Phase::Permission,
        ),
        (Some("Bash"), Phase::Working, Phase::Permission),
        (Some("ExitPlanMode"), Phase::Working, Phase::Permission),
        (
            Some("mcp__example__AskUserQuestion"),
            Phase::Working,
            Phase::Permission,
        ),
        (None, Phase::Working, Phase::Permission),
    ] {
        let native = serde_json::json!({"session_id": "s", "tool_name": tool}).to_string();
        for (event, phase) in [("PreToolUse", before), ("PermissionRequest", permission)] {
            let result = normalize_for_test(Agent::Claude, event, &native);
            assert_eq!(result.phase, phase, "{event} {tool:?}");
            assert!(result.running);
        }
    }
}

#[test]
fn codex_request_user_input_tool_use_becomes_idle() {
    let native = r#"{"session_id":"codex-session","tool_name":"request_user_input"}"#;
    let result = normalize_for_test(Agent::Codex, "PreToolUse", native);
    assert_eq!(result.phase, Phase::Idle);
    assert!(result.running);
}

#[test]
fn malformed_native_json_is_rejected() {
    let result = normalize(
        Agent::Claude,
        "PreToolUse",
        "{not json",
        &test_environment(),
        Some(test_process()),
    );
    assert!(result.is_err());
}

#[test]
fn oversized_stdin_is_rejected_before_processing() {
    let mut reader = std::io::Cursor::new(vec![b'a'; 2_000_000]);
    let result = ingest::read_capped(&mut reader, 1_048_576);
    assert!(result.is_err());
}

#[test]
fn stdin_at_or_under_the_cap_is_accepted() {
    let mut reader = std::io::Cursor::new(b"{}".to_vec());
    let result = ingest::read_capped(&mut reader, 1_048_576).unwrap();
    assert_eq!(result, "{}");
}

// The two sides of the cap, so an off-by-one in `take`/`>` cannot pass both.
#[test]
fn stdin_of_exactly_the_cap_is_accepted() {
    const LIMIT: usize = 1_048_576;
    let mut reader = std::io::Cursor::new(vec![b'a'; LIMIT]);
    let result = ingest::read_capped(&mut reader, LIMIT as u64).unwrap();
    assert_eq!(result.len(), LIMIT);
}

#[test]
fn stdin_one_byte_over_the_cap_is_rejected() {
    const LIMIT: usize = 1_048_576;
    let mut reader = std::io::Cursor::new(vec![b'a'; LIMIT + 1]);
    let result = ingest::read_capped(&mut reader, LIMIT as u64);
    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn concurrent_record_writes_all_land() {
    let (store, _store_dir) = store();
    let store = Arc::new(store);
    let workers = 16usize;
    let barrier = Arc::new(std::sync::Barrier::new(workers));
    let mut handles = Vec::new();
    for i in 0..workers {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        let pid = 100 + u32::try_from(i).unwrap();
        handles.push(std::thread::spawn(move || {
            let mut result = Ok(());
            for _ in 0..4 {
                barrier.wait();
                if result.is_ok() {
                    result = store.record(&status("same-session", pid, 10));
                }
            }
            result
        }));
    }
    for handle in handles {
        handle.join().unwrap().unwrap();
    }
    assert_eq!(store.running(&all_alive()).unwrap().len(), 16);
}

#[test]
fn concurrent_writes_to_the_same_binding_never_produce_a_torn_file() {
    let (store, _store_dir) = store();
    let store = Arc::new(store);
    let workers = 8usize;
    let barrier = Arc::new(std::sync::Barrier::new(workers));
    let mut handles = Vec::new();
    for i in 0..workers {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut result = Ok(());
            for _ in 0..8 {
                barrier.wait();
                if result.is_ok() {
                    let mut event = status(&format!("session-{i}"), 900, 90);
                    event.binding_id = test_binding_id("shared-binding");
                    result = store.record(&event);
                }
            }
            result
        }));
    }
    for handle in handles {
        handle.join().unwrap().unwrap();
    }
    assert_eq!(store.running(&all_alive()).unwrap().len(), 1);
}

#[test]
fn running_excludes_dead_bindings_without_deleting_them() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    store.record(&status("dead-session", 301, 31)).unwrap();
    let liveness = FakeProcessLookup::new();

    assert_eq!(
        store.running(&liveness).unwrap(),
        [] as [crate::protocol::StatusEvent; 0]
    );
    assert_eq!(store.dead_records(&liveness).unwrap(), 1);
    assert_eq!(
        ledger_files(&root),
        1,
        "a read must leave the dead binding on disk for ingest to sweep and fan out"
    );
}

#[test]
fn binding_paths_reject_invalid_ids_before_accessing_the_filesystem() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let outside = root.join("outside.json");
    std::fs::write(&outside, "keep").unwrap();

    let mut event = status("invalid-binding", 301, 31);
    event.binding_id = "../outside".into();
    assert_eq!(
        store.record(&event).unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );
    assert_eq!(
        store.end("../outside").unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );
    assert_eq!(std::fs::read_to_string(outside).unwrap(), "keep");
}

#[test]
fn a_live_process_outranks_a_future_timestamp() {
    // A backward clock step makes every recently written record look future-dated; sweeping
    // them would delete live sessions and announce each one as gone.
    let (store, _store_dir) = store();
    let mut event = status("clock-step-session", 910, 91);
    event.observed_at = "2099-01-01T00:00:00Z".into();
    store.record(&event).unwrap();

    let swept = store.sweep(&all_alive()).unwrap().events;
    assert!(swept.is_empty(), "swept a live session: {swept:?}");
    assert_eq!(store.running(&all_alive()).unwrap().len(), 1);
}

#[test]
fn a_live_process_outranks_an_unparseable_timestamp() {
    let (store, _store_dir) = store();
    let mut event = status("corrupt-timestamp-session", 911, 92);
    event.observed_at = "not-a-timestamp".into();
    store.record(&event).unwrap();

    let swept = store.sweep(&all_alive()).unwrap().events;
    assert!(swept.is_empty(), "swept a live session: {swept:?}");
    assert_eq!(store.running(&all_alive()).unwrap().len(), 1);
}

#[test]
fn an_unverifiable_record_still_ages_out_on_an_unusable_timestamp() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    for (session, observed) in [
        ("no-process-future", "2099-01-01T00:00:00Z"),
        ("no-process-corrupt", "not-a-timestamp"),
    ] {
        let mut event = status(session, 913, 94);
        event.binding_id = test_binding_id(session);
        event.process = None;
        event.observed_at = observed.into();
        store.record(&event).unwrap();
    }
    assert_eq!(ledger_files(&root), 2);

    store.sweep(&all_alive()).unwrap();
    assert_eq!(
        ledger_files(&root),
        0,
        "a record with no process and no usable timestamp can never be aged, so it must go"
    );
}

#[test]
fn sweep_removes_dead_bindings_and_returns_them_with_running_false() {
    let (store, _store_dir) = store();
    store.record(&status("swept-session", 302, 32)).unwrap();
    let liveness = FakeProcessLookup::new();
    let swept = store.sweep(&liveness).unwrap().events;
    assert_eq!(swept.len(), 1);
    assert!(!swept[0].running);
    assert_eq!(swept[0].session.id, "swept-session");
    assert_eq!(
        store.running(&all_alive()).unwrap(),
        [] as [crate::protocol::StatusEvent; 0]
    );
}

#[test]
fn a_binding_that_was_alive_is_swept_once_its_process_exits() {
    let (store, _store_dir) = store();
    store.record(&status("exiting-session", 303, 33)).unwrap();
    let liveness = FakeProcessLookup::new();
    liveness.set_alive(303, "33");
    assert_eq!(store.running(&liveness).unwrap().len(), 1);

    liveness.set_dead(303);
    let swept = store.sweep(&liveness).unwrap().events;
    assert_eq!(swept.len(), 1);
    assert_eq!(swept[0].session.id, "exiting-session");
    assert_eq!(
        store.running(&liveness).unwrap(),
        [] as [crate::protocol::StatusEvent; 0]
    );
}

#[test]
fn pid_reuse_is_treated_as_a_dead_binding() {
    let (store, _store_dir) = store();
    store.record(&status("reused-session", 400, 1)).unwrap();
    let liveness = FakeProcessLookup::new();
    liveness.set_alive(400, "2");
    assert_eq!(
        store.running(&liveness).unwrap(),
        [] as [crate::protocol::StatusEvent; 0]
    );
}

#[test]
fn records_without_process_identity_are_diagnostics_not_running() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let mut event = status("orphan-session", 500, 50);
    event.process = None;
    event.observed_at = hooklinesinker::processes::now_rfc3339();
    store.record(&event).unwrap();
    assert_eq!(
        store.running(&all_alive()).unwrap(),
        [] as [crate::protocol::StatusEvent; 0]
    );
    assert_eq!(store.dead_records(&all_alive()).unwrap(), 0);
    assert_eq!(
        store.sweep(&all_alive()).unwrap().events,
        [] as [crate::protocol::StatusEvent; 0]
    );
    assert_eq!(
        store.running(&all_alive()).unwrap(),
        [] as [crate::protocol::StatusEvent; 0]
    );
    assert_eq!(ledger_files(&root), 1);
}

#[test]
fn unverifiable_records_expire_without_emitting_removal_events() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let mut event = status("expired-orphan", 501, 51);
    event.process = None;
    event.observed_at = "2020-01-01T00:00:00Z".to_string();
    store.record(&event).unwrap();

    assert_eq!(store.dead_records(&all_alive()).unwrap(), 1);
    assert_eq!(
        store.sweep(&all_alive()).unwrap().events,
        [] as [crate::protocol::StatusEvent; 0]
    );
    assert_eq!(ledger_files(&root), 0);
}

#[test]
fn stale_parallel_records_expire_even_while_the_shared_process_is_alive() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let event = status("stale-parallel", 502, 52);
    store.record(&event).unwrap();
    let path = std::fs::read_dir(root.join("status"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut wire: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    wire["parallel"] = serde_json::json!(true);
    wire["status"]["observedAt"] = serde_json::json!("2020-01-01T00:00:00Z");
    std::fs::write(&path, serde_json::to_vec(&wire).unwrap()).unwrap();
    let liveness = FakeProcessLookup::new();
    liveness.set_alive(502, "52");

    let events = store.sweep(&liveness).unwrap().events;
    assert_eq!(events.len(), 1);
    assert!(!events[0].running);
    assert_eq!(ledger_files(&root), 0);
}

#[test]
fn failed_write_leaves_the_previous_complete_record_intact() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let mut original = status("stable-session", 600, 60);
    original.phase = Phase::Idle;
    store.record(&original).unwrap();

    let status_dir = root.join("status");
    #[cfg(unix)]
    let readonly = crate::dir_permissions::DirectoryPermissions::set_mode(&status_dir, 0o500);

    let mut updated = original;
    updated.phase = Phase::Working;
    let result = store.record(&updated);

    #[cfg(unix)]
    drop(readonly);

    assert!(result.is_err());
    let records = store.running(&all_alive()).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].phase, Phase::Idle);
}

#[cfg(unix)]
#[test]
fn state_directories_and_files_are_private() {
    use std::os::unix::fs::PermissionsExt;
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    store.record(&status("perm-session", 800, 80)).unwrap();

    let root_mode = std::fs::metadata(&root).unwrap().permissions().mode() & 0o777;
    assert_eq!(root_mode, 0o700);

    let status_dir = root.join("status");
    let status_dir_mode = std::fs::metadata(&status_dir).unwrap().permissions().mode() & 0o777;
    assert_eq!(status_dir_mode, 0o700);

    let mut entries = std::fs::read_dir(&status_dir).unwrap();
    let file_path = entries.next().unwrap().unwrap().path();
    let file_mode = std::fs::metadata(&file_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(file_mode, 0o600);
}

#[test]
fn unrelated_ingest_sweeps_a_dead_binding() {
    let (store, _store_dir) = store();

    let dying_process = ProcessIdentity {
        pid: 700,
        started_at: "70".into(),
        host: "host-a".into(),
    };
    let dying_liveness = FakeProcessLookup::with_owner(dying_process);
    dying_liveness.set_alive(700, "70");

    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &dying_liveness,
            consumers: None,
            http_client: &RecordingHttpClient::default(),
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "SessionStart",
        r#"{"session_id":"dying-session"}"#,
        700,
    );
    assert!(outcome.problem.is_none());
    assert_eq!(store.running(&dying_liveness).unwrap().len(), 1);

    let other_process = ProcessIdentity {
        pid: 701,
        started_at: "71".into(),
        host: "host-a".into(),
    };
    let other_liveness = FakeProcessLookup::with_owner(other_process);
    other_liveness.set_alive(701, "71");
    // Omitting pid 700 simulates its exit before the unrelated ingest.

    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &other_liveness,
            consumers: None,
            http_client: &RecordingHttpClient::default(),
            now: crate::processes::Timestamp::now(),
        },
        Agent::Codex,
        "SessionStart",
        r#"{"session_id":"other-session"}"#,
        701,
    );
    assert!(outcome.problem.is_none());

    let remaining = store.running(&other_liveness).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].session.id, "other-session");
}

#[test]
fn ingest_records_a_health_problem_on_malformed_input_and_still_succeeds() {
    let (store, _store_dir) = store();
    let liveness = FakeProcessLookup::new();
    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: None,
            http_client: &RecordingHttpClient::default(),
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "PreToolUse",
        "{not json",
        1,
    );
    assert!(outcome.problem.is_some());
    let problems = store.health_problems().unwrap();
    assert_eq!(problems.len(), 1);
}

#[test]
fn scalar_type_mismatch_error_omits_the_offending_value() {
    let result = normalize(
        Agent::Claude,
        "PreToolUse",
        r#"{"session_id": 424242}"#,
        &test_environment(),
        Some(test_process()),
    );
    let message = result.unwrap_err().to_string();
    assert!(!message.contains("424242"));
    assert!(message.contains("invalid native event JSON"));
}

#[test]
fn a_type_mismatched_scalar_in_native_json_never_reaches_the_health_record() {
    let (store, _store_dir) = store();
    let liveness = FakeProcessLookup::new();
    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: None,
            http_client: &RecordingHttpClient::default(),
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "PreToolUse",
        r#"{"session_id": 424242}"#,
        1,
    );
    assert!(outcome.problem.is_some());
    let problems = store.health_problems().unwrap();
    assert_eq!(problems.len(), 1);
    assert!(!problems[0].message.contains("424242"));
    assert!(problems[0].message.contains("invalid native event JSON"));
}

#[test]
fn detects_kitty_terminal_from_env_vars() {
    let env = FakeEnvSource::new()
        .with_var("KITTY_WINDOW_ID", "7")
        .with_var("KITTY_LISTEN_ON", "unix:/tmp/kitty")
        .with_var("KITTY_PID", "999");
    let gathered = environment::gather_environment(&env, "/tmp/project".into());
    let terminal = gathered.terminal.unwrap();
    assert_eq!(terminal.terminal_type.as_deref(), Some("kitty"));
    assert_eq!(terminal.session_id.as_deref(), Some("7"));
    assert_eq!(terminal.kitty_listen_on.as_deref(), Some("unix:/tmp/kitty"));
    assert_eq!(terminal.kitty_pid.as_deref(), Some("999"));
}

#[test]
fn iterm_takes_precedence_over_wezterm_when_kitty_absent() {
    let env = FakeEnvSource::new()
        .with_var("ITERM_SESSION_ID", "iterm-1")
        .with_var("WEZTERM_PANE", "wez-1");
    let gathered = environment::gather_environment(&env, "/tmp".into());
    let terminal = gathered.terminal.unwrap();
    assert_eq!(terminal.terminal_type.as_deref(), Some("iterm2"));
    assert_eq!(terminal.session_id.as_deref(), Some("iterm-1"));
}

#[test]
fn server_environment_checks_the_session_repository_without_probing_tmux() {
    let source = FakeEnvSource::new()
        .with_var("TMUX_PANE", "%3")
        .with_var("ITERM_SESSION_ID", "server-tab")
        .with_command(
            "git",
            &["-C", "/work/other", "rev-parse", "--show-toplevel"],
            "/work/other",
        )
        .with_command(
            "git",
            &["-C", "/work/other", "rev-parse", "--abbrev-ref", "HEAD"],
            "other-branch",
        );
    let env = environment::gather_server_environment(&source, "/work/other".to_string());
    let git = env.git.unwrap();
    assert_eq!(git.repo.as_deref(), Some("other"));
    assert_eq!(git.branch.as_deref(), Some("other-branch"));
    assert_eq!(source.calls_to("tmux"), 0);
    assert_eq!((env.terminal, env.tmux), (None, None));
}

#[test]
fn no_terminal_env_vars_means_no_terminal_identity() {
    let env = FakeEnvSource::new();
    let gathered = environment::gather_environment(&env, "/tmp".into());
    assert!(gathered.terminal.is_none());
}

#[test]
fn tmux_pane_resolves_session_name_via_the_injected_command_runner() {
    let env = tmux_reports_source(None, "%3,1,,$0,work").with_var("TMUX_PANE", "%3");
    let gathered = environment::gather_environment(&env, "/tmp".into());
    let tmux = gathered.tmux.unwrap();
    assert_eq!(tmux.pane.as_deref(), Some("%3"));
    assert_eq!(tmux.session_name.as_deref(), Some("work"));
}

const TMUX_VAR: &str = "/private/tmp/tmux-501/default,123,4";
const TMUX_SOCKET: &str = "/private/tmp/tmux-501/default";

fn tmux_pane_source(terminal: (&str, &str), report: Option<&str>) -> FakeEnvSource {
    let source = report.map_or_else(FakeEnvSource::new, |report| {
        tmux_reports_source(Some(TMUX_SOCKET), &format!("%5,{report}"))
    });
    source
        .with_var(terminal.0, terminal.1)
        .with_var("TMUX", TMUX_VAR)
        .with_var("TMUX_PANE", "%5")
}

const ITERM: (&str, &str) = ("ITERM_SESSION_ID", "w2t9p0:10935D3A");

#[test]
fn detached_tmux_session_withholds_inherited_terminal_identity() {
    for terminal in [ITERM, ("KITTY_WINDOW_ID", "7"), ("WEZTERM_PANE", "3")] {
        let source = tmux_pane_source(terminal, Some("0,,$0,juggler-case"));
        let gathered = environment::gather_environment(&source, "/tmp".into());
        assert_eq!(gathered.terminal, None, "{terminal:?}");
        let tmux = gathered.tmux.unwrap();
        assert_eq!(tmux.pane.as_deref(), Some("%5"));
        assert_eq!(tmux.session_name.as_deref(), Some("juggler-case"));
        assert_eq!(tmux.socket.as_deref(), Some(TMUX_SOCKET));
    }
}

#[test]
fn attached_tmux_without_terminal_metadata_keeps_inherited_identity() {
    for report in ["1,,$0,work", "0,2,$0,work"] {
        let source = tmux_pane_source(ITERM, Some(report));
        let gathered = environment::gather_environment(&source, "/tmp".into());
        assert_eq!(
            gathered.terminal.unwrap().session_id.as_deref(),
            Some("w2t9p0:10935D3A"),
            "{report}"
        );
        assert_eq!(gathered.tmux.unwrap().session_name.as_deref(), Some("work"));
    }
}

#[test]
fn tmux_session_environment_replaces_the_inherited_terminal_as_a_unit() {
    let source = tmux_pane_source(("KITTY_WINDOW_ID", "old"), Some("1,,$0,work"))
        .with_var("KITTY_PID", "123")
        .with_command(
            "tmux",
            &["-S", TMUX_SOCKET, "show-environment", "-t", "$0"],
            "-KITTY_WINDOW_ID\nITERM_SESSION_ID=new-tab",
        );
    let terminal = environment::gather_environment(&source, "/tmp".into())
        .terminal
        .unwrap();
    assert_eq!(terminal.terminal_type.as_deref(), Some("iterm2"));
    assert_eq!(terminal.session_id.as_deref(), Some("new-tab"));
    assert_eq!(terminal.kitty_pid, None);
}

#[test]
fn tmux_prefers_the_most_recent_identified_client_in_its_session() {
    let source = tmux_pane_source(
        ITERM,
        Some(concat!(
            "2,,$0,work\n",
            "$0,10,5,,,older-tab,,\n",
            "$0,11,6,7,456,,,unix:/tmp/kitty,window\n",
            "$1,99,99,,,unrelated-tab,,"
        )),
    )
    .with_var("KITTY_LISTEN_ON", "unix:/tmp/old");
    let terminal = environment::gather_environment(&source, "/tmp".into())
        .terminal
        .unwrap();
    assert_eq!(terminal.terminal_type.as_deref(), Some("kitty"));
    assert_eq!(terminal.session_id.as_deref(), Some("7"));
    assert_eq!(
        terminal.kitty_listen_on.as_deref(),
        Some("unix:/tmp/kitty,window")
    );
    assert_eq!(terminal.kitty_pid.as_deref(), Some("456"));
    assert_eq!(source.calls_to("tmux"), 1);
}

#[test]
fn tmux_uses_the_attached_sibling_of_a_grouped_session() {
    let source = tmux_pane_source(
        ITERM,
        Some("0,1,$0,work\n%5,1,1,$1,sibling\n$1,10,5,,,,42,"),
    );
    let gathered = environment::gather_environment(&source, "/tmp".into());
    let terminal = gathered.terminal.unwrap();
    assert_eq!(terminal.terminal_type.as_deref(), Some("wezterm"));
    assert_eq!(terminal.session_id.as_deref(), Some("42"));
    assert_eq!(
        gathered.tmux.unwrap().session_name.as_deref(),
        Some("sibling")
    );
}

#[test]
fn unanswered_tmux_query_keeps_terminal_identity() {
    for report in [None, Some("garbage")] {
        let source = tmux_pane_source(ITERM, report);
        let gathered = environment::gather_environment(&source, "/tmp".into());
        assert_eq!(
            gathered.terminal.unwrap().session_id.as_deref(),
            Some("w2t9p0:10935D3A"),
            "{report:?}"
        );
        assert_eq!(gathered.tmux.unwrap().pane.as_deref(), Some("%5"));
    }
}

#[test]
fn tmux_pane_without_tmux_socket_keeps_terminal_identity() {
    let source = tmux_reports_source(None, "%5,0,,$0,work")
        .with_var("ITERM_SESSION_ID", "w2t9p0:10935D3A")
        .with_var("TMUX_PANE", "%5");
    let gathered = environment::gather_environment(&source, "/tmp".into());
    assert_eq!(
        gathered.terminal.unwrap().session_id.as_deref(),
        Some("w2t9p0:10935D3A")
    );
    assert_eq!(gathered.tmux.unwrap().session_name.as_deref(), Some("work"));
}

#[test]
fn no_tmux_pane_runs_no_tmux_query() {
    let source = FakeEnvSource::new()
        .with_var("ITERM_SESSION_ID", "w2t9p0:10935D3A")
        .with_var("TMUX", TMUX_VAR);
    let gathered = environment::gather_environment(&source, "/tmp".into());
    assert_eq!(source.calls_to("tmux"), 0);
    assert_eq!(
        gathered.terminal.unwrap().session_id.as_deref(),
        Some("w2t9p0:10935D3A")
    );
}

#[test]
fn detached_remote_tmux_session_keeps_its_remote_host() {
    let source = tmux_pane_source(ITERM, Some("0,,$0,work"))
        .with_var("SSH_CONNECTION", "1.2.3.4 1 5.6.7.8 22")
        .with_var("USER", "alice")
        .with_var("HOSTNAME", "build.example.com");
    let gathered = environment::gather_environment(&source, "/tmp".into());
    assert_eq!(gathered.terminal, None);
    assert_eq!(gathered.remote_host.as_deref(), Some("alice@build"));
}

fn stored_tmux_status(pane: &str, socket: Option<&str>) -> StatusEvent {
    StatusEvent {
        terminal: Some(hooklinesinker::protocol::TerminalIdentity {
            session_id: Some("w2t9p0:10935D3A".into()),
            terminal_type: Some("iterm2".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        }),
        tmux: Some(hooklinesinker::protocol::TmuxIdentity {
            pane: Some(pane.into()),
            session_name: Some("juggler-case".into()),
            socket: socket.map(str::to_string),
        }),
        ..status(pane, 1, 1)
    }
}

fn tmux_reports_source(socket: Option<&str>, reports: &str) -> FakeEnvSource {
    let mut args = Vec::new();
    if let Some(socket) = socket {
        args.extend(["-S", socket]);
    }
    args.extend([
        "list-panes",
        "-a",
        "-F",
        environment::TMUX_PANES_FORMAT,
        ";",
        "list-clients",
        "-F",
        environment::TMUX_CLIENTS_FORMAT,
    ]);
    FakeEnvSource::new().with_command("tmux", &args, reports)
}

fn recheck(source: &FakeEnvSource, status: StatusEvent) -> StatusEvent {
    environment::refresh_tmux_terminals(source, vec![status]).remove(0)
}

#[test]
fn stored_session_detached_since_its_last_hook_loses_its_terminal() {
    for socket in [Some(TMUX_SOCKET), None] {
        let source = tmux_reports_source(socket, "%1,1,,$1,other\n%5,0,,$0,juggler-case");
        let read = recheck(&source, stored_tmux_status("%5", socket));
        assert_eq!(read.terminal, None, "{socket:?}");
        assert_eq!(
            read.tmux,
            stored_tmux_status("%5", socket).tmux,
            "{socket:?}"
        );
    }
}

#[test]
fn stored_session_without_live_terminal_metadata_keeps_its_terminal() {
    let source = tmux_reports_source(Some(TMUX_SOCKET), "%5,1,,$0,juggler-case");
    let stored = stored_tmux_status("%5", Some(TMUX_SOCKET));
    assert_eq!(recheck(&source, stored.clone()), stored);
}

#[test]
fn listing_uses_the_remaining_client_even_if_the_session_environment_is_stale() {
    let source = tmux_reports_source(
        Some(TMUX_SOCKET),
        "%5,1,,$0,juggler-case\n$0,10,5,,,remaining-tab,,",
    )
    .with_command(
        "tmux",
        &["-S", TMUX_SOCKET, "show-environment", "-t", "$0"],
        "ITERM_SESSION_ID=departed-tab",
    );
    let stored = stored_tmux_status("%5", Some(TMUX_SOCKET));
    let read = recheck(&source, stored.clone());
    assert_eq!(
        read.terminal.unwrap().session_id.as_deref(),
        Some("remaining-tab")
    );
    assert_eq!(read.binding_id, stored.binding_id);
    assert_eq!(source.calls_to("tmux"), 1);
}

#[test]
fn a_session_reattached_since_its_last_hook_recovers_its_terminal_on_listing() {
    let source = tmux_reports_source(
        Some(TMUX_SOCKET),
        "%5,1,,$0,juggler-case\n%6,1,,$0,juggler-case\n$0,10,5,,,,,",
    )
    .with_command(
        "tmux",
        &["-S", TMUX_SOCKET, "show-environment", "-t", "$0"],
        "WEZTERM_PANE=42",
    );
    let stored = vec![
        StatusEvent {
            terminal: None,
            ..stored_tmux_status("%5", Some(TMUX_SOCKET))
        },
        stored_tmux_status("%6", Some(TMUX_SOCKET)),
    ];
    let read = environment::refresh_tmux_terminals(&source, stored.clone());
    for (record, before) in read.iter().zip(stored.iter()) {
        let terminal = record.terminal.as_ref().unwrap();
        assert_eq!(terminal.terminal_type.as_deref(), Some("wezterm"));
        assert_eq!(terminal.session_id.as_deref(), Some("42"));
        assert_eq!(record.binding_id, before.binding_id);
    }
    assert_eq!(source.calls_to("tmux"), 2);
}

#[test]
fn unanswered_or_missing_panes_keep_the_terminal() {
    let stored = stored_tmux_status("%5", Some(TMUX_SOCKET));
    for source in [
        FakeEnvSource::new(),
        tmux_reports_source(Some(TMUX_SOCKET), "%6,0,,$0,juggler-case"),
        tmux_reports_source(Some(TMUX_SOCKET), "%5,x,,$0,juggler-case"),
    ] {
        assert_eq!(recheck(&source, stored.clone()), stored);
    }
}

#[test]
fn default_server_must_name_the_same_session_for_a_socketless_record() {
    let stored = stored_tmux_status("%5", None);
    let unnamed = StatusEvent {
        tmux: Some(hooklinesinker::protocol::TmuxIdentity {
            session_name: None,
            ..stored.tmux.clone().unwrap()
        }),
        ..stored.clone()
    };
    assert_eq!(
        recheck(&tmux_reports_source(None, "%5,0,,$1,other"), stored.clone()),
        stored
    );
    assert_eq!(
        recheck(&tmux_reports_source(None, "%5,0,,$0,"), unnamed.clone()),
        unnamed
    );
}

#[test]
fn matching_attached_default_server_preserves_a_socketless_records_terminal() {
    let source = tmux_reports_source(None, "%5,1,,$0,juggler-case\n$0,10,5,,,unrelated-tab,,");
    let stored = stored_tmux_status("%5", None);
    for stored in [
        stored.clone(),
        StatusEvent {
            terminal: None,
            ..stored
        },
    ] {
        assert_eq!(recheck(&source, stored.clone()), stored);
    }
}

#[test]
fn detached_records_sharing_a_socket_cost_one_tmux_query() {
    let source = tmux_reports_source(
        Some(TMUX_SOCKET),
        "%5,0,,$0,juggler-case\n%6,0,,$0,juggler-case",
    );
    let read = environment::refresh_tmux_terminals(
        &source,
        vec![
            stored_tmux_status("%5", Some(TMUX_SOCKET)),
            stored_tmux_status("%6", Some(TMUX_SOCKET)),
        ],
    );
    let terminals: Vec<_> = read.into_iter().map(|status| status.terminal).collect();
    assert_eq!(terminals, [None, None]);
    assert_eq!(source.calls_to("tmux"), 1);
}

#[test]
fn records_without_a_tmux_pane_run_no_tmux_query() {
    let source = FakeEnvSource::new();
    let stored = stored_tmux_status("%5", Some(TMUX_SOCKET));
    let unchecked = vec![
        StatusEvent {
            tmux: None,
            ..stored.clone()
        },
        StatusEvent {
            tmux: Some(hooklinesinker::protocol::TmuxIdentity {
                pane: None,
                ..stored.tmux.clone().unwrap()
            }),
            ..stored
        },
    ];
    assert_eq!(
        environment::refresh_tmux_terminals(&source, unchecked.clone()),
        unchecked
    );
    assert_eq!(source.calls_to("tmux"), 0);
}

#[test]
fn sessions_json_rechecks_tmux_attachment() {
    let source = tmux_reports_source(Some(TMUX_SOCKET), "%5,0,,$0,juggler-case");
    let envelope = hooklinesinker::state::SessionsEnvelope {
        sessions: vec![stored_tmux_status("%5", Some(TMUX_SOCKET))],
        problems: Vec::new(),
    };
    let response = hooklinesinker::app::sessions_response(envelope, &source);
    assert_eq!(response.sessions[0].terminal, None);
    assert_eq!(response.sessions[0].session.id, "%5");
}

#[test]
fn git_identity_resolves_via_the_injected_command_runner() {
    let env = FakeEnvSource::new()
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--show-toplevel"],
            "/tmp/project",
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--abbrev-ref", "HEAD"],
            "main",
        );
    let gathered = environment::gather_environment(&env, "/tmp/project".into());
    let git = gathered.git.unwrap();
    assert_eq!(git.repo.as_deref(), Some("project"));
    assert_eq!(git.branch.as_deref(), Some("main"));
}

#[test]
fn no_git_toplevel_means_no_git_identity() {
    let env = FakeEnvSource::new();
    let gathered = environment::gather_environment(&env, "/tmp/project".into());
    assert!(gathered.git.is_none());
}

#[test]
fn remote_host_combines_user_and_short_hostname_when_ssh_connected() {
    let env = FakeEnvSource::new()
        .with_var("SSH_CONNECTION", "1.2.3.4 1 5.6.7.8 22")
        .with_var("USER", "alice")
        .with_var("HOSTNAME", "build.example.com");
    let gathered = environment::gather_environment(&env, "/tmp".into());
    assert_eq!(gathered.remote_host.as_deref(), Some("alice@build"));
}

#[test]
fn remote_host_is_none_without_ssh_connection() {
    let env = FakeEnvSource::new().with_var("USER", "alice");
    let gathered = environment::gather_environment(&env, "/tmp".into());
    assert!(gathered.remote_host.is_none());
}

#[test]
fn a_populated_environment_lands_on_the_normalized_status_event() {
    let env = tmux_reports_source(None, "%3,1,,$0,work")
        .with_var("KITTY_WINDOW_ID", "7")
        .with_var("TMUX_PANE", "%3")
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--show-toplevel"],
            "/tmp/project",
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--abbrev-ref", "HEAD"],
            "main",
        )
        .with_var("SSH_CONNECTION", "1.2.3.4 1 5.6.7.8 22")
        .with_var("USER", "alice")
        .with_var("HOSTNAME", "build.example.com");
    let hook_env = environment::gather_environment(&env, "/tmp/project".into());

    let event = normalize(
        Agent::Claude,
        "SessionStart",
        generic_native_json(),
        &hook_env,
        Some(test_process()),
    )
    .unwrap()
    .into_event()
    .unwrap();

    assert_eq!(
        event.terminal.unwrap().terminal_type.as_deref(),
        Some("kitty")
    );
    assert_eq!(event.tmux.unwrap().session_name.as_deref(), Some("work"));
    assert_eq!(event.git.unwrap().branch.as_deref(), Some("main"));
    assert_eq!(event.remote_host.as_deref(), Some("alice@build"));
}

#[cfg(unix)]
#[test]
fn sessions_envelope_reports_a_problem_when_records_cannot_be_read() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    store
        .record(&status("unreadable-session", 999, 99))
        .unwrap();

    let status_dir = root.join("status");
    let unreadable = crate::dir_permissions::DirectoryPermissions::set_mode(&status_dir, 0o000);

    let liveness = FakeProcessLookup::new();
    let envelope = store.sessions_envelope(&liveness);
    drop(unreadable);

    assert_eq!(envelope.sessions, [] as [crate::protocol::StatusEvent; 0]);
    assert!(
        !envelope.problems.is_empty(),
        "expected a diagnostic when the ledger could not be read"
    );
}

#[test]
fn sessions_envelope_omits_a_dead_binding_but_leaves_it_for_the_sweep() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    store.record(&status("polled-session", 998, 98)).unwrap();

    let liveness = FakeProcessLookup::new();
    let envelope = store.sessions_envelope(&liveness);

    assert_eq!(envelope.sessions, [] as [crate::protocol::StatusEvent; 0]);
    assert!(envelope.problems.is_empty());
    assert_eq!(ledger_files(&root), 1);
}

#[test]
fn sessions_envelope_lists_the_oldest_record_first() {
    let (store, _store_dir) = store();
    for (session, observed_at) in [
        ("second", "2026-10-02T00:00:00Z"),
        ("third", "2026-10-03T00:00:00Z"),
        ("first", "2026-10-01T00:00:00Z"),
    ] {
        store
            .record(&StatusEvent {
                observed_at: observed_at.into(),
                ..status(session, 1, 1)
            })
            .unwrap();
    }

    let order: Vec<_> = store
        .sessions_envelope(&all_alive())
        .sessions
        .into_iter()
        .map(|status| status.session.id)
        .collect();

    assert_eq!(order, ["first", "second", "third"]);
}

#[test]
fn sessions_envelope_includes_recorded_health_problems() {
    let (store, _store_dir) = store();
    store
        .record_health(HealthProblem::new(
            HealthKind::Other,
            "a prior operational failure",
        ))
        .unwrap();
    let liveness = all_alive();
    let envelope = store.sessions_envelope(&liveness);
    assert_eq!(envelope.problems.len(), 1);
    assert_eq!(envelope.problems[0].message, "a prior operational failure");
}

#[test]
fn sessions_envelope_omits_stale_problems_but_keeps_recent_ones() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let recent = hooklinesinker::processes::now_rfc3339();
    let health = format!(
        "[{{\"observedAt\":\"2020-01-01T00:00:00Z\",\"message\":\"ancient sink failure\"}},\
          {{\"observedAt\":\"{recent}\",\"message\":\"just now\"}}]"
    );
    std::fs::write(root.join("health.json"), health).unwrap();

    let envelope = store.sessions_envelope(&all_alive());
    let messages: Vec<&str> = envelope
        .problems
        .iter()
        .map(|p| p.message.as_str())
        .collect();
    assert_eq!(messages, ["just now"]);

    // Replay filtering must not prune history used by doctor diagnostics.
    assert_eq!(store.health_problems().unwrap().len(), 2);
    assert!(
        std::fs::read_to_string(root.join("health.json"))
            .unwrap()
            .contains("ancient sink failure")
    );
}

#[test]
fn fanout_sends_only_to_status_consumers() {
    let client = RecordingHttpClient::default();
    let consumers = vec![
        consumer("juggler", &["status"], Some("http://127.0.0.1:7483/hook")),
        consumer("ringleader", &["status"], None),
    ];
    SinkFanout::new(client.clone()).send(&status_event(), &consumers);
    assert_eq!(client.urls(), ["http://127.0.0.1:7483/hook"]);
}

#[test]
fn an_unknown_capability_keeps_the_rest_of_the_consumer_readable() {
    let (store, _store_dir) = consumer_store();
    store
        .register(&consumer("juggler", &["status"], None))
        .unwrap();
    let future = serde_json::from_value::<Consumer>(serde_json::json!({
        "name": "future",
        "protocol": PROTOCOL_VERSION,
        "capabilities": ["status", "raw"],
        "sink": null
    }))
    .expect("a newer capability must not fail the whole record");
    assert_eq!(
        future.capabilities,
        vec![Capability::Status, Capability::Unknown]
    );
    store.register(&future).unwrap();
    assert_eq!(store.list().unwrap().len(), 2);
}

#[test]
fn ingest_fans_out_the_recorded_event_to_registered_status_sinks() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();
    let liveness = FakeProcessLookup::with_owner(ProcessIdentity {
        pid: 900,
        started_at: "90".into(),
        host: "host-a".into(),
    });
    liveness.set_alive(900, "90");

    ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "SessionStart",
        r#"{"session_id":"fanout-session"}"#,
        900,
    );

    let bodies = client.bodies();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["session"]["id"], "fanout-session");
    assert_eq!(bodies[0]["running"], true);
    assert_eq!(bodies[0]["event"], "SessionStart");
}

#[test]
fn claude_replacement_uses_tmux_pane_identity_when_session_names_change() {
    let environment = |pane: &str, name: Option<&str>| {
        let source = name
            .map_or_else(FakeEnvSource::new, |name| {
                tmux_reports_source(None, &format!("{pane},1,,$0,{name}"))
            })
            .with_var("TMUX_PANE", pane);
        environment::gather_environment(&source, "/tmp/project".into())
    };
    for (old_name, new_name, new_pane) in [
        (Some("work"), Some("project"), "%1"),
        (Some("work"), None, "%1"),
        (None, Some("work"), "%1"),
        (Some("work"), Some("work"), "%2"),
    ] {
        let (store, _store_dir) = store();
        let process = test_process();
        let liveness = FakeProcessLookup::with_owner(process.clone());
        liveness.set_alive(process.pid, &process.started_at);
        let (consumers, _consumers_dir) = consumer_store();
        consumers
            .register(&consumer(
                "monitor",
                &["status"],
                Some("http://127.0.0.1:7483/hook"),
            ))
            .unwrap();
        let client = RecordingHttpClient::default();
        let ctx = ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        };
        for (event, input, env) in [
            (
                "PermissionRequest",
                r#"{"session_id":"a"}"#,
                environment("%1", old_name),
            ),
            (
                "SessionStart",
                r#"{"session_id":"b","source":"clear"}"#,
                environment(new_pane, new_name),
            ),
        ] {
            let outcome =
                ingest::handle_ingest(&ctx, Agent::Claude, event, input, &env, process.pid);
            assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
        }
        let mut ids: Vec<_> = store
            .running(&liveness)
            .unwrap()
            .into_iter()
            .map(|s| s.session.id)
            .collect();
        ids.sort();
        if new_pane == "%1" {
            assert_eq!(ids, ["b"], "{old_name:?} -> {new_name:?}");
            let before = client.bodies();
            assert_eq!(before.len(), 3);
            assert_eq!(before[2]["session"]["id"], "a");
            assert_eq!(before[2]["running"], false);
            let outcome = ingest::handle_ingest(
                &ctx,
                Agent::Claude,
                "Stop",
                r#"{"session_id":"a"}"#,
                &environment("%1", new_name),
                process.pid,
            );
            assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
            assert_eq!(client.bodies(), before);
            let sessions = store.running(&liveness).unwrap();
            assert_eq!(sessions.len(), 1);
            assert_eq!(sessions[0].session.id, "b");
        } else {
            assert_eq!(ids, ["a", "b"]);
            assert_eq!(client.bodies().len(), 2);
        }
    }
}

#[test]
fn claude_replacement_retires_across_tmux_attachment_changes() {
    for (old_report, new_report) in [("0,,$0,work", "1,,$0,work"), ("1,,$0,work", "0,,$0,work")] {
        let (store, _store_dir) = store();
        let process = test_process();
        let liveness = FakeProcessLookup::with_owner(process.clone());
        liveness.set_alive(process.pid, &process.started_at);
        let (consumers, _consumers_dir) = consumer_store();
        consumers
            .register(&consumer(
                "monitor",
                &["status"],
                Some("http://127.0.0.1:7483/hook"),
            ))
            .unwrap();
        let client = RecordingHttpClient::default();
        let ctx = ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        };
        for (event, input, report) in [
            ("PermissionRequest", r#"{"session_id":"a"}"#, old_report),
            (
                "SessionStart",
                r#"{"session_id":"b","source":"clear"}"#,
                new_report,
            ),
        ] {
            let env = environment::gather_environment(
                &tmux_pane_source(ITERM, Some(report)),
                "/tmp/project".into(),
            );
            let outcome =
                ingest::handle_ingest(&ctx, Agent::Claude, event, input, &env, process.pid);
            assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
        }
        let ids: Vec<_> = store
            .running(&liveness)
            .unwrap()
            .into_iter()
            .map(|s| s.session.id)
            .collect();
        assert_eq!(ids, ["b"], "{old_report} -> {new_report}");
        let bodies = client.bodies();
        assert_eq!(bodies[2]["session"]["id"], "a");
        assert_eq!(bodies[2]["running"], false);
    }
}

#[test]
fn claude_session_start_immediately_replaces_every_foreground_phase() {
    for previous_event in [
        "SessionStart",
        "PreToolUse",
        "PermissionRequest",
        "Stop",
        "PreCompact",
    ] {
        let (store, _store_dir) = store();
        let process = test_process();
        let liveness = FakeProcessLookup::with_owner(process.clone());
        liveness.set_alive(process.pid, &process.started_at);
        let (consumers, _consumers_dir) = consumer_store();
        consumers
            .register(&consumer(
                "monitor",
                &["status"],
                Some("http://127.0.0.1:7483/hook"),
            ))
            .unwrap();
        let client = RecordingHttpClient::default();
        let ctx = ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        };
        for (event, input) in [
            (previous_event, r#"{"session_id":"a"}"#),
            ("SessionStart", r#"{"session_id":"b","source":"clear"}"#),
        ] {
            let outcome = ingest(&ctx, Agent::Claude, event, input, process.pid);
            assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
        }
        let sessions = store.sessions_envelope(&liveness);
        assert!(sessions.problems.is_empty());
        assert_eq!(sessions.sessions.len(), 1, "{previous_event}");
        assert_eq!(sessions.sessions[0].session.id, "b");
        assert_eq!(sessions.sessions[0].event, "SessionStart");
        assert_eq!(sessions.sessions[0].phase, Phase::Idle);
        let removals: Vec<_> = client
            .bodies()
            .into_iter()
            .filter(|body| body["running"] == false)
            .collect();
        assert_eq!(removals.len(), 1);
        assert_eq!(removals[0]["session"]["id"], "a");
    }
}

#[test]
fn claude_activity_retires_an_abandoned_startup_in_the_same_process() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "monitor",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };

    // Seed a pre-upgrade record, which has no private lifecycle metadata.
    store
        .record(&normalize_for_test(
            Agent::Claude,
            "SessionStart",
            r#"{"session_id":"startup"}"#,
        ))
        .unwrap();
    let outcome = ingest(
        &ctx,
        Agent::Claude,
        "PermissionRequest",
        r#"{"session_id":"conversation"}"#,
        process.pid,
    );
    assert!(outcome.problem.is_none(), "{:?}", outcome.problem);

    let sessions = StatusStore::open(&root)
        .unwrap()
        .sessions_envelope(&liveness);
    assert!(sessions.problems.is_empty());
    assert_eq!(sessions.sessions.len(), 1);
    assert_eq!(sessions.sessions[0].session.id, "conversation");
    assert_eq!(sessions.sessions[0].phase, Phase::Permission);

    let bodies = client.bodies();
    assert_eq!(bodies.len(), 2);
    let removed = bodies
        .iter()
        .find(|body| body["session"]["id"] == "startup")
        .unwrap();
    assert_eq!(removed["running"], false);
    let current = bodies
        .iter()
        .find(|body| body["session"]["id"] == "conversation")
        .unwrap();
    assert_eq!(current["running"], true);
    assert_eq!(current["phase"], "permission");

    ingest(
        &ctx,
        Agent::Claude,
        "SessionEnd",
        r#"{"session_id":"startup"}"#,
        process.pid,
    );
    assert_eq!(
        store.running(&liveness).unwrap()[0].session.id,
        "conversation"
    );
}

#[test]
fn claude_parallel_conversations_preserve_foreground_startups() {
    for parallel_input in [
        r#"{"session_id":"parallel","source":"fork"}"#,
        r#"{"session_id":"parallel","agent_id":"worker"}"#,
    ] {
        let (root, _root_dir) = temp_home();
        let store = StatusStore::open(&root).unwrap();
        let process = test_process();
        let liveness = FakeProcessLookup::with_owner(process.clone());
        liveness.set_alive(process.pid, &process.started_at);
        let client = RecordingHttpClient::default();
        let ctx = ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: None,
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        };
        for input in [
            r#"{"session_id":"foreground","source":"startup"}"#,
            parallel_input,
        ] {
            let outcome = ingest(&ctx, Agent::Claude, "SessionStart", input, process.pid);
            assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
        }

        let reopened = StatusStore::open(&root).unwrap();
        let ctx = ingest::IngestContext {
            store: &reopened,
            ..ctx
        };
        let outcome = ingest(
            &ctx,
            Agent::Claude,
            "PermissionRequest",
            r#"{"session_id":"parallel"}"#,
            process.pid,
        );
        assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
        let sessions = reopened.running(&liveness).unwrap();
        assert_eq!(sessions.len(), 2);
        assert_eq!(
            sessions
                .iter()
                .find(|s| s.session.id == "foreground")
                .unwrap()
                .event,
            "SessionStart"
        );
        assert_eq!(
            sessions
                .iter()
                .find(|s| s.session.id == "parallel")
                .unwrap()
                .phase,
            Phase::Permission
        );
    }
}

#[test]
fn claude_foreground_activity_preserves_fork_startups() {
    let (store, _store_dir) = store();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: None,
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    for (event, input) in [
        ("SessionStart", r#"{"session_id":"fork","source":"fork"}"#),
        (
            "SessionStart",
            r#"{"session_id":"abandoned","source":"startup"}"#,
        ),
        ("PermissionRequest", r#"{"session_id":"foreground"}"#),
    ] {
        let outcome = ingest(&ctx, Agent::Claude, event, input, process.pid);
        assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
    }
    let mut ids: Vec<_> = store
        .running(&liveness)
        .unwrap()
        .into_iter()
        .map(|s| s.session.id)
        .collect();
    ids.sort();
    assert_eq!(ids, ["foreground", "fork"]);
}

#[test]
fn claude_replacement_preserves_other_bindings() {
    struct OwnerAlive(ProcessIdentity);
    impl ProcessLiveness for OwnerAlive {
        fn process_is_alive(&self, _: &ProcessIdentity) -> bool {
            true
        }
    }
    impl ProcessLookup for OwnerAlive {
        fn owner_of(&self, _: u32, _: Agent) -> Option<ProcessIdentity> {
            Some(self.0.clone())
        }
    }

    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let process = test_process();
    let base = normalize_for_test(
        Agent::Claude,
        "SessionStart",
        r#"{"session_id":"original"}"#,
    );
    let cases = [
        "pid",
        "start",
        "agent",
        "terminal",
        "tmux",
        "remote",
        "unverifiable",
    ];
    let mut expected = Vec::new();
    for (index, case) in cases.into_iter().enumerate() {
        let mut other = base.clone();
        other.binding_id = format!("{index:064x}");
        other.session.id = case.into();
        match case {
            "pid" => other.process.as_mut().unwrap().pid += 1,
            "start" => other.process.as_mut().unwrap().started_at = "2026-09-03T00:00:00Z".into(),
            "agent" => other.agent = Agent::Codex,
            "terminal" => {
                other.terminal = Some(hooklinesinker::protocol::TerminalIdentity {
                    session_id: Some("another-terminal".into()),
                    terminal_type: Some("iterm2".into()),
                    kitty_listen_on: None,
                    kitty_pid: None,
                });
            }
            "tmux" => {
                other.tmux = Some(hooklinesinker::protocol::TmuxIdentity {
                    pane: Some("%2".into()),
                    session_name: Some("work".into()),
                    socket: None,
                });
            }
            "remote" => other.remote_host = Some("remote-host".into()),
            "unverifiable" => other.process = None,
            _ => unreachable!(),
        }
        expected.push(case.to_string());
        store.record(&other).unwrap();
    }
    let liveness = OwnerAlive(process.clone());
    let client = RecordingHttpClient::default();
    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: None,
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "PermissionRequest",
        r#"{"session_id":"current"}"#,
        process.pid,
    );
    assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
    expected.retain(|id| id != "unverifiable");
    expected.push("current".into());
    expected.sort();
    let mut actual: Vec<_> = store
        .running(&liveness)
        .unwrap()
        .into_iter()
        .map(|s| s.session.id)
        .collect();
    actual.sort();
    assert_eq!(actual, expected);
    let unverifiable = cases
        .iter()
        .position(|case| *case == "unverifiable")
        .unwrap();
    assert!(
        root.join(format!("status/{unverifiable:064x}.json"))
            .is_file()
    );
}

struct RenameFixture {
    root: PathBuf,
    store: StatusStore,
    consumers: ConsumerStore,
    client: RecordingHttpClient,
    _store_dir: TempDir,
    _consumers_dir: TempDir,
}

impl RenameFixture {
    fn new() -> Self {
        let (root, store_dir) = temp_home();
        let (consumers, consumers_dir) = consumer_store();
        consumers
            .register(&consumer(
                "juggler",
                &["status"],
                Some("http://127.0.0.1:7483/hook"),
            ))
            .unwrap();
        Self {
            store: StatusStore::open(&root).unwrap(),
            root,
            consumers,
            client: RecordingHttpClient::default(),
            _store_dir: store_dir,
            _consumers_dir: consumers_dir,
        }
    }

    fn ingest_on(&self, host: &str, agent: Agent, event: &str, input: &str) {
        let process = ProcessIdentity {
            host: host.into(),
            ..test_process()
        };
        let liveness = FakeProcessLookup::with_owner(process.clone());
        liveness.set_alive(process.pid, &process.started_at);
        let outcome = ingest(
            &ingest::IngestContext {
                store: &self.store,
                liveness: &liveness,
                consumers: Some(&self.consumers),
                http_client: &self.client,
                now: crate::processes::Timestamp::now(),
            },
            agent,
            event,
            input,
            process.pid,
        );
        assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
    }

    fn record_on(&self, host: &str, binding: u8, session_id: &str, observed_at: &str) {
        let mut event = normalize_for_test(
            Agent::Claude,
            "Stop",
            &format!(r#"{{"session_id":"{session_id}"}}"#),
        );
        event.binding_id = format!("{binding:064x}");
        event.observed_at = observed_at.into();
        event.process.as_mut().unwrap().host = host.into();
        self.store.record(&event).unwrap();
    }

    fn sessions(&self) -> Vec<StatusEvent> {
        self.store.sessions_envelope(&all_alive()).sessions
    }

    fn delivered(&self) -> Vec<(String, String, bool)> {
        self.client
            .bodies()
            .iter()
            .map(|body| {
                (
                    body["bindingId"].as_str().unwrap().to_string(),
                    body["event"].as_str().unwrap().to_string(),
                    body["running"].as_bool().unwrap(),
                )
            })
            .collect()
    }
}

#[test]
fn host_rename_keeps_the_session_binding() {
    let fixture = RenameFixture::new();
    let input = r#"{"session_id":"same"}"#;
    fixture.ingest_on(
        "MacBookPro.fritz.box",
        Agent::Claude,
        "UserPromptSubmit",
        input,
    );
    let binding = fixture.sessions()[0].binding_id.clone();

    fixture.ingest_on("Nielss-MacBook-Pro-2.local", Agent::Claude, "Stop", input);

    let sessions = fixture.sessions();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].binding_id, binding);
    assert_eq!(sessions[0].phase, Phase::Idle);
    assert_eq!(ledger_files(&fixture.root), 1);
    assert_eq!(
        fixture.delivered(),
        [
            (binding.clone(), "UserPromptSubmit".into(), true),
            (binding, "Stop".into(), true),
        ]
    );
}

#[test]
fn host_rename_keeps_running_children_on_the_root() {
    let fixture = RenameFixture::new();
    fixture.ingest_on(
        "MacBookPro.fritz.box",
        Agent::Codex,
        "UserPromptSubmit",
        r#"{"session_id":"a"}"#,
    );
    fixture.ingest_on(
        "MacBookPro.fritz.box",
        Agent::Codex,
        "SubagentStart",
        r#"{"session_id":"a","agent_id":"w"}"#,
    );

    fixture.ingest_on(
        "Nielss-MacBook-Pro-2.local",
        Agent::Codex,
        "Stop",
        r#"{"session_id":"a"}"#,
    );

    let sessions = fixture.sessions();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].phase, Phase::Working);
}

#[test]
fn host_rename_does_not_revive_an_ended_session() {
    let fixture = RenameFixture::new();
    let input = r#"{"session_id":"ended"}"#;
    fixture.ingest_on(
        "MacBookPro.fritz.box",
        Agent::Claude,
        "UserPromptSubmit",
        input,
    );
    fixture.ingest_on("MacBookPro.fritz.box", Agent::Claude, "SessionEnd", input);

    fixture.ingest_on(
        "Nielss-MacBook-Pro-2.local",
        Agent::Claude,
        "PostToolUse",
        input,
    );

    assert_eq!(fixture.sessions(), [] as [StatusEvent; 0]);
    assert_eq!(ledger_files(&fixture.root), 1);
}

#[test]
fn records_left_by_earlier_renames_collapse_into_the_newest() {
    let fixture = RenameFixture::new();
    fixture.record_on("MacBookPro.fritz.box", 1, "same", "2026-09-29T00:00:00Z");
    fixture.record_on(
        "Nielss-MacBook-Pro-2.fritz.box",
        2,
        "same",
        "2026-09-30T00:00:00Z",
    );

    fixture.ingest_on(
        "Nielss-MacBook-Pro-2.local",
        Agent::Claude,
        "UserPromptSubmit",
        r#"{"session_id":"same"}"#,
    );

    let newest = format!("{:064x}", 2);
    let sessions = fixture.sessions();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].binding_id, newest);
    assert_eq!(ledger_files(&fixture.root), 1);
    assert_eq!(
        fixture.delivered(),
        [(newest, "UserPromptSubmit".into(), true)]
    );
}

#[test]
fn a_session_seen_through_another_remote_host_keeps_its_own_record() {
    let fixture = RenameFixture::new();
    let mut remote = normalize_for_test(Agent::Claude, "Stop", r#"{"session_id":"same"}"#);
    remote.binding_id = format!("{:064x}", 1);
    remote.remote_host = Some("alice@build".into());
    fixture.store.record(&remote).unwrap();

    fixture.ingest_on(
        "test-host",
        Agent::Claude,
        "UserPromptSubmit",
        r#"{"session_id":"same"}"#,
    );

    assert_eq!(ledger_files(&fixture.root), 2);
}

#[test]
fn claude_replacement_retires_a_session_recorded_under_a_previous_hostname() {
    let fixture = RenameFixture::new();
    fixture.record_on(
        "MacBookPro.fritz.box",
        1,
        "original",
        "2026-09-29T00:00:00Z",
    );

    fixture.ingest_on(
        "test-host",
        Agent::Claude,
        "PermissionRequest",
        r#"{"session_id":"current"}"#,
    );

    let ids: Vec<_> = fixture
        .sessions()
        .into_iter()
        .map(|status| status.session.id)
        .collect();
    assert_eq!(ids, ["current"]);
}

#[test]
fn claude_replacement_requires_identified_foreground_activity() {
    for (agent, event, input, identified) in [
        (
            Agent::Claude,
            "PermissionRequest",
            r#"{"session_id":""}"#,
            true,
        ),
        (Agent::Claude, "SessionEnd", r#"{"session_id":"new"}"#, true),
        (
            Agent::Codex,
            "PermissionRequest",
            r#"{"session_id":"new"}"#,
            true,
        ),
        (
            Agent::Claude,
            "PermissionRequest",
            r#"{"session_id":"new","agent_id":"worker"}"#,
            true,
        ),
        (
            Agent::Claude,
            "PermissionRequest",
            r#"{"session_id":"new"}"#,
            false,
        ),
    ] {
        let (root, _root_dir) = temp_home();
        let store = StatusStore::open(&root).unwrap();
        let startup =
            normalize_for_test(Agent::Claude, "SessionStart", r#"{"session_id":"startup"}"#);
        store.record(&startup).unwrap();
        let process = test_process();
        let liveness = if identified {
            FakeProcessLookup::with_owner(process.clone())
        } else {
            FakeProcessLookup::new()
        };
        liveness.set_alive(process.pid, &process.started_at);
        let client = RecordingHttpClient::default();
        let outcome = ingest(
            &ingest::IngestContext {
                store: &store,
                liveness: &liveness,
                consumers: None,
                http_client: &client,
                now: crate::processes::Timestamp::now(),
            },
            agent,
            event,
            input,
            process.pid,
        );
        assert!(outcome.problem.is_none(), "{:?}", outcome.problem);
        let preserved: StatusEvent = serde_json::from_slice(
            &std::fs::read(
                root.join("status")
                    .join(format!("{}.json", startup.binding_id)),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(preserved.session.id, "startup");
        assert_eq!(preserved.event, "SessionStart");
        assert!(preserved.running);
    }
}

#[test]
fn retired_claude_hooks_neither_resurrect_the_session_nor_reach_sinks() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "monitor",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    for (event, input) in [
        ("PreToolUse", r#"{"session_id":"a"}"#),
        ("SessionStart", r#"{"session_id":"b","source":"clear"}"#),
        ("PermissionRequest", r#"{"session_id":"b"}"#),
    ] {
        assert!(
            ingest(&ctx, Agent::Claude, event, input, process.pid)
                .problem
                .is_none()
        );
    }
    let reopened = StatusStore::open(&root).unwrap();
    let ctx = ingest::IngestContext {
        store: &reopened,
        ..ctx
    };
    let before = client.bodies();
    for (event, input) in [
        ("SessionEnd", r#"{"session_id":"a"}"#),
        ("SessionStart", r#"{"session_id":"a","source":"startup"}"#),
        ("SessionStart", r#"{"session_id":"a","source":"clear"}"#),
        ("SessionStart", r#"{"session_id":"a","source":"compact"}"#),
        ("PreToolUse", r#"{"session_id":"a"}"#),
        (
            "PermissionRequest",
            r#"{"session_id":"a","agent_id":"worker"}"#,
        ),
        ("Stop", r#"{"session_id":"a"}"#),
    ] {
        assert!(
            ingest(&ctx, Agent::Claude, event, input, process.pid)
                .problem
                .is_none()
        );
    }
    assert_eq!(client.bodies(), before);
    let sessions = reopened.sessions_envelope(&liveness);
    assert!(sessions.problems.is_empty());
    assert_eq!(sessions.sessions.len(), 1);
    assert_eq!(sessions.sessions[0].session.id, "b");
    assert_eq!(sessions.sessions[0].phase, Phase::Permission);
}

#[test]
fn claude_can_explicitly_resume_a_retired_or_forked_conversation() {
    for source in ["startup", "fork"] {
        let (store, _store_dir) = store();
        let process = test_process();
        let liveness = FakeProcessLookup::with_owner(process.clone());
        liveness.set_alive(process.pid, &process.started_at);
        let client = RecordingHttpClient::default();
        let ctx = ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: None,
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        };
        let initial = serde_json::json!({"session_id": "a", "source": source}).to_string();
        for (event, input) in [
            ("SessionStart", initial.as_str()),
            ("SessionStart", r#"{"session_id":"b","source":"clear"}"#),
            ("SessionStart", r#"{"session_id":"a","source":"resume"}"#),
            ("PermissionRequest", r#"{"session_id":"a"}"#),
            ("Stop", r#"{"session_id":"b"}"#),
        ] {
            assert!(
                ingest(&ctx, Agent::Claude, event, input, process.pid)
                    .problem
                    .is_none()
            );
        }
        let sessions = store.running(&liveness).unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].session.id, "a");
        assert_eq!(sessions[0].phase, Phase::Permission);
    }
}

#[test]
fn claude_end_retains_a_guard_until_process_exit_without_duplicate_removals() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "monitor",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    for event in ["SessionStart", "SessionEnd"] {
        assert!(
            ingest(
                &ctx,
                Agent::Claude,
                event,
                r#"{"session_id":"a"}"#,
                process.pid
            )
            .problem
            .is_none()
        );
    }
    let before = client.bodies();
    assert_eq!(before.len(), 2);
    assert_eq!(before[1]["event"], "SessionEnd");
    assert_eq!(before[1]["running"], false);
    assert_eq!(
        store.running(&liveness).unwrap(),
        [] as [crate::protocol::StatusEvent; 0]
    );
    assert!(
        ingest(
            &ctx,
            Agent::Claude,
            "Stop",
            r#"{"session_id":"a"}"#,
            process.pid
        )
        .problem
        .is_none()
    );
    assert_eq!(client.bodies(), before);
    assert_eq!(ledger_files(&root), 1);
    liveness.set_dead(process.pid);
    assert_eq!(store.dead_records(&liveness).unwrap(), 0);
    assert_eq!(ledger_files(&root), 1);
    // An event outside Claude's vocabulary is reported, and still drives the sweep.
    let outcome = ingest(&ctx, Agent::Claude, "Unknown", "{}", process.pid);
    assert!(
        outcome
            .problem
            .unwrap()
            .contains("unrecognized claude event")
    );
    assert_eq!(client.bodies(), before);
    assert_eq!(ledger_files(&root), 0);
}

#[test]
fn claude_subagent_hooks_do_not_change_the_parent_binding_to_parallel() {
    let (store, _store_dir) = store();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: None,
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    for (event, input) in [
        ("SessionStart", r#"{"session_id":"a","source":"startup"}"#),
        ("PreToolUse", r#"{"session_id":"a","agent_id":"worker"}"#),
        ("SessionStart", r#"{"session_id":"b","source":"clear"}"#),
    ] {
        assert!(
            ingest(&ctx, Agent::Claude, event, input, process.pid)
                .problem
                .is_none()
        );
    }
    let sessions = store.running(&liveness).unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session.id, "b");
}

#[test]
fn failed_claude_status_write_preserves_the_startup() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let startup = normalize_for_test(Agent::Claude, "SessionStart", r#"{"session_id":"startup"}"#);
    let current = normalize_for_test(
        Agent::Claude,
        "PermissionRequest",
        r#"{"session_id":"current"}"#,
    );
    store.record(&startup).unwrap();
    std::fs::create_dir(
        root.join("status")
            .join(format!("{}.json", current.binding_id)),
    )
    .unwrap();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let client = RecordingHttpClient::default();
    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: None,
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "PermissionRequest",
        r#"{"session_id":"current"}"#,
        process.pid,
    );
    assert!(outcome.problem.is_some());
    let sessions = store.sessions_envelope(&liveness);
    assert_eq!(sessions.sessions.len(), 1);
    assert_eq!(sessions.sessions[0].session.id, "startup");
    assert!(sessions.sessions[0].running);
}

#[test]
fn a_dead_binding_swept_during_an_unrelated_ingest_produces_a_running_false_post() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();

    let dying_process = ProcessIdentity {
        pid: 710,
        started_at: "71".into(),
        host: "host-a".into(),
    };
    let dying_liveness = FakeProcessLookup::with_owner(dying_process);
    dying_liveness.set_alive(710, "71");
    ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &dying_liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "SessionStart",
        r#"{"session_id":"dying-session"}"#,
        710,
    );
    assert_eq!(client.urls().len(), 1);

    let other_process = ProcessIdentity {
        pid: 711,
        started_at: "72".into(),
        host: "host-a".into(),
    };
    let other_liveness = FakeProcessLookup::with_owner(other_process);
    other_liveness.set_alive(711, "72");
    // Omitting pid 710 makes the unrelated ingest sweep it as dead.

    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &other_liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Codex,
        "SessionStart",
        r#"{"session_id":"other-session"}"#,
        711,
    );
    assert!(outcome.problem.is_none());

    let bodies = client.bodies();
    assert_eq!(bodies.len(), 3);
    let swept_body = bodies
        .iter()
        .find(|b| b["session"]["id"] == "dying-session" && b["event"] == "swept")
        .expect("expected a synthetic swept POST for the dead binding");
    assert_eq!(swept_body["running"], false);
    assert_eq!(swept_body["bindingId"], bodies[0]["bindingId"]);
    let (started, unrelated, swept) = (
        &bodies[0]["revision"],
        &bodies[1]["revision"],
        &swept_body["revision"],
    );
    assert_eq!(swept["ledgerId"], started["ledgerId"]);
    assert_eq!(swept["ledgerId"], unrelated["ledgerId"]);
    assert!(started["sequence"].as_u64().unwrap() < unrelated["sequence"].as_u64().unwrap());
    assert!(unrelated["sequence"].as_u64().unwrap() < swept["sequence"].as_u64().unwrap());
}

#[test]
fn a_read_between_the_kill_and_the_next_ingest_still_lets_the_sweep_fan_out() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();

    let dying_process = ProcessIdentity {
        pid: 730,
        started_at: "75".into(),
        host: "host-a".into(),
    };
    let dying_liveness = FakeProcessLookup::with_owner(dying_process);
    dying_liveness.set_alive(730, "75");
    ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &dying_liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "SessionStart",
        r#"{"session_id":"killed-session"}"#,
        730,
    );

    let other_process = ProcessIdentity {
        pid: 731,
        started_at: "76".into(),
        host: "host-a".into(),
    };
    let other_liveness = FakeProcessLookup::with_owner(other_process);
    other_liveness.set_alive(731, "76");
    // Read-only polls must leave dead bindings for the next ingest sweep.
    let envelope = store.sessions_envelope(&other_liveness);
    assert_eq!(envelope.sessions, [] as [crate::protocol::StatusEvent; 0]);
    assert_eq!(store.dead_records(&other_liveness).unwrap(), 1);
    assert_eq!(ledger_files(&root), 1);

    ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &other_liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Codex,
        "SessionStart",
        r#"{"session_id":"surviving-session"}"#,
        731,
    );

    let swept_body = client
        .bodies()
        .into_iter()
        .find(|b| b["session"]["id"] == "killed-session" && b["event"] == "swept")
        .expect("the poll must not swallow the swept binding's running:false fan-out");
    assert_eq!(swept_body["running"], false);
}

#[test]
fn an_event_without_a_session_id_reaches_sinks_but_never_the_ledger() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();
    let liveness = FakeProcessLookup::with_owner(ProcessIdentity {
        pid: 740,
        started_at: "77".into(),
        host: "host-a".into(),
    });
    liveness.set_alive(740, "77");
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };

    let outcome = ingest(&ctx, Agent::Opencode, "session.created", "{}", 740);

    assert!(outcome.problem.is_none());
    let bodies = client.bodies();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["session"]["id"], "");
    assert_eq!(bodies[0]["running"], true);
    assert!(bodies[0].get("revision").is_none());
    assert_eq!(ledger_files(&root), 0);
    assert_eq!(
        store.sessions_envelope(&liveness).sessions,
        [] as [crate::protocol::StatusEvent; 0]
    );

    ingest(
        &ctx,
        Agent::Opencode,
        "session.status.busy",
        r#"{"session_id":"oc-1"}"#,
        740,
    );

    assert_eq!(ledger_files(&root), 1);
    let sessions = store.sessions_envelope(&liveness).sessions;
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session.id, "oc-1");
}

#[test]
fn every_agent_drops_an_empty_session_id_from_the_ledger() {
    let cases = [
        (Agent::Claude, "SessionStart"),
        (Agent::Codex, "SessionStart"),
        (Agent::Opencode, "session.created"),
        (Agent::Pi, "session_start"),
        (Agent::Droid, "SessionStart"),
        (Agent::Qwen, "SessionStart"),
        (Agent::Kimi, "SessionStart"),
    ];
    for (agent, event) in cases {
        let (root, _root_dir) = temp_home();
        let store = StatusStore::open(root.clone()).unwrap();
        let liveness = FakeProcessLookup::with_owner(ProcessIdentity {
            pid: 750,
            started_at: "78".into(),
            host: "host-a".into(),
        });
        liveness.set_alive(750, "78");

        ingest(
            &ingest::IngestContext {
                store: &store,
                liveness: &liveness,
                consumers: None,
                http_client: &RecordingHttpClient::default(),
                now: crate::processes::Timestamp::now(),
            },
            agent,
            event,
            r#"{"session_id":""}"#,
            750,
        );

        assert_eq!(ledger_files(&root), 0, "{agent:?} {event}");
    }
}

#[test]
fn a_sink_failure_during_sweep_fan_out_is_reported_without_disturbing_the_ledger() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();

    let dying_process = ProcessIdentity {
        pid: 720,
        started_at: "73".into(),
        host: "host-a".into(),
    };
    let dying_liveness = FakeProcessLookup::with_owner(dying_process);
    dying_liveness.set_alive(720, "73");
    ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &dying_liveness,
            consumers: Some(&consumers),
            http_client: &SweptFailingHttpClient,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Claude,
        "SessionStart",
        r#"{"session_id":"failing-sink-session"}"#,
        720,
    );

    let other_process = ProcessIdentity {
        pid: 721,
        started_at: "74".into(),
        host: "host-a".into(),
    };
    let other_liveness = FakeProcessLookup::with_owner(other_process);
    other_liveness.set_alive(721, "74");

    let outcome = ingest(
        &ingest::IngestContext {
            store: &store,
            liveness: &other_liveness,
            consumers: Some(&consumers),
            http_client: &SweptFailingHttpClient,
            now: crate::processes::Timestamp::now(),
        },
        Agent::Codex,
        "SessionStart",
        r#"{"session_id":"other-session-2"}"#,
        721,
    );

    // Sink failures reach stderr so a human running ingest by hand sees them; the exit-0
    // contract is unaffected and is pinned by the CLI suite.
    assert!(
        outcome
            .problem
            .as_deref()
            .is_some_and(|problem| problem.contains("sink juggler failed")),
        "expected the sink failure to be reported, got {:?}",
        outcome.problem
    );
    let remaining = store.running(&other_liveness).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].session.id, "other-session-2");

    let problems = store.health_problems().unwrap();
    assert!(
        problems
            .iter()
            .any(|p| p.message.starts_with("sink juggler failed"))
    );
}

fn at(seconds: u64) -> crate::processes::Timestamp {
    crate::processes::Timestamp::parse("2026-12-11T00:00:00Z")
        .unwrap()
        .after_seconds(seconds)
}

fn ingest_with_sink(
    store: &StatusStore,
    consumers: &ConsumerStore,
    client: &dyn HttpClient,
    pid: u32,
    now: crate::processes::Timestamp,
) -> ingest::IngestOutcome {
    let process = ProcessIdentity {
        pid,
        started_at: "75".into(),
        host: "host-a".into(),
    };
    let liveness = FakeProcessLookup::with_owner(process);
    liveness.set_alive(pid, "75");
    ingest(
        &ingest::IngestContext {
            store,
            liveness: &liveness,
            consumers: Some(consumers),
            http_client: client,
            now,
        },
        Agent::Claude,
        "SessionStart",
        &format!(r#"{{"session_id":"sink-session-{pid}"}}"#),
        pid,
    )
}

fn juggler_with_sink() -> (ConsumerStore, TempDir) {
    let (consumers, dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    (consumers, dir)
}

fn failing_client() -> CountingHttpClient {
    let client = CountingHttpClient::default();
    client.fail.store(true, Ordering::Relaxed);
    client
}

fn sent_events(client: &CountingHttpClient) -> Vec<String> {
    client.events.lock().unwrap().clone()
}

#[test]
fn concurrent_sink_failures_both_persist() {
    use std::time::Duration;

    struct LoopbackClient(ureq::Agent);

    impl HttpClient for LoopbackClient {
        fn post_json(&self, url: &str, body: &[u8], _: Duration) -> Result<u16, String> {
            self.0
                .post(url)
                .header("Content-Type", "application/json")
                .send(body)
                .map(|response| response.status().as_u16())
                .map_err(|error| error.to_string())
        }
    }

    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    let listener = loopback::listen();
    let sink = format!("http://{}/hook", listener.local_addr().unwrap());
    consumers
        .register(&consumer("juggler", &["status"], Some(&sink)))
        .unwrap();
    // Both requests must reach the fixture before either receives a response.
    let client = LoopbackClient(
        ureq::Agent::config_builder()
            .proxy(None)
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(12)))
            .build()
            .into(),
    );

    std::thread::scope(|scope| {
        let first = scope.spawn(|| ingest_with_sink(&store, &consumers, &client, 773, at(0)));
        let second = scope.spawn(|| ingest_with_sink(&store, &consumers, &client, 774, at(0)));
        let (first_request, first_event) = loopback::accept_sink_request(&listener);
        let (second_request, second_event) = loopback::accept_sink_request(&listener);
        loopback::reject_sink_request(first_request);
        loopback::reject_sink_request(second_request);
        let mut ids = [
            first_event["session"]["id"].as_str().unwrap(),
            second_event["session"]["id"].as_str().unwrap(),
        ];
        ids.sort_unstable();
        assert_eq!(ids, ["sink-session-773", "sink-session-774"]);
        for ingest in [first, second] {
            let outcome = ingest.join().unwrap();
            assert_eq!(
                outcome.problem.as_deref(),
                Some("sink juggler failed: sink responded with status 503")
            );
        }
    });

    let states = store.sink_states().unwrap();
    let state = &states["juggler"];
    assert_eq!(state.failures, 2, "{state:?}");
    assert_eq!(state.retry_after, Some(at(20)));
}

#[test]
fn an_unreachable_sink_is_skipped_until_its_backoff_expires() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    let client = failing_client();

    let first = ingest_with_sink(&store, &consumers, &client, 730, at(0));
    let skipped = ingest_with_sink(&store, &consumers, &client, 730, at(5));

    assert_eq!(client.calls.load(Ordering::Relaxed), 1);
    assert!(
        first
            .problem
            .is_some_and(|p| p.contains("sink juggler failed"))
    );
    assert_eq!(skipped.problem, None);
    let state = store.sink_states().unwrap()["juggler"].clone();
    assert_eq!(
        (state.failures, state.retry_after, state.last_error.as_str()),
        (1, Some(at(10)), "timeout: receive response")
    );

    client.fail.store(false, Ordering::Relaxed);
    ingest_with_sink(&store, &consumers, &client, 730, at(11));

    assert_eq!(client.calls.load(Ordering::Relaxed), 2);
    let recovered = &store.sink_states().unwrap()["juggler"];
    assert!(!recovered.is_failing());
    assert_eq!(recovered.last_error, "timeout: receive response");
}

#[test]
fn a_failed_forward_skips_the_swept_events_of_the_same_hook() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    ingest_with_sink(
        &store,
        &consumers,
        &CountingHttpClient::default(),
        740,
        at(0),
    );
    let client = failing_client();

    ingest_with_sink(&store, &consumers, &client, 741, at(1));

    assert_eq!(sent_events(&client), ["SessionStart"]);
    assert_eq!(store.sink_states().unwrap()["juggler"].failures, 1);
}

#[test]
fn a_swept_event_is_still_attempted_while_its_sink_backs_off() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    ingest_with_sink(&store, &consumers, &failing_client(), 750, at(0));
    let client = CountingHttpClient::default();

    ingest_with_sink(&store, &consumers, &client, 751, at(2));

    assert_eq!(sent_events(&client), ["swept"]);
    assert!(!store.sink_states().unwrap()["juggler"].is_failing());
}

#[test]
fn a_swept_failure_after_a_successful_retry_starts_a_new_backoff() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    ingest_with_sink(&store, &consumers, &failing_client(), 750, at(0));

    ingest_with_sink(&store, &consumers, &SweptFailingHttpClient, 751, at(11));

    let state = &store.sink_states().unwrap()["juggler"];
    assert_eq!(state.failures, 1);
    assert_eq!(state.failing_since, Some(at(11)));
    assert_eq!(state.retry_after, Some(at(21)));
    assert_eq!(state.last_error, "connection refused");
}

#[test]
fn only_one_hook_claims_a_due_retry() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    ingest_with_sink(&store, &consumers, &failing_client(), 760, at(0));
    let registered = consumers.snapshot().unwrap().registrations;
    let sink = "http://127.0.0.1:7483/hook";

    let claimant = store.claim_sink_retries(&registered, at(10), None).unwrap();
    let concurrent = store.claim_sink_retries(&registered, at(10), None).unwrap();

    assert_eq!(
        [
            hooklinesinker::sinks::sink_backing_off(claimant.get("juggler"), sink, at(10)),
            hooklinesinker::sinks::sink_backing_off(concurrent.get("juggler"), sink, at(10)),
        ],
        [false, true]
    );
}

#[test]
fn sink_updates_keep_the_states_they_do_not_touch() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    ingest_with_sink(&store, &consumers, &failing_client(), 770, at(0));
    let before = store.sink_states().unwrap();
    consumers
        .register(&consumer(
            "other",
            &["status"],
            Some("http://127.0.0.1:9000/hook"),
        ))
        .unwrap();
    let snapshot = consumers.snapshot().unwrap();
    let other = snapshot
        .registrations
        .iter()
        .find(|registration| registration.consumer.name == "other")
        .unwrap();
    store
        .record_sink_outcomes(std::iter::once((other, Err("refused"))), at(1), None)
        .unwrap();

    let states = store.sink_states().unwrap();
    assert_eq!(states["juggler"], before["juggler"]);
    store.forget_sink_state("juggler").unwrap();
    assert_eq!(
        store.sink_states().unwrap(),
        hooklinesinker::sinks::SinkStates::from([("other".to_string(), states["other"].clone())])
    );
}

struct CallbackHttpClient<F>(F);

impl<F: Fn(&str) -> u16> HttpClient for CallbackHttpClient<F> {
    fn post_json(&self, url: &str, _: &[u8], _: std::time::Duration) -> Result<u16, String> {
        Ok((self.0)(url))
    }
}

#[test]
fn sink_recovery_and_failure_follow_persistence_order() {
    for (response, expected_failures) in [(204, 0), (503, 1)] {
        let (store, _store_dir) = store();
        let (consumers, _consumers_dir) = juggler_with_sink();
        let pending = CallbackHttpClient(|_: &str| {
            ingest_with_sink(&store, &consumers, &failing_client(), 771, at(1));
            assert_eq!(store.sink_states().unwrap()["juggler"].failures, 1);
            if response == 503 {
                ingest_with_sink(
                    &store,
                    &consumers,
                    &CountingHttpClient::default(),
                    771,
                    at(11),
                );
                assert_eq!(store.sink_states().unwrap()["juggler"].failures, 0);
            }
            response
        });

        ingest_with_sink(&store, &consumers, &pending, 771, at(11));

        let state = &store.sink_states().unwrap()["juggler"];
        assert_eq!(state.failures, expected_failures);
        assert_eq!(state.retry_after, (expected_failures == 1).then(|| at(21)));
        assert_eq!(
            state.last_error,
            if response == 204 {
                "timeout: receive response"
            } else {
                "sink responded with status 503"
            }
        );
    }
}

#[test]
fn a_pending_outcome_keeps_the_retry_state_of_a_new_registration() {
    let old_sink = "http://127.0.0.1:7483/hook";
    for new_sink in [old_sink, "http://127.0.0.1:9000/hook"] {
        let (root, _root_dir) = temp_home();
        let consumers = ConsumerStore::open(&root).unwrap();
        let store = StatusStore::open(&root).unwrap();
        consumers
            .register(&consumer("juggler", &["status"], Some(old_sink)))
            .unwrap();
        let pending = CallbackHttpClient(|url: &str| {
            assert_eq!(url, old_sink);
            consumers
                .register(&consumer("juggler", &["status"], Some(new_sink)))
                .unwrap();
            ingest_with_sink(&store, &consumers, &failing_client(), 772, at(1));
            503
        });

        ingest_with_sink(&store, &consumers, &pending, 772, at(0));

        let state = &store.sink_states().unwrap()["juggler"];
        assert_eq!(state.sink, new_sink);
        assert_eq!(state.failures, 1);
        assert_eq!(state.last_error, "timeout: receive response");
    }
}

#[test]
fn a_corrupt_sink_state_file_still_delivers_and_is_reported() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    std::fs::write(root.join("sinks.json"), "{").unwrap();
    let (consumers, _consumers_dir) = juggler_with_sink();
    let client = CountingHttpClient::default();

    let outcome = ingest_with_sink(&store, &consumers, &client, 780, at(0));

    assert_eq!(sent_events(&client), ["SessionStart"]);
    assert!(
        outcome
            .problem
            .is_some_and(|p| p.contains("failed to read sink states")),
    );
    let envelope = store.sessions_envelope(&all_alive());
    assert!(envelope.problems.is_empty(), "{:?}", envelope.problems);
}

#[test]
fn sessions_report_no_sink_failures_while_the_health_log_keeps_them() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    ingest_with_sink(&store, &consumers, &failing_client(), 790, at(0));

    let envelope = store.sessions_envelope(&FakeProcessLookup::new());

    assert!(
        store
            .health_problems()
            .unwrap()
            .iter()
            .any(HealthProblem::is_sink_failure)
    );
    assert_eq!(
        envelope
            .problems
            .iter()
            .map(|p| p.message.as_str())
            .collect::<Vec<_>>(),
        Vec::<&str>::new()
    );
}

// Adapter stdin excludes navigation metadata; normalization must gather it from the hook environment.

#[test]
fn opencode_adapter_stdin_shape_normalizes_with_its_explicit_cwd() {
    let native = r#"{"session_id":"opencode-session","cwd":"/tmp/opencode-project"}"#;
    let event = normalize(
        Agent::Opencode,
        "session.status.busy",
        native,
        &test_environment(),
        Some(test_process()),
    )
    .unwrap()
    .into_event()
    .unwrap();
    assert_eq!(event.phase, Phase::Working);
    assert_eq!(event.session.id, "opencode-session");
    assert_eq!(event.session.cwd, "/tmp/opencode-project");
}

#[test]
fn opencode_v2_delivered_turns_agree_in_polling_and_the_sink() {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = juggler_with_sink();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let env = environment::gather_environment(
        &FakeEnvSource::new()
            .with_var("ITERM_SESSION_ID", "server-launch-tab")
            .with_var("TMUX_PANE", "%42"),
        "/server".into(),
    );
    let native = r#"{"session_id":"root","cwd":"/work/repo","server_managed":true,"phase":"idle"}"#;
    let steps = [
        ("session.created", Phase::Idle, 0),
        ("session.status.busy", Phase::Working, 0),
        ("session.inbox.delivered", Phase::Working, 1),
        ("session.status.busy", Phase::Working, 1),
        ("permission.asked", Phase::Permission, 1),
        ("tui.session.select", Phase::Permission, 1),
        ("session.inbox.delivered", Phase::Permission, 2),
        ("session.status.busy", Phase::Working, 2),
        ("session.compaction.started", Phase::Compacting, 2),
        ("session.idle", Phase::Idle, 2),
    ];
    for (index, (event, phase, turns)) in steps.into_iter().enumerate() {
        ingest::handle_ingest(&ctx, Agent::Opencode, event, native, &env, 1);
        let sessions = store.sessions_envelope(&liveness).sessions;
        let [status] = sessions.as_slice() else {
            panic!("expected exactly one session after {event}: {sessions:?}");
        };
        assert_eq!(status.phase, phase, "{event}");
        assert_eq!(status.activity.turns, turns, "{event}");
        assert_eq!(status.session.cwd, "/work/repo");
        assert_eq!(status.process.as_ref(), Some(&process));
        assert_eq!((&status.terminal, &status.tmux), (&None, &None));
        assert_eq!(
            client.bodies()[index],
            serde_json::to_value(status).unwrap()
        );
    }

    ingest::handle_ingest(&ctx, Agent::Opencode, "session.deleted", native, &env, 1);
    assert_eq!(
        store.sessions_envelope(&liveness).sessions,
        [] as [StatusEvent; 0]
    );
    assert_eq!(client.bodies()[steps.len()]["running"], false);

    let legacy = normalize(
        Agent::Opencode,
        "session.status.busy",
        r#"{"session_id":"legacy","cwd":"/work/repo"}"#,
        &env,
        Some(process),
    )
    .unwrap()
    .into_event()
    .unwrap();
    assert_eq!(
        legacy.terminal.unwrap().session_id.as_deref(),
        Some("server-launch-tab")
    );
    assert_eq!(legacy.tmux.unwrap().pane.as_deref(), Some("%42"));
}

#[test]
fn opencode_adapter_synthetic_session_created_has_no_session_id_yet() {
    let result = normalized_for_test(Agent::Opencode, "session.created", "{}");
    let Normalized::ForwardOnly(event) = result else {
        panic!("an event without a session id must never be recordable");
    };
    assert_eq!(event.phase, Phase::Idle);
    assert_eq!(event.session.id, "");
}

#[test]
fn pi_adapter_stdin_shape_omits_cwd_and_falls_back_to_the_hook_environment() {
    let native = r#"{"session_id":"pi-session"}"#;
    let event = normalize(
        Agent::Pi,
        "agent_start",
        native,
        &test_environment(),
        Some(test_process()),
    )
    .unwrap()
    .into_event()
    .unwrap();
    assert_eq!(event.phase, Phase::Working);
    assert_eq!(event.session.id, "pi-session");
    assert_eq!(event.session.cwd, test_environment().cwd);
}

fn fake_candidate_binary(base: &std::path::Path, version: &str) -> PathBuf {
    let path = base
        .join("candidate-src")
        .join(format!("hooklinesinker-{version}"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, format!("candidate {version}")).unwrap();
    path
}

fn hook_manager_at(base: &std::path::Path, binary_path: PathBuf) -> HookManager {
    HookManager::new(HookRoots {
        claude_dir: base.join("claude"),
        codex_dir: base.join("codex"),
        opencode_config_dir: base.join("opencode"),
        kilo_config_dir: base.join("kilo"),
        pi_agent_dir: base.join("pi"),
        factory_dir: base.join("factory"),
        qwen_config_dir: base.join("qwen"),
        kimi_code_dir: base.join("kimi-code"),
        goose_root: base.join("goose"),
        copilot_home: base.join("copilot"),
        binary_path,
        home: base.join("home"),
    })
}

#[test]
fn two_consumers_share_one_activation_and_both_still_receive_sink_fanout() {
    let (base, _base_dir) = temp_home();
    let install = Installer::open(InstallRoots {
        data: base.join("data"),
        state: base.join("state"),
    })
    .unwrap();
    let (consumers, _consumers_dir) = consumer_store();

    let installed = install
        .install_candidate(&Candidate {
            version: SemVer::parse("0.1.0").unwrap(),
            protocol_major: PROTOCOL_VERSION,
            binary_path: fake_candidate_binary(&base, "0.1.0"),
        })
        .unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();

    let installed_again = install
        .install_candidate(&Candidate {
            version: SemVer::parse("0.1.0").unwrap(),
            protocol_major: PROTOCOL_VERSION,
            binary_path: fake_candidate_binary(&base, "0.1.0"),
        })
        .unwrap();
    consumers
        .register(&consumer("ringleader", &["status"], None))
        .unwrap();

    assert_eq!(installed.active_version, installed_again.active_version);
    assert_eq!(
        consumers
            .requested_capabilities(Capability::Status)
            .unwrap()
            .len(),
        2
    );

    let client = RecordingHttpClient::default();
    let status_consumers = consumers
        .requested_capabilities(Capability::Status)
        .unwrap();
    SinkFanout::new(&client).send(&status_event(), &status_consumers);
    assert_eq!(client.urls(), ["http://127.0.0.1:7483/hook"]);
}

#[test]
fn last_consumer_uninstall_removes_installed_claude_hooks_and_the_active_symlink() {
    let (base, _base_dir) = temp_home();
    let install = Installer::open(InstallRoots {
        data: base.join("data"),
        state: base.join("state"),
    })
    .unwrap();
    let (consumers, _consumers_dir) = consumer_store();
    let hooks = hook_manager_at(&base, install.active_executable().unwrap().path);

    install
        .install_candidate(&Candidate {
            version: SemVer::parse("0.1.0").unwrap(),
            protocol_major: PROTOCOL_VERSION,
            binary_path: fake_candidate_binary(&base, "0.1.0"),
        })
        .unwrap();
    consumers
        .register(&consumer("juggler", &["status"], None))
        .unwrap();
    hooks.install(Agent::Claude).unwrap();
    assert!(base.join("claude/settings.json").exists());

    let outcome = install
        .uninstall_consumer(&consumers, &hooks, "juggler")
        .unwrap();
    assert!(outcome.was_last_consumer);
    assert_eq!(
        hooks.status(Agent::Claude).unwrap().state,
        HookState::Missing
    );
    assert!(!install.private_binary_path().exists());
    assert!(
        base.join("data/versions/0.1.0/hooklinesinker").exists(),
        "version directories must survive last-consumer cleanup"
    );
}

#[test]
fn sessions_snapshot_retains_valid_records_and_reports_damaged_ones() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    store.record(&status("valid", 700, 70)).unwrap();
    std::fs::write(root.join("status/broken.json"), "{").unwrap();
    std::fs::create_dir(root.join("status/unreadable.json")).unwrap();
    std::fs::write(root.join("health.json"), "{").unwrap();
    let envelope = store.sessions_envelope(&all_alive());
    assert_eq!(envelope.sessions.len(), 1);
    assert_eq!(envelope.sessions[0].session.id, "valid");
    assert_eq!(envelope.problems.len(), 3);
    for file in ["broken.json", "unreadable.json", "health.json"] {
        assert!(
            envelope.problems.iter().any(|p| p.message.contains(file)),
            "missing {file}"
        );
    }
    assert_eq!(
        store.health_problems().unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(
        std::fs::read_to_string(root.join("health.json")).unwrap(),
        "{"
    );
}

#[test]
fn partial_sweep_failure_still_delivers_successful_removals() {
    use std::cell::Cell;
    struct FailingUnlink {
        paths: HashMap<u32, PathBuf>,
        checks: Cell<usize>,
        failed_pid: Cell<Option<u32>>,
    }
    impl ProcessLookup for FailingUnlink {
        fn owner_of(&self, _: u32, _: Agent) -> Option<ProcessIdentity> {
            None
        }
    }
    impl ProcessLiveness for FailingUnlink {
        fn process_is_alive(&self, identity: &ProcessIdentity) -> bool {
            let check = self.checks.get();
            self.checks.set(check + 1);
            if check == 1 {
                let path = &self.paths[&identity.pid];
                std::fs::rename(path, path.with_extension("saved")).unwrap();
                std::fs::create_dir(path).unwrap();
                self.failed_pid.set(Some(identity.pid));
            }
            false
        }
    }
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    let mut paths = HashMap::new();
    for pid in 800..803 {
        let event = status("partial-sweep", pid, 80);
        paths.insert(
            pid,
            root.join("status")
                .join(format!("{}.json", event.binding_id)),
        );
        store.record(&event).unwrap();
    }
    let liveness = FailingUnlink {
        paths,
        checks: Cell::new(0),
        failed_pid: Cell::new(None),
    };
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "sink",
            &["status"],
            Some("http://localhost/hook"),
        ))
        .unwrap();
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let outcome = ingest(&ctx, Agent::Claude, "ignored", "{}", 999);
    assert!(
        outcome
            .problem
            .unwrap()
            .contains("failed to remove status record")
    );
    let problems = store.health_problems().unwrap();
    assert_eq!(problems.len(), 2);
    assert!(
        problems
            .iter()
            .any(|p| p.message.contains("unrecognized claude event"))
    );
    let bodies = client.bodies();
    assert_eq!(bodies.len(), 2);
    let mut delivered: Vec<_> = bodies
        .iter()
        .map(|event| event["process"]["pid"].as_u64().unwrap())
        .collect();
    delivered.sort_unstable();
    let expected: Vec<_> = (800..803)
        .filter(|pid| Some(*pid) != liveness.failed_pid.get())
        .map(u64::from)
        .collect();
    assert_eq!(delivered, expected);
    for event in &bodies {
        assert_eq!(event["running"], false);
        assert_eq!(event["event"], "swept");
    }
    assert_eq!(ledger_files(&root), 1);
}

#[test]
fn damaged_consumer_record_reports_sink_health_while_valid_sink_receives_event() {
    let (root, _root_dir) = temp_home();
    let consumers = ConsumerStore::open(root.clone()).unwrap();
    consumers
        .register(&consumer(
            "sink",
            &["status"],
            Some("http://localhost/hook"),
        ))
        .unwrap();
    std::fs::write(root.join("consumers/broken.json"), "{").unwrap();
    let (store, _store_dir) = store();
    let liveness = all_alive();
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    ingest(
        &ctx,
        Agent::Claude,
        "Stop",
        r#"{"session_id":"valid"}"#,
        999,
    );
    assert_eq!(client.bodies().len(), 1);
    assert_eq!(client.bodies()[0]["phase"], "idle");
    assert!(
        store.health_problems().unwrap()[0]
            .message
            .contains("broken.json")
    );
    let envelope = store.sessions_envelope(&liveness);
    assert!(envelope.problems.is_empty(), "{:?}", envelope.problems);
}

#[test]
fn an_identical_repeated_problem_refreshes_its_entry_instead_of_evicting_others() {
    let (store, _store_dir) = store();
    store
        .record_health(HealthProblem::new(
            HealthKind::Ingest {
                agent: None,
                event: None,
                failure: None,
            },
            "a recurring fault",
        ))
        .unwrap();
    store
        .record_health(HealthProblem::new(HealthKind::Other, "something else"))
        .unwrap();
    for _ in 0..80 {
        store
            .record_health(HealthProblem::new(
                HealthKind::Ingest {
                    agent: None,
                    event: None,
                    failure: None,
                },
                "a recurring fault",
            ))
            .unwrap();
    }

    let problems = store.health_problems().unwrap();
    let messages: Vec<&str> = problems.iter().map(|p| p.message.as_str()).collect();
    assert_eq!(messages, ["something else", "a recurring fault"]);
}

#[test]
fn the_same_message_under_a_different_kind_is_a_separate_problem() {
    let (store, _store_dir) = store();
    store
        .record_health(HealthProblem::new(
            HealthKind::Ingest {
                agent: None,
                event: None,
                failure: None,
            },
            "same words",
        ))
        .unwrap();
    store
        .record_health(HealthProblem::new(HealthKind::Sweep, "same words"))
        .unwrap();
    assert_eq!(store.health_problems().unwrap().len(), 2);

    let envelope = store.sessions_envelope(&all_alive());
    let kinds: Vec<_> = envelope.problems.into_iter().map(|p| p.kind).collect();
    assert_eq!(kinds, [HealthKind::Sweep]);
}

#[test]
fn health_history_keeps_only_the_newest_fifty_problems() {
    let (store, _store_dir) = store();
    for index in 0..51 {
        store
            .record_health(HealthProblem::new(
                HealthKind::Other,
                format!("problem-{index:02}"),
            ))
            .unwrap();
    }

    let problems = store.health_problems().unwrap();
    assert_eq!(problems.len(), 50);
    assert_eq!(problems.first().unwrap().message, "problem-01");
    assert_eq!(problems.last().unwrap().message, "problem-50");
}

#[test]
fn a_sink_failure_is_classified_by_kind_not_by_its_message_wording() {
    let (store, _store_dir) = store();
    store
        .record_health(HealthProblem::new(
            HealthKind::Sink {
                consumer: "juggler".into(),
            },
            "anything at all",
        ))
        .unwrap();
    store
        .record_health(HealthProblem::new(
            HealthKind::Ingest {
                agent: None,
                event: None,
                failure: None,
            },
            "sink juggler failed: a message that only looks like one",
        ))
        .unwrap();

    let problems = store.health_problems().unwrap();
    let sink: Vec<&str> = problems
        .iter()
        .filter(|p| p.is_sink_failure())
        .map(|p| p.message.as_str())
        .collect();
    assert_eq!(sink, ["anything at all"]);
}

#[test]
fn a_malformed_health_timestamp_is_reported_instead_of_replaying_as_current() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(root.clone()).unwrap();
    std::fs::write(
        root.join("health.json"),
        r#"[{"observedAt":"not a timestamp","message":"ancient fault"}]"#,
    )
    .unwrap();

    assert_eq!(
        store.health_problems().unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    let envelope = store.sessions_envelope(&all_alive());
    assert_eq!(envelope.problems.len(), 1);
    assert!(
        envelope.problems[0]
            .message
            .contains("failed to read health problems")
    );
}

#[test]
fn a_slow_sink_cannot_stretch_a_sweep_backlog_past_the_fanout_budget() {
    struct SlowHttpClient {
        calls: Mutex<usize>,
    }

    impl HttpClient for SlowHttpClient {
        fn post_json(
            &self,
            _url: &str,
            _body: &[u8],
            _: std::time::Duration,
        ) -> Result<u16, String> {
            *self.calls.lock().unwrap() += 1;
            std::thread::sleep(std::time::Duration::from_millis(150));
            Ok(200)
        }
    }

    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let liveness = FakeProcessLookup::new();
    for pid in 900..940 {
        store.record(&status("backlog", pid, 90)).unwrap();
    }
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "sink",
            &["status"],
            Some("http://localhost/hook"),
        ))
        .unwrap();
    let client = SlowHttpClient {
        calls: Mutex::new(0),
    };
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };

    let started = std::time::Instant::now();
    ingest(&ctx, Agent::Claude, "Stop", r#"{"session_id":"live"}"#, 1);
    let elapsed = started.elapsed();

    let sent = *client.calls.lock().unwrap();
    assert!(sent < 40, "every one of 40 swept events was delivered");
    assert!(
        elapsed < std::time::Duration::from_secs(3),
        "fan-out took {elapsed:?}, which no longer fits a hook budget"
    );
    let problems = store.health_problems().unwrap();
    assert!(
        problems
            .iter()
            .any(|p| p.message.contains("sink delivery attempt(s) were skipped")),
        "the dropped events were not recorded: {problems:?}"
    );
    let envelope = store.sessions_envelope(&liveness);
    assert!(envelope.problems.is_empty(), "{:?}", envelope.problems);
}

#[test]
fn reset_removes_every_status_record_including_retired_and_unparseable_ones() {
    let fixture = RenameFixture::new();
    let host = "MacBookPro.fritz.box";
    fixture.ingest_on(
        host,
        Agent::Claude,
        "UserPromptSubmit",
        r#"{"session_id":"live"}"#,
    );
    let ended = r#"{"session_id":"ended"}"#;
    fixture.ingest_on(host, Agent::Claude, "UserPromptSubmit", ended);
    fixture.ingest_on(host, Agent::Claude, "SessionEnd", ended);
    std::fs::write(fixture.root.join("status/broken.json"), "{").unwrap();
    let foreign = fixture.root.join("status/notes.txt");
    std::fs::write(&foreign, "kept").unwrap();
    assert_eq!(ledger_files(&fixture.root), 3);

    let outcome = fixture.store.reset(&all_alive()).unwrap();

    assert_eq!(outcome.removed, 3);
    assert_eq!(outcome.problems, Vec::<String>::new());
    assert_eq!(ledger_files(&fixture.root), 0);
    assert_eq!(std::fs::read_to_string(foreign).unwrap(), "kept");
}

#[test]
fn reset_keeps_consumer_registrations_and_the_health_log() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer("juggler", &["status"], None))
        .unwrap();
    store
        .record_health(HealthProblem::new(HealthKind::Other, "sink unreachable"))
        .unwrap();
    store.record(&status_event()).unwrap();

    assert_eq!(store.reset(&all_alive()).unwrap().removed, 1);

    let names: Vec<String> = consumers
        .list()
        .unwrap()
        .into_iter()
        .map(|consumer| consumer.name)
        .collect();
    assert_eq!(names, ["juggler"]);
    let messages: Vec<String> = store
        .health_problems()
        .unwrap()
        .into_iter()
        .map(|problem| problem.message)
        .collect();
    assert_eq!(messages, ["sink unreachable"]);
}

#[test]
fn ingest_after_reset_records_the_session_again_under_its_binding() {
    let fixture = RenameFixture::new();
    let host = "MacBookPro.fritz.box";
    let input = r#"{"session_id":"again"}"#;
    fixture.ingest_on(host, Agent::Claude, "UserPromptSubmit", input);
    let binding = fixture.sessions()[0].binding_id.clone();

    fixture.store.reset(&all_alive()).unwrap();
    fixture.ingest_on(host, Agent::Claude, "PreToolUse", input);

    let sessions = fixture.sessions();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].binding_id, binding);
    assert_eq!(
        fixture.delivered(),
        [
            (binding.clone(), "UserPromptSubmit".to_string(), true),
            (binding, "PreToolUse".to_string(), true),
        ]
    );
}

#[test]
fn reset_announces_dead_sessions_and_sends_nothing_for_live_ones() {
    let fixture = RenameFixture::new();
    fixture.ingest_on(
        "test-host",
        Agent::Claude,
        "SessionStart",
        r#"{"session_id":"dead-session"}"#,
    );
    let live = status("live-session", 801, 81);
    fixture.store.record(&live).unwrap();
    let liveness = FakeProcessLookup::new();
    liveness.set_alive(801, "81");

    let outcome = ingest::reset_sessions(&ingest::IngestContext {
        store: &fixture.store,
        liveness: &liveness,
        consumers: Some(&fixture.consumers),
        http_client: &fixture.client,
        now: crate::processes::Timestamp::now(),
    })
    .unwrap();

    assert_eq!(outcome.removed, 2);
    assert_eq!(outcome.problems, Vec::<String>::new());
    assert_eq!(ledger_files(&fixture.root), 0);
    let bodies = fixture.client.bodies();
    let [started, swept] = bodies.as_slice() else {
        panic!("expected one SessionStart and one removal: {bodies:?}");
    };
    assert_eq!(swept["session"]["id"], "dead-session");
    assert_eq!(swept["bindingId"], started["bindingId"]);
    assert_eq!(swept["event"], "swept");
    assert_eq!(swept["running"], false);
    assert_eq!(
        swept["revision"]["ledgerId"],
        started["revision"]["ledgerId"]
    );
    assert!(
        swept["revision"]["sequence"].as_u64().unwrap()
            > started["revision"]["sequence"].as_u64().unwrap()
    );
    assert_eq!(
        swept["revision"],
        serde_json::to_value(&outcome.ended[0].revision).unwrap()
    );
}

#[test]
fn reset_records_an_unreachable_sink_in_the_health_log_and_still_succeeds() {
    let fixture = RenameFixture::new();
    fixture
        .store
        .record(&status("dead-session", 803, 83))
        .unwrap();

    let outcome = ingest::reset_sessions(&ingest::IngestContext {
        store: &fixture.store,
        liveness: &FakeProcessLookup::new(),
        consumers: Some(&fixture.consumers),
        http_client: &FailingHttpClient,
        now: crate::processes::Timestamp::now(),
    })
    .unwrap();

    assert_eq!(outcome.removed, 1);
    assert_eq!(outcome.problems, Vec::<String>::new());
    let messages: Vec<String> = fixture
        .store
        .health_problems()
        .unwrap()
        .into_iter()
        .map(|problem| problem.message)
        .collect();
    assert_eq!(
        messages,
        ["sink juggler failed: connection refused".to_string()]
    );
}

#[test]
fn reset_waits_for_the_ledger_lock() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    store.record(&status_event()).unwrap();
    let held = hooklinesinker::persistence::LockGuard::acquire(&root.join("status.lock")).unwrap();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        done_tx
            .send(store.reset(&all_alive()).unwrap().removed)
            .unwrap();
    });

    assert!(
        done_rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err()
    );
    drop(held);
    assert_eq!(
        done_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap(),
        1
    );
    handle.join().unwrap();
}

fn forwarded_bodies(agent: Agent, steps: &[(&str, String)]) -> Vec<serde_json::Value> {
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let process = test_process();
    let mut liveness = FakeProcessLookup::with_owner(process.clone());
    if agent == Agent::Antigravity {
        liveness.nearest = Some((agent, process.clone()));
    }
    liveness.set_alive(process.pid, &process.started_at);
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    for (event, input) in steps {
        ingest(&ctx, agent, event, input, 1);
    }
    client.bodies()
}

fn step(event: &'static str, input: &str) -> (&'static str, String) {
    (event, input.to_string())
}

#[test]
fn antigravity_reports_turn_errors_and_clears_them_at_the_next_invocation() {
    let native: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/antigravity-stop.json")).unwrap();
    let stop = |fully_idle, reason, error| {
        let mut input = native.clone();
        input["fullyIdle"] = serde_json::json!(fully_idle);
        input["terminationReason"] = serde_json::json!(reason);
        input["error"] = serde_json::json!(error);
        ("Stop", input.to_string())
    };
    let steps = [
        ("PreInvocation", native.to_string()),
        stop(
            false,
            "ERROR",
            "Error 429, Message: private quota details, Status: RESOURCE_EXHAUSTED",
        ),
        ("PreInvocation", native.to_string()),
        stop(true, "ERROR", "private error details from another failure"),
        ("PreInvocation", native.to_string()),
        stop(true, "NO_TOOL_CALL", ""),
    ];
    let bodies = forwarded_bodies(Agent::Antigravity, &steps);
    let statuses: Vec<_> = bodies
        .iter()
        .map(|body| {
            (
                body["phase"].as_str().unwrap(),
                body["activity"]["problem"].as_str(),
                body["activity"]["turns"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [
            ("working", None, 0),
            ("working", Some("rate_limit"), 0),
            ("working", None, 0),
            ("idle", Some("error"), 0),
            ("working", None, 0),
            ("idle", None, 0),
        ]
    );
    assert!(
        bodies
            .iter()
            .all(|body| !body.to_string().contains("private"))
    );
}

#[test]
fn claude_details_reach_the_forwarded_event() {
    let native = include_str!("fixtures/details-claude.json");
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step("SessionStart", native),
            step("PreToolUse", native),
            step("StopFailure", native),
        ],
    );
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[0]["session"]["model"], "claude-opus-4-7");
    assert_eq!(bodies[0]["session"]["effort"], "high");
    assert_eq!(bodies[0]["session"]["permissionMode"], "acceptEdits");
    assert_eq!(bodies[0]["session"]["title"], "Fix the build");
    assert_eq!(bodies[1]["activity"]["tool"], "Bash");
    assert_eq!(bodies[2]["activity"]["problem"], "rate_limit");
    assert!(bodies[2]["activity"].get("tool").is_none());
}

#[test]
fn claude_effort_accepts_an_object_or_a_bare_string() {
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step(
                "SessionStart",
                r#"{"session_id":"s","effort":{"level":"xhigh"}}"#,
            ),
            step("UserPromptSubmit", r#"{"session_id":"s","effort":"low"}"#),
        ],
    );
    assert_eq!(bodies[0]["session"]["effort"], "xhigh");
    assert_eq!(bodies[1]["session"]["effort"], "low");
}

#[test]
fn claude_tool_is_set_by_permission_requests_and_cleared_after_the_tool_ends() {
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step("PreToolUse", r#"{"session_id":"s","tool_name":"Read"}"#),
            step("PostToolUse", r#"{"session_id":"s","tool_name":"Read"}"#),
            step(
                "PermissionRequest",
                r#"{"session_id":"s","tool_name":"Bash"}"#,
            ),
        ],
    );
    assert_eq!(bodies[0]["activity"]["tool"], "Read");
    assert!(bodies[1]["activity"].get("tool").is_none());
    assert_eq!(bodies[2]["activity"]["tool"], "Bash");
}

#[test]
fn claude_subagents_count_live_background_children_and_reset_on_a_new_prompt() {
    let tasks = r#"{"session_id":"s","background_tasks":[
        {"type":"subagent","status":"running"},
        {"type":"workflow","status":"pending"},
        {"type":"subagent","status":"completed"},
        {"type":"shell","status":"running"}]}"#;
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step("PreToolUse", tasks),
            step("UserPromptSubmit", r#"{"session_id":"s"}"#),
        ],
    );
    assert_eq!(bodies[0]["activity"]["subagents"], 2);
    assert_eq!(bodies[1]["activity"]["subagents"], 0);
}

#[test]
fn claude_post_model_switch_updates_the_stored_model_without_being_forwarded() {
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step("SessionStart", r#"{"session_id":"s","model":"opus"}"#),
            step(
                "PostModelSwitch",
                r#"{"session_id":"s","to_model":"sonnet"}"#,
            ),
            step("PreToolUse", r#"{"session_id":"s"}"#),
        ],
    );
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["session"]["model"], "opus");
    assert_eq!(bodies[1]["event"], "PreToolUse");
    assert_eq!(bodies[1]["session"]["model"], "sonnet");
}

#[test]
fn claude_post_tool_use_failure_error_never_becomes_a_problem() {
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step("PreToolUse", r#"{"session_id":"s","tool_name":"Bash"}"#),
            step(
                "PostToolUseFailure",
                r#"{"session_id":"s","tool_name":"Bash","error":"rm -rf failed"}"#,
            ),
        ],
    );
    assert_eq!(bodies.len(), 2);
    assert!(bodies[1]["activity"].get("problem").is_none());
}

#[test]
fn claude_subagent_events_keep_session_details_but_feed_the_tool() {
    let bodies = forwarded_bodies(
        Agent::Claude,
        &[
            step(
                "SessionStart",
                r#"{"session_id":"s","model":"opus","effort":"high"}"#,
            ),
            step(
                "PreToolUse",
                r#"{"session_id":"s","agent_id":"a1","tool_name":"Grep","effort":"low","permission_mode":"plan"}"#,
            ),
        ],
    );
    assert_eq!(bodies[1]["event"], "child:PreToolUse");
    // The root rests after SessionStart, so this pins the child's phase joining that
    // event's aggregate alone: working, with nothing stored.
    assert_eq!(bodies[1]["phase"], "working");
    assert_eq!(bodies[1]["activity"]["tool"], "Grep");
    assert_eq!(bodies[1]["session"]["effort"], "high");
    assert!(bodies[1]["session"].get("permissionMode").is_none());
}

#[test]
fn codex_home_uses_the_override_or_the_users_default_directory() {
    for (source, expected) in [
        (
            FakeEnvSource::new().with_var("HOME", "/home/user"),
            Some("/home/user/.codex"),
        ),
        (
            FakeEnvSource::new()
                .with_var("HOME", "/home/user")
                .with_var("CODEX_HOME", "/custom/codex"),
            Some("/custom/codex"),
        ),
        (
            FakeEnvSource::new()
                .with_var("HOME", "/home/user")
                .with_var("CODEX_HOME", ""),
            Some("/home/user/.codex"),
        ),
        (FakeEnvSource::new(), None),
    ] {
        let gathered = environment::gather_environment(&source, "/tmp".into());
        assert_eq!(gathered.codex_home, expected.map(PathBuf::from));
    }
}

#[test]
fn codex_index_names_reach_snapshots_and_sinks_and_refresh_after_rename() {
    use std::io::Write as _;

    let (home, _home_dir) = temp_home();
    std::fs::create_dir_all(&home).unwrap();
    let index = home.join("session_index.jsonl");
    let (store, _store_dir) = store();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:7483/hook"),
        ))
        .unwrap();
    let process = test_process();
    let liveness = FakeProcessLookup::with_owner(process.clone());
    liveness.set_alive(process.pid, &process.started_at);
    let client = RecordingHttpClient::default();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let env = HookEnvironment {
        codex_home: Some(home.clone()),
        ..test_environment()
    };
    let send = |event, input| {
        let outcome = ingest::handle_ingest(&ctx, Agent::Codex, event, input, &env, 1);
        assert_eq!(outcome.problem, None);
    };
    let input = r#"{"session_id":"s"}"#;
    send("SessionStart", input);
    assert_eq!(
        store.sessions_envelope(&liveness).sessions[0].session.title,
        None
    );

    std::fs::write(
        &index,
        "{\"id\":\"s\",\"thread_name\":\" Initial\\n name \"}\n",
    )
    .unwrap();
    send("UserPromptSubmit", input);
    assert_eq!(
        client.bodies().last().unwrap()["session"]["title"],
        "Initial name"
    );

    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&index)
        .unwrap();
    writeln!(
        file,
        "{}",
        serde_json::json!({"id":"s", "thread_name":"Renamed session"})
    )
    .unwrap();
    send("SubagentStart", r#"{"session_id":"s","agent_id":"child"}"#);
    assert_eq!(
        store.sessions_envelope(&liveness).sessions[0]
            .session
            .title
            .as_deref(),
        Some("Initial name")
    );
    send("Interrupt", input);
    assert_eq!(
        client.bodies().last().unwrap()["session"]["title"],
        "Renamed session"
    );
    assert_eq!(
        store.sessions_envelope(&liveness).sessions[0]
            .session
            .title
            .as_deref(),
        Some("Renamed session")
    );

    std::fs::write(&index, "broken index\n").unwrap();
    send("UserPromptSubmit", input);
    assert_eq!(
        client.bodies().last().unwrap()["session"]["title"],
        "Renamed session"
    );
    std::fs::remove_dir_all(home).unwrap();
    send("Interrupt", input);
    assert_eq!(
        client.bodies().last().unwrap()["session"]["title"],
        "Renamed session"
    );
}

#[test]
fn codex_details_reach_the_forwarded_event() {
    let native = include_str!("fixtures/details-codex.json");
    let bodies = forwarded_bodies(
        Agent::Codex,
        &[
            step("UserPromptSubmit", native),
            step("PreToolUse", native),
            step("Interrupt", native),
        ],
    );
    assert_eq!(bodies[0]["session"]["model"], "gpt-5.5-codex");
    assert_eq!(bodies[0]["session"]["permissionMode"], "default");
    assert_eq!(bodies[1]["activity"]["tool"], "apply_patch");
    assert_eq!(bodies[2]["activity"]["problem"], "interrupted");
}

#[test]
fn droid_details_reach_the_forwarded_event() {
    let native = include_str!("fixtures/details-droid.json");
    let bodies = forwarded_bodies(
        Agent::Droid,
        &[step("UserPromptSubmit", native), step("PreToolUse", native)],
    );
    assert_eq!(bodies[0]["session"]["permissionMode"], "auto-high");
    assert_eq!(bodies[1]["activity"]["tool"], "Execute");
}

#[test]
fn qwen_details_reach_the_forwarded_event() {
    let native = include_str!("fixtures/details-qwen.json");
    let bodies = forwarded_bodies(
        Agent::Qwen,
        &[
            step("PreToolUse", native),
            step("StopFailure", native),
            step("Stop", native),
        ],
    );
    assert_eq!(bodies[0]["session"]["model"], "qwen3-coder");
    assert_eq!(bodies[0]["session"]["permissionMode"], "yolo");
    assert_eq!(bodies[0]["activity"]["tool"], "run_shell_command");
    assert_eq!(bodies[1]["activity"]["problem"], "rate_limit_error");
    assert_eq!(bodies[2]["activity"]["contextPercent"], 41);
}

#[test]
fn qwen_context_usage_is_a_clamped_percentage() {
    let bodies = forwarded_bodies(
        Agent::Qwen,
        &[
            step("PreToolUse", r#"{"session_id":"s"}"#),
            step("Stop", r#"{"session_id":"s","context_usage":1.7}"#),
        ],
    );
    assert_eq!(bodies[1]["activity"]["contextPercent"], 100);
}

#[test]
fn kimi_details_reach_the_forwarded_event() {
    let native = include_str!("fixtures/details-kimi.json");
    let bodies = forwarded_bodies(
        Agent::Kimi,
        &[
            step("TurnStarted", native),
            step("PreToolUse", native),
            step("StopFailure", native),
            step("TurnStarted", native),
            step("Interrupt", native),
        ],
    );
    assert_eq!(bodies[0]["session"]["model"], "kimi-k2");
    assert_eq!(bodies[0]["session"]["title"], "Refactor parser");
    assert_eq!(bodies[1]["activity"]["tool"], "Shell");
    assert_eq!(bodies[2]["activity"]["problem"], "rate_limit_error");
    assert!(bodies[3]["activity"].get("problem").is_none());
    assert_eq!(bodies[4]["activity"]["problem"], "interrupted");
}

#[test]
fn kimi_post_tool_use_failure_with_an_object_error_records_working_without_a_problem() {
    let bodies = forwarded_bodies(
        Agent::Kimi,
        &[
            step("PreToolUse", r#"{"session_id":"s","tool_name":"Shell"}"#),
            step(
                "PostToolUseFailure",
                r#"{"session_id":"s","error":{"code":7,"message":"nope"}}"#,
            ),
        ],
    );
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[1]["phase"], "working");
    assert!(bodies[1]["activity"].get("problem").is_none());
}

#[test]
fn pi_details_reach_the_forwarded_event_and_annotations_are_stored_silently() {
    let native = include_str!("fixtures/details-pi.json");
    let bodies = forwarded_bodies(
        Agent::Pi,
        &[
            step("agent_start", native),
            step("agent_settled", native),
            step(
                "session_info_changed",
                r#"{"session_id":"pi-details","session_title":"Renamed"}"#,
            ),
            step(
                "model_select",
                r#"{"session_id":"pi-details","model":"other-model"}"#,
            ),
            step(
                "thinking_level_select",
                r#"{"session_id":"pi-details","effort":"high"}"#,
            ),
            step("agent_start", r#"{"session_id":"pi-details"}"#),
        ],
    );
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[0]["session"]["model"], "claude-sonnet-5");
    assert_eq!(bodies[0]["session"]["effort"], "medium");
    assert_eq!(bodies[0]["session"]["title"], "Port the adapter");
    assert_eq!(bodies[0]["activity"]["contextPercent"], 42);
    assert_eq!(bodies[1]["activity"]["problem"], "interrupted");
    assert_eq!(bodies[2]["session"]["title"], "Renamed");
    assert_eq!(bodies[2]["session"]["model"], "other-model");
    assert_eq!(bodies[2]["session"]["effort"], "high");
    assert!(bodies[2]["activity"].get("problem").is_none());
}

#[test]
fn pi_null_clears_every_detail_but_the_problem() {
    let bodies = forwarded_bodies(
        Agent::Pi,
        &[
            step("agent_settled", include_str!("fixtures/details-pi.json")),
            step(
                "agent_settled",
                r#"{"session_id":"pi-details","model":null,"effort":null,"session_title":null,"context_percent":null,"problem":null}"#,
            ),
        ],
    );
    let cleared = &bodies[1];
    assert!(cleared["session"].get("model").is_none());
    assert!(cleared["session"].get("effort").is_none());
    assert!(cleared["session"].get("title").is_none());
    assert!(cleared["activity"].get("contextPercent").is_none());
    assert_eq!(cleared["activity"]["problem"], "interrupted");
}

#[test]
fn devin_fixture_uses_project_directory_for_git_and_session_identity() {
    let native = include_str!("fixtures/devin-pretool.json");
    let canonical =
        crate::normalize::canonical_native_input(Agent::Devin, "PreToolUse", native).unwrap();
    let cwd = crate::normalize::effective_hook_cwd(
        Agent::Devin,
        &canonical,
        "/hook-launch".into(),
        Some("/work/project"),
    );
    let source = FakeEnvSource::new()
        .with_command(
            "git",
            &["-C", "/work/project", "rev-parse", "--show-toplevel"],
            "/work/project",
        )
        .with_command(
            "git",
            &["-C", "/work/project", "rev-parse", "--abbrev-ref", "HEAD"],
            "feature",
        );
    let environment = environment::gather_environment(&source, cwd);
    let event = normalize(
        Agent::Devin,
        "PreToolUse",
        &canonical,
        &environment,
        Some(test_process()),
    )
    .unwrap()
    .into_event()
    .unwrap();
    assert_eq!(event.session.cwd, "/work/project");
    assert_eq!(
        event.git.unwrap(),
        crate::protocol::GitIdentity {
            branch: Some("feature".into()),
            repo: Some("project".into())
        }
    );
    assert_eq!(event.session.id, "devin-session");
    assert_eq!(event.phase, Phase::Working);
}

#[test]
fn goose_native_lifecycle_preserves_privacy_and_sweeps_dead_owner() {
    let (store, _store_dir) = store();
    let owner = test_process();
    let liveness = FakeProcessLookup::with_owner(owner.clone());
    liveness.set_alive(owner.pid, &owner.started_at);
    let client = RecordingHttpClient::default();
    let (consumers, _consumers_dir) = consumer_store();
    consumers
        .register(&consumer(
            "goose-test",
            &["status"],
            Some("http://127.0.0.1:1234"),
        ))
        .unwrap();
    let ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let input = include_str!("fixtures/goose-tool.json");
    for event in [
        "SessionStart",
        "UserPromptSubmit",
        "PreToolUse",
        "PostToolUseFailure",
    ] {
        assert!(
            ingest(&ctx, Agent::Goose, event, input, 99)
                .problem
                .is_none()
        );
    }
    let records = store.running(&liveness).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].phase, Phase::Working);
    assert_eq!(records[0].session.cwd, "/work/goose-project");
    assert_eq!(records[0].process, Some(owner.clone()));
    assert_eq!(records[0].activity.turns, 1);
    for body in client.bodies() {
        assert_eq!(body["agent"], "goose");
        assert_eq!(body["session"]["cwd"], "/work/goose-project");
        assert!(body.get("tool_input").is_none());
        assert!(body.get("message").is_none());
    }
    liveness.set_dead(owner.pid);
    assert_eq!(store.running(&liveness).unwrap(), []);
    ingest(
        &ctx,
        Agent::Goose,
        "Stop",
        r#"{"session_id":"new-session"}"#,
        99,
    );
    assert!(client.bodies().iter().any(|body| body["event"] == "swept"
        && body["session"]["id"] == "goose-session"
        && body["running"] == false));
}

#[test]
fn goose_foreign_host_is_ignored_but_manual_fixture_is_retained() {
    struct ForeignGoose(bool);
    impl ProcessLiveness for ForeignGoose {
        fn process_is_alive(&self, _: &ProcessIdentity) -> bool {
            true
        }
    }
    impl ProcessLookup for ForeignGoose {
        fn owner_of(&self, _: u32, _: Agent) -> Option<ProcessIdentity> {
            None
        }
        fn goose_non_cli_host(&self, _: u32) -> bool {
            self.0
        }
    }
    for foreign in [true, false] {
        let (root, _root_dir) = temp_home();
        let store = StatusStore::open(&root).unwrap();
        let lookup = ForeignGoose(foreign);
        let ctx = ingest::IngestContext {
            store: &store,
            liveness: &lookup,
            consumers: None,
            http_client: &FailingHttpClient,
            now: crate::processes::Timestamp::now(),
        };
        assert!(
            ingest(
                &ctx,
                Agent::Goose,
                "PreToolUse",
                include_str!("fixtures/goose-tool.json"),
                99
            )
            .problem
            .is_none()
        );
        assert_eq!(ledger_files(&root), usize::from(!foreign));
    }
}

#[test]
fn kilo_adapter_statuses_normalize_with_native_directory() {
    let native = include_str!("fixtures/kilo-offline.json");
    for (name, phase) in [
        ("session.status.offline", Phase::Working),
        ("session.status.scheduled", Phase::Idle),
    ] {
        let event = normalize_for_test(Agent::Kilo, name, native);
        assert_eq!(event.phase, phase);
        assert_eq!(event.session.id, "kilo-session");
        assert_eq!(event.session.cwd, "/tmp/kilo-project");
    }
}

fn parallel_root(agent: Agent, session_id: &str, pid: u32, started_at: u64) -> StatusEvent {
    StatusEvent {
        agent,
        ..status(session_id, pid, started_at)
    }
}

fn seed_root(
    root: &std::path::Path,
    event: &StatusEvent,
    edit: impl FnOnce(&mut serde_json::Value),
) {
    StatusStore::open(root).unwrap().record(event).unwrap();
    let path = root
        .join("status")
        .join(format!("{}.json", event.binding_id));
    let mut wire: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    wire["parallel"] = serde_json::json!(true);
    edit(&mut wire);
    std::fs::write(&path, serde_json::to_vec(&wire).unwrap()).unwrap();
}

fn read_wire(root: &std::path::Path, binding_id: &str) -> serde_json::Value {
    let path = root.join("status").join(format!("{binding_id}.json"));
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[test]
fn retain_refuses_each_binding_it_cannot_verify_and_says_why() {
    let liveness = FakeProcessLookup::new();
    liveness.set_alive(630, "80");
    let refusal = |root: &std::path::Path, id: &str| {
        StatusStore::open(root)
            .unwrap()
            .retain(id, &liveness)
            .unwrap_err()
            .to_string()
    };

    let (root, _root_dir) = temp_home();
    seed_root(
        &root,
        &parallel_root(Agent::Codex, "present", 630, 80),
        |_| {},
    );
    assert!(refusal(&root, &test_binding_id("absent")).contains("no status record"));
    assert!(refusal(&root, "not-a-binding").contains("64 lowercase hexadecimal"));

    let (root, _root_dir) = temp_home();
    let retired = parallel_root(Agent::Codex, "ended", 630, 80);
    seed_root(&root, &retired, |wire| wire["retired"] = true.into());
    assert!(refusal(&root, &retired.binding_id).contains("the binding has ended"));

    let (root, _root_dir) = temp_home();
    let stopped = parallel_root(Agent::Codex, "stopped", 630, 80);
    seed_root(&root, &stopped, |wire| wire["running"] = false.into());
    assert!(refusal(&root, &stopped.binding_id).contains("the binding has ended"));

    let (root, _root_dir) = temp_home();
    let mismatched = parallel_root(Agent::Codex, "mismatched", 630, 80);
    seed_root(&root, &mismatched, |wire| {
        wire["bindingId"] = test_binding_id("another-binding").into();
    });
    assert!(refusal(&root, &mismatched.binding_id).contains("names another binding"));

    let (root, _root_dir) = temp_home();
    let exclusive = parallel_root(Agent::Codex, "exclusive", 630, 80);
    seed_root(&root, &exclusive, |wire| wire["parallel"] = false.into());
    assert!(refusal(&root, &exclusive.binding_id).contains("only parallel Codex and Antigravity"));

    let (root, _root_dir) = temp_home();
    let claude = parallel_root(Agent::Claude, "claude", 630, 80);
    seed_root(&root, &claude, |_| {});
    assert!(refusal(&root, &claude.binding_id).contains("only parallel Codex and Antigravity"));

    let (root, _root_dir) = temp_home();
    let remote = parallel_root(Agent::Antigravity, "remote", 630, 80);
    seed_root(&root, &remote, |wire| {
        wire["remoteHost"] = "box.example".into();
    });
    assert!(refusal(&root, &remote.binding_id).contains("names a remote host"));

    let (root, _root_dir) = temp_home();
    let child = parallel_root(Agent::Codex, "child-started", 630, 80);
    seed_root(&root, &child, |wire| wire["event"] = "SubagentStart".into());
    assert!(refusal(&root, &child.binding_id).contains("started by child activity"));

    let (root, _root_dir) = temp_home();
    let dead = parallel_root(Agent::Codex, "dead", 631, 81);
    seed_root(&root, &dead, |_| {});
    assert!(refusal(&root, &dead.binding_id).contains("not verifiably alive"));

    let (root, _root_dir) = temp_home();
    let present = parallel_root(Agent::Codex, "unreadable", 630, 80);
    seed_root(&root, &present, |_| {});
    std::fs::write(root.join("status").join("damaged.json"), "{").unwrap();
    assert!(refusal(&root, &present.binding_id).contains("unreadable records"));
}

#[test]
fn a_competing_live_binding_in_the_same_process_blocks_retention_until_it_ends() {
    let (root, _root_dir) = temp_home();
    let first = parallel_root(Agent::Codex, "first", 650, 100);
    let second = parallel_root(Agent::Codex, "second", 650, 100);
    seed_root(&root, &first, |_| {});
    seed_root(&root, &second, |_| {});
    let liveness = FakeProcessLookup::new();
    liveness.set_alive(650, "100");
    let store = StatusStore::open(&root).unwrap();

    let refusal = store
        .retain(&first.binding_id, &liveness)
        .unwrap_err()
        .to_string();
    assert!(refusal.contains("shares its process"), "{refusal}");

    seed_root(&root, &second, |wire| wire["retired"] = true.into());
    store.retain(&first.binding_id, &liveness).unwrap();
    assert_eq!(read_wire(&root, &first.binding_id)["retained"], true);

    seed_root(&root, &second, |_| {});
    let refusal = store
        .retain(&first.binding_id, &liveness)
        .unwrap_err()
        .to_string();
    assert!(refusal.contains("shares its process"), "{refusal}");
}

fn tmux_status(
    session_id: &str,
    pid: u32,
    started_at: u64,
    pane: &str,
    socket: &str,
    terminal: Option<TerminalIdentity>,
) -> StatusEvent {
    let mut event = status(session_id, pid, started_at);
    event.agent = Agent::Codex;
    event.event = "Stop".into();
    event.phase = Phase::Idle;
    event.running = true;
    event.observed_at = format!("2026-12-26T10:{:02}:00Z", started_at % 60);
    event.terminal = terminal;
    event.tmux = Some(TmuxIdentity {
        pane: Some(pane.into()),
        session_name: Some(format!("sess-{session_id}")),
        socket: Some(socket.into()),
    });
    event
}

fn kitty_terminal(window_id: &str) -> TerminalIdentity {
    TerminalIdentity {
        session_id: Some(window_id.into()),
        terminal_type: Some("kitty".into()),
        kitty_listen_on: Some("unix:/tmp/kitty-1".into()),
        kitty_pid: Some("9001".into()),
    }
}

fn iterm_terminal(session_id: &str) -> TerminalIdentity {
    TerminalIdentity {
        session_id: Some(session_id.into()),
        terminal_type: Some("iterm2".into()),
        kitty_listen_on: None,
        kitty_pid: None,
    }
}

fn run_tmux_refresh(
    store: &StatusStore,
    liveness: &dyn ProcessLiveness,
    consumers: &ConsumerStore,
    env: &dyn EnvSource,
    socket: &str,
) -> (ingest::RefreshTmuxOutcome, Vec<serde_json::Value>) {
    let client = RecordingHttpClient::default();
    let ctx = ingest::RefreshContext {
        store,
        liveness,
        consumers: Some(consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let outcome = ingest::refresh_tmux_sessions(&ctx, env, socket);
    (outcome, client.bodies())
}

#[test]
fn refresh_tmux_delivers_attach_switch_second_client_detach_and_isolates_other_sockets() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket_a = "/tmp/tmux socket with spaces/main";
    let socket_b = "/tmp/tmux-other/main";
    let mut s1 = tmux_status(
        "codex-1",
        701,
        100,
        "%0",
        socket_a,
        Some(kitty_terminal("win-1")),
    );
    s1.revision = Some(hooklinesinker::protocol::StatusRevision::new(
        "ledger-1".into(),
        7,
    ));
    let s2 = tmux_status("codex-2", 702, 101, "%1", socket_a, None);
    let dead = tmux_status(
        "codex-dead",
        704,
        103,
        "%2",
        socket_a,
        Some(kitty_terminal("win-dead")),
    );
    for event in [
        &s1,
        &s2,
        &tmux_status(
            "codex-other",
            703,
            102,
            "%0",
            socket_b,
            Some(kitty_terminal("win-other")),
        ),
        &dead,
        &status("claude-plain", 705, 104),
    ] {
        store.record(event).unwrap();
    }
    seed_root(
        &root,
        &tmux_status("codex-retired", 706, 105, "%3", socket_a, None),
        |wire| {
            wire["retired"] = true.into();
        },
    );
    let s1_path = root.join("status").join(format!("{}.json", s1.binding_id));
    let raw_s1_before = std::fs::read_to_string(&s1_path).unwrap();

    let liveness = FakeProcessLookup::new();
    for (pid, started) in [
        (701, "100"),
        (702, "101"),
        (703, "102"),
        (705, "104"),
        (706, "105"),
    ] {
        liveness.set_alive(pid, started);
    }

    // 1. Attach to s1 (%0) — matches raw ledger terminal, still delivered; s2 detached; others isolated.
    let attached_s1 = tmux_reports_source(
        Some(socket_a),
        "%0,1,,$0,sess-codex-1\n%1,0,,$1,sess-codex-2\n%3,1,,$3,sess-codex-retired\n$0,100,90,win-1,9001,,,unix:/tmp/kitty-1",
    );
    let (outcome, bodies) = run_tmux_refresh(&store, &liveness, &consumers, &attached_s1, socket_a);
    assert!(!outcome.failed && outcome.problems.is_empty() && outcome.refreshed == 2);
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["bindingId"], s1.binding_id);
    assert_eq!(bodies[0]["event"], "Stop");
    assert_eq!(bodies[0]["phase"], "idle");
    assert_eq!(bodies[0]["running"], true);
    assert_eq!(bodies[0]["observedAt"], s1.observed_at);
    assert_eq!(bodies[0]["revision"]["sequence"], 7);
    assert_eq!(bodies[0]["process"]["host"], "test-host");
    assert_eq!(bodies[0]["terminal"]["sessionId"], "win-1");
    assert_eq!(bodies[1]["bindingId"], s2.binding_id);
    assert_eq!(bodies[1]["terminal"], serde_json::Value::Null);
    assert_eq!(std::fs::read_to_string(&s1_path).unwrap(), raw_s1_before);
    assert!(
        root.join("status")
            .join(format!("{}.json", dead.binding_id))
            .exists()
    );
}

#[test]
fn refresh_tmux_delivers_switch_second_client_and_detach() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket_a = "/tmp/tmux socket with spaces/main";
    let s1 = tmux_status(
        "codex-1",
        701,
        100,
        "%0",
        socket_a,
        Some(kitty_terminal("win-1")),
    );
    let s2 = tmux_status("codex-2", 702, 101, "%1", socket_a, None);
    store.record(&s1).unwrap();
    store.record(&s2).unwrap();
    let liveness = all_alive();

    // Switch client from $0 (%0) to $1 (%1) — updates both bindings.
    let switched = tmux_reports_source(
        Some(socket_a),
        "%0,0,,$0,sess-codex-1\n%1,1,,$1,sess-codex-2\n$1,110,90,win-1,9001,,,unix:/tmp/kitty-1",
    );
    let (outcome, bodies) = run_tmux_refresh(&store, &liveness, &consumers, &switched, socket_a);
    assert!(!outcome.failed && outcome.refreshed == 2 && bodies.len() == 2);
    assert_eq!(bodies[0]["terminal"], serde_json::Value::Null);
    assert_eq!(bodies[1]["terminal"]["sessionId"], "win-1");

    // Another identifiable client remains attached on $1 while the Kitty client detached.
    let second_client = tmux_reports_source(
        Some(socket_a),
        "%0,0,,$0,sess-codex-1\n%1,1,,$1,sess-codex-2\n$1,120,95,,,iterm-tab-2,,\n$1,130,96,,,,,",
    );
    let (outcome, bodies) =
        run_tmux_refresh(&store, &liveness, &consumers, &second_client, socket_a);
    assert!(!outcome.failed && outcome.refreshed == 2);
    assert_eq!(bodies[1]["terminal"]["sessionId"], "iterm-tab-2");
    assert_eq!(bodies[1]["terminal"]["terminalType"], "iterm2");

    // Last client detaches — running bindings reach the sink with null terminal.
    let detached = tmux_reports_source(
        Some(socket_a),
        "%0,0,,$0,sess-codex-1\n%1,0,,$1,sess-codex-2",
    );
    let (outcome, bodies) = run_tmux_refresh(&store, &liveness, &consumers, &detached, socket_a);
    assert!(!outcome.failed && outcome.refreshed == 2 && bodies.len() == 2);
    assert_eq!(bodies[0]["running"], true);
    assert_eq!(bodies[0]["terminal"], serde_json::Value::Null);
    assert_eq!(bodies[1]["running"], true);
    assert_eq!(bodies[1]["terminal"], serde_json::Value::Null);
}

#[test]
fn refresh_tmux_unavailable_lookup_delivers_nothing_and_fails() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket = "/tmp/tmux-unavailable/default";
    let session = tmux_status(
        "codex-1",
        710,
        110,
        "%0",
        socket,
        Some(kitty_terminal("win-1")),
    );
    store.record(&session).unwrap();
    let liveness = all_alive();
    let client = RecordingHttpClient::default();
    let ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };

    // Unavailable tmux command returns None -> fails and delivers nothing.
    let unavailable = FakeEnvSource::new();
    let outcome = ingest::refresh_tmux_sessions(&ctx, &unavailable, socket);
    assert!(outcome.failed);
    assert_eq!(outcome.refreshed, 0);
    assert!(
        outcome
            .problems
            .iter()
            .any(|problem| problem.contains("tmux lookup failed")),
        "{:?}",
        outcome.problems
    );
    assert_eq!(client.bodies(), [] as [serde_json::Value; 0]);

    // Unparseable attachment state cannot establish a detach -> delivers nothing.
    let unknown_attachment = tmux_reports_source(Some(socket), "%0,x,,$0,sess-codex-1");
    let outcome = ingest::refresh_tmux_sessions(&ctx, &unknown_attachment, socket);
    assert!(!outcome.failed);
    assert_eq!(outcome.refreshed, 0);
    assert_eq!(client.bodies(), [] as [serde_json::Value; 0]);
}

#[test]
fn refresh_tmux_unavailable_sink_records_backoff_and_doctor_health() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket = "/tmp/tmux-sink-down/default";
    let s1 = tmux_status(
        "codex-1",
        720,
        120,
        "%0",
        socket,
        Some(kitty_terminal("win-1")),
    );
    let s2 = tmux_status("codex-2", 721, 121, "%1", socket, None);
    store.record(&s1).unwrap();
    store.record(&s2).unwrap();

    let liveness = all_alive();
    let env = tmux_reports_source(Some(socket), "%0,0,,$0,sess-codex-1\n%1,0,,$1,sess-codex-2");
    let now = crate::processes::Timestamp::parse("2026-12-26T10:05:00Z").unwrap();
    let client = CountingHttpClient {
        fail: std::sync::atomic::AtomicBool::new(true),
        ..CountingHttpClient::default()
    };
    let ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now,
    };

    let first = ingest::refresh_tmux_sessions(&ctx, &env, socket);
    assert!(!first.failed);
    assert_eq!(first.refreshed, 0);
    assert_eq!(
        client.calls.load(Ordering::Relaxed),
        1,
        "failing sink is skipped for remaining sessions in the same refresh"
    );
    assert!(
        first
            .problems
            .iter()
            .any(|problem| problem.contains("sink juggler failed")),
        "{:?}",
        first.problems
    );
    let sink_states = store.sink_states().unwrap();
    assert_eq!(sink_states["juggler"].failures, 1);
    assert!(sink_states["juggler"].retry_after.is_some());
    let health = store.health_problems().unwrap();
    assert!(health.iter().any(HealthProblem::is_sink_failure));

    // Second refresh inside the backoff window skips the sink without calling it.
    let second_client = CountingHttpClient {
        fail: std::sync::atomic::AtomicBool::new(true),
        ..CountingHttpClient::default()
    };
    let second_ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &second_client,
        now: now.after_seconds(5),
    };
    let second = ingest::refresh_tmux_sessions(&second_ctx, &env, socket);
    assert!(!second.failed);
    assert_eq!(second.refreshed, 0);
    assert!(second.problems.is_empty(), "{:?}", second.problems);
    assert_eq!(second_client.calls.load(Ordering::Relaxed), 0);
}

struct SwitchingTmuxEnv {
    socket: String,
    stage: std::cell::Cell<usize>,
}

impl EnvSource for SwitchingTmuxEnv {
    fn var(&self, _: &str) -> Option<String> {
        None
    }

    fn command_output(&self, program: &str, args: &[&str]) -> Option<String> {
        if program != "tmux" || args.get(1).copied() != Some(self.socket.as_str()) {
            return None;
        }
        let call = self.stage.get();
        self.stage.set(call + 1);
        if call == 0 {
            Some("%0,0,,$0,work".into())
        } else {
            Some("%0,1,,$0,work\n$0,200,100,,,iterm-2,,".into())
        }
    }

    fn local_hostname(&self) -> String {
        "test-host".into()
    }
}

struct CommitOnFirstPostClient<'a> {
    store: &'a StatusStore,
    liveness: &'a FakeProcessLookup,
    session_id: &'a str,
    commit_socket: &'a str,
    bodies: Mutex<Vec<serde_json::Value>>,
}

impl HttpClient for CommitOnFirstPostClient<'_> {
    fn post_json(&self, _: &str, body: &[u8], _: std::time::Duration) -> Result<u16, String> {
        let parsed: serde_json::Value = serde_json::from_slice(body).unwrap();
        let mut bodies = self.bodies.lock().unwrap();
        let first_delivery = bodies.is_empty();
        bodies.push(parsed);
        drop(bodies);
        if first_delivery {
            let hook_env = HookEnvironment {
                terminal: Some(iterm_terminal("iterm-2")),
                tmux: Some(TmuxIdentity {
                    pane: Some("%0".into()),
                    session_name: Some("work".into()),
                    socket: Some(self.commit_socket.into()),
                }),
                ..test_environment()
            };
            let hook_ctx = ingest::IngestContext {
                store: self.store,
                liveness: self.liveness,
                consumers: None,
                http_client: &RecordingHttpClient::default(),
                now: crate::processes::Timestamp::now(),
            };
            let input = format!(
                r#"{{"session_id":"{}","cwd":"/tmp/project"}}"#,
                self.session_id
            );
            ingest::handle_ingest(
                &hook_ctx,
                Agent::Codex,
                "UserPromptSubmit",
                &input,
                &hook_env,
                900,
            );
        }
        Ok(200)
    }
}

#[test]
fn refresh_tmux_reconciles_once_when_hook_commits_during_delivery() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket = "/tmp/tmux-race/default";
    let liveness = FakeProcessLookup::with_owner(ProcessIdentity {
        pid: 730,
        started_at: "130".into(),
        host: "test-host".into(),
    });
    liveness.set_alive(730, "130");

    let initial_env = HookEnvironment {
        terminal: Some(kitty_terminal("win-1")),
        tmux: Some(TmuxIdentity {
            pane: Some("%0".into()),
            session_name: Some("work".into()),
            socket: Some(socket.into()),
        }),
        ..test_environment()
    };
    let seed_ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &RecordingHttpClient::default(),
        now: crate::processes::Timestamp::now(),
    };
    ingest::handle_ingest(
        &seed_ctx,
        Agent::Codex,
        "Stop",
        r#"{"session_id":"race-codex","cwd":"/tmp/project"}"#,
        &initial_env,
        900,
    );

    let env = SwitchingTmuxEnv {
        socket: socket.into(),
        stage: std::cell::Cell::new(0),
    };
    let client = CommitOnFirstPostClient {
        store: &store,
        liveness: &liveness,
        session_id: "race-codex",
        commit_socket: socket,
        bodies: Mutex::new(Vec::new()),
    };
    let ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let outcome = ingest::refresh_tmux_sessions(&ctx, &env, socket);
    assert!(!outcome.failed, "{:?}", outcome.problems);
    assert!(outcome.problems.is_empty(), "{:?}", outcome.problems);
    assert_eq!(outcome.refreshed, 1);

    let bodies = client.bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["phase"], "idle");
    assert_eq!(bodies[0]["terminal"], serde_json::Value::Null);
    assert_eq!(bodies[1]["event"], "resend:UserPromptSubmit");
    assert_eq!(bodies[1]["phase"], "working");
    assert_eq!(bodies[1]["terminal"]["sessionId"], "iterm-2");
    assert_eq!(bodies[1]["terminal"]["terminalType"], "iterm2");
    assert!(
        bodies[1]["revision"]["sequence"].as_u64().unwrap()
            > bodies[0]["revision"]["sequence"].as_u64().unwrap()
    );
}

#[test]
fn refresh_tmux_respects_delivery_budget_and_skips_reconcile_when_exhausted() {
    use std::time::{Duration, Instant};

    struct SlowClient {
        calls: Mutex<usize>,
    }
    impl HttpClient for SlowClient {
        fn post_json(&self, _: &str, _: &[u8], _: Duration) -> Result<u16, String> {
            *self.calls.lock().unwrap() += 1;
            std::thread::sleep(Duration::from_millis(180));
            Ok(200)
        }
    }

    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket = "/tmp/tmux-budget/default";
    let s1 = tmux_status("codex-1", 740, 140, "%0", socket, None);
    let s2 = tmux_status("codex-2", 741, 141, "%1", socket, None);
    store.record(&s1).unwrap();
    store.record(&s2).unwrap();

    let store = store.with_deadline(Instant::now() + Duration::from_millis(250));

    let liveness = all_alive();
    let env = tmux_reports_source(Some(socket), "%0,0,,$0,sess-codex-1\n%1,0,,$1,sess-codex-2");
    let client = SlowClient {
        calls: Mutex::new(0),
    };
    let ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let outcome = ingest::refresh_tmux_sessions(&ctx, &env, socket);
    assert!(!outcome.failed);
    assert_eq!(outcome.refreshed, 1);
    assert_eq!(*client.calls.lock().unwrap(), 1);
    assert_eq!(
        env.calls_to("tmux"),
        1,
        "reconcile must not run once the delivery budget is exhausted"
    );
    assert!(
        outcome
            .problems
            .iter()
            .any(|problem| problem.contains("budget")),
        "{:?}",
        outcome.problems
    );
}

#[test]
fn refresh_tmux_reconcile_skips_binding_whose_socket_changed_during_delivery() {
    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket_a = "/tmp/tmux-scope-a/default";
    let socket_b = "/tmp/tmux-scope-b/default";
    let liveness = FakeProcessLookup::with_owner(ProcessIdentity {
        pid: 750,
        started_at: "150".into(),
        host: "test-host".into(),
    });
    liveness.set_alive(750, "150");

    let initial_env = HookEnvironment {
        terminal: Some(kitty_terminal("win-1")),
        tmux: Some(TmuxIdentity {
            pane: Some("%0".into()),
            session_name: Some("work".into()),
            socket: Some(socket_a.into()),
        }),
        ..test_environment()
    };
    let seed_ctx = ingest::IngestContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &RecordingHttpClient::default(),
        now: crate::processes::Timestamp::now(),
    };
    ingest::handle_ingest(
        &seed_ctx,
        Agent::Codex,
        "Stop",
        r#"{"session_id":"moved-codex","cwd":"/tmp/project"}"#,
        &initial_env,
        900,
    );

    let env = tmux_reports_source(Some(socket_a), "%0,0,,$0,work");
    let client = CommitOnFirstPostClient {
        store: &store,
        liveness: &liveness,
        session_id: "moved-codex",
        commit_socket: socket_b,
        bodies: Mutex::new(Vec::new()),
    };
    let ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let outcome = ingest::refresh_tmux_sessions(&ctx, &env, socket_a);
    assert!(!outcome.failed, "{:?}", outcome.problems);
    assert!(outcome.problems.is_empty(), "{:?}", outcome.problems);
    let bodies = client.bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 1);
}

#[test]
fn refresh_tmux_reconcile_handles_removal_and_unavailable_second_lookup() {
    struct FailSecondLookupEnv {
        socket: String,
        calls: std::cell::Cell<usize>,
    }
    impl EnvSource for FailSecondLookupEnv {
        fn var(&self, _: &str) -> Option<String> {
            None
        }
        fn command_output(&self, program: &str, args: &[&str]) -> Option<String> {
            if program != "tmux" || args.get(1).copied() != Some(self.socket.as_str()) {
                return None;
            }
            let call = self.calls.get();
            self.calls.set(call + 1);
            (call == 0).then(|| "%0,0,,$0,s0\n%1,0,,$1,s1".into())
        }
        fn local_hostname(&self) -> String {
            "test-host".into()
        }
    }
    struct RemoveSecondOnPostClient<'a> {
        store: &'a StatusStore,
        binding_to_remove: String,
        bodies: Mutex<Vec<serde_json::Value>>,
    }
    impl HttpClient for RemoveSecondOnPostClient<'_> {
        fn post_json(&self, _: &str, body: &[u8], _: std::time::Duration) -> Result<u16, String> {
            let parsed: serde_json::Value = serde_json::from_slice(body).unwrap();
            let mut bodies = self.bodies.lock().unwrap();
            let first = bodies.is_empty();
            bodies.push(parsed);
            drop(bodies);
            if first {
                self.store.end(&self.binding_to_remove).unwrap();
            }
            Ok(200)
        }
    }

    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket = "/tmp/tmux-reconcile-edge/default";
    let kept = tmux_status(
        "codex-kept",
        755,
        155,
        "%0",
        socket,
        Some(kitty_terminal("win-stale")),
    );
    let removed = tmux_status("codex-removed", 756, 156, "%1", socket, None);
    store.record(&kept).unwrap();
    store.record(&removed).unwrap();

    let liveness = all_alive();
    let env = FailSecondLookupEnv {
        socket: socket.into(),
        calls: std::cell::Cell::new(0),
    };
    let client = RemoveSecondOnPostClient {
        store: &store,
        binding_to_remove: removed.binding_id.clone(),
        bodies: Mutex::new(Vec::new()),
    };
    let ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let outcome = ingest::refresh_tmux_sessions(&ctx, &env, socket);
    assert!(!outcome.failed && outcome.problems.is_empty());
    let bodies = client.bodies.lock().unwrap().clone();
    assert_eq!(
        bodies.len(),
        3,
        "2 initial deliveries + 1 removal, no stale resend for kept"
    );
    assert_eq!(bodies[2]["bindingId"], removed.binding_id);
    assert_eq!(bodies[2]["running"], false);
}

#[test]
fn refresh_tmux_bounds_sequential_show_environment_fallbacks_by_deadline() {
    use std::time::{Duration, Instant};

    struct SlowShowEnv {
        socket: String,
        show_env_calls: Mutex<usize>,
    }
    impl EnvSource for SlowShowEnv {
        fn var(&self, _: &str) -> Option<String> {
            None
        }
        fn command_output(&self, program: &str, args: &[&str]) -> Option<String> {
            if program != "tmux" || args.get(1).copied() != Some(self.socket.as_str()) {
                return None;
            }
            if args.get(2).copied() == Some("list-panes") {
                return Some("%0,1,,$0,s0\n%1,1,,$1,s1".into());
            }
            if args.get(2).copied() == Some("show-environment") {
                *self.show_env_calls.lock().unwrap() += 1;
                std::thread::sleep(Duration::from_millis(180));
                return Some("ITERM_SESSION_ID=iterm-fallback".into());
            }
            None
        }
        fn local_hostname(&self) -> String {
            "test-host".into()
        }
    }

    let (root, _root_dir) = temp_home();
    let store = StatusStore::open(&root).unwrap();
    let consumers = ConsumerStore::open(&root).unwrap();
    consumers
        .register(&consumer(
            "juggler",
            &["status"],
            Some("http://127.0.0.1:9999/hook"),
        ))
        .unwrap();

    let socket = "/tmp/tmux-show-env-budget/default";
    let s1 = tmux_status("codex-1", 760, 160, "%0", socket, None);
    let s2 = tmux_status("codex-2", 761, 161, "%1", socket, None);
    store.record(&s1).unwrap();
    store.record(&s2).unwrap();

    let store = store.with_deadline(Instant::now() + Duration::from_millis(250));

    let liveness = all_alive();
    let env = SlowShowEnv {
        socket: socket.into(),
        show_env_calls: Mutex::new(0),
    };
    let client = RecordingHttpClient::default();
    let ctx = ingest::RefreshContext {
        store: &store,
        liveness: &liveness,
        consumers: Some(&consumers),
        http_client: &client,
        now: crate::processes::Timestamp::now(),
    };
    let _ = ingest::refresh_tmux_sessions(&ctx, &env, socket);
    assert_eq!(
        *env.show_env_calls.lock().unwrap(),
        1,
        "second show-environment fallback must not run after the deadline"
    );
}

#[derive(Clone)]
struct TimedCommand {
    delay: std::time::Duration,
    output: Option<String>,
    abort_at_deadline: bool,
    rendezvous: Option<Arc<(Mutex<usize>, std::sync::Condvar)>>,
}

struct TimedEnvSource {
    vars: HashMap<String, String>,
    commands: HashMap<(String, Vec<String>), TimedCommand>,
    calls: Mutex<Vec<(String, Vec<String>)>>,
    hostname: String,
}

impl TimedEnvSource {
    fn new() -> Self {
        Self {
            vars: HashMap::new(),
            commands: HashMap::new(),
            calls: Mutex::new(Vec::new()),
            hostname: "test-host".into(),
        }
    }

    fn with_var(mut self, key: &str, value: &str) -> Self {
        self.vars.insert(key.to_string(), value.to_string());
        self
    }

    fn with_command(mut self, program: &str, args: &[&str], command: TimedCommand) -> Self {
        self.commands.insert(
            (
                program.to_string(),
                args.iter().map(ToString::to_string).collect(),
            ),
            command,
        );
        self
    }

    fn calls_to(&self, program: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(called, _)| called == program)
            .count()
    }

    fn total_calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

impl EnvSource for TimedEnvSource {
    fn var(&self, name: &str) -> Option<String> {
        self.vars.get(name).cloned()
    }

    fn command_output(&self, program: &str, args: &[&str]) -> Option<String> {
        self.command_output_until(
            program,
            args,
            std::time::Instant::now() + std::time::Duration::from_secs(5),
        )
    }

    fn command_output_until(
        &self,
        program: &str,
        args: &[&str],
        deadline: std::time::Instant,
    ) -> Option<String> {
        if std::time::Instant::now() >= deadline {
            return None;
        }
        let key = (
            program.to_string(),
            args.iter().map(ToString::to_string).collect::<Vec<_>>(),
        );
        self.calls.lock().unwrap().push(key.clone());
        let command = self.commands.get(&key)?;
        if let Some(pair) = &command.rendezvous {
            let (lock, cvar) = &**pair;
            let wait_for = deadline.saturating_duration_since(std::time::Instant::now());
            let (guard, _) = {
                let mut arrived = lock.lock().unwrap();
                *arrived += 1;
                cvar.notify_all();
                cvar.wait_timeout_while(arrived, wait_for, |count| *count < 2)
                    .unwrap()
            };
            let reached = *guard >= 2;
            drop(guard);
            if !reached {
                return None;
            }
        }
        if !command.delay.is_zero() {
            let sleep_for = if command.abort_at_deadline {
                command
                    .delay
                    .min(deadline.saturating_duration_since(std::time::Instant::now()))
            } else {
                command.delay
            };
            if !sleep_for.is_zero() {
                std::thread::sleep(sleep_for);
            }
        }
        if command.abort_at_deadline && std::time::Instant::now() >= deadline {
            return None;
        }
        command.output.clone()
    }

    fn local_hostname(&self) -> String {
        self.hostname.clone()
    }
}

const fn tmux_list_args(socket: &'static str) -> [&'static str; 10] {
    [
        "-S",
        socket,
        "list-panes",
        "-a",
        "-F",
        environment::TMUX_PANES_FORMAT,
        ";",
        "list-clients",
        "-F",
        environment::TMUX_CLIENTS_FORMAT,
    ]
}

#[test]
fn gather_environment_until_expired_deadline_skips_commands_and_preserves_inherited_state() {
    use std::time::{Duration, Instant};

    let list_args = tmux_list_args(TMUX_SOCKET);
    let env = TimedEnvSource::new()
        .with_var("TMUX_PANE", "%5")
        .with_var("TMUX", TMUX_VAR)
        .with_var("ITERM_SESSION_ID", "iterm-inherited")
        .with_var("SSH_CONNECTION", "1.2.3.4 22 5.6.7.8 54321")
        .with_var("USER", "alice")
        .with_var("CODEX_HOME", "/custom/codex")
        .with_command(
            "tmux",
            &list_args,
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("%5,1,,$0,work".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--show-toplevel"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("/tmp/project".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        )
        .with_command(
            "hostname",
            &["-s"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("remote-box".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );

    let expired = Instant::now()
        .checked_sub(Duration::from_millis(1))
        .unwrap();
    let gathered =
        environment::gather_environment_until(&env, "/tmp/project".into(), Some(expired));

    assert_eq!(env.total_calls(), 0);
    assert_eq!(
        gathered.terminal,
        Some(TerminalIdentity {
            session_id: Some("iterm-inherited".into()),
            terminal_type: Some("iterm2".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        })
    );
    assert_eq!(
        gathered.tmux,
        Some(TmuxIdentity {
            pane: Some("%5".into()),
            session_name: None,
            socket: Some(TMUX_SOCKET.into()),
        })
    );
    assert_eq!(gathered.git, None);
    assert_eq!(gathered.remote_host.as_deref(), Some("alice@test-host"));
    assert_eq!(gathered.host, "test-host");
    assert_eq!(gathered.cwd, "/tmp/project");
    assert_eq!(gathered.codex_home, Some(PathBuf::from("/custom/codex")));

    let server_gathered =
        environment::gather_server_environment_until(&env, "/tmp/project".into(), Some(expired));
    assert_eq!(env.total_calls(), 0);
    assert_eq!(server_gathered.git, None);
    assert_eq!(
        server_gathered.remote_host.as_deref(),
        Some("alice@test-host")
    );
}

#[test]
fn gather_environment_until_partial_deadline_bounds_sequential_git_and_tmux_calls() {
    use std::time::{Duration, Instant};

    let git_env = TimedEnvSource::new()
        .with_var("SSH_CONNECTION", "1.2.3.4 22 5.6.7.8 54321")
        .with_var("USER", "alice")
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--show-toplevel"],
            TimedCommand {
                delay: Duration::from_millis(200),
                output: Some("/tmp/project".into()),
                abort_at_deadline: false,
                rendezvous: None,
            },
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--abbrev-ref", "HEAD"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("main".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        )
        .with_command(
            "hostname",
            &["-s"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("remote-box".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );

    let git_gathered = environment::gather_environment_until(
        &git_env,
        "/tmp/project".into(),
        Some(Instant::now() + Duration::from_millis(100)),
    );
    assert_eq!(git_env.calls_to("git"), 1);
    assert_eq!(git_env.calls_to("hostname"), 0);
    assert_eq!(
        git_gathered.git,
        Some(crate::protocol::GitIdentity {
            branch: None,
            repo: Some("project".into()),
        })
    );
    assert_eq!(git_gathered.remote_host.as_deref(), Some("alice@test-host"));

    let list_args = tmux_list_args(TMUX_SOCKET);
    let tmux_env = TimedEnvSource::new()
        .with_var("TMUX_PANE", "%5")
        .with_var("TMUX", TMUX_VAR)
        .with_var("ITERM_SESSION_ID", "iterm-inherited")
        .with_command(
            "tmux",
            &list_args,
            TimedCommand {
                delay: Duration::from_millis(200),
                output: Some("%5,1,,$0,work".into()),
                abort_at_deadline: false,
                rendezvous: None,
            },
        )
        .with_command(
            "tmux",
            &["-S", TMUX_SOCKET, "show-environment", "-t", "$0"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("KITTY_WINDOW_ID=9".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );

    let tmux_gathered = environment::gather_environment_until(
        &tmux_env,
        String::new(),
        Some(Instant::now() + Duration::from_millis(100)),
    );
    assert_eq!(tmux_env.calls_to("tmux"), 1);
    assert_eq!(tmux_env.calls_to("git"), 0);
    assert_eq!(
        tmux_gathered
            .tmux
            .as_ref()
            .and_then(|t| t.session_name.as_deref()),
        Some("work")
    );
    assert_eq!(
        tmux_gathered
            .terminal
            .as_ref()
            .and_then(|t| t.session_id.as_deref()),
        Some("iterm-inherited")
    );
}

#[test]
fn gather_environment_until_runs_tmux_and_git_in_parallel_within_tight_budget() {
    use std::time::{Duration, Instant};

    let rendezvous = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let list_args = tmux_list_args(TMUX_SOCKET);
    let env = TimedEnvSource::new()
        .with_var("TMUX_PANE", "%5")
        .with_var("TMUX", TMUX_VAR)
        .with_var("ITERM_SESSION_ID", "iterm-inherited")
        .with_command(
            "tmux",
            &list_args,
            TimedCommand {
                delay: Duration::from_millis(20),
                output: Some("%5,1,,$0,work\n$0,200,100,,,iterm-tmux,,".into()),
                abort_at_deadline: true,
                rendezvous: Some(Arc::clone(&rendezvous)),
            },
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--show-toplevel"],
            TimedCommand {
                delay: Duration::from_millis(20),
                output: Some("/tmp/project".into()),
                abort_at_deadline: true,
                rendezvous: Some(rendezvous),
            },
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--abbrev-ref", "HEAD"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("main".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );

    let gathered = environment::gather_environment_until(
        &env,
        "/tmp/project".into(),
        Some(Instant::now() + Duration::from_millis(250)),
    );
    assert_eq!(
        gathered.tmux,
        Some(TmuxIdentity {
            pane: Some("%5".into()),
            session_name: Some("work".into()),
            socket: Some(TMUX_SOCKET.into()),
        })
    );
    assert_eq!(
        gathered
            .terminal
            .as_ref()
            .and_then(|t| t.session_id.as_deref()),
        Some("iterm-tmux")
    );
    assert_eq!(
        gathered.git,
        Some(crate::protocol::GitIdentity {
            branch: Some("main".into()),
            repo: Some("project".into()),
        })
    );
}

#[test]
fn gather_environment_until_slow_git_does_not_block_fast_tmux() {
    use std::time::{Duration, Instant};

    let list_args = tmux_list_args(TMUX_SOCKET);
    let env = TimedEnvSource::new()
        .with_var("TMUX_PANE", "%5")
        .with_var("TMUX", TMUX_VAR)
        .with_var("ITERM_SESSION_ID", "iterm-inherited")
        .with_command(
            "tmux",
            &list_args,
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("%5,1,,$0,work\n$0,200,100,,,iterm-tmux,,".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--show-toplevel"],
            TimedCommand {
                delay: Duration::from_millis(400),
                output: Some("/tmp/project".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );

    let gathered = environment::gather_environment_until(
        &env,
        "/tmp/project".into(),
        Some(Instant::now() + Duration::from_millis(150)),
    );
    assert_eq!(
        gathered
            .tmux
            .as_ref()
            .and_then(|t| t.session_name.as_deref()),
        Some("work")
    );
    assert_eq!(
        gathered
            .terminal
            .as_ref()
            .and_then(|t| t.session_id.as_deref()),
        Some("iterm-tmux")
    );
    assert_eq!(gathered.git, None);
}

#[test]
fn gather_environment_until_slow_tmux_does_not_block_fast_git() {
    use std::time::{Duration, Instant};

    let list_args = tmux_list_args(TMUX_SOCKET);
    let env = TimedEnvSource::new()
        .with_var("TMUX_PANE", "%5")
        .with_var("TMUX", TMUX_VAR)
        .with_var("ITERM_SESSION_ID", "iterm-inherited")
        .with_command(
            "tmux",
            &list_args,
            TimedCommand {
                delay: Duration::from_millis(400),
                output: Some("%5,1,,$0,work\n$0,200,100,,,iterm-tmux,,".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--show-toplevel"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("/tmp/project".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        )
        .with_command(
            "git",
            &["-C", "/tmp/project", "rev-parse", "--abbrev-ref", "HEAD"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("main".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );

    let gathered = environment::gather_environment_until(
        &env,
        "/tmp/project".into(),
        Some(Instant::now() + Duration::from_millis(150)),
    );
    assert_eq!(
        gathered.git,
        Some(crate::protocol::GitIdentity {
            branch: Some("main".into()),
            repo: Some("project".into()),
        })
    );
    assert_eq!(
        gathered.tmux,
        Some(TmuxIdentity {
            pane: Some("%5".into()),
            session_name: None,
            socket: Some(TMUX_SOCKET.into()),
        })
    );
    assert_eq!(
        gathered
            .terminal
            .as_ref()
            .and_then(|t| t.session_id.as_deref()),
        Some("iterm-inherited")
    );
}

#[test]
fn gather_environment_until_ssh_hostname_respects_deadline_and_falls_back_to_local_hostname() {
    use std::time::{Duration, Instant};

    let fast_env = TimedEnvSource::new()
        .with_var("SSH_CONNECTION", "1.2.3.4 22 5.6.7.8 54321")
        .with_var("USER", "alice")
        .with_command(
            "hostname",
            &["-s"],
            TimedCommand {
                delay: Duration::ZERO,
                output: Some("remote-box.example.com".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );
    let fast = environment::gather_environment_until(
        &fast_env,
        String::new(),
        Some(Instant::now() + Duration::from_millis(100)),
    );
    assert_eq!(fast.remote_host.as_deref(), Some("alice@remote-box"));

    let slow_env = TimedEnvSource::new()
        .with_var("SSH_CONNECTION", "1.2.3.4 22 5.6.7.8 54321")
        .with_var("USER", "alice")
        .with_command(
            "hostname",
            &["-s"],
            TimedCommand {
                delay: Duration::from_millis(200),
                output: Some("remote-box.example.com".into()),
                abort_at_deadline: true,
                rendezvous: None,
            },
        );
    let slow = environment::gather_environment_until(
        &slow_env,
        String::new(),
        Some(Instant::now() + Duration::from_millis(100)),
    );
    assert_eq!(slow.remote_host.as_deref(), Some("alice@test-host"));
    assert_eq!(slow_env.calls_to("hostname"), 1);
}
