use crate as hooklinesinker;
use hooklinesinker::consumers::ConsumerStore;
use hooklinesinker::details::{DetailKind, Details, EventTraits, Field};
use hooklinesinker::ingest::{IngestContext, handle_ingest, handle_normalized};
use hooklinesinker::normalize::{HookEnvironment, Normalized, normalize};
use hooklinesinker::processes::{ProcessLiveness, ProcessLookup};
use hooklinesinker::protocol::{
    Agent, Capability, Consumer, Phase, ProcessIdentity, StatusEvent, TerminalIdentity,
};
use hooklinesinker::sinks::HttpClient;
use hooklinesinker::state::StatusStore;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Mutex;
use tempfile::TempDir;

const LAST_SAFE_JSON_INTEGER: u64 = 9_007_199_254_740_991;

#[test]
fn cursor_private_payloads_stay_out_of_persisted_records_and_sink_bodies() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Cursor);
    let payload = json!({
        "conversation_id": "chat",
        "tool_name": "Shell",
        "model_id": "test-model",
        "prompt": "private-prompt-sentinel",
        "tool_input": {"command": "private-argument-sentinel"},
        "tool_output": "private-result-sentinel",
        "user_email": "private-email-sentinel",
        "model_parameters": {"token": "private-parameter-sentinel"},
        "error": "private-error-sentinel"
    });
    for event in [
        "sessionStart",
        "beforeSubmitPrompt",
        "preToolUse",
        "postToolUse",
        "postToolUseFailure",
        "preCompact",
        "stop",
        "sessionEnd",
    ] {
        f.send(Agent::Cursor, event, &payload);
        let record = f.record("chat");
        let bodies = f.bodies();
        let body = bodies.last().unwrap();
        assert_eq!(record["session"]["id"], "chat");
        assert_eq!(body["event"], event);
        assert_eq!(body["session"]["model"], "test-model");
        for output in [&record, body] {
            let encoded = output.to_string();
            for sentinel in [
                "private-prompt-sentinel",
                "private-argument-sentinel",
                "private-result-sentinel",
                "private-email-sentinel",
                "private-parameter-sentinel",
                "private-error-sentinel",
            ] {
                assert!(
                    !encoded.contains(sentinel),
                    "{event} leaked {sentinel}: {encoded}"
                );
            }
        }
    }
}

#[test]
fn cursor_turns_tools_compaction_stop_and_removal_reach_store_and_sink() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Cursor);
    let payload = json!({"conversation_id":"chat", "generation_id":"turn-1", "model":"auto", "model_id":"test-model"});
    for (event, phase) in [
        ("sessionStart", "idle"),
        ("beforeSubmitPrompt", "working"),
        ("preToolUse", "working"),
        ("postToolUse", "working"),
        ("preCompact", "compacting"),
        ("postToolUseFailure", "working"),
        ("stop", "idle"),
    ] {
        let mut input = payload.clone();
        input["tool_name"] = "Shell".into();
        f.send(Agent::Cursor, event, &input);
        let record = f.record("chat");
        assert_eq!(record["phase"], phase, "{event}");
        assert_eq!(f.bodies().last().unwrap()["phase"], phase, "{event}");
        assert_eq!(record["session"]["model"], "test-model");
        assert_eq!(
            record["activity"]["tool"],
            if event == "preToolUse" {
                json!("Shell")
            } else {
                Value::Null
            }
        );
    }
    assert_eq!(f.record("chat")["activity"]["turns"], 1);
    f.send(
        Agent::Cursor,
        "beforeSubmitPrompt",
        &json!({"conversation_id":"chat","generation_id":"turn-2"}),
    );
    assert_eq!(f.record("chat")["activity"]["turns"], 2);
    for (status, problem) in [("aborted", "interrupted"), ("error", "error")] {
        f.send(
            Agent::Cursor,
            "stop",
            &json!({"conversation_id":"chat","status":status,"error":"private failure text"}),
        );
        assert_eq!(f.record("chat")["activity"]["problem"], problem);
        f.send(Agent::Cursor, "beforeSubmitPrompt", &payload);
        assert_eq!(f.record("chat")["phase"], "working");
        assert_eq!(f.record("chat")["activity"]["problem"], Value::Null);
    }
    f.send(Agent::Cursor, "sessionEnd", &payload);
    assert_eq!(f.ids(), Vec::<String>::new());
    assert_eq!(f.bodies().last().unwrap()["running"], false);
    let count = f.bodies().len();
    for late in ["sessionStart", "postToolUse", "stop"] {
        f.send(Agent::Cursor, late, &payload);
    }
    assert_eq!(f.ids(), Vec::<String>::new());
    assert_eq!(f.bodies().len(), count);
}

#[test]
fn cursor_late_start_and_child_callbacks_preserve_live_root_work() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Cursor);
    let payload = json!({"conversation_id":"chat", "tool_name":"Task"});
    f.send(Agent::Cursor, "beforeSubmitPrompt", &payload);
    f.send(Agent::Cursor, "preToolUse", &payload);
    f.send(Agent::Cursor, "sessionStart", &payload);
    assert_eq!(f.record("chat")["phase"], "working");
    assert_eq!(f.record("chat")["activity"]["tool"], "Task");
    assert_eq!(f.record("chat")["activity"]["turns"], 1);
    let before = f.bodies();
    for event in ["preToolUse", "postToolUse", "postToolUseFailure"] {
        f.send(
            Agent::Cursor,
            event,
            &json!({"conversation_id":"chat","parent_tool_call_id":"task-1","tool_name":"Shell"}),
        );
    }
    assert_eq!(f.bodies(), before);
    assert_eq!(f.record("chat")["activity"]["tool"], "Task");
    assert_eq!(f.record("chat")["activity"]["subagents"], 0);
}

#[test]
fn cursor_parallel_conversations_end_independently_and_resume_with_new_binding() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Cursor);
    for id in ["chat-a", "chat-b"] {
        f.send(
            Agent::Cursor,
            "beforeSubmitPrompt",
            &json!({"conversation_id":id}),
        );
    }
    assert_eq!(f.ids(), vec!["chat-a", "chat-b"]);
    let old_binding = f.record("chat-a")["bindingId"].clone();
    f.send(
        Agent::Cursor,
        "sessionEnd",
        &json!({"conversation_id":"chat-a"}),
    );
    assert_eq!(f.ids(), vec!["chat-b"]);
    f.owner.identity.pid = 43;
    f.send(
        Agent::Cursor,
        "beforeSubmitPrompt",
        &json!({"conversation_id":"chat-a"}),
    );
    assert_eq!(f.ids(), vec!["chat-a", "chat-b"]);
    // The ended binding stays on disk as a retired record, and read_dir order is filesystem-dependent.
    let resumed = f
        .records()
        .into_iter()
        .map(|(_, record)| record)
        .find(|record| record["session"]["id"] == "chat-a" && record["retired"] != true)
        .unwrap();
    assert_ne!(resumed["bindingId"], old_binding);
    assert_eq!(resumed["phase"], "working");
}

#[test]
fn cursor_requires_cli_provenance_and_suppresses_only_inherited_claude_hooks() {
    let mut f = Fixture::new();
    let payload = json!({"conversation_id":"chat","session_id":"chat"});
    f.send(Agent::Cursor, "sessionStart", &payload);
    assert_eq!(f.ids(), Vec::<String>::new());
    assert_eq!(f.bodies(), Vec::<Value>::new());
    f.owner.nearest = Some(Agent::Cursor);
    f.send(Agent::Claude, "SessionStart", &payload);
    f.send(Agent::Claude, "PreToolUse", &payload);
    f.send(Agent::Cursor, "beforeSubmitPrompt", &payload);
    assert_eq!(f.bodies().len(), 1);
    assert_eq!(f.bodies()[0]["agent"], "cursor");
    f.owner.nearest = Some(Agent::Claude);
    f.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id":"nested-claude"}),
    );
    assert_eq!(f.bodies()[1]["agent"], "claude");
    assert_eq!(f.ids(), vec!["chat", "nested-claude"]);
}

#[test]
fn cursor_async_start_delivery_converges_after_a_concurrent_prompt_or_end() {
    for (newer, phase, running) in [
        ("beforeSubmitPrompt", "working", true),
        ("sessionEnd", "idle", false),
    ] {
        let mut f = Fixture::new();
        f.owner.nearest = Some(Agent::Cursor);
        let payload = json!({"conversation_id":"chat"});
        f.send(Agent::Cursor, "sessionStart", &payload);
        let (path, _) = f.records().into_iter().next().unwrap();
        *f.sink.1.lock().unwrap() = Some(Box::new(move || {
            let mut record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            record["event"] = json!(newer);
            record["phase"] = json!(phase);
            record["ownPhase"] = json!(phase);
            record["running"] = json!(running);
            record["retired"] = json!(!running);
            record["activity"]["turns"] = json!(1);
            std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
        }));
        f.send(Agent::Cursor, "sessionStart", &payload);
        let bodies = f.bodies();
        assert_eq!(bodies.len(), 3);
        assert_eq!(bodies[1]["event"], "sessionStart");
        assert_eq!(bodies[1]["phase"], "idle");
        assert_eq!(bodies[2]["event"], format!("resend:{newer}"));
        assert_eq!(bodies[2]["phase"], phase);
        assert_eq!(bodies[2]["running"], running);
        assert_eq!(bodies[2]["activity"]["turns"], 1);
        assert_eq!(bodies[2]["bindingId"], bodies[1]["bindingId"]);
    }
}

#[test]
fn cursor_ingest_lock_waits_share_the_deadline_including_error_reporting() {
    use hooklinesinker::persistence::LockGuard;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    // Delivery stops short of the store deadline, so health is still recorded unless the status
    // lock itself is held.
    for (lock, after_delivery, expected_deliveries, expected_records, health_recorded) in [
        ("status.lock", false, 0, 0, false),
        ("consumers.lock", false, 0, 1, true),
        ("status.lock", true, 1, 1, false),
        ("consumers.lock", true, 1, 1, true),
    ] {
        let mut f = Fixture::new();
        f.owner.nearest = Some(Agent::Cursor);
        f.send(
            Agent::Cursor,
            "sessionStart",
            &json!({"conversation_id": "setup"}),
        );
        assert_eq!(f.store.reset(&f.owner).unwrap().removed, 1);
        let delivered_before = f.bodies().len();
        let held = Arc::new(Mutex::new(None));
        let path = f.root.path().join(lock);
        if after_delivery {
            let held = Arc::clone(&held);
            let records = f.root.path().join("status");
            *f.sink.1.lock().unwrap() = Some(Box::new(move || {
                let record_path = std::fs::read_dir(records)
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap()
                    .path();
                let mut record: Value =
                    serde_json::from_slice(&std::fs::read(&record_path).unwrap()).unwrap();
                record["phase"] = json!("idle");
                record["ownPhase"] = json!("idle");
                std::fs::write(record_path, serde_json::to_vec(&record).unwrap()).unwrap();
                *held.lock().unwrap() = Some(LockGuard::acquire(&path).unwrap());
            }));
        } else {
            *held.lock().unwrap() = Some(LockGuard::acquire(&path).unwrap());
        }
        let store = StatusStore::open(f.root.path()).unwrap();
        let started = Instant::now();
        let store = store.with_deadline(started + Duration::from_millis(600));
        let outcome = handle_ingest(
            &IngestContext {
                store: &store,
                consumers: Some(&f.consumers),
                liveness: &f.owner,
                http_client: &f.sink,
                now: crate::processes::Timestamp::now(),
            },
            Agent::Cursor,
            "beforeSubmitPrompt",
            r#"{"conversation_id":"chat"}"#,
            &HookEnvironment::default(),
            100,
        );
        let elapsed = started.elapsed();
        held.lock().unwrap().take();
        let problem = outcome
            .problem
            .expect("the held lock should report a timeout");
        assert!(
            problem.contains(lock),
            "{lock} after_delivery={after_delivery}: {problem} ({elapsed:?})"
        );
        if health_recorded {
            assert!(
                f.store
                    .health_problems()
                    .unwrap()
                    .iter()
                    .any(|recorded| recorded.message.contains(lock)),
                "{lock} after_delivery={after_delivery}: {problem}"
            );
        } else {
            assert!(
                problem.contains("failed to record health problems"),
                "{problem}"
            );
        }
        assert!(
            elapsed < Duration::from_secs(1),
            "{lock} after_delivery={after_delivery}: {elapsed:?}"
        );
        assert_eq!(
            f.bodies().len() - delivered_before,
            expected_deliveries,
            "{lock} after_delivery={after_delivery}: {problem} ({elapsed:?})"
        );
        assert_eq!(
            f.records().len(),
            expected_records,
            "{lock} after_delivery={after_delivery}: {problem} ({elapsed:?})"
        );
    }
}

struct Owner {
    identity: ProcessIdentity,
    shared: bool,
    nearest: Option<Agent>,
}

impl ProcessLiveness for Owner {
    fn process_is_alive(&self, _: &ProcessIdentity) -> bool {
        true
    }
}

impl ProcessLookup for Owner {
    fn owner_of(&self, _: u32, _: Agent) -> Option<ProcessIdentity> {
        Some(self.identity.clone())
    }

    fn nearest_agent(&self, _: u32) -> Option<(Agent, ProcessIdentity)> {
        self.nearest.map(|agent| (agent, self.identity.clone()))
    }

    fn has_exclusive_session(&self, _: &ProcessIdentity, _: Agent) -> bool {
        !self.shared
    }
}

type PostCallback = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Sink(
    Mutex<Vec<Value>>,
    Mutex<Option<PostCallback>>,
    Mutex<Option<PostCallback>>,
);

impl HttpClient for Sink {
    fn post_json(&self, _: &str, body: &[u8], _: std::time::Duration) -> Result<u16, String> {
        let before = self.2.lock().unwrap().take();
        if let Some(before) = before {
            before();
        }
        self.0
            .lock()
            .unwrap()
            .push(serde_json::from_slice(body).unwrap());
        let after = self.1.lock().unwrap().take();
        if let Some(after) = after {
            after();
        }
        Ok(200)
    }
}

struct Fixture {
    store: StatusStore,
    consumers: ConsumerStore,
    owner: Owner,
    sink: Sink,
    root: TempDir,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::Builder::new()
            .prefix("hooklinesinker-lifecycle-")
            .tempdir()
            .unwrap();
        let store = StatusStore::open(root.path()).unwrap();
        let consumers = ConsumerStore::open(root.path()).unwrap();
        consumers
            .register(&Consumer {
                name: "monitor".into(),
                protocol: 1,
                capabilities: vec![Capability::Status],
                sink: Some("http://127.0.0.1:7483/hook".into()),
            })
            .unwrap();
        Self {
            store,
            consumers,
            owner: Owner {
                identity: ProcessIdentity {
                    pid: 42,
                    started_at: "2026-09-18T00:00:00Z".into(),
                    host: "test-host".into(),
                },
                shared: false,
                nearest: None,
            },
            sink: Sink::default(),
            root,
        }
    }

    fn send(&self, agent: Agent, event: &str, payload: &Value) {
        self.send_in(agent, event, payload, &HookEnvironment::default());
    }

    fn context(&self) -> IngestContext<'_> {
        IngestContext {
            store: &self.store,
            consumers: Some(&self.consumers),
            liveness: &self.owner,
            http_client: &self.sink,
            now: crate::processes::Timestamp::now(),
        }
    }

    fn send_in(&self, agent: Agent, event: &str, payload: &Value, env: &HookEnvironment) {
        let outcome = handle_ingest(
            &self.context(),
            agent,
            event,
            &payload.to_string(),
            env,
            100,
        );
        assert!(
            outcome.problem.is_none(),
            "{agent:?} {event}: {:?}",
            outcome.problem
        );
    }

    fn send_at(&self, agent: Agent, event: &str, payload: &Value, observed_at: &str) {
        let input = payload.to_string();
        let normalized = normalize(
            agent,
            event,
            &input,
            &HookEnvironment::default(),
            Some(self.owner.identity.clone()),
        )
        .map(|normalized| match normalized {
            Normalized::Recordable(mut status, details, traits) => {
                status.observed_at = observed_at.to_string();
                Normalized::Recordable(status, details, traits)
            }
            other => other,
        });
        let outcome = handle_normalized(&self.context(), agent, event, &input, normalized);
        assert!(
            outcome.problem.is_none(),
            "{agent:?} {event}: {:?}",
            outcome.problem
        );
    }

    fn send_details(&self, agent: Agent, event: &str, payload: &Value, details: Details) {
        self.send_read(agent, event, payload, details, None);
    }

    fn send_annotation(&self, agent: Agent, event: &str, payload: &Value, details: Details) {
        self.send_read(agent, event, payload, details, Some(DetailKind::Annotation));
    }

    fn send_read(
        &self,
        agent: Agent,
        event: &str,
        payload: &Value,
        details: Details,
        kind: Option<DetailKind>,
    ) {
        let input = payload.to_string();
        let normalized = normalize(
            agent,
            event,
            &input,
            &HookEnvironment::default(),
            Some(self.owner.identity.clone()),
        )
        .map(|normalized| match normalized {
            Normalized::Recordable(status, _, traits) => Normalized::Recordable(
                status,
                details,
                EventTraits {
                    kind: kind.unwrap_or(traits.kind),
                    ..traits
                },
            ),
            other => other,
        });
        let outcome = handle_normalized(
            &IngestContext {
                store: &self.store,
                consumers: Some(&self.consumers),
                liveness: &self.owner,
                http_client: &self.sink,
                now: crate::processes::Timestamp::now(),
            },
            agent,
            event,
            &input,
            normalized,
        );
        assert!(
            outcome.problem.is_none(),
            "{agent:?} {event}: {:?}",
            outcome.problem
        );
    }

    fn ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self
            .store
            .running(&self.owner)
            .unwrap()
            .into_iter()
            .map(|s| s.session.id)
            .collect();
        ids.sort();
        ids
    }

    fn bodies(&self) -> Vec<Value> {
        self.sink.0.lock().unwrap().clone()
    }

    fn records(&self) -> Vec<(PathBuf, Value)> {
        std::fs::read_dir(self.root.path().join("status"))
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                let value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                (path, value)
            })
            .collect()
    }

    fn record(&self, id: &str) -> Value {
        self.records()
            .into_iter()
            .find(|(_, value)| value["session"]["id"] == id)
            .unwrap()
            .1
    }

    fn seed(&self, agent: Agent, id: &str, metadata: &Value) {
        let event = normalize(
            agent,
            events(agent).1,
            &json!({"session_id": id}).to_string(),
            &HookEnvironment::default(),
            Some(self.owner.identity.clone()),
        )
        .unwrap()
        .into_event()
        .unwrap();
        let mut stored = serde_json::to_value(&event).unwrap();
        stored
            .as_object_mut()
            .unwrap()
            .extend(metadata.as_object().unwrap().clone());
        std::fs::write(
            self.root
                .path()
                .join("status")
                .join(format!("{}.json", event.binding_id)),
            serde_json::to_vec(&stored).unwrap(),
        )
        .unwrap();
    }
}

const fn events(agent: Agent) -> (&'static str, &'static str, &'static str) {
    match agent {
        Agent::Antigravity => ("SessionStart", "PreInvocation", ""),
        Agent::Cursor => ("sessionStart", "preToolUse", "sessionEnd"),
        Agent::Pi => ("session_start", "agent_start", "session_shutdown"),
        Agent::Opencode | Agent::Kilo => (
            "tui.session.select",
            "session.status.busy",
            "session.deleted",
        ),
        _ => ("SessionStart", "PreToolUse", "SessionEnd"),
    }
}

fn start(agent: Agent, id: &str, source: &str) -> Value {
    match agent {
        Agent::Antigravity => {
            json!({
                "conversationId": id,
                "rootConversationId": id,
                "transcriptPath": format!("/home/test/.gemini/antigravity-cli/brain/{id}/.system_generated/logs/transcript.jsonl")
            })
        }
        Agent::Cursor => json!({"conversation_id": id}),
        Agent::Pi => json!({"session_id": id, "reason": source}),
        Agent::Opencode | Agent::Kilo => json!({"session_id": id}),
        _ => json!({"session_id": id, "source": source}),
    }
}

#[test]
fn exclusive_agents_replace_foreground_sessions_and_can_resume_them() {
    for agent in Agent::ALL.into_iter().filter(|agent| {
        !matches!(
            agent,
            Agent::Opencode
                | Agent::Kilo
                | Agent::Droid
                | Agent::Devin
                | Agent::Copilot
                | Agent::Goose
                | Agent::Antigravity
                | Agent::Cursor
        )
    }) {
        let mut fixture = Fixture::new();
        let (begin, activity, end) = events(agent);
        fixture.send(agent, begin, &start(agent, "a", "startup"));
        fixture.send(agent, activity, &json!({"session_id": "a"}));
        fixture.send(agent, begin, &start(agent, "b", "new"));
        fixture.send(agent, activity, &json!({"session_id": "b"}));
        assert_eq!(fixture.ids(), ["b"], "{agent:?}");
        let bodies = fixture.bodies();
        assert_eq!(bodies.len(), 5, "{agent:?}");
        assert_eq!(bodies[3]["event"], "swept");
        assert_eq!(bodies[3]["session"]["id"], "a");
        assert_eq!(bodies[3]["running"], false);

        fixture.store = StatusStore::open(fixture.root.path()).unwrap();
        fixture.send(agent, activity, &json!({"session_id": "a"}));
        fixture.send(agent, end, &json!({"session_id": "a"}));
        fixture.send(agent, begin, &start(agent, "a", "startup"));
        assert_eq!(fixture.bodies(), bodies, "{agent:?}");
        assert_eq!(fixture.ids(), ["b"]);

        fixture.send(agent, begin, &start(agent, "a", "resume"));
        fixture.send(agent, activity, &json!({"session_id": "a"}));
        let before = fixture.bodies();
        fixture.send(agent, activity, &json!({"session_id": "b"}));
        assert_eq!(fixture.bodies(), before);
        assert_eq!(fixture.ids(), ["a"], "{agent:?}");
        assert_eq!(
            fixture.store.running(&fixture.owner).unwrap()[0].phase,
            Phase::Working
        );
    }
}

#[test]
fn agents_with_session_end_ignore_later_activity() {
    for agent in Agent::ALL
        .into_iter()
        .filter(|agent| !events(*agent).2.is_empty())
    {
        let mut fixture = Fixture::new();
        fixture.owner.nearest = Some(agent);
        let (begin, activity, end) = events(agent);
        fixture.send(agent, begin, &start(agent, "a", "startup"));
        fixture.send(agent, end, &start(agent, "a", ""));
        let before = fixture.bodies();
        assert_eq!(before.len(), 2);
        assert_eq!(before[1]["running"], false);
        fixture.send(agent, activity, &start(agent, "a", ""));
        assert_eq!(fixture.bodies(), before, "{agent:?}");
        assert_eq!(fixture.ids(), Vec::<String>::new());
    }
}

#[test]
fn foreground_activity_replaces_legacy_records_when_start_was_missed() {
    for agent in Agent::ALL.into_iter().filter(|agent| {
        !matches!(
            agent,
            Agent::Opencode
                | Agent::Kilo
                | Agent::Droid
                | Agent::Devin
                | Agent::Copilot
                | Agent::Antigravity
                | Agent::Cursor
        )
    }) {
        let fixture = Fixture::new();
        fixture.seed(agent, "a", &json!({}));
        fixture.send(agent, events(agent).1, &json!({"session_id": "b"}));
        assert_eq!(fixture.ids(), ["b"], "{agent:?}");
        assert_eq!(fixture.bodies()[1]["session"]["id"], "a");
        assert_eq!(fixture.bodies()[1]["running"], false);
    }
}

#[test]
fn agents_with_the_same_process_and_session_ids_stay_independent() {
    let mut fixture = Fixture::new();
    for agent in Agent::ALL {
        fixture.owner.nearest = Some(agent);
        fixture.send(agent, events(agent).0, &start(agent, "a", "startup"));
    }
    let mut expected_count = Agent::ALL.len();
    for agent in Agent::ALL {
        fixture.owner.nearest = Some(agent);
        fixture.send(agent, events(agent).0, &start(agent, "b", "new"));
        let sessions = fixture.store.running(&fixture.owner).unwrap();
        let expected = if matches!(
            agent,
            Agent::Opencode
                | Agent::Kilo
                | Agent::Droid
                | Agent::Devin
                | Agent::Copilot
                | Agent::Antigravity
                | Agent::Cursor
        ) {
            expected_count += 1;
            vec!["a", "b"]
        } else {
            vec!["b"]
        };
        assert_eq!(sessions.len(), expected_count);
        let mut ids: Vec<_> = sessions
            .iter()
            .filter(|session| session.agent == agent)
            .map(|session| session.session.id.as_str())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, expected, "{agent:?}");
    }
}

#[test]
fn codex_children_cannot_replace_or_reclassify_the_parent() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "a", "startup"),
    );
    fixture.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "worker"}),
    );
    fixture.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "child", "agent_id": "worker"}),
    );
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "b", "fork"),
    );
    fixture.send(Agent::Codex, "PreToolUse", &json!({"session_id": "child"}));
    assert_eq!(fixture.ids(), ["b", "child"]);
    let before = fixture.bodies();
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "a", "source": "resume", "agent_id": "worker"}),
    );
    assert_eq!(fixture.bodies(), before);
}

#[test]
fn pi_forks_and_qwen_branches_replace_the_foreground() {
    for (agent, source) in [(Agent::Pi, "fork"), (Agent::Qwen, "branch")] {
        let fixture = Fixture::new();
        fixture.send(agent, events(agent).0, &start(agent, "a", "startup"));
        fixture.send(agent, events(agent).0, &start(agent, "b", source));
        assert_eq!(fixture.ids(), ["b"], "{agent:?}");
    }
}

#[test]
fn opencode_preserves_independent_sessions_and_selection_preserves_phase() {
    let fixture = Fixture::new();
    fixture.seed(Agent::Opencode, "legacy", &json!({}));
    for id in ["root", "child", "selected-a"] {
        fixture.send(
            Agent::Opencode,
            "session.status.busy",
            &json!({"session_id": id}),
        );
    }
    fixture.send(
        Agent::Opencode,
        "permission.asked",
        &json!({"session_id": "selected-a"}),
    );
    fixture.send(
        Agent::Opencode,
        "tui.session.select",
        &json!({"session_id": "selected-a"}),
    );
    let sessions = fixture.store.running(&fixture.owner).unwrap();
    assert_eq!(
        sessions
            .iter()
            .find(|s| s.session.id == "selected-a")
            .unwrap()
            .phase,
        Phase::Permission
    );
    assert_eq!(fixture.bodies().last().unwrap()["phase"], "permission");
    fixture.send(
        Agent::Opencode,
        "tui.session.select",
        &json!({"session_id": "selected-b"}),
    );
    fixture.send(
        Agent::Opencode,
        "session.status.busy",
        &json!({"session_id": "selected-a"}),
    );
    assert_eq!(
        fixture.ids(),
        ["child", "legacy", "root", "selected-a", "selected-b"]
    );
    assert_eq!(
        fixture.bodies().last().unwrap()["session"]["id"],
        "selected-a"
    );
    assert_eq!(fixture.bodies().last().unwrap()["phase"], "working");
    fixture.send(
        Agent::Opencode,
        "permission.asked",
        &json!({"session_id": "selected-a"}),
    );
    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 8);
    assert!(bodies.iter().all(|body| body["running"] == true));
    assert_eq!(bodies.last().unwrap()["session"]["id"], "selected-a");
    assert_eq!(bodies.last().unwrap()["phase"], "permission");
    fixture.send(
        Agent::Opencode,
        "session.deleted",
        &json!({"session_id": "selected-a"}),
    );
    assert_eq!(fixture.ids(), ["child", "legacy", "root", "selected-b"]);
    assert_eq!(
        fixture.bodies().last().unwrap()["session"]["id"],
        "selected-a"
    );
    assert_eq!(fixture.bodies().last().unwrap()["running"], false);
}

#[test]
fn opencode_v2_counts_a_delivery_that_arrives_after_the_ledger_is_reset() {
    let fixture = Fixture::new();
    let input =
        json!({"session_id":"root","cwd":"/work/a","server_managed":true,"phase":"working"});
    fixture.send(Agent::Opencode, "session.status.busy", &input);
    assert_eq!(fixture.store.reset(&fixture.owner).unwrap().removed, 1);
    fixture.send(Agent::Opencode, "session.inbox.delivered", &input);

    let sessions = fixture.store.running(&fixture.owner).unwrap();
    let [status] = sessions.as_slice() else {
        panic!("expected one session: {sessions:?}");
    };
    assert_eq!(status.phase, Phase::Working);
    assert_eq!(status.activity.turns, 1);
    assert_eq!(fixture.bodies()[1], serde_json::to_value(status).unwrap());
}

#[test]
fn opencode_v2_withdraws_only_the_current_location_and_can_resume_after_reload() {
    let fixture = Fixture::new();
    let source = json!({"session_id":"root","cwd":"/work/a","server_managed":true,"phase":"working","move_seq":11});
    let destination = json!({"session_id":"root","cwd":"/work/b","server_managed":true,"phase":"working","move_seq":12});
    fixture.send(Agent::Opencode, "session.status.busy", &source);
    fixture.send(Agent::Opencode, "session.inbox.delivered", &source);
    fixture.send(Agent::Opencode, "session.moved", &destination);
    fixture.send(Agent::Opencode, "session.moved", &source);
    fixture.send(Agent::Opencode, "session.idle", &source);
    fixture.send(Agent::Opencode, "session.plugin.unloaded", &source);

    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 3);
    let moved = &bodies[2];
    assert_eq!(moved["bindingId"], bodies[1]["bindingId"]);
    assert_eq!(moved["session"]["cwd"], "/work/b");
    assert_eq!(moved["phase"], "working");
    assert_eq!(moved["activity"]["turns"], 1);
    assert_eq!(fixture.ids(), ["root"]);

    fixture.send(Agent::Opencode, "session.plugin.unloaded", &destination);
    assert_eq!(fixture.ids(), [] as [String; 0]);
    assert_eq!(fixture.bodies()[3]["running"], false);
    fixture.send(Agent::Opencode, "session.inbox.delivered", &destination);
    let resumed = &fixture.bodies()[4];
    assert_eq!(resumed["bindingId"], moved["bindingId"]);
    assert_eq!(resumed["running"], true);
    assert_eq!(resumed["phase"], "working");
    assert_eq!(resumed["activity"]["turns"], 2);
    assert_eq!(fixture.ids(), ["root"]);

    fixture.send(Agent::Opencode, "session.deleted", &destination);
    fixture.send(Agent::Opencode, "session.idle", &destination);
    assert_eq!(fixture.ids(), [] as [String; 0]);
    assert_eq!(fixture.bodies().len(), 6);
    assert_eq!(fixture.bodies()[5]["event"], "session.deleted");
}

#[test]
fn opencode_v2_sink_converges_when_a_source_withdrawal_arrives_after_the_move() {
    use std::sync::mpsc::channel;
    use std::time::Duration;

    let fixture = Fixture::new();
    let source = json!({"session_id":"root","cwd":"/work/a","server_managed":true});
    let destination = json!({"session_id":"root","cwd":"/work/b","server_managed":true,"phase":"working","move_seq":5});
    fixture.send(Agent::Opencode, "session.status.busy", &source);
    let (arrived, wait_for_withdrawal) = channel();
    let (release, wait_for_move) = channel();
    *fixture.sink.2.lock().unwrap() = Some(Box::new(move || {
        arrived.send(()).unwrap();
        wait_for_move.recv_timeout(Duration::from_secs(2)).unwrap();
    }));
    std::thread::scope(|scope| {
        scope.spawn(|| fixture.send(Agent::Opencode, "session.plugin.unloaded", &source));
        wait_for_withdrawal
            .recv_timeout(Duration::from_secs(2))
            .unwrap();
        fixture.send(Agent::Opencode, "session.moved", &destination);
        release.send(()).unwrap();
    });

    let bodies = fixture.bodies();
    assert_eq!(
        bodies
            .iter()
            .map(|body| body["event"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "session.status.busy",
            "session.moved",
            "session.plugin.unloaded",
            "resend:session.moved",
        ]
    );
    assert_eq!(bodies[2]["running"], false);
    assert_eq!(bodies[3]["session"]["cwd"], "/work/b");
    assert_eq!(bodies[3]["phase"], "working");
    assert_eq!(bodies[3]["running"], true);
    let (ledger, moved) = revision_of(&bodies[1]);
    let (withdrawal_ledger, withdrawn) = revision_of(&bodies[2]);
    assert_eq!(ledger, withdrawal_ledger);
    assert!(moved > withdrawn);
    assert_eq!(bodies[3]["revision"], bodies[1]["revision"]);
}

#[test]
fn kilo_preserves_independent_sessions_and_selection_preserves_phase() {
    let fixture = Fixture::new();
    fixture.seed(Agent::Kilo, "legacy", &json!({}));
    for id in ["root", "child", "selected-a"] {
        fixture.send(
            Agent::Kilo,
            "session.status.busy",
            &json!({"session_id": id}),
        );
    }
    fixture.send(
        Agent::Kilo,
        "permission.asked",
        &json!({"session_id": "selected-a"}),
    );
    fixture.send(
        Agent::Kilo,
        "tui.session.select",
        &json!({"session_id": "selected-a"}),
    );
    let sessions = fixture.store.running(&fixture.owner).unwrap();
    assert_eq!(
        sessions
            .iter()
            .find(|s| s.session.id == "selected-a")
            .unwrap()
            .phase,
        Phase::Permission
    );
    assert_eq!(fixture.bodies().last().unwrap()["phase"], "permission");
    fixture.send(
        Agent::Kilo,
        "tui.session.select",
        &json!({"session_id": "selected-b"}),
    );
    fixture.send(
        Agent::Kilo,
        "session.status.busy",
        &json!({"session_id": "selected-a"}),
    );
    assert_eq!(
        fixture.ids(),
        ["child", "legacy", "root", "selected-a", "selected-b"]
    );
    assert_eq!(
        fixture.bodies().last().unwrap()["session"]["id"],
        "selected-a"
    );
    assert_eq!(fixture.bodies().last().unwrap()["phase"], "working");
    fixture.send(
        Agent::Kilo,
        "permission.asked",
        &json!({"session_id": "selected-a"}),
    );
    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 8);
    assert!(bodies.iter().all(|body| body["running"] == true));
    assert_eq!(bodies.last().unwrap()["session"]["id"], "selected-a");
    assert_eq!(bodies.last().unwrap()["phase"], "permission");
    fixture.send(
        Agent::Kilo,
        "session.deleted",
        &json!({"session_id": "selected-a"}),
    );
    assert_eq!(fixture.ids(), ["child", "legacy", "root", "selected-b"]);
    assert_eq!(
        fixture.bodies().last().unwrap()["session"]["id"],
        "selected-a"
    );
    assert_eq!(fixture.bodies().last().unwrap()["running"], false);
}

#[test]
fn shared_processes_keep_root_sessions_independent_including_on_resume() {
    for agent in [Agent::Codex, Agent::Qwen, Agent::Kimi, Agent::Goose] {
        let mut fixture = Fixture::new();
        fixture.owner.shared = true;
        for id in ["a", "b"] {
            fixture.send(agent, events(agent).0, &start(agent, id, "startup"));
        }
        fixture.send(agent, events(agent).2, &json!({"session_id": "a"}));
        fixture.send(agent, events(agent).0, &start(agent, "a", "resume"));
        assert_eq!(fixture.ids(), ["a", "b"], "{agent:?}");
    }
}

#[test]
fn qwen_attributed_sessions_preserve_other_channels() {
    let fixture = Fixture::new();
    for id in ["a", "b"] {
        fixture.send(Agent::Qwen, "SessionStart", &json!({"session_id": id, "source": "startup", "source_type": "channel", "source_id": id}));
    }
    fixture.send(Agent::Qwen, "SessionEnd", &json!({"session_id": "a"}));
    fixture.send(
        Agent::Qwen,
        "SessionStart",
        &json!({"session_id": "a", "source": "resume", "source_type": "channel", "source_id": "a"}),
    );
    assert_eq!(fixture.ids(), ["a", "b"]);
}

#[test]
fn legacy_claude_lifecycle_markers_survive_the_upgrade() {
    let fixture = Fixture::new();
    fixture.seed(
        Agent::Claude,
        "retired",
        &json!({"claudeRetired": true, "running": false}),
    );
    fixture.seed(Agent::Claude, "fork", &json!({"claudeParallel": true}));
    fixture.send(
        Agent::Claude,
        "PreToolUse",
        &json!({"session_id": "retired"}),
    );
    assert_eq!(fixture.bodies(), Vec::<Value>::new());
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "foreground", "startup"),
    );
    assert_eq!(fixture.ids(), ["foreground", "fork"]);
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "retired", "resume"),
    );
    assert_eq!(fixture.ids(), ["fork", "retired"]);
}

#[test]
fn a_wrongly_typed_lifecycle_hint_still_records_the_session() {
    for (agent, field) in [(Agent::Codex, "source"), (Agent::Pi, "reason")] {
        let fixture = Fixture::new();
        fixture.send(agent, events(agent).0, &start(agent, "a", "startup"));
        let before = fixture.bodies();
        let mut payload = json!({"session_id": "b"});
        payload[field] = json!({"private": "payload"});
        let outcome = handle_ingest(
            &IngestContext {
                store: &fixture.store,
                consumers: Some(&fixture.consumers),
                liveness: &fixture.owner,
                http_client: &fixture.sink,
                now: crate::processes::Timestamp::now(),
            },
            agent,
            events(agent).0,
            &payload.to_string(),
            &HookEnvironment::default(),
            100,
        );
        // The hint only classifies the session's role, so a wrong type must not discard a
        // status event normalize already accepted.
        assert_eq!(outcome.problem, None, "{agent:?}");
        assert_eq!(fixture.ids(), ["b"], "{agent:?}");
        let delivered = fixture.bodies();
        assert!(delivered.len() > before.len(), "{agent:?}");
        for body in &delivered {
            let text = body.to_string();
            assert!(
                !text.contains("private"),
                "{agent:?} leaked a hint value: {text}"
            );
            assert!(
                !text.contains("payload"),
                "{agent:?} leaked a hint value: {text}"
            );
        }
    }
}

#[test]
fn lifecycle_metadata_stays_out_of_the_wire_protocol() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "child", "agent_id": "worker"}),
    );
    let wire = fixture.bodies().pop().unwrap();
    let mut keys: Vec<_> = wire
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, WIRE_KEYS);
    let _: StatusEvent = serde_json::from_value(wire).unwrap();
}

const WIRE_KEYS: [&str; 15] = [
    "activity",
    "agent",
    "bindingId",
    "event",
    "git",
    "observedAt",
    "phase",
    "process",
    "protocol",
    "remoteHost",
    "revision",
    "running",
    "session",
    "terminal",
    "tmux",
];

fn codex(fixture: &Fixture, event: &str, payload: &Value) {
    fixture.send(Agent::Codex, event, payload);
}

fn codex_started(fixture: &Fixture) {
    codex(
        fixture,
        "SessionStart",
        &start(Agent::Codex, "a", "startup"),
    );
}

fn last_body(fixture: &Fixture) -> Value {
    fixture.bodies().pop().unwrap()
}

#[test]
fn claude_ask_user_question_waits_and_answer_resumes_work() {
    for child in [None, Some("worker")] {
        for resumed in ["PostToolUse", "PostToolUseFailure", "UserPromptSubmit"] {
            let fixture = Fixture::new();
            fixture.send(Agent::Claude, "SessionStart", &json!({"session_id": "a"}));
            fixture.send(
                Agent::Claude,
                "UserPromptSubmit",
                &json!({"session_id": "a"}),
            );
            let question = json!({
                "session_id": "a", "tool_name": "AskUserQuestion", "agent_id": child,
                "background_tasks": [{"type": "subagent", "status": "running"}]
            });
            for event in ["PreToolUse", "PermissionRequest"] {
                fixture.send(Agent::Claude, event, &question);
                let body = last_body(&fixture);
                assert_eq!(body["phase"], "permission", "{event} {child:?}");
                assert_eq!(body["activity"]["subagents"], 1);
                assert_eq!(body["running"], true);
                assert_eq!(
                    fixture.store.running(&fixture.owner).unwrap()[0].phase,
                    Phase::Permission
                );
                // The root's own wait is its own phase; a child's wait is tracked on
                // the root without overwriting it.
                let record = fixture.record("a");
                let wait = child.map_or_else(
                    || record["ownPhase"].clone(),
                    |id| {
                        let key = format!("prov:{}", crate::children::child_key(id));
                        record["children"][&key].clone()
                    },
                );
                assert_eq!(wait, "permission", "{event} {child:?}");
                assert_eq!(
                    record["ownPhase"],
                    if child.is_some() {
                        "working"
                    } else {
                        "permission"
                    },
                    "{event} {child:?}"
                );
            }
            fixture.send(Agent::Claude, resumed, &question);
            assert_eq!(
                last_body(&fixture)["phase"],
                "working",
                "{resumed} {child:?}"
            );
            assert_eq!(
                fixture.store.running(&fixture.owner).unwrap()[0].phase,
                Phase::Working
            );
            assert!(last_body(&fixture)["activity"].get("tool").is_none());
            if child.is_some() {
                assert!(fixture.record("a").get("children").is_none());
            }
            fixture.send(
                Agent::Claude,
                "PermissionRequest",
                &json!({"session_id": "a", "tool_name": "Bash"}),
            );
            assert_eq!(last_body(&fixture)["phase"], "permission");
            assert_eq!(
                fixture.store.running(&fixture.owner).unwrap()[0].phase,
                Phase::Permission
            );
        }
    }
}

#[test]
fn claude_ask_user_question_in_a_separate_child_preserves_the_parent() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "parent"}),
    );
    let parent = fixture.record("parent");
    let question =
        json!({"session_id": "child", "agent_id": "worker", "tool_name": "AskUserQuestion"});
    for event in ["PreToolUse", "PermissionRequest"] {
        fixture.send(Agent::Claude, event, &question);
        assert_eq!(last_body(&fixture)["phase"], "permission");
        assert_eq!(fixture.record("parent"), parent);
        assert_eq!(fixture.ids(), ["child", "parent"]);
    }
    fixture.send(Agent::Claude, "PostToolUse", &question);
    assert_eq!(last_body(&fixture)["phase"], "working");
    assert_eq!(fixture.record("parent"), parent);
}

#[test]
fn claude_interrupt_settles_tool_dialogs() {
    for (event, tool) in [
        ("PreToolUse", "AskUserQuestion"),
        ("PermissionRequest", "Bash"),
    ] {
        let fixture = Fixture::new();
        let session = json!({"session_id": "a"});
        fixture.send(Agent::Claude, "SessionStart", &session);
        fixture.send(Agent::Claude, "UserPromptSubmit", &session);
        fixture.send(
            Agent::Claude,
            event,
            &json!({"session_id": "a", "tool_name": tool}),
        );
        assert_eq!(last_body(&fixture)["phase"], "permission", "{tool}");

        fixture.send(
            Agent::Claude,
            "Interrupt",
            &json!({
                "session_id": "a",
                "source": "user",
                "reason": "permission_denied",
                "via": "terminal",
            }),
        );
        let settled = last_body(&fixture);
        assert_eq!(settled["event"], "Interrupt", "{tool}");
        assert_eq!(settled["phase"], "idle", "{tool}");
        assert_eq!(settled["running"], true, "{tool}");
        assert_eq!(
            fixture.store.running(&fixture.owner).unwrap()[0].phase,
            Phase::Idle,
        );
    }
}

#[test]
fn claude_child_permission_survives_root_activity_until_the_childs_next_event() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    // The child asks with no observed start, so the wait is tracked provisionally.
    fixture.send(
        Agent::Claude,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
    );
    assert_eq!(last_body(&fixture)["event"], "child:PermissionRequest");
    assert_eq!(fixture.record("a")["ownPhase"], "working");

    // A root turn, a root tool, and a root Stop that still lists the child live each
    // keep the open prompt reported.
    for (event, payload) in [
        ("UserPromptSubmit", json!({"session_id": "a"})),
        (
            "PreToolUse",
            json!({"session_id": "a", "tool_name": "Read"}),
        ),
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [
                {"id": "w1", "type": "subagent", "status": "running"}
            ]}),
        ),
    ] {
        fixture.send(Agent::Claude, event, &payload);
        let body = last_body(&fixture);
        assert_eq!(body["phase"], "permission", "{event}");
        assert_eq!(body["event"], event);
        assert_eq!(fixture.record("a")["phase"], "permission", "{event}");
    }
    assert_eq!(last_body(&fixture)["activity"]["subagents"], 1);

    // The child's next tool event restores working and clears the wait.
    fixture.send(
        Agent::Claude,
        "PostToolUseFailure",
        &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash", "error": "x"}),
    );
    let resumed = last_body(&fixture);
    assert_eq!(resumed["event"], "child:PostToolUseFailure");
    assert_eq!(resumed["phase"], "working");
    assert!(fixture.record("a").get("children").is_none());
}

#[test]
fn claude_child_waits_clear_on_reliable_evidence_only() {
    // Each row starts from the same open child wait, then sends one settling event.
    for (event, payload, expected) in [
        // A Stop with no live child work, or one that names the child finished, clears it.
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": []}),
            "idle",
        ),
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [
                {"id": "w1", "type": "subagent", "status": "completed"}
            ]}),
            "idle",
        ),
        // Only different identified live children: the wait clears and the remaining
        // live background work keeps a Stop working.
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [
                {"id": "other", "type": "subagent", "status": "running"}
            ]}),
            "working",
        ),
        // A live entry without an ID could be the tracked child, so the wait stays.
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [
                {"type": "subagent", "status": "running"}
            ]}),
            "permission",
        ),
        // A non-object entry cannot be identified, so it keeps the wait too.
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [1]}),
            "permission",
        ),
        // Non-child background work does not hold the session, and a list with no
        // live child work at all clears the wait.
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [
                {"id": "sh1", "type": "shell", "status": "running"}
            ]}),
            "idle",
        ),
        // A pending subagent is still live.
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [
                {"id": "w1", "type": "subagent", "status": "pending"}
            ]}),
            "permission",
        ),
        // An entry naming the child finished clears its wait even beside a live
        // entry without an ID.
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": [
                {"id": "w1", "type": "subagent", "status": "completed"},
                {"type": "subagent", "status": "running"}
            ]}),
            "working",
        ),
        // Absent or malformed lists carry no evidence either way.
        ("Stop", json!({"session_id": "a"}), "permission"),
        (
            "Stop",
            json!({"session_id": "a", "background_tasks": "x"}),
            "permission",
        ),
        // A StopFailure keeps its idle mapping, and its explicit list is the same
        // disappearance evidence.
        (
            "StopFailure",
            json!({"session_id": "a", "error": "rate limited", "background_tasks": []}),
            "idle",
        ),
        (
            "StopFailure",
            json!({"session_id": "a", "error": "rate limited", "background_tasks": [
                {"id": "other", "type": "subagent", "status": "running"}
            ]}),
            "idle",
        ),
        (
            "StopFailure",
            json!({"session_id": "a", "error": "rate limited", "background_tasks": [
                {"type": "subagent", "status": "running"}
            ]}),
            "permission",
        ),
        (
            "StopFailure",
            json!({"session_id": "a", "error": "rate limited"}),
            "permission",
        ),
        // The child's own next tool event clears its wait.
        (
            "PostToolUse",
            json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
            "working",
        ),
    ] {
        let (body, record) = after_open_wait(event, &payload);
        assert_eq!(body["phase"], expected, "{event} {payload}");
        assert_eq!(record["phase"], expected, "{event} {payload}");
    }
}

// Opens one child wait from a working root, then sends the settling event.
fn after_open_wait(event: &str, payload: &Value) -> (Value, Value) {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    fixture.send(
        Agent::Claude,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
    );
    fixture.send(Agent::Claude, event, payload);
    (last_body(&fixture), fixture.record("a"))
}

#[test]
fn claude_child_waits_stay_independent_of_each_other_and_the_root() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    // Two children waiting: one child's next event clears only its own wait.
    for id in ["w1", "w2"] {
        fixture.send(
            Agent::Claude,
            "PermissionRequest",
            &json!({"session_id": "a", "agent_id": id, "tool_name": "Bash"}),
        );
    }
    fixture.send(
        Agent::Claude,
        "PostToolUse",
        &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "permission");

    // The root's own wait survives another child's activity and settles on its own
    // interrupt, which leaves the child's wait untouched.
    fixture.send(
        Agent::Claude,
        "PermissionRequest",
        &json!({"session_id": "a", "tool_name": "Bash"}),
    );
    fixture.send(
        Agent::Claude,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "w3", "tool_name": "Grep"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "permission");
    assert_eq!(fixture.record("a")["ownPhase"], "permission");
    fixture.send(
        Agent::Claude,
        "Interrupt",
        &json!({"session_id": "a", "source": "user", "reason": "permission_denied"}),
    );
    let interrupted = last_body(&fixture);
    assert_eq!(interrupted["event"], "Interrupt");
    assert_eq!(interrupted["phase"], "permission");
    assert_eq!(fixture.record("a")["ownPhase"], "idle");

    // The child that answers its prompt reports through the session for that event,
    // and the next root stop settles from the root's own phase.
    fixture.send(
        Agent::Claude,
        "PostToolUse",
        &json!({"session_id": "a", "agent_id": "w2", "tool_name": "Bash"}),
    );
    assert_eq!(last_body(&fixture)["event"], "child:PostToolUse");
    assert_eq!(last_body(&fixture)["phase"], "working");
    assert!(fixture.record("a").get("children").is_none());
    fixture.send(Agent::Claude, "Stop", &json!({"session_id": "a"}));
    assert_eq!(last_body(&fixture)["phase"], "idle");
    assert_eq!(
        fixture.store.running(&fixture.owner).unwrap()[0].phase,
        Phase::Idle
    );
}

#[test]
fn claude_child_events_keep_the_background_task_count() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    fixture.send(
        Agent::Claude,
        "Stop",
        &json!({"session_id": "a", "background_tasks": [
                {"id": "w1", "type": "subagent", "status": "running"},
                {"id": "w2", "type": "subagent", "status": "running"}
        ]}),
    );
    assert_eq!(last_body(&fixture)["activity"]["subagents"], 2);
    // A child event keeps the reported count instead of replacing it with its prompt.
    fixture.send(
        Agent::Claude,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
    );
    let asked = last_body(&fixture);
    assert_eq!(asked["phase"], "permission");
    assert_eq!(asked["activity"]["subagents"], 2);
}

#[test]
fn claude_stopped_roots_settle_idle_unless_a_child_waits() {
    // A started child's ordinary work never holds the session, so a StopFailure or
    // Interrupt with live listed children settles idle with its problem, as on main —
    // and a synchronous Stop with an empty list settles idle the same way.
    for (event, tasks, problem) in [
        (
            "StopFailure",
            json!([{"id": "w1", "type": "subagent", "status": "running"}]),
            json!("rate_limited"),
        ),
        (
            "Interrupt",
            json!([{"id": "w1", "type": "subagent", "status": "running"}]),
            Value::Null,
        ),
        ("Stop", json!([]), Value::Null),
    ] {
        let fixture = Fixture::new();
        fixture.send(
            Agent::Claude,
            "SessionStart",
            &start(Agent::Claude, "a", "startup"),
        );
        fixture.send(
            Agent::Claude,
            "UserPromptSubmit",
            &json!({"session_id": "a"}),
        );
        fixture.send(
            Agent::Claude,
            "SubagentStart",
            &json!({"session_id": "a", "agent_id": "w1"}),
        );
        fixture.send(
            Agent::Claude,
            event,
            &json!({"session_id": "a", "error": "rate limited", "background_tasks": tasks}),
        );
        let settled = last_body(&fixture);
        assert_eq!(settled["event"], event);
        assert_eq!(settled["phase"], "idle", "{event}");
        assert_eq!(settled["activity"]["problem"], problem, "{event}");
        assert!(fixture.record("a").get("children").is_none(), "{event}");
    }

    // A stopped root still reports permission while a child waits, and a StopFailure
    // keeps its problem token while doing so.
    for (event, problem) in [
        ("Stop", Value::Null),
        ("StopFailure", json!("rate_limited")),
        ("Interrupt", Value::Null),
    ] {
        let fixture = Fixture::new();
        fixture.send(
            Agent::Claude,
            "SessionStart",
            &start(Agent::Claude, "a", "startup"),
        );
        fixture.send(
            Agent::Claude,
            "UserPromptSubmit",
            &json!({"session_id": "a"}),
        );
        fixture.send(
            Agent::Claude,
            "PermissionRequest",
            &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
        );
        fixture.send(
            Agent::Claude,
            event,
            &json!({"session_id": "a", "error": "rate limited", "background_tasks": [
                {"id": "w1", "type": "subagent", "status": "running"}
            ]}),
        );
        let stopped = last_body(&fixture);
        assert_eq!(stopped["event"], event);
        assert_eq!(stopped["phase"], "permission", "{event}");
        assert_eq!(stopped["activity"]["problem"], problem, "{event}");
    }
}

#[test]
fn claude_stop_clears_only_the_waits_its_list_shows_gone() {
    // Two children wait while the root rests; a Stop that names one finished and the
    // other live clears exactly the named one.
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    for id in ["w1", "w2"] {
        fixture.send(
            Agent::Claude,
            "PermissionRequest",
            &json!({"session_id": "a", "agent_id": id, "tool_name": "Bash"}),
        );
    }
    fixture.send(
        Agent::Claude,
        "Stop",
        &json!({"session_id": "a", "background_tasks": [
            {"id": "w1", "type": "subagent", "status": "completed"},
            {"id": "w2", "type": "subagent", "status": "running"}
        ]}),
    );
    let stopped = last_body(&fixture);
    assert_eq!(stopped["event"], "Stop");
    assert_eq!(stopped["phase"], "permission");
    // The still-listed child's wait survives the Stop and settles on its own next
    // event; the named-finished child's wait is gone, so the session then rests.
    fixture.send(
        Agent::Claude,
        "PostToolUse",
        &json!({"session_id": "a", "agent_id": "w2", "tool_name": "Bash"}),
    );
    let answered = last_body(&fixture);
    assert_eq!(answered["event"], "child:PostToolUse");
    assert_eq!(answered["phase"], "working");
    fixture.send(Agent::Claude, "Stop", &json!({"session_id": "a"}));
    let settled = last_body(&fixture);
    assert_eq!(settled["event"], "Stop");
    assert_eq!(settled["phase"], "idle");
}

#[test]
fn claude_child_events_before_any_root_record_leave_no_working_hold() {
    // Hooks can be installed mid-session, so a child's event can be the first one seen.
    // Its ordinary work reports through the record's own phase and never enters the
    // children map, so an interrupt settles as on main.
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
    );
    let started = last_body(&fixture);
    assert_eq!(started["phase"], "working");
    assert!(fixture.record("a").get("children").is_none());
    fixture.send(
        Agent::Claude,
        "Interrupt",
        &json!({"session_id": "a", "source": "user", "reason": "permission_denied"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "idle");

    // A child's permission prompt as the first event opens a tracked wait that survives
    // the root's own first activity.
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "w1", "tool_name": "Bash"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "permission");
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "permission");
}

#[test]
fn claude_child_ids_stay_out_of_storage_sinks_and_diagnostics() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    fixture.send(
        Agent::Claude,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "worker-w1", "tool_name": "Bash"}),
    );
    fixture.send(
        Agent::Claude,
        "Stop",
        &json!({"session_id": "a", "background_tasks": [
            {"id": "worker-w1", "type": "subagent", "status": "running"}
        ]}),
    );
    assert_eq!(last_body(&fixture)["phase"], "permission");
    let key = format!("prov:{}", crate::children::child_key("worker-w1"));
    assert_eq!(fixture.record("a")["children"][&key], "permission");
    let mut outputs = fixture.bodies();
    outputs.extend(fixture.records().into_iter().map(|(_, record)| record));
    for output in &outputs {
        let encoded = output.to_string();
        assert!(!encoded.contains("worker-w1"), "leaked: {encoded}");
    }
    let health = serde_json::to_string(&fixture.store.health_problems().unwrap()).unwrap();
    assert!(!health.contains("worker-w1"), "leaked: {health}");
}

#[test]
fn codex_child_activity_keeps_the_root_working_after_its_stop() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    let last = last_body(&fixture);
    assert_eq!(last["session"]["id"], "a");
    assert_eq!(last["event"], "Stop");
    assert_eq!(last["phase"], "working");
    assert_eq!(fixture.ids(), ["a"]);
    for body in fixture.bodies() {
        let mut keys: Vec<_> = body.as_object().unwrap().keys().cloned().collect();
        keys.sort_unstable();
        if body["event"] == "SessionStart" {
            assert_eq!(keys, WIRE_KEYS);
        } else {
            let mut expected = WIRE_KEYS.to_vec();
            expected.push("lastPromptAt");
            expected.sort_unstable();
            assert_eq!(keys, expected);
        }
    }
    assert_eq!(
        fixture.store.running(&fixture.owner).unwrap()[0].phase,
        Phase::Working
    );
}

#[test]
fn codex_child_events_without_a_start_change_nothing() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    let before = fixture.bodies();
    codex(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "g"}),
    );
    assert_eq!(fixture.bodies(), before);
    let record = fixture.record("a");
    assert_eq!(record["event"], "Stop");
    assert!(record.get("children").is_none());
}

#[test]
fn codex_child_permission_surfaces_on_the_root() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(
        &fixture,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let last = last_body(&fixture);
    assert_eq!(last["phase"], "permission");
    assert_eq!(last["event"], "child:PermissionRequest");
    assert_eq!(last["session"]["id"], "a");
}

#[test]
fn codex_untracked_child_permission_surfaces_and_clears() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let permission = last_body(&fixture);
    assert_eq!(permission["phase"], "permission");
    assert_eq!(permission["event"], "child:PermissionRequest");
    assert_eq!(permission["session"]["id"], "a");

    codex(
        &fixture,
        "PostToolUse",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let cleared = last_body(&fixture);
    assert_eq!(cleared["phase"], "idle");
    assert_eq!(cleared["event"], "child:PostToolUse");

    let record = fixture.record("a");
    assert!(record.get("children").is_none());
}

#[test]
fn codex_child_awaiting_user_surfaces_as_permission() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "w", "tool_name": "request_user_input"}),
    );
    let last = last_body(&fixture);
    assert_eq!(last["phase"], "permission");
    assert_eq!(last["event"], "child:PreToolUse");
}

#[test]
fn codex_root_interrupt_clears_a_childs_tool() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    fixture.send_details(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "w"}),
        Details {
            tool: text("Bash"),
            ..Details::default()
        },
    );
    assert_eq!(last_body(&fixture)["activity"]["tool"], "Bash");
    codex(&fixture, "Interrupt", &json!({"session_id": "a"}));
    let last = last_body(&fixture);
    assert_eq!(last["phase"], "idle");
    assert!(last["activity"].get("tool").is_none_or(Value::is_null));
}

#[test]
fn codex_root_interrupt_releases_children() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    assert_eq!(last_body(&fixture)["phase"], "working");
    codex(&fixture, "Interrupt", &json!({"session_id": "a"}));
    let last = last_body(&fixture);
    assert_eq!(last["event"], "Interrupt");
    assert_eq!(last["phase"], "idle");
    assert_eq!(
        fixture.record("a")["children"],
        json!({ crate::children::child_key("w"): "idle" })
    );
}

#[test]
fn root_session_start_clears_children() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(
        &fixture,
        "SessionStart",
        &start(Agent::Codex, "a", "resume"),
    );
    let last = last_body(&fixture);
    assert_eq!(last["event"], "SessionStart");
    assert_eq!(last["phase"], "idle");
    let record = fixture.record("a");
    assert_eq!(record["ownPhase"], "idle");
    assert!(record.get("children").is_none());
}

#[test]
fn retired_roots_keep_children_idle() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(&fixture, "SessionEnd", &json!({"session_id": "a"}));
    let last = last_body(&fixture);
    assert_eq!(last["running"], false);
    assert_eq!(last["phase"], "idle");
    let record = fixture.record("a");
    assert_eq!(record["retired"], true);
    assert_eq!(
        record["children"],
        json!({ crate::children::child_key("w"): "idle" })
    );

    let before = fixture.bodies();
    codex(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    assert_eq!(fixture.bodies(), before);
}

#[test]
fn child_updates_that_change_nothing_are_not_forwarded() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let after_start = fixture.bodies();
    assert_eq!(after_start.len(), 2);
    assert_eq!(after_start[1]["event"], "child:SubagentStart");
    assert_eq!(after_start[1]["phase"], "working");
    for _ in 0..2 {
        codex(
            &fixture,
            "PreToolUse",
            &json!({"session_id": "a", "agent_id": "w"}),
        );
    }
    assert_eq!(fixture.bodies(), after_start);
}

#[test]
fn child_events_refresh_the_root_terminal_in_the_same_process() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let env = HookEnvironment {
        terminal: Some(TerminalIdentity {
            session_id: Some("w1t0p0:moved".into()),
            terminal_type: Some("iterm2".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        }),
        ..HookEnvironment::default()
    };
    fixture.send_in(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "w"}),
        &env,
    );
    let last = last_body(&fixture);
    assert_eq!(last["event"], "child:PreToolUse");
    assert_eq!(last["phase"], "working");
    assert_eq!(last["terminal"]["sessionId"], "w1t0p0:moved");
    assert_eq!(fixture.record("a")["terminal"]["sessionId"], "w1t0p0:moved");
}

fn revision_of(status: &Value) -> (&str, u64) {
    let revision = &status["revision"];
    (
        revision["ledgerId"].as_str().expect("status ledger ID"),
        revision["sequence"].as_u64().expect("status sequence"),
    )
}

#[test]
fn revisions_order_same_second_updates_even_when_stop_reaches_the_sink_first() {
    let fixture = std::sync::Arc::new(Fixture::new());
    let send = |fixture: &Fixture, event| {
        let input = r#"{"session_id":"same-second"}"#;
        let Normalized::Recordable(mut status, details, traits) = normalize(
            Agent::Codex,
            event,
            input,
            &HookEnvironment::default(),
            Some(fixture.owner.identity.clone()),
        )
        .unwrap() else {
            panic!("expected a recordable {event}");
        };
        status.observed_at = "2026-12-19T13:00:00Z".into();
        let outcome = handle_normalized(
            &IngestContext {
                store: &fixture.store,
                consumers: Some(&fixture.consumers),
                liveness: &fixture.owner,
                http_client: &fixture.sink,
                now: crate::processes::Timestamp::now(),
            },
            Agent::Codex,
            event,
            input,
            Ok(Normalized::Recordable(status, details, traits)),
        );
        assert_eq!(outcome.problem, None);
    };
    let concurrent = std::sync::Arc::clone(&fixture);
    *fixture.sink.2.lock().unwrap() = Some(Box::new(move || send(&concurrent, "Stop")));
    send(&fixture, "UserPromptSubmit");

    let bodies = fixture.bodies();
    let [stop, working, resend] = bodies.as_slice() else {
        panic!("expected Stop, the delayed turn start, and a correction: {bodies:?}");
    };
    assert_eq!(stop["event"], "Stop");
    assert_eq!(stop["phase"], "idle");
    assert_eq!(working["event"], "UserPromptSubmit");
    assert_eq!(working["phase"], "working");
    assert_eq!(stop["observedAt"], working["observedAt"]);
    assert_eq!(stop["bindingId"], working["bindingId"]);
    let (ledger, stopped) = revision_of(stop);
    let (older_ledger, started) = revision_of(working);
    assert_eq!(ledger, older_ledger);
    assert!(stopped > started);
    assert_eq!(resend["event"], "resend:Stop");
    assert_eq!(resend["revision"], stop["revision"]);
    let snapshot = fixture.store.sessions_envelope(&fixture.owner);
    let [session] = snapshot.sessions.as_slice() else {
        panic!("expected exactly one running session");
    };
    assert_eq!(serde_json::to_value(session).unwrap(), *stop);
}

#[test]
fn ledger_revisions_survive_reset_and_reopen_without_colliding_with_another_ledger() {
    let mut fixture = Fixture::new();
    let input = json!({"session_id":"same-session"});
    fixture.send(Agent::Claude, "UserPromptSubmit", &input);
    let before = last_body(&fixture);
    let (ledger, old_sequence) = revision_of(&before);

    let reset = fixture.store.reset(&fixture.owner).unwrap();
    assert_eq!(reset.removed, 1);
    assert_eq!(reset.ended, [] as [StatusEvent; 0]);
    fixture.store = StatusStore::open(fixture.root.path()).unwrap();
    fixture.send(Agent::Claude, "Stop", &input);
    let after = last_body(&fixture);
    let (same_ledger, new_sequence) = revision_of(&after);
    assert_eq!(after["bindingId"], before["bindingId"]);
    assert_eq!(same_ledger, ledger);
    assert!(new_sequence > old_sequence);

    let independent = Fixture::new();
    independent.send(Agent::Claude, "UserPromptSubmit", &input);
    let other = last_body(&independent);
    assert_eq!(other["bindingId"], before["bindingId"]);
    assert_ne!(revision_of(&other).0, ledger);
}

#[test]
fn a_legacy_record_acquires_a_revision_on_its_next_commit() {
    let fixture = Fixture::new();
    fixture.seed(Agent::Claude, "legacy", &json!({}));
    let snapshot = fixture.store.sessions_envelope(&fixture.owner);
    let [legacy] = snapshot.sessions.as_slice() else {
        panic!("expected one readable legacy record");
    };
    assert_eq!(legacy.phase, Phase::Working);
    assert_eq!(legacy.revision, None);

    fixture.send(Agent::Claude, "Stop", &json!({"session_id":"legacy"}));
    let committed = last_body(&fixture);
    assert_eq!(committed["bindingId"], legacy.binding_id);
    assert_eq!(committed["phase"], "idle");
    assert_eq!(fixture.record("legacy")["revision"], committed["revision"]);
    let (_, sequence) = revision_of(&committed);
    assert!(sequence > 0);
}

fn assert_newer_revision(earlier: &Value, later: &Value) {
    assert_eq!(later["bindingId"], earlier["bindingId"]);
    let (ledger, old) = revision_of(earlier);
    let (same_ledger, new) = revision_of(later);
    assert_eq!(same_ledger, ledger);
    assert!(new > old, "expected {new} to be newer than {old}");
}

#[test]
fn invalid_stored_revisions_report_a_problem_without_hiding_valid_sessions() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id": "valid"}),
    );
    let valid = last_body(&fixture);
    let (ledger, _) = revision_of(&valid);
    for (id, sequence) in [("zero", 0), ("overflow", LAST_SAFE_JSON_INTEGER + 1)] {
        fixture.seed(
            Agent::Claude,
            id,
            &json!({
                "revision": {"ledgerId": ledger, "sequence": sequence},
            }),
        );
    }

    let snapshot = fixture.store.sessions_envelope(&fixture.owner);
    assert_eq!(
        serde_json::to_value(snapshot.sessions).unwrap(),
        json!([valid])
    );
    assert_eq!(snapshot.problems.len(), 2);
    assert!(
        snapshot
            .problems
            .iter()
            .all(|problem| problem.message.contains("JavaScript-safe integer"))
    );
}

#[test]
fn a_missing_clock_cannot_replace_the_ledger_with_or_without_live_records() {
    for marker_survives in [false, true] {
        let fixture = Fixture::new();
        let input = json!({"session_id": "known"});
        fixture.send(Agent::Claude, "SessionStart", &input);
        let before = last_body(&fixture);
        if !marker_survives {
            std::fs::remove_file(fixture.root.path().join("revisions.initialized")).unwrap();
        }
        let path = fixture.root.path().join("revisions.json");
        let clock = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();

        let reset = fixture.store.reset(&fixture.owner).unwrap();
        assert_eq!(reset.ended, [] as [StatusEvent; 0]);
        if marker_survives {
            assert_eq!((reset.removed, reset.problems), (1, Vec::new()));
        } else {
            assert_eq!(reset.removed, 0);
            let [problem] = reset.problems.as_slice() else {
                panic!("expected a clock problem: {:?}", reset.problems);
            };
            assert!(
                problem.contains("missing for an initialized ledger"),
                "{problem}"
            );
            assert_eq!(fixture.record("known")["revision"], before["revision"]);
        }
        let problems = fixture.store.parse_problems().unwrap();
        assert_eq!(problems.len(), 1);
        assert!(
            problems[0].contains("missing for an initialized ledger"),
            "{problems:?}"
        );
        let outcome = handle_ingest(
            &fixture.context(),
            Agent::Claude,
            "Stop",
            &input.to_string(),
            &HookEnvironment::default(),
            100,
        );
        assert!(
            outcome
                .problem
                .unwrap()
                .contains("missing for an initialized ledger")
        );
        assert_eq!(fixture.bodies().as_slice(), std::slice::from_ref(&before));
        assert_eq!(
            std::fs::read(&path).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );

        std::fs::write(&path, clock).unwrap();
        fixture.send(Agent::Claude, "Stop", &input);
        assert_newer_revision(&before, &last_body(&fixture));
    }
}

#[test]
fn reset_reports_the_dead_record_it_cannot_announce_and_recovers_on_retry() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id": "live"}),
    );
    let before = last_body(&fixture);
    seed_dead(&fixture, "dead");
    let path = fixture.root.path().join("revisions.json");
    let clock = std::fs::read(&path).unwrap();
    std::fs::write(&path, "{").unwrap();
    let ctx = IngestContext {
        liveness: &Pid42,
        ..fixture.context()
    };

    let partial = hooklinesinker::ingest::reset_sessions(&ctx).unwrap();
    assert_eq!(partial.removed, 1);
    assert_eq!(partial.problems.len(), 1);
    assert!(partial.problems[0].contains("revisions.json"));
    assert_eq!(fixture.records().len(), 1);
    assert_eq!(fixture.record("dead")["session"]["id"], "dead");
    assert_eq!(fixture.bodies().as_slice(), std::slice::from_ref(&before));

    std::fs::write(&path, clock).unwrap();
    let retry = hooklinesinker::ingest::reset_sessions(&ctx).unwrap();
    assert_eq!((retry.removed, retry.problems), (1, Vec::new()));
    assert_eq!(fixture.records(), [] as [(PathBuf, Value); 0]);
    let removal = last_body(&fixture);
    assert_eq!(removal["session"]["id"], "dead");
    assert_eq!(removal["event"], "swept");
    assert_eq!(removal["running"], false);
    let (ledger, sequence) = revision_of(&removal);
    assert_eq!(ledger, revision_of(&before).0);
    assert!(sequence > revision_of(&before).1);
}

struct Pid42;

impl ProcessLiveness for Pid42 {
    fn process_is_alive(&self, process: &ProcessIdentity) -> bool {
        process.pid == 42
    }
}

impl ProcessLookup for Pid42 {
    fn owner_of(&self, _: u32, _: Agent) -> Option<ProcessIdentity> {
        None
    }
}

fn seed_dead(fixture: &Fixture, id: &str) {
    fixture.seed(
        Agent::Claude,
        id,
        &json!({"process": {
            "pid": 9999, "startedAt": "2026-09-18T00:00:00Z", "host": "test-host",
        }}),
    );
}

#[test]
fn an_announced_reset_refills_a_reservation_and_reopen_advances() {
    let mut fixture = Fixture::new();
    for i in 0..34 {
        seed_dead(&fixture, &format!("dead-{i}"));
    }
    let reset = fixture.store.reset(&Pid42).unwrap();
    assert_eq!(
        (reset.removed, reset.ended.len(), reset.problems),
        (34, 34, Vec::new())
    );
    let revisions: Vec<_> = reset
        .ended
        .iter()
        .map(|event| event.revision.as_ref().unwrap())
        .collect();
    let latest = revisions.last().unwrap();
    assert!(
        revisions
            .iter()
            .all(|revision| revision.ledger_id() == latest.ledger_id())
    );
    assert!(
        revisions
            .windows(2)
            .all(|pair| pair[0].sequence() < pair[1].sequence())
    );

    fixture.store = StatusStore::open(fixture.root.path()).unwrap();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id": "live"}),
    );
    let resumed = last_body(&fixture);
    let (ledger, sequence) = revision_of(&resumed);
    assert_eq!(ledger, latest.ledger_id());
    assert!(sequence > latest.sequence());
}

#[test]
fn a_processless_session_end_unlinks_the_record_and_announces_a_newer_revision() {
    let fixture = Fixture::new();
    let input = r#"{"session_id":"processless"}"#;
    let send = |event| {
        let outcome = handle_normalized(
            &fixture.context(),
            Agent::Claude,
            event,
            input,
            normalize(
                Agent::Claude,
                event,
                input,
                &HookEnvironment::default(),
                None,
            ),
        );
        assert_eq!(outcome.problem, None);
    };
    send("SessionStart");
    let live = fixture.record("processless");
    assert_eq!(live["process"], Value::Null);
    send("SessionEnd");
    let ended = last_body(&fixture);
    assert_eq!(ended["event"], "SessionEnd");
    assert_eq!(ended["running"], false);
    assert_eq!(fixture.records(), [] as [(PathBuf, Value); 0]);
    assert_newer_revision(&live, &ended);
}

#[test]
fn convergence_resends_a_newer_revision_even_when_its_visible_status_matches() {
    let fixture = std::sync::Arc::new(Fixture::new());
    codex_started(&fixture);
    let input = json!({"session_id": "a", "tool_name": "Shell"});
    let concurrent = std::sync::Arc::clone(&fixture);
    let later_input = input.to_string();
    *fixture.sink.2.lock().unwrap() = Some(Box::new(move || {
        codex(&concurrent, "Stop", &json!({"session_id": "a"}));
        let ctx = IngestContext {
            consumers: None,
            ..concurrent.context()
        };
        let outcome = handle_ingest(
            &ctx,
            Agent::Codex,
            "PreToolUse",
            &later_input,
            &HookEnvironment::default(),
            100,
        );
        assert_eq!(outcome.problem, None);
    }));
    codex(&fixture, "PreToolUse", &input);

    let bodies = fixture.bodies();
    let [_, stop, late, correction] = bodies.as_slice() else {
        panic!("expected a correction for the newest commit: {bodies:?}");
    };
    assert_eq!(stop["event"], "Stop");
    assert_eq!(late["event"], "PreToolUse");
    assert_eq!(correction["event"], "resend:PreToolUse");
    assert_eq!(correction["activity"], late["activity"]);
    assert_newer_revision(late, stop);
    assert_newer_revision(stop, correction);
    assert_eq!(correction["revision"], fixture.record("a")["revision"]);
}

#[test]
fn delivery_converges_on_the_stored_aggregate() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    let (path, _) = fixture
        .records()
        .into_iter()
        .find(|(_, value)| value["session"]["id"] == "a")
        .unwrap();
    // Stands in for a concurrent child start that stored a newer aggregate during our fan-out.
    *fixture.sink.1.lock().unwrap() = Some(Box::new(move || {
        let mut record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        record["event"] = json!("child:SubagentStart");
        record["phase"] = json!("working");
        record["children"] = json!({ crate::children::child_key("w"): "working" });
        std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    }));
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 4);
    assert_eq!(bodies[2]["event"], "Stop");
    assert_eq!(bodies[2]["phase"], "idle");
    assert_eq!(bodies[3]["event"], "resend:child:SubagentStart");
    assert_eq!(bodies[3]["phase"], "working");
    assert_eq!(bodies[3]["bindingId"], bodies[2]["bindingId"]);
}

#[test]
fn claude_delivery_converges_on_a_stored_child_permission_wait() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    let (path, _) = fixture
        .records()
        .into_iter()
        .find(|(_, value)| value["session"]["id"] == "a")
        .unwrap();
    // Stands in for a concurrent child permission request stored during our fan-out.
    *fixture.sink.1.lock().unwrap() = Some(Box::new(move || {
        let mut record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        record["event"] = json!("child:PermissionRequest");
        record["phase"] = json!("permission");
        let key = format!("prov:{}", crate::children::child_key("w1"));
        record["children"] = json!({ key: "permission" });
        record["ownPhase"] = json!("working");
        std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    }));
    fixture.send(Agent::Claude, "Stop", &json!({"session_id": "a"}));
    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 4);
    assert_eq!(bodies[2]["event"], "Stop");
    assert_eq!(bodies[2]["phase"], "idle");
    assert_eq!(bodies[3]["event"], "resend:child:PermissionRequest");
    assert_eq!(bodies[3]["phase"], "permission");
    assert_eq!(bodies[3]["bindingId"], bodies[2]["bindingId"]);
}

#[test]
fn convergence_orders_the_removal_when_reset_straddles_delivery() {
    let fixture = std::sync::Arc::new(Fixture::new());
    codex_started(&fixture);
    let concurrent = std::sync::Arc::clone(&fixture);
    *fixture.sink.1.lock().unwrap() = Some(Box::new(move || {
        let reset = concurrent.store.reset(&concurrent.owner).unwrap();
        assert_eq!(reset.removed, 1);
        assert_eq!(reset.ended, [] as [StatusEvent; 0]);
    }));
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[1]["event"], "UserPromptSubmit");
    assert_eq!(bodies[1]["running"], true);
    assert_eq!(bodies[2]["event"], "UserPromptSubmit");
    assert_eq!(bodies[2]["running"], false);
    assert_eq!(bodies[2]["bindingId"], bodies[1]["bindingId"]);
    let (ledger, started) = revision_of(&bodies[1]);
    let (removal_ledger, removed) = revision_of(&bodies[2]);
    assert_eq!(removal_ledger, ledger);
    assert!(removed > started);
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    let restored = last_body(&fixture);
    assert_eq!(restored["bindingId"], bodies[2]["bindingId"]);
    assert_eq!(restored["running"], true);
    let (restored_ledger, resumed) = revision_of(&restored);
    assert_eq!(restored_ledger, ledger);
    assert!(resumed > removed);
}

#[test]
fn convergence_resends_when_only_running_differs() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    let (path, _) = fixture
        .records()
        .into_iter()
        .find(|(_, value)| value["session"]["id"] == "a")
        .unwrap();
    // Stands in for a concurrent retirement that stored the same phase but stopped running.
    *fixture.sink.1.lock().unwrap() = Some(Box::new(move || {
        let mut record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        record["running"] = json!(false);
        std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    }));
    codex(&fixture, "PreToolUse", &json!({"session_id": "a"}));
    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 4);
    assert_eq!(bodies[2]["event"], "PreToolUse");
    assert_eq!(bodies[2]["phase"], "working");
    assert_eq!(bodies[2]["running"], true);
    assert_eq!(bodies[3]["event"], "resend:PreToolUse");
    assert_eq!(bodies[3]["phase"], "working");
    assert_eq!(bodies[3]["running"], false);
    assert_eq!(bodies[3]["bindingId"], bodies[2]["bindingId"]);
}

#[test]
fn convergence_resend_of_a_user_prompt_submit_is_prefixed() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    let (path, _) = fixture
        .records()
        .into_iter()
        .find(|(_, value)| value["session"]["id"] == "a")
        .unwrap();
    // Stands in for a concurrent retirement that stored the same phase but stopped running.
    *fixture.sink.1.lock().unwrap() = Some(Box::new(move || {
        let mut record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        record["running"] = json!(false);
        std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    }));
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    let bodies = fixture.bodies();
    assert_eq!(bodies.len(), 4);
    assert_eq!(bodies[2]["event"], "UserPromptSubmit");
    assert_eq!(bodies[2]["running"], true);
    assert_eq!(bodies[3]["event"], "resend:UserPromptSubmit");
    assert_eq!(bodies[3]["running"], false);
    assert_eq!(bodies[3]["bindingId"], bodies[2]["bindingId"]);
}

#[test]
fn codex_subagent_lifecycle_tracks_each_child() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "A", "agent_type": "worker"}),
    );
    assert_eq!(
        fixture.record("a")["children"][crate::children::child_key("A")],
        json!("working")
    );

    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    assert_eq!(last_body(&fixture)["phase"], "working");

    codex(
        &fixture,
        "SubagentStop",
        &json!({"session_id": "a", "agent_id": "A"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "idle");

    codex(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "A"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "working");

    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "B"}),
    );
    codex(
        &fixture,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "B"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "permission");

    codex(&fixture, "Interrupt", &json!({"session_id": "a"}));
    assert_eq!(last_body(&fixture)["phase"], "idle");

    assert_eq!(fixture.ids(), ["a"]);
    for body in fixture.bodies() {
        assert_eq!(body["session"]["id"], "a");
    }

    let running = last_body(&fixture);
    codex(&fixture, "SessionEnd", &json!({"session_id": "a"}));
    let ended = last_body(&fixture);
    assert_eq!(ended["running"], false);
    assert_eq!(ended["session"]["id"], "a");
    assert_eq!(fixture.ids(), [] as [String; 0]);
    let (ledger, earlier) = revision_of(&running);
    let (same_ledger, terminated) = revision_of(&ended);
    assert_eq!(same_ledger, ledger);
    assert!(terminated > earlier);
    assert_eq!(fixture.record("a")["revision"], ended["revision"]);
}

#[test]
fn codex_last_subagent_stop_under_an_idle_root_settles_idle() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    assert_eq!(last_body(&fixture)["phase"], "working");
    codex(
        &fixture,
        "SubagentStop",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let last = last_body(&fixture);
    assert_eq!(last["event"], "child:SubagentStop");
    assert_eq!(last["phase"], "idle");
    assert_eq!(fixture.record("a")["held"], Value::Null);
}

#[test]
fn codex_compaction_restart_keeps_children() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    codex(
        &fixture,
        "SessionStart",
        &start(Agent::Codex, "a", "compact"),
    );
    codex(&fixture, "Stop", &json!({"session_id": "a"}));
    let last = last_body(&fixture);
    assert_eq!(last["event"], "Stop");
    assert_eq!(last["phase"], "working");
    assert_eq!(
        fixture.record("a")["children"],
        json!({ crate::children::child_key("w"): "working" })
    );
}

#[test]
fn superseded_roots_retire_with_their_children_idle() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let working = last_body(&fixture);
    assert_eq!(working["phase"], "working");
    codex(&fixture, "SessionStart", &start(Agent::Codex, "b", "fork"));
    let retired = fixture
        .bodies()
        .into_iter()
        .find(|body| body["session"]["id"] == "a" && body["running"] == false)
        .expect("the superseded root is reported retired");
    assert_eq!(retired["event"], "swept");
    assert_eq!(retired["phase"], "idle");
    let record = fixture.record("a");
    assert_eq!(record["retired"], true);
    assert_eq!(record["phase"], "idle");
    assert_eq!(record["revision"], retired["revision"]);
    let (ledger, started) = revision_of(&working);
    let (retired_ledger, ended) = revision_of(&retired);
    assert_eq!(retired_ledger, ledger);
    assert!(ended > started);
    assert_eq!(
        record["children"],
        json!({ crate::children::child_key("w"): "idle" })
    );
}

#[test]
fn codex_child_without_a_root_record_tracks_that_child() {
    let fixture = Fixture::new();
    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let started = last_body(&fixture);
    assert_eq!(started["session"]["id"], "a");
    assert_eq!(started["phase"], "working");
    assert_eq!(fixture.record("a")["ownPhase"], "idle");

    codex(
        &fixture,
        "PermissionRequest",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    assert_eq!(last_body(&fixture)["phase"], "permission");

    codex(
        &fixture,
        "SubagentStop",
        &json!({"session_id": "a", "agent_id": "w"}),
    );
    let stopped = last_body(&fixture);
    assert_eq!(stopped["event"], "child:SubagentStop");
    assert_eq!(stopped["phase"], "idle");
    assert_eq!(fixture.ids(), ["a"]);
}

fn droid(fixture: &Fixture, event: &str, payload: &Value) {
    fixture.send(Agent::Droid, event, payload);
}

fn droid_spawn(id: &str, calling_session_id: &str, source: &str) -> Value {
    json!({"session_id": id, "source": source, "calling_session_id": calling_session_id})
}

#[test]
fn droid_task_children_report_through_the_parent() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    assert_eq!(last_body(&fixture)["phase"], "idle");

    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "P"}));
    assert_eq!(last_body(&fixture)["phase"], "working");

    droid(&fixture, "SessionStart", &droid_spawn("C1", "P", "startup"));
    droid(&fixture, "SessionStart", &droid_spawn("C2", "P", "startup"));
    droid(&fixture, "SessionStart", &droid_spawn("C2", "P", "resume"));
    assert_eq!(fixture.record("P")["phase"], "working");
    assert_eq!(
        fixture.record("P")["children"].as_object().unwrap().len(),
        2
    );

    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "C1"}));
    assert_eq!(
        fixture.record("P")["children"][crate::children::child_key("C1")],
        json!("working")
    );

    droid(&fixture, "Stop", &json!({"session_id": "P"}));
    let stop_p = last_body(&fixture);
    assert_eq!(stop_p["event"], "Stop");
    assert_eq!(stop_p["phase"], "working");

    droid(&fixture, "Stop", &json!({"session_id": "C1"}));
    assert_eq!(
        fixture.record("P")["children"][crate::children::child_key("C1")],
        json!("idle")
    );
    assert_eq!(fixture.record("P")["phase"], "working");

    let before = fixture.bodies().len();
    droid(&fixture, "Stop", &json!({"session_id": "C2"}));
    assert_eq!(fixture.bodies().len(), before + 1);
    let both_stopped = fixture.record("P");
    assert_eq!(both_stopped["event"], "child:Stop");
    assert_eq!(both_stopped["phase"], "working");
    assert_eq!(both_stopped["held"], true);
    let released = last_body(&fixture);
    assert_eq!(released["phase"], "working");
    assert_eq!(released["activity"]["subagents"], 0);

    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C1", "tool_name": "x"}),
    );
    let reopened = last_body(&fixture);
    assert_eq!(fixture.bodies().len(), before + 2);
    assert_eq!(reopened["phase"], "working");
    assert_eq!(reopened["activity"]["subagents"], 1);
    assert_eq!(
        fixture.record("P")["children"][crate::children::child_key("C1")],
        json!("working")
    );

    droid(
        &fixture,
        "Notification",
        &json!({"session_id": "C1", "notification_type": "permission_prompt"}),
    );
    let permission = last_body(&fixture);
    assert_eq!(permission["event"], "child:Notification");
    assert_eq!(permission["phase"], "permission");

    for body in fixture.bodies() {
        assert_eq!(body["session"]["id"], "P");
    }
    assert_eq!(fixture.ids(), ["P"]);

    droid(&fixture, "SessionEnd", &json!({"session_id": "P"}));
    let ended = last_body(&fixture);
    assert_eq!(ended["running"], false);
    assert_eq!(ended["session"]["id"], "P");
    assert_eq!(fixture.ids(), [] as [String; 0]);
}

fn attributed(id: &str, source: Option<&str>) -> Value {
    json!({"session_id": id, "source": source, "source_type": "cli"})
}

fn hold_droid_parent(fixture: &Fixture) {
    droid(fixture, "SessionStart", &attributed("P", Some("startup")));
    droid(fixture, "UserPromptSubmit", &attributed("P", None));
    droid(fixture, "SessionStart", &droid_spawn("C1", "P", "startup"));
    droid(fixture, "SessionStart", &droid_spawn("C2", "P", "startup"));
    droid(fixture, "Stop", &attributed("P", None));
    droid(fixture, "Stop", &json!({"session_id": "C1"}));
    droid(fixture, "Stop", &json!({"session_id": "C2"}));
    assert_eq!(fixture.record("P")["held"], true);
}

#[test]
fn droid_background_completion_holds_the_parent_until_its_wake() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "P"}));
    droid(&fixture, "SessionStart", &droid_spawn("C1", "P", "startup"));
    droid(&fixture, "SessionStart", &droid_spawn("C2", "P", "startup"));
    droid(&fixture, "Stop", &json!({"session_id": "P"}));
    let parent_stop = last_body(&fixture);
    assert_eq!(parent_stop["event"], "Stop");
    assert_eq!(parent_stop["phase"], "working");

    droid(&fixture, "Stop", &json!({"session_id": "C1"}));
    assert_eq!(fixture.record("P")["held"], Value::Null);

    let before = fixture.bodies().len();
    droid(&fixture, "Stop", &json!({"session_id": "C2"}));
    assert_eq!(fixture.bodies().len(), before + 1);
    assert_eq!(last_body(&fixture)["phase"], "working");
    let held = fixture.record("P");
    assert_eq!(held["held"], true);
    assert_eq!(held["ownPhase"], "idle");
    assert_eq!(held["phase"], "working");
    let listed = serde_json::to_value(
        fixture
            .store
            .sessions_envelope(&fixture.owner)
            .sessions
            .pop()
            .unwrap(),
    )
    .unwrap();
    let mut keys: Vec<_> = listed.as_object().unwrap().keys().cloned().collect();
    keys.sort_unstable();
    assert_eq!(keys, WIRE_KEYS);
    assert_eq!(listed["phase"], "working");

    droid(
        &fixture,
        "UserPromptSubmit",
        &json!({"session_id": "P", "prompt": "Background task completed"}),
    );
    let woken = last_body(&fixture);
    assert_eq!(woken["event"], "UserPromptSubmit");
    assert_eq!(woken["phase"], "working");
    assert_eq!(fixture.record("P")["held"], Value::Null);

    droid(&fixture, "Stop", &json!({"session_id": "P"}));
    let settled = last_body(&fixture);
    assert_eq!(settled["event"], "Stop");
    assert_eq!(settled["phase"], "idle");

    for body in fixture.bodies() {
        let mut keys: Vec<_> = body.as_object().unwrap().keys().cloned().collect();
        keys.sort_unstable();
        assert_eq!(keys, WIRE_KEYS);
    }
}

#[test]
fn a_droid_child_that_ends_without_its_stop_releases_the_parent() {
    for (event, payload) in [
        ("SessionEnd", json!({"session_id": "C2"})),
        (
            "Notification",
            json!({"session_id": "C2", "notification_type": "idle_prompt"}),
        ),
    ] {
        let fixture = Fixture::new();
        droid(&fixture, "SessionStart", &attributed("P", Some("startup")));
        droid(&fixture, "UserPromptSubmit", &attributed("P", None));
        droid(&fixture, "SessionStart", &droid_spawn("C1", "P", "startup"));
        droid(&fixture, "SessionStart", &droid_spawn("C2", "P", "startup"));
        droid(&fixture, "Stop", &attributed("P", None));
        droid(&fixture, "Stop", &json!({"session_id": "C1"}));
        droid(&fixture, event, &payload);
        let released = last_body(&fixture);
        assert_eq!(released["event"], format!("child:{event}"));
        assert_eq!(released["phase"], "idle", "{event}");
    }
}

#[test]
fn a_droid_child_finishing_mid_turn_lets_the_parents_stop_settle() {
    let fixture = Fixture::new();
    droid(&fixture, "SessionStart", &attributed("P", Some("startup")));
    droid(&fixture, "UserPromptSubmit", &attributed("P", None));
    droid(&fixture, "SessionStart", &droid_spawn("C1", "P", "startup"));
    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "C1"}));
    droid(&fixture, "Stop", &json!({"session_id": "C1"}));
    let mid_turn = fixture.record("P");
    assert_eq!(mid_turn["event"], "child:Stop");
    assert_eq!(mid_turn["phase"], "working");
    assert_eq!(mid_turn["held"], Value::Null);

    droid(&fixture, "Stop", &attributed("P", None));
    let settled = last_body(&fixture);
    assert_eq!(settled["event"], "Stop");
    assert_eq!(settled["phase"], "idle");
    assert_eq!(fixture.record("P")["held"], Value::Null);
}

#[test]
fn a_child_permission_outranks_a_held_parent() {
    let fixture = Fixture::new();
    hold_droid_parent(&fixture);
    droid(
        &fixture,
        "Notification",
        &json!({"session_id": "C1", "notification_type": "permission_prompt"}),
    );
    let permission = last_body(&fixture);
    assert_eq!(permission["event"], "child:Notification");
    assert_eq!(permission["phase"], "permission");

    droid(&fixture, "Stop", &json!({"session_id": "C1"}));
    let answered = last_body(&fixture);
    assert_eq!(answered["event"], "child:Stop");
    assert_eq!(answered["phase"], "working");
    assert_eq!(fixture.record("P")["held"], true);
}

#[test]
fn the_parents_own_lifecycle_events_release_its_hold() {
    let restarted = Fixture::new();
    hold_droid_parent(&restarted);
    droid(&restarted, "SessionStart", &attributed("P", Some("resume")));
    assert_eq!(last_body(&restarted)["event"], "SessionStart");
    assert_eq!(last_body(&restarted)["phase"], "idle");
    assert_eq!(restarted.record("P")["held"], Value::Null);

    let ended = Fixture::new();
    hold_droid_parent(&ended);
    droid(&ended, "SessionEnd", &attributed("P", None));
    let removal = last_body(&ended);
    assert_eq!(removal["running"], false);
    assert_eq!(removal["phase"], "idle");
    let record = ended.record("P");
    assert_eq!(record["retired"], true);
    assert_eq!(record["held"], Value::Null);

    let superseded = Fixture::new();
    hold_droid_parent(&superseded);
    droid(
        &superseded,
        "SessionStart",
        &attributed("Q", Some("startup")),
    );
    let retired = superseded
        .bodies()
        .into_iter()
        .find(|body| body["session"]["id"] == "P" && body["running"] == false)
        .expect("the superseded parent is reported retired");
    assert_eq!(retired["phase"], "idle");
    let record = superseded.record("P");
    assert_eq!(record["retired"], true);
    assert_eq!(record["held"], Value::Null);
}

#[test]
fn droid_child_without_a_known_parent_keeps_its_own_session() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &droid_spawn("c", "ghost", "startup"),
    );
    assert_eq!(fixture.ids(), ["c"]);
    assert_eq!(last_body(&fixture)["phase"], "idle");
}

#[test]
fn droid_session_start_without_calling_session_is_a_root() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(&fixture, "SessionStart", &droid_spawn("C", "P", "startup"));
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "C", "resume"),
    );
    assert_eq!(fixture.ids(), ["C", "P"]);

    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C", "tool_name": "x"}),
    );
    assert_eq!(fixture.record("C")["phase"], "working");
    assert_eq!(last_body(&fixture)["session"]["id"], "C");

    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "P"}));
    let before = fixture.bodies().len();
    droid(&fixture, "SessionStart", &droid_spawn("C", "P", "startup"));
    let bodies = fixture.bodies().split_off(before);
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["session"]["id"], "P");
    assert_eq!(bodies[0]["event"], "child:SessionStart");
    assert_eq!(bodies[0]["running"], true);
    assert_eq!(bodies[1]["session"]["id"], "C");
    assert_eq!(bodies[1]["event"], "swept");
    assert_eq!(fixture.ids(), ["P"]);
}

#[test]
fn droid_child_of_an_ended_parent_is_ignored() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(&fixture, "SessionStart", &droid_spawn("C", "P", "startup"));
    droid(&fixture, "SessionEnd", &json!({"session_id": "P"}));
    let before = fixture.bodies();
    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C", "tool_name": "x"}),
    );
    assert_eq!(fixture.bodies(), before);
    assert!(
        fixture
            .records()
            .into_iter()
            .all(|(_, value)| value["session"]["id"] != "C")
    );
}

#[test]
fn droid_grandchildren_attach_to_the_root() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(&fixture, "SessionStart", &droid_spawn("C", "P", "startup"));
    assert_eq!(last_body(&fixture)["event"], "child:SessionStart");
    assert_eq!(last_body(&fixture)["session"]["id"], "P");
    droid(&fixture, "SessionStart", &droid_spawn("G", "C", "startup"));
    let children = fixture.record("P")["children"].clone();
    assert_eq!(children[crate::children::child_key("C")], json!("working"));
    assert_eq!(children[crate::children::child_key("G")], json!("working"));
    assert_eq!(fixture.ids(), ["P"]);
}

#[test]
fn droid_child_event_before_its_session_start_leaves_no_stray_row() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C", "tool_name": "x"}),
    );
    assert_eq!(fixture.ids(), ["C", "P"]);
    let stray = last_body(&fixture);
    droid(&fixture, "SessionStart", &droid_spawn("C", "P", "startup"));
    assert_eq!(fixture.ids(), ["P"]);
    assert_eq!(
        fixture.record("P")["children"][crate::children::child_key("C")],
        json!("working")
    );
    let removal = fixture
        .bodies()
        .into_iter()
        .find(|body| body["session"]["id"] == "C" && body["running"] == false)
        .expect("the stray C row is reported removed to sinks");
    assert_eq!(removal["event"], "swept");
    let (ledger, started) = revision_of(&stray);
    let (same_ledger, ended) = revision_of(&removal);
    assert_eq!(same_ledger, ledger);
    assert!(ended > started);
}

#[test]
fn droid_stray_sweep_under_a_working_parent_reclaims_the_row_first() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "P"}));
    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C", "tool_name": "x"}),
    );
    let before = fixture.bodies().len();
    droid(&fixture, "SessionStart", &droid_spawn("C", "P", "startup"));
    let bodies = fixture.bodies().split_off(before);
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["session"]["id"], "P");
    assert_eq!(bodies[0]["running"], true);
    assert_eq!(bodies[1]["session"]["id"], "C");
    assert_eq!(bodies[1]["event"], "swept");
    assert_eq!(bodies[1]["running"], false);
}

fn terminal_env(session_id: &str) -> HookEnvironment {
    HookEnvironment {
        terminal: Some(TerminalIdentity {
            session_id: Some(session_id.into()),
            terminal_type: Some("iterm2".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        }),
        ..HookEnvironment::default()
    }
}

#[test]
fn droid_child_from_another_process_keeps_the_root_terminal() {
    let mut fixture = Fixture::new();
    fixture.send_in(
        Agent::Droid,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
        &terminal_env("w1t0p0:root"),
    );
    fixture.owner.identity.pid = 43;
    fixture.send_in(
        Agent::Droid,
        "SessionStart",
        &droid_spawn("C", "P", "startup"),
        &terminal_env("w1t0p0:elsewhere"),
    );
    let last = last_body(&fixture);
    assert_eq!(last["event"], "child:SessionStart");
    assert_eq!(last["phase"], "working");
    assert_eq!(last["terminal"]["sessionId"], "w1t0p0:root");
    assert_eq!(fixture.record("P")["terminal"]["sessionId"], "w1t0p0:root");
}

#[test]
fn convergence_reclaims_the_row_for_the_parent_that_adopted_a_stray() {
    let fixture = std::sync::Arc::new(Fixture::new());
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    let concurrent = std::sync::Arc::clone(&fixture);
    *fixture.sink.2.lock().unwrap() = Some(Box::new(move || {
        droid(
            &concurrent,
            "SessionStart",
            &droid_spawn("C", "P", "startup"),
        );
    }));
    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C", "tool_name": "x"}),
    );
    let bodies = fixture.bodies();
    let [
        started,
        adopted,
        removed,
        stray,
        parent_resend,
        child_correction,
    ] = bodies.as_slice()
    else {
        panic!("expected adoption and correction around stray delivery: {bodies:?}");
    };
    assert_newer_revision(started, adopted);
    assert_eq!(adopted["event"], "child:SessionStart");
    assert_eq!(adopted["phase"], "working");
    assert_eq!(stray["session"]["id"], "C");
    assert_eq!(stray["running"], true);
    let mut expected = adopted.clone();
    expected["event"] = "resend:child:SessionStart".into();
    assert_eq!(parent_resend, &expected);
    assert_eq!(parent_resend["revision"], fixture.record("P")["revision"]);
    assert_eq!(removed["event"], "swept");
    assert_eq!(removed["running"], false);
    assert_eq!(child_correction["event"], "swept");
    assert_eq!(child_correction["running"], false);
    assert_newer_revision(stray, removed);
    assert_newer_revision(removed, child_correction);
    assert_eq!(fixture.ids(), ["P"]);
}

#[test]
fn adoption_correction_skips_a_sink_that_already_failed_in_the_ingest() {
    struct FailStrayPost<'a>(&'a Sink);

    impl HttpClient for FailStrayPost<'_> {
        fn post_json(
            &self,
            url: &str,
            body: &[u8],
            timeout: std::time::Duration,
        ) -> Result<u16, String> {
            self.0.post_json(url, body, timeout)?;
            Ok(503)
        }
    }

    let fixture = std::sync::Arc::new(Fixture::new());
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    let concurrent = std::sync::Arc::clone(&fixture);
    *fixture.sink.2.lock().unwrap() = Some(Box::new(move || {
        droid(
            &concurrent,
            "SessionStart",
            &droid_spawn("C", "P", "startup"),
        );
    }));

    handle_ingest(
        &IngestContext {
            http_client: &FailStrayPost(&fixture.sink),
            ..fixture.context()
        },
        Agent::Droid,
        "PreToolUse",
        r#"{"session_id":"C","tool_name":"x"}"#,
        &HookEnvironment::default(),
        100,
    );

    let bodies = fixture.bodies();
    let events: Vec<_> = bodies
        .iter()
        .map(|body| body["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        events,
        ["SessionStart", "child:SessionStart", "swept", "PreToolUse"]
    );
    assert_eq!(fixture.ids(), ["P"]);
    assert_eq!(fixture.store.sink_states().unwrap()["monitor"].failures, 1);
}

#[test]
fn adoption_cannot_delete_a_stray_if_only_one_revision_is_left() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C", "tool_name": "x"}),
    );
    let parent = fixture.record("P");
    let stray = fixture.record("C");
    let (ledger, _) = revision_of(&stray);
    std::fs::write(
        fixture.root.path().join("revisions.json"),
        json!({
            "ledgerId": ledger, "sequence": LAST_SAFE_JSON_INTEGER - 1,
        })
        .to_string(),
    )
    .unwrap();

    let ctx = fixture.context();
    let send = |event, input: Value| {
        handle_ingest(
            &ctx,
            Agent::Droid,
            event,
            &input.to_string(),
            &HookEnvironment::default(),
            100,
        )
    };
    let unavailable = send("SessionStart", droid_spawn("C", "P", "startup"));
    assert!(unavailable.problem.unwrap().contains("sequence exhausted"));
    assert_eq!(fixture.record("P"), parent);
    assert_eq!(fixture.record("C"), stray);
    assert_eq!(fixture.bodies().len(), 2);

    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "P"}));
    let final_commit = last_body(&fixture);
    assert_eq!(revision_of(&final_commit), (ledger, LAST_SAFE_JSON_INTEGER));
    let exhausted = send("Stop", json!({"session_id": "P"}));
    assert!(exhausted.problem.unwrap().contains("sequence exhausted"));
    assert_eq!(fixture.record("P")["revision"], final_commit["revision"]);
    assert_eq!(fixture.bodies().len(), 3);
}

fn text(value: &str) -> Field<String> {
    Field::Set(value.into())
}

#[test]
fn session_details_ride_every_later_event() {
    let fixture = Fixture::new();
    fixture.send_details(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
        Details {
            model: text("claude-opus"),
            permission_mode: text("plan"),
            ..Details::default()
        },
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );

    let last = last_body(&fixture);
    assert_eq!(last["session"]["model"], "claude-opus");
    assert_eq!(last["session"]["permissionMode"], "plan");
    assert_eq!(fixture.record("a")["session"]["model"], "claude-opus");
}

#[test]
fn a_cleared_conversation_keeps_the_model_settings_but_not_the_title() {
    for ended_first in [false, true] {
        let fixture = Fixture::new();
        fixture.send_details(
            Agent::Claude,
            "SessionStart",
            &start(Agent::Claude, "A", "startup"),
            Details {
                title: text("Old task"),
                model: text("claude-opus"),
                effort: text("high"),
                permission_mode: text("acceptEdits"),
                ..Details::default()
            },
        );
        if ended_first {
            fixture.send(
                Agent::Claude,
                "SessionEnd",
                &json!({"session_id": "A", "reason": "clear"}),
            );
        }
        fixture.send(
            Agent::Claude,
            "SessionStart",
            &start(Agent::Claude, "B", "clear"),
        );

        let started = fixture
            .bodies()
            .into_iter()
            .rfind(|body| body["session"]["id"] == "B")
            .unwrap();
        assert_eq!(
            started["session"],
            json!({
                "id": "B",
                "cwd": "",
                "transcriptPath": null,
                "model": "claude-opus",
                "effort": "high",
                "permissionMode": "acceptEdits"
            }),
            "ended first: {ended_first}"
        );
    }
}

#[test]
fn a_compaction_clears_the_context_percent() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send_details(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
        Details {
            context_percent: Field::Set(41),
            ..Details::default()
        },
    );
    assert_eq!(last_body(&fixture)["activity"]["contextPercent"], 41);

    fixture.send(Agent::Claude, "PreCompact", &json!({"session_id": "a"}));
    assert_eq!(
        last_body(&fixture)["activity"],
        json!({"subagents": 0, "turns": 1})
    );
}

#[test]
fn an_annotation_without_a_record_stores_and_sends_nothing() {
    let fixture = Fixture::new();
    fixture.send_annotation(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
        Details {
            model: text("claude-opus"),
            ..Details::default()
        },
    );
    assert_eq!(fixture.bodies(), [] as [Value; 0]);
    assert_eq!(fixture.records().len(), 0);
}

#[test]
fn an_annotation_updates_the_record_without_sending_or_changing_its_phase() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    let before = fixture.bodies();

    fixture.send_annotation(
        Agent::Claude,
        "Stop",
        &json!({"session_id": "a"}),
        Details {
            model: text("claude-sonnet"),
            ..Details::default()
        },
    );

    assert_eq!(fixture.bodies(), before);
    let record = fixture.record("a");
    assert_eq!(record["phase"], "working");
    assert_eq!(record["event"], "UserPromptSubmit");
    assert_eq!(record["session"]["model"], "claude-sonnet");
    let (ledger, annotated) = revision_of(&record);
    let (earlier_ledger, prompted) = revision_of(before.last().unwrap());
    assert_eq!(ledger, earlier_ledger);
    assert!(annotated > prompted);

    fixture.send(Agent::Claude, "PreToolUse", &json!({"session_id": "a"}));
    assert_eq!(last_body(&fixture)["session"]["model"], "claude-sonnet");
}

#[test]
fn an_annotation_keeps_a_held_parent_working() {
    let fixture = Fixture::new();
    hold_droid_parent(&fixture);
    let before = fixture.bodies();

    fixture.send_annotation(
        Agent::Droid,
        "UserPromptSubmit",
        &json!({"session_id": "P"}),
        Details {
            permission_mode: text("auto-high"),
            ..Details::default()
        },
    );

    assert_eq!(fixture.bodies(), before);
    let record = fixture.record("P");
    assert_eq!(record["held"], true);
    assert_eq!(record["ownPhase"], "idle");
    assert_eq!(record["phase"], "working");
    assert_eq!(record["session"]["permissionMode"], "auto-high");
}

#[test]
fn a_subagent_start_on_a_working_codex_root_sends_the_new_count() {
    let fixture = Fixture::new();
    codex_started(&fixture);
    codex(&fixture, "UserPromptSubmit", &json!({"session_id": "a"}));
    let before = fixture.bodies();

    codex(
        &fixture,
        "SubagentStart",
        &json!({"session_id": "a", "agent_id": "w"}),
    );

    assert_eq!(fixture.bodies().len(), before.len() + 1);
    let started = last_body(&fixture);
    assert_eq!(started["event"], "child:SubagentStart");
    assert_eq!(started["phase"], "working");
    assert_eq!(started["activity"]["subagents"], 1);
    assert_newer_revision(before.last().unwrap(), &started);
    let snapshot = fixture.store.sessions_envelope(&fixture.owner);
    assert_eq!(
        snapshot.sessions[0].revision.as_ref().unwrap().sequence(),
        revision_of(&started).1
    );
}

#[test]
fn a_subagent_event_keeps_the_root_settings_but_reports_its_tool() {
    let fixture = Fixture::new();
    fixture.send_details(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
        Details {
            effort: text("high"),
            permission_mode: text("default"),
            ..Details::default()
        },
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    fixture.send_details(
        Agent::Claude,
        "PreToolUse",
        &json!({"session_id": "a", "agent_id": "helper"}),
        Details {
            effort: text("low"),
            permission_mode: text("bypassPermissions"),
            tool: text("Grep"),
            ..Details::default()
        },
    );

    let last = last_body(&fixture);
    assert_eq!(last["event"], "child:PreToolUse");
    assert_eq!(last["session"]["effort"], "high");
    assert_eq!(last["session"]["permissionMode"], "default");
    assert_eq!(last["activity"]["tool"], "Grep");
}

fn turns(body: &Value) -> &Value {
    &body["activity"]["turns"]
}

#[test]
fn each_agents_turn_start_counts_one_turn() {
    for (agent, turn_start) in [
        (Agent::Claude, "UserPromptSubmit"),
        (Agent::Kimi, "TurnStarted"),
        (Agent::Pi, "agent_start"),
    ] {
        let fixture = Fixture::new();
        let starting = events(agent).0;
        fixture.send(agent, starting, &start(agent, "a", "startup"));
        assert_eq!(turns(&last_body(&fixture)), 0, "{agent:?}");

        fixture.send(agent, turn_start, &json!({"session_id": "a"}));
        assert_eq!(turns(&last_body(&fixture)), 1, "{agent:?}");
        fixture.send(agent, turn_start, &json!({"session_id": "a"}));
        assert_eq!(turns(&last_body(&fixture)), 2, "{agent:?}");
        assert_eq!(turns(&fixture.record("a")), 2, "{agent:?}");
    }
}

#[test]
fn turns_survive_every_other_event_of_the_session() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    for event in ["PreToolUse", "PostToolUse", "PreCompact", "Stop"] {
        fixture.send(Agent::Claude, event, &json!({"session_id": "a"}));
        assert_eq!(turns(&last_body(&fixture)), 1, "{event}");
    }
    fixture.send_annotation(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
        Details {
            model: text("claude-sonnet"),
            ..Details::default()
        },
    );
    assert_eq!(turns(&fixture.record("a")), 1);

    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    assert_eq!(turns(&last_body(&fixture)), 2);
}

#[test]
fn a_held_working_settle_is_not_a_turn() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "a", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    fixture.send(
        Agent::Claude,
        "Stop",
        &json!({"session_id": "a", "background_tasks": [{"type": "subagent", "status": "running"}]}),
    );
    let held = last_body(&fixture);
    assert_eq!(held["phase"], "working");
    assert_eq!(turns(&held), 1);
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "a"}),
    );
    assert_eq!(turns(&last_body(&fixture)), 2);

    let pi = Fixture::new();
    pi.send(
        Agent::Pi,
        "session_start",
        &start(Agent::Pi, "p", "startup"),
    );
    pi.send(Agent::Pi, "agent_start", &json!({"session_id": "p"}));
    pi.send(
        Agent::Pi,
        "session_compact_working",
        &json!({"session_id": "p", "problem": "interrupted"}),
    );
    let settled = last_body(&pi);
    assert_eq!(settled["phase"], "working");
    assert_eq!(turns(&settled), 1);
    assert_eq!(settled["activity"]["problem"], "interrupted");
}

#[test]
fn a_cleared_conversation_starts_counting_turns_again() {
    let fixture = Fixture::new();
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "A", "startup"),
    );
    fixture.send(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "A"}),
    );
    fixture.send(
        Agent::Claude,
        "SessionStart",
        &start(Agent::Claude, "B", "clear"),
    );
    let started = fixture
        .bodies()
        .into_iter()
        .rfind(|body| body["session"]["id"] == "B")
        .unwrap();
    assert_eq!(turns(&started), 0);
}

#[test]
fn a_droid_tool_end_clears_the_tool_without_changing_the_phase() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "P"}));
    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "P", "tool_name": "Execute"}),
    );
    let started = last_body(&fixture);
    assert_eq!(started["activity"]["tool"], "Execute");

    droid(
        &fixture,
        "PostToolUse",
        &json!({"session_id": "P", "tool_name": "Execute"}),
    );
    let ended = last_body(&fixture);
    assert_eq!(ended["event"], "PostToolUse");
    assert_eq!(ended["phase"], "working");
    assert_eq!(ended["activity"], json!({"subagents": 0, "turns": 1}));
    assert_newer_revision(&started, &ended);
    assert_eq!(fixture.record("P")["ownPhase"], "working");
    assert_eq!(fixture.record("P")["revision"], ended["revision"]);

    let before = fixture.bodies().len();
    droid(
        &fixture,
        "PostToolUse",
        &json!({"session_id": "P", "tool_name": "Execute"}),
    );
    assert_eq!(fixture.bodies().len(), before);
    let snapshot = fixture.store.sessions_envelope(&fixture.owner);
    assert_eq!(
        snapshot.sessions[0].revision.as_ref().unwrap().sequence(),
        revision_of(&ended).1
    );
}

#[test]
fn a_droid_child_tool_end_clears_the_parents_tool() {
    let fixture = Fixture::new();
    droid(
        &fixture,
        "SessionStart",
        &start(Agent::Droid, "P", "startup"),
    );
    droid(&fixture, "UserPromptSubmit", &json!({"session_id": "P"}));
    droid(&fixture, "SessionStart", &droid_spawn("C", "P", "startup"));
    droid(
        &fixture,
        "PreToolUse",
        &json!({"session_id": "C", "tool_name": "Read"}),
    );
    assert_eq!(last_body(&fixture)["activity"]["tool"], "Read");

    droid(
        &fixture,
        "PostToolUse",
        &json!({"session_id": "C", "tool_name": "Read"}),
    );
    let ended = last_body(&fixture);
    assert_eq!(ended["event"], "child:PostToolUse");
    assert_eq!(ended["session"]["id"], "P");
    assert_eq!(ended["phase"], "working");
    assert_eq!(ended["activity"]["subagents"], 1);
    assert_eq!(ended["activity"].get("tool"), None);
    assert_eq!(
        fixture.record("P")["children"][crate::children::child_key("C")],
        json!("working")
    );
}

#[test]
fn a_droid_tool_end_without_a_record_stores_and_sends_nothing() {
    let fixture = Fixture::new();
    droid(&fixture, "PostToolUse", &json!({"session_id": "P"}));
    assert_eq!(fixture.bodies(), [] as [Value; 0]);
    assert_eq!(fixture.records().len(), 0);
}

#[test]
fn devin_lifecycle_preserves_waits_until_root_boundaries() {
    let f = Fixture::new();
    let payload = json!({"session_id": "devin-session", "prompt_id": "turn-a"});
    f.send(Agent::Devin, "SessionStart", &payload);
    assert_eq!(f.record("devin-session")["phase"], "idle");
    f.send(Agent::Devin, "UserPromptSubmit", &payload);
    assert_eq!(f.record("devin-session")["phase"], "working");
    assert_eq!(f.record("devin-session")["activity"]["turns"], 1);
    for resolution in ["UserPromptSubmit", "Stop", "SessionStart"] {
        f.send(
            Agent::Devin,
            "PermissionRequest",
            &json!({
                "session_id": "devin-session", "prompt_id": "turn-a", "tool_name": "edit"
            }),
        );
        for event in ["PreToolUse", "PostToolUse", "PostCompaction"] {
            f.send(
                Agent::Devin,
                event,
                &json!({
                    "session_id": "devin-session", "prompt_id": "turn-a", "tool_name": "exec",
                    "tool_response": {"success": false, "output": "", "error": "cancelled"}
                }),
            );
            assert_eq!(f.record("devin-session")["phase"], "permission", "{event}");
        }
        f.send(Agent::Devin, resolution, &payload);
        assert_eq!(
            f.record("devin-session")["phase"],
            if resolution == "UserPromptSubmit" {
                "working"
            } else {
                "idle"
            }
        );
    }
    f.send(Agent::Devin, "SessionEnd", &payload);
    assert_eq!(f.ids(), Vec::<String>::new());
    assert_eq!(f.bodies().last().unwrap()["running"], false);
}

#[test]
fn devin_tool_and_compaction_completion_preserve_the_current_phase() {
    let f = Fixture::new();
    let payload = json!({"session_id": "devin-session", "tool_name": "exec"});
    f.send(Agent::Devin, "PreToolUse", &payload);
    assert_eq!(f.record("devin-session")["activity"]["tool"], "exec");
    f.send(Agent::Devin, "PostToolUse", &payload);
    let record = f.record("devin-session");
    assert_eq!(record["phase"], "working");
    assert_eq!(record["activity"]["tool"], Value::Null);
    f.send(Agent::Devin, "PostCompaction", &payload);
    assert_eq!(f.record("devin-session")["phase"], "working");
    f.send(Agent::Devin, "Stop", &payload);
    f.send(Agent::Devin, "PostCompaction", &payload);
    assert_eq!(f.record("devin-session")["phase"], "idle");
}

#[test]
fn devin_inherited_claude_hooks_emit_only_the_native_record() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Devin);
    let payload = json!({"session_id": "devin-session"});
    f.send(Agent::Claude, "SessionStart", &payload);
    f.send(Agent::Devin, "SessionStart", &payload);
    assert_eq!(f.bodies().len(), 1);
    assert_eq!(f.bodies()[0]["agent"], "devin");
    assert_eq!(f.records().len(), 1);
    f.owner.nearest = Some(Agent::Claude);
    f.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id": "nested-claude"}),
    );
    assert_eq!(f.bodies()[1]["agent"], "claude");
    assert_eq!(f.ids(), vec!["devin-session", "nested-claude"]);
}

#[test]
fn unknown_provenance_preserves_explicit_claude_ingest() {
    let f = Fixture::new();
    f.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id": "manual"}),
    );
    assert_eq!(f.bodies()[0]["agent"], "claude");
    assert_eq!(f.ids(), vec!["manual"]);
}

#[test]
fn devin_sessions_share_an_owner_and_end_independently() {
    let f = Fixture::new();
    for id in ["old", "new"] {
        f.send(
            Agent::Devin,
            "SessionStart",
            &json!({"session_id": id, "source_type": "unverified"}),
        );
    }
    assert_eq!(f.ids(), vec!["new", "old"]);
    f.send(Agent::Devin, "SessionEnd", &json!({"session_id": "old"}));
    assert_eq!(f.ids(), vec!["new"]);
}

#[test]
fn invalid_devin_session_records_health_and_preserves_state() {
    let f = Fixture::new();
    f.send(
        Agent::Devin,
        "SessionStart",
        &json!({"session_id": "valid"}),
    );
    for input in ["{}", "[]", r#"{"session_id":5}"#, r#"{"session_id":" "}"#] {
        let outcome = handle_ingest(
            &IngestContext {
                store: &f.store,
                consumers: Some(&f.consumers),
                liveness: &f.owner,
                http_client: &f.sink,
                now: crate::processes::Timestamp::now(),
            },
            Agent::Devin,
            "Stop",
            input,
            &HookEnvironment::default(),
            100,
        );
        assert!(outcome.problem.unwrap().contains("session_id"));
        assert_eq!(f.ids(), vec!["valid"]);
    }
    assert_eq!(f.bodies().len(), 1);
}

#[test]
fn goose_session_start_selects_a_new_or_resumed_conversation() {
    let fixture = Fixture::new();
    for id in ["a", "b", "a"] {
        fixture.send(Agent::Goose, "SessionStart", &json!({"session_id": id}));
        fixture.send(Agent::Goose, "UserPromptSubmit", &json!({"session_id": id}));
        assert_eq!(fixture.ids(), [id]);
    }
    fixture.send(
        Agent::Goose,
        "PostToolUseFailure",
        &json!({"session_id":"a"}),
    );
    assert_eq!(
        fixture.store.running(&fixture.owner).unwrap()[0].phase,
        Phase::Working
    );
    fixture.send(Agent::Goose, "Stop", &json!({"session_id":"a"}));
    assert_eq!(
        fixture.store.running(&fixture.owner).unwrap()[0].phase,
        Phase::Idle
    );
    fixture.send(Agent::Goose, "SessionEnd", &json!({"session_id":"a"}));
    assert_eq!(fixture.ids(), Vec::<String>::new());
}

#[test]
fn goose_gateway_spellings_preserve_independent_conversations() {
    for command in ["gateway", "gw"] {
        let mut fixture = Fixture::new();
        let args = ["goose", command, "start"].map(std::ffi::OsString::from);
        fixture.owner.shared =
            hooklinesinker::processes::is_shared_session_host(Agent::Goose, &args);
        for id in ["a", "b", "a"] {
            fixture.send(Agent::Goose, "SessionStart", &json!({"session_id": id}));
            fixture.send(Agent::Goose, "UserPromptSubmit", &json!({"session_id": id}));
        }
        assert_eq!(fixture.ids(), ["a", "b"], "{command}");
        fixture.send(Agent::Goose, "SessionEnd", &json!({"session_id": "a"}));
        assert_eq!(fixture.ids(), ["b"], "{command}");
    }
}

#[test]
fn copilot_waits_survive_unrelated_tools_denial_and_cancellation() {
    let f = Fixture::new();
    let payload = json!({"session_id":"copilot-session"});
    f.send(Agent::Copilot, "SessionStart", &payload);
    f.send(Agent::Copilot, "UserPromptSubmit", &payload);
    assert_eq!(f.record("copilot-session")["activity"]["turns"], 1);
    for notification in ["permission_prompt", "elicitation_dialog"] {
        for boundary in ["UserPromptSubmit", "Stop", "SessionStart"] {
            f.send(
                Agent::Copilot,
                "notification",
                &json!({"sessionId":"copilot-session","notification_type":notification}),
            );
            for event in ["PreToolUse", "PostToolUse", "PostToolUseFailure"] {
                for error in ["denied", "cancelled"] {
                    f.send(
                        Agent::Copilot,
                        event,
                        &json!({"session_id":"copilot-session","tool_name":"Bash","error":error}),
                    );
                    assert_eq!(f.record("copilot-session")["phase"], "permission");
                }
            }
            f.send(Agent::Copilot, boundary, &payload);
            assert_eq!(
                f.record("copilot-session")["phase"],
                if boundary == "UserPromptSubmit" {
                    "working"
                } else {
                    "idle"
                }
            );
        }
    }
    f.send(Agent::Copilot, "PreCompact", &payload);
    assert_eq!(f.record("copilot-session")["phase"], "compacting");
    f.send(Agent::Copilot, "Stop", &payload);
    let before = f.bodies();
    f.send(Agent::Copilot, "PermissionRequest", &payload);
    f.send(
        Agent::Copilot,
        "notification",
        &json!({"sessionId":"copilot-session","notification_type":"agent_completed"}),
    );
    assert_eq!(f.bodies(), before);
}

#[test]
fn copilot_children_cannot_overwrite_or_remove_the_root() {
    let f = Fixture::new();
    f.send(
        Agent::Copilot,
        "PreToolUse",
        &json!({"session_id":"root", "agent_id":"root-id", "tool_name":"Bash"}),
    );
    let before = f.bodies();
    for child in [
        json!({"session_id":"root","parent_agent_id":"root-id"}),
        json!({"sessionId":"root","agentType":"explore"}),
    ] {
        for event in ["Stop", "SessionEnd", "UserPromptSubmit", "PreCompact"] {
            f.send(Agent::Copilot, event, &child);
        }
    }
    assert_eq!(f.bodies(), before);
    assert_eq!(f.record("root")["phase"], "working");
}

#[test]
fn copilot_shared_sessions_clear_only_the_named_old_session() {
    let f = Fixture::new();
    for (id, source) in [("old", "startup"), ("new", "new"), ("resumed", "resume")] {
        f.send(
            Agent::Copilot,
            "SessionStart",
            &json!({"sessionId":id,"source":source}),
        );
        f.send(Agent::Copilot, "UserPromptSubmit", &json!({"sessionId":id}));
    }
    assert_eq!(f.ids(), vec!["new", "old", "resumed"]);
    f.send(
        Agent::Copilot,
        "SessionEnd",
        &json!({"sessionId":"old","reason":"user_exit"}),
    );
    assert_eq!(f.ids(), vec!["new", "resumed"]);
}

#[test]
fn copilot_inherited_claude_hooks_preserve_real_inner_claude() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Copilot);
    f.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id":"copilot"}),
    );
    f.send(
        Agent::Copilot,
        "SessionStart",
        &json!({"session_id":"copilot"}),
    );
    assert_eq!(f.bodies().len(), 1);
    assert_eq!(f.bodies()[0]["agent"], "copilot");
    f.owner.nearest = Some(Agent::Claude);
    f.send(
        Agent::Claude,
        "SessionStart",
        &json!({"session_id":"claude"}),
    );
    assert_eq!(f.ids(), vec!["claude", "copilot"]);
}

#[test]
fn antigravity_requires_cli_provenance_and_retains_independent_conversations() {
    struct BackendOnly;
    impl ProcessLiveness for BackendOnly {
        fn process_is_alive(&self, identity: &ProcessIdentity) -> bool {
            identity.pid != 42
        }
    }

    let mut f = Fixture::new();
    let input: Value =
        serde_json::from_str(include_str!("fixtures/antigravity-stop.json")).unwrap();
    f.send(Agent::Antigravity, "SessionStart", &input);
    assert_eq!(f.ids(), Vec::<String>::new());
    f.owner.nearest = Some(Agent::Antigravity);
    f.send(Agent::Antigravity, "SessionStart", &input);
    for _ in 0..3 {
        f.send(Agent::Antigravity, "PreInvocation", &input);
    }
    f.send(Agent::Antigravity, "Stop", &input);
    let row = f.record("antigravity-conversation");
    assert_eq!(row["phase"], "working");
    assert_eq!(row["activity"]["turns"], 0);
    assert_eq!(row["session"]["cwd"], "/work/first");
    assert_eq!(row["session"]["model"], "gemini-test");
    let mut second = input.clone();
    second["conversationId"] = Value::from("fork");
    second["rootConversationId"] = Value::from("fork");
    second["transcriptPath"] = Value::from(
        "/home/test/.gemini/antigravity-cli/brain/fork/.system_generated/logs/transcript.jsonl",
    );
    f.send(Agent::Antigravity, "SessionStart", &second);
    let mut idle = input;
    idle["fullyIdle"] = Value::Bool(true);
    f.send(Agent::Antigravity, "Stop", &idle);
    assert_eq!(f.ids(), ["antigravity-conversation", "fork"]);
    assert_eq!(f.record("antigravity-conversation")["phase"], "idle");
    assert_eq!(f.store.running(&BackendOnly).unwrap(), []);
}

#[test]
fn antigravity_rejects_transcript_paths_outside_the_named_cli_conversation() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Antigravity);
    let agent = Agent::Antigravity;
    let root = start(agent, "root", "startup");
    f.send(agent, "SessionStart", &root);
    let before = f.bodies();
    for path in [
        "/home/test/.gemini/antigravity/brain/root/.system_generated/logs/transcript_full.jsonl",
        "/home/test/.gemini/antigravity-ide/brain/root/.system_generated/logs/transcript.jsonl",
        "/home/test/.gemini/antigravity-cli/../antigravity-cli/brain/root/.system_generated/logs/transcript_full.jsonl",
        "/home/test/.gemini/antigravity-cli/brain/other/.system_generated/logs/transcript_full.jsonl",
        "/home/test/.gemini/antigravity-cli/brain/root/.system_generated/logs/transcript_full.jsonl.bak",
        ".gemini/antigravity-cli/brain/root/.system_generated/logs/transcript_full.jsonl",
    ] {
        let mut foreign = root.clone();
        foreign["transcriptPath"] = path.into();
        f.send(agent, "PreInvocation", &foreign);
        assert_eq!(f.record("root")["phase"], "idle", "{path}");
        assert_eq!(f.bodies(), before, "{path}");
    }
}

#[test]
fn antigravity_child_hooks_never_publish_or_settle_the_root() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Antigravity);
    let agent = Agent::Antigravity;
    let mut root = start(agent, "root", "startup");
    let mut child = start(agent, "child", "startup");
    child["rootConversationId"] = "root".into();
    child["fullyIdle"] = true.into();
    f.send(agent, "SessionStart", &child);
    f.send(agent, "SessionStart", &root);
    f.send(agent, "PreInvocation", &root);
    root["fullyIdle"] = false.into();
    f.send(agent, "Stop", &root);
    let before = f.bodies();
    for event in ["PreInvocation", "PostToolUse", "Stop"] {
        f.send(agent, event, &child);
    }
    assert_eq!(f.ids(), ["root"]);
    assert_eq!(f.record("root")["phase"], "working");
    assert_eq!(f.bodies(), before);
    root["fullyIdle"] = true.into();
    f.send(agent, "Stop", &root);
    assert_eq!(f.record("root")["phase"], "idle");
    let bodies = f.bodies();
    assert_eq!(bodies.len(), 4);
    assert_eq!(bodies.last().unwrap()["phase"], "idle");
}

#[test]
fn antigravity_hooks_without_a_self_root_id_do_not_create_rows() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Antigravity);
    let agent = Agent::Antigravity;
    let root = start(agent, "unclassified", "startup");
    let mut missing = root.clone();
    missing
        .as_object_mut()
        .unwrap()
        .remove("rootConversationId");
    f.send(agent, "SessionStart", &missing);
    for invalid in [Value::Null, json!(42), json!("")] {
        let mut input = root.clone();
        input["rootConversationId"] = invalid;
        f.send(agent, "PreInvocation", &input);
    }
    assert_eq!(f.ids(), Vec::<String>::new());
    assert_eq!(f.bodies(), Vec::<Value>::new());
}

#[test]
fn antigravity_invalid_stop_keeps_state_and_records_health() {
    let mut f = Fixture::new();
    f.owner.nearest = Some(Agent::Antigravity);
    let input: Value =
        serde_json::from_str(include_str!("fixtures/antigravity-stop.json")).unwrap();
    f.send(Agent::Antigravity, "PreInvocation", &input);
    let before = f.records();
    for invalid in [None, Some(Value::Null), Some(Value::String("true".into()))] {
        let mut payload = input.clone();
        if let Some(value) = invalid {
            payload["fullyIdle"] = value;
        } else {
            payload.as_object_mut().unwrap().remove("fullyIdle");
        }
        let outcome = handle_ingest(
            &IngestContext {
                store: &f.store,
                consumers: Some(&f.consumers),
                liveness: &f.owner,
                http_client: &f.sink,
                now: crate::processes::Timestamp::now(),
            },
            Agent::Antigravity,
            "Stop",
            &payload.to_string(),
            &HookEnvironment::default(),
            100,
        );
        assert!(outcome.problem.unwrap().contains("fullyIdle"));
        assert_eq!(f.records(), before);
    }
    assert_eq!(f.bodies().len(), 1);
}

#[test]
fn kilo_compaction_completion_preserves_phase_and_independent_roots() {
    let fixture = Fixture::new();
    for (id, event, phase) in [
        ("offline", "session.status.offline", Phase::Working),
        ("sleeping", "session.status.scheduled", Phase::Idle),
        ("waiting", "permission.asked", Phase::Permission),
    ] {
        fixture.send(Agent::Kilo, event, &json!({"session_id": id}));
        let delivered = fixture.bodies().len();
        fixture.send(
            Agent::Kilo,
            "session.compaction.completed",
            &json!({"session_id": id}),
        );
        assert_eq!(fixture.bodies().len(), delivered);
        let sessions = fixture.store.running(&fixture.owner).unwrap();
        assert_eq!(
            sessions.iter().find(|s| s.session.id == id).unwrap().phase,
            phase
        );
    }
    assert_eq!(fixture.ids(), ["offline", "sleeping", "waiting"]);
    fixture.send(
        Agent::Kilo,
        "session.deleted",
        &json!({"session_id": "sleeping"}),
    );
    assert_eq!(fixture.ids(), ["offline", "waiting"]);
}

fn parallel_fixture(agent: Agent) -> Fixture {
    let mut fixture = Fixture::new();
    fixture.owner.shared = agent == Agent::Codex;
    fixture.owner.nearest = (agent == Agent::Antigravity).then_some(Agent::Antigravity);
    fixture
}

fn binding_of(fixture: &Fixture, session_id: &str) -> String {
    fixture.record(session_id)["bindingId"]
        .as_str()
        .unwrap()
        .to_string()
}

fn age_record(fixture: &Fixture, session_id: &str) {
    let (path, mut value) = fixture
        .records()
        .into_iter()
        .find(|(_, value)| value["session"]["id"] == session_id)
        .unwrap();
    value["observedAt"] = json!("2020-01-01T00:00:00Z");
    std::fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
}

#[test]
fn a_second_recorded_root_withdraws_retention_and_the_original_then_expires() {
    for agent in [Agent::Codex, Agent::Antigravity] {
        let fixture = parallel_fixture(agent);
        fixture.send(agent, events(agent).0, &start(agent, "original", "startup"));
        fixture
            .store
            .retain(&binding_of(&fixture, "original"), &fixture.owner)
            .unwrap();

        age_record(&fixture, "original");
        fixture.send(
            agent,
            events(agent).0,
            &start(agent, "replacement", "startup"),
        );
        assert_eq!(fixture.ids(), ["replacement"], "{agent:?}");

        age_record(&fixture, "replacement");
        fixture.store.sweep(&fixture.owner).unwrap();
        assert!(fixture.records().is_empty(), "{agent:?}");
    }
}

#[test]
fn a_root_that_ends_on_the_same_generation_leaves_retention_in_place() {
    let fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();

    fixture.send(
        Agent::Codex,
        "SessionEnd",
        &start(Agent::Codex, "ended", "startup"),
    );
    assert_eq!(fixture.record("original")["retained"], true);

    age_record(&fixture, "original");
    fixture.store.sweep(&fixture.owner).unwrap();
    assert_eq!(fixture.ids(), ["original"]);
}

#[test]
fn a_child_hook_with_agent_id_on_the_same_generation_leaves_retention_in_place() {
    let fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();

    fixture.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "child-session", "agent_id": "worker-1"}),
    );
    assert!(
        fixture
            .records()
            .iter()
            .any(|(_, value)| value["session"]["id"] == "child-session")
    );

    age_record(&fixture, "original");
    fixture.store.sweep(&fixture.owner).unwrap();
    assert!(fixture.ids().contains(&"original".to_string()));
    assert_eq!(fixture.record("original")["retained"], true);
}

#[test]
fn a_child_boundary_without_agent_id_on_the_same_generation_leaves_retention_in_place() {
    let fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();

    fixture.send(
        Agent::Codex,
        "SubagentStart",
        &json!({"session_id": "boundary-session"}),
    );

    age_record(&fixture, "original");
    fixture.store.sweep(&fixture.owner).unwrap();
    assert!(fixture.ids().contains(&"original".to_string()));
    assert_eq!(fixture.record("original")["retained"], true);
}

#[test]
fn a_root_on_another_process_generation_leaves_retention_in_place() {
    let mut fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();

    fixture.owner.identity.pid = 43;
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "elsewhere", "startup"),
    );
    assert_eq!(fixture.record("original")["retained"], true);

    age_record(&fixture, "original");
    fixture.store.sweep(&fixture.owner).unwrap();
    assert!(fixture.ids().contains(&"original".to_string()));
}

#[test]
fn ending_a_retained_codex_root_releases_its_retention() {
    let fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();

    fixture.send(
        Agent::Codex,
        "SessionEnd",
        &start(Agent::Codex, "original", "startup"),
    );
    let record = fixture.record("original");
    assert!(record.get("retained").is_none());
    assert_eq!(record["retired"], true);
    assert_eq!(fixture.ids(), Vec::<String>::new());

    age_record(&fixture, "original");
    fixture.store.sweep(&fixture.owner).unwrap();
    assert_eq!(fixture.records().len(), 0);
}

#[test]
fn ordinary_updates_to_a_retained_binding_keep_its_flag() {
    let fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    let binding = binding_of(&fixture, "original");
    fixture.store.retain(&binding, &fixture.owner).unwrap();

    fixture.send(
        Agent::Codex,
        "UserPromptSubmit",
        &start(Agent::Codex, "original", "startup"),
    );
    fixture.send(
        Agent::Codex,
        "SubagentStart",
        &json!({"session_id": "original", "agent_id": "worker-1"}),
    );
    fixture.send(
        Agent::Codex,
        "Stop",
        &start(Agent::Codex, "original", "startup"),
    );

    let record = fixture.record("original");
    assert_eq!(record["retained"], true);
    assert_eq!(record["bindingId"], binding);
    assert_eq!(record["running"], true);
}

#[test]
fn retain_keeps_the_status_revision_and_observed_time() {
    let fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    let before = fixture.record("original");
    assert!(!before["revision"].is_null());

    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();

    let mut expected = before;
    expected["retained"] = json!(true);
    let after = fixture.record("original");
    assert_eq!(after, expected);

    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();
    assert_eq!(fixture.record("original"), expected);
}

#[test]
fn a_root_with_child_activity_stays_retainable() {
    let fixture = parallel_fixture(Agent::Codex);
    fixture.send(
        Agent::Codex,
        "SessionStart",
        &start(Agent::Codex, "original", "startup"),
    );
    fixture.send(
        Agent::Codex,
        "SubagentStart",
        &json!({"session_id": "original", "agent_id": "worker-1"}),
    );
    fixture.send(
        Agent::Codex,
        "SubagentStop",
        &json!({"session_id": "original", "agent_id": "worker-1"}),
    );

    fixture
        .store
        .retain(&binding_of(&fixture, "original"), &fixture.owner)
        .unwrap();
    assert_eq!(fixture.record("original")["retained"], true);
}

#[test]
fn root_prompt_time_survives_turn_events_children_generation_changes_and_sweep() {
    struct OnlyProcess<'a>(&'a ProcessIdentity);
    impl ProcessLiveness for OnlyProcess<'_> {
        fn process_is_alive(&self, id: &ProcessIdentity) -> bool {
            id.pid == self.0.pid && id.started_at == self.0.started_at
        }
    }
    let mut f = Fixture::new();
    let t1 = "2026-12-29T12:15:00Z";
    let t2 = "2026-12-29T12:16:00Z";
    let t3 = "2026-12-29T12:17:00Z";
    let t4 = "2026-12-29T12:18:00Z";
    let t5 = "2026-12-29T12:19:00Z";
    let t_old = "2026-12-29T12:10:00Z";

    // Non-prompt events never fabricate lastPromptAt.
    f.send_at(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "conv-1", "source": "startup"}),
        t1,
    );
    assert!(f.record("conv-1").get("lastPromptAt").is_none());
    assert!(f.bodies().last().unwrap().get("lastPromptAt").is_none());

    // Root prompt sets lastPromptAt on persisted record and sink body.
    f.send_at(
        Agent::Codex,
        "UserPromptSubmit",
        &json!({"session_id": "conv-1"}),
        t1,
    );
    assert_eq!(f.record("conv-1")["lastPromptAt"], t1);
    assert_eq!(f.bodies().last().unwrap()["lastPromptAt"], t1);

    // Later turn events and child events preserve lastPromptAt without copying observedAt.
    for (event, payload, ts) in [
        (
            "PreToolUse",
            json!({"session_id": "conv-1", "tool_name": "Bash"}),
            t2,
        ),
        (
            "SubagentStart",
            json!({"session_id": "conv-1", "agent_id": "worker-1"}),
            t3,
        ),
        (
            "UserPromptSubmit",
            json!({"session_id": "conv-1", "agent_id": "worker-1"}),
            t3,
        ),
        (
            "SubagentStop",
            json!({"session_id": "conv-1", "agent_id": "worker-1"}),
            t3,
        ),
        ("Stop", json!({"session_id": "conv-1"}), t3),
    ] {
        f.send_at(Agent::Codex, event, &payload, ts);
        assert_eq!(f.record("conv-1")["lastPromptAt"], t1, "{event}");
    }

    // Out-of-order older prompt never moves lastPromptAt backward.
    f.send_at(
        Agent::Codex,
        "UserPromptSubmit",
        &json!({"session_id": "conv-1"}),
        t_old,
    );
    assert_eq!(f.record("conv-1")["lastPromptAt"], t1);

    // Daemon restart gives a new process generation; sweep removes the old binding first.
    let old_binding = binding_of(&f, "conv-1");
    f.owner.identity.pid = 99;
    f.owner.identity.started_at = "2026-12-29T12:17:30Z".into();
    let swept = f.store.sweep(&OnlyProcess(&f.owner.identity)).unwrap();
    assert_eq!(swept.events.len(), 1);
    assert_eq!(swept.events[0].binding_id, old_binding);
    assert_eq!(f.ids(), Vec::<String>::new());

    // Resumed non-prompt hook on the new binding recovers lastPromptAt from restart metadata,
    // even if a rootless child hook arrived first on the new generation.
    f.send_at(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "conv-1", "agent_id": "early-child", "tool_name": "Bash"}),
        t4,
    );
    assert!(f.record("conv-1").get("lastPromptAt").is_none());
    f.send_at(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "conv-1", "source": "resume"}),
        t4,
    );
    let new_binding = binding_of(&f, "conv-1");
    assert_ne!(new_binding, old_binding);
    assert_eq!(f.record("conv-1")["lastPromptAt"], t1);
    assert_eq!(f.bodies().last().unwrap()["lastPromptAt"], t1);

    // A newer prompt advances lastPromptAt; a forked or unrelated session starts unknown.
    f.send_at(
        Agent::Codex,
        "UserPromptSubmit",
        &json!({"session_id": "conv-1"}),
        t5,
    );
    assert_eq!(f.record("conv-1")["lastPromptAt"], t5);

    f.send_at(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "conv-1-fork", "source": "fork"}),
        t5,
    );
    assert!(f.record("conv-1-fork").get("lastPromptAt").is_none());
}

#[test]
fn prompt_time_scopes_to_claude_codex_and_pi_and_omits_other_harnesses() {
    let f = Fixture::new();
    let t1 = "2026-12-29T12:20:00Z";
    let t2 = "2026-12-29T12:21:00Z";

    // Claude UserPromptSubmit sets lastPromptAt; Stop keeps it.
    f.send_at(
        Agent::Claude,
        "UserPromptSubmit",
        &json!({"session_id": "claude-1"}),
        t1,
    );
    assert_eq!(f.record("claude-1")["lastPromptAt"], t1);
    f.send_at(
        Agent::Claude,
        "Stop",
        &json!({"session_id": "claude-1"}),
        t2,
    );
    assert_eq!(f.record("claude-1")["lastPromptAt"], t1);

    // Existing/old Pi adapter agent_start payload sets lastPromptAt; agent_settled keeps it.
    f.send_at(
        Agent::Pi,
        "session_start",
        &json!({"session_id": "pi-1", "reason": "startup"}),
        t1,
    );
    assert!(f.record("pi-1").get("lastPromptAt").is_none());
    f.send_at(Agent::Pi, "agent_start", &json!({"session_id": "pi-1"}), t1);
    assert_eq!(f.record("pi-1")["lastPromptAt"], t1);
    f.send_at(
        Agent::Pi,
        "agent_settled",
        &json!({"session_id": "pi-1"}),
        t2,
    );
    assert_eq!(f.record("pi-1")["lastPromptAt"], t1);

    // Other harnesses keep lastPromptAt absent even on turn-starting events.
    f.send_at(
        Agent::Droid,
        "UserPromptSubmit",
        &json!({"session_id": "droid-1"}),
        t1,
    );
    assert!(f.record("droid-1").get("lastPromptAt").is_none());
    assert_eq!(f.record("droid-1")["activity"]["turns"], 1);

    f.send_at(
        Agent::Qwen,
        "UserPromptSubmit",
        &json!({"session_id": "qwen-1"}),
        t1,
    );
    assert!(f.record("qwen-1").get("lastPromptAt").is_none());

    f.send_at(
        Agent::Opencode,
        "session.status.busy",
        &json!({"session_id": "oc-1"}),
        t1,
    );
    assert!(f.record("oc-1").get("lastPromptAt").is_none());
}

#[test]
fn codex_awaiting_user_latches_on_root_question_survives_unrelated_events_and_clears_reliably() {
    let f = Fixture::new();

    f.send(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "codex-q", "source": "startup"}),
    );
    assert!(f.record("codex-q").get("awaitingUser").is_none());

    // A child request_user_input surfaces as permission on the root but never sets awaitingUser.
    f.send(
        Agent::Codex,
        "SubagentStart",
        &json!({"session_id": "codex-q", "agent_id": "child-1"}),
    );
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "codex-q", "agent_id": "child-1", "tool_name": "request_user_input"}),
    );
    assert_eq!(f.record("codex-q")["phase"], "permission");
    assert!(f.record("codex-q").get("awaitingUser").is_none());
    f.send(
        Agent::Codex,
        "SubagentStop",
        &json!({"session_id": "codex-q", "agent_id": "child-1"}),
    );

    // Root PreToolUse(request_user_input) latches awaitingUser while phase remains idle.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "codex-q", "tool_name": "request_user_input"}),
    );
    assert_eq!(f.record("codex-q")["phase"], "idle");
    assert_eq!(f.record("codex-q")["awaitingUser"], true);
    assert_eq!(f.bodies().last().unwrap()["awaitingUser"], true);

    // Unrelated callbacks (idle Stop, other PostToolUse, missing tool_name, child activity) keep it latched.
    for (event, payload) in [
        ("Stop", json!({"session_id": "codex-q"})),
        (
            "PostToolUse",
            json!({"session_id": "codex-q", "tool_name": "Bash"}),
        ),
        ("PostToolUse", json!({"session_id": "codex-q"})),
        (
            "SubagentStart",
            json!({"session_id": "codex-q", "agent_id": "child-2"}),
        ),
        (
            "SubagentStop",
            json!({"session_id": "codex-q", "agent_id": "child-2"}),
        ),
    ] {
        f.send(Agent::Codex, event, &payload);
        assert_eq!(
            f.record("codex-q")["awaitingUser"],
            true,
            "{event} should not clear awaitingUser"
        );
    }

    // Matching PostToolUse(request_user_input) clears awaitingUser.
    f.send(
        Agent::Codex,
        "PostToolUse",
        &json!({"session_id": "codex-q", "tool_name": "request_user_input"}),
    );
    assert!(f.record("codex-q").get("awaitingUser").is_none());
    assert!(f.bodies().last().unwrap().get("awaitingUser").is_none());

    // Later root prompt clears it.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "codex-q", "tool_name": "request_user_input"}),
    );
    assert_eq!(f.record("codex-q")["awaitingUser"], true);
    f.send(
        Agent::Codex,
        "UserPromptSubmit",
        &json!({"session_id": "codex-q"}),
    );
    assert!(f.record("codex-q").get("awaitingUser").is_none());

    // Interrupt clears it.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "codex-q", "tool_name": "request_user_input"}),
    );
    assert_eq!(f.record("codex-q")["awaitingUser"], true);
    f.send(Agent::Codex, "Interrupt", &json!({"session_id": "codex-q"}));
    assert!(f.record("codex-q").get("awaitingUser").is_none());

    // Ended binding (SessionEnd) clears it on the removal event.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "codex-q", "tool_name": "request_user_input"}),
    );
    assert_eq!(f.record("codex-q")["awaitingUser"], true);
    f.send(
        Agent::Codex,
        "SessionEnd",
        &json!({"session_id": "codex-q"}),
    );
    assert!(f.bodies().last().unwrap().get("awaitingUser").is_none());
    assert_eq!(f.bodies().last().unwrap()["running"], false);
}

#[test]
fn codex_rootless_child_question_never_sets_awaiting_user_and_sweep_clears_it() {
    struct DeadAll;
    impl ProcessLiveness for DeadAll {
        fn process_is_alive(&self, _: &ProcessIdentity) -> bool {
            false
        }
    }
    let f = Fixture::new();

    // A rootless child request_user_input never sets awaitingUser.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "codex-rootless", "agent_id": "orphan-1", "tool_name": "request_user_input"}),
    );
    assert_eq!(f.record("codex-rootless")["phase"], "permission");
    assert!(f.record("codex-rootless").get("awaitingUser").is_none());

    // A dead process sweep clears awaitingUser on the removal event.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({"session_id": "codex-sweep", "tool_name": "request_user_input"}),
    );
    assert_eq!(f.record("codex-sweep")["awaitingUser"], true);
    let swept = f.store.sweep(&DeadAll).unwrap();
    let removed = swept
        .events
        .iter()
        .find(|e| e.session.id == "codex-sweep")
        .unwrap();
    assert!(!removed.awaiting_user);
    assert!(!removed.running);
}

#[test]
fn codex_awaiting_user_matches_post_tool_use_by_tool_use_id_when_available() {
    let f = Fixture::new();

    f.send(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "codex-id", "source": "startup"}),
    );
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({
            "session_id": "codex-id",
            "tool_name": "request_user_input",
            "tool_use_id": "call_q1"
        }),
    );
    assert_eq!(f.record("codex-id")["awaitingUser"], true);
    assert_eq!(f.record("codex-id")["phase"], "idle");
    // Private tool_use_id tracking stays out of the wire StatusEvent.
    assert!(
        f.bodies()
            .last()
            .unwrap()
            .get("awaitingUserToolUseId")
            .is_none()
    );

    // A newer question replaces the pending tool_use_id.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({
            "session_id": "codex-id",
            "tool_name": "request_user_input",
            "tool_use_id": "call_q2"
        }),
    );
    assert_eq!(f.record("codex-id")["awaitingUser"], true);

    // PostToolUse for the older question or a missing tool_use_id does not clear the newer wait.
    f.send(
        Agent::Codex,
        "PostToolUse",
        &json!({
            "session_id": "codex-id",
            "tool_name": "request_user_input",
            "tool_use_id": "call_q1"
        }),
    );
    assert_eq!(f.record("codex-id")["awaitingUser"], true);

    f.send(
        Agent::Codex,
        "PostToolUse",
        &json!({
            "session_id": "codex-id",
            "tool_name": "request_user_input"
        }),
    );
    assert_eq!(f.record("codex-id")["awaitingUser"], true);

    // Child activity while ID-tracked wait is latched preserves awaitingUser and its tool_use_id.
    f.send(
        Agent::Codex,
        "SubagentStart",
        &json!({"session_id": "codex-id", "agent_id": "child-keep"}),
    );
    f.send(
        Agent::Codex,
        "SubagentStop",
        &json!({"session_id": "codex-id", "agent_id": "child-keep"}),
    );
    assert_eq!(f.record("codex-id")["awaitingUser"], true);

    // Mid-turn compact SessionStart keeps the wait; a non-compact SessionStart clears it.
    f.send(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "codex-id", "source": "compact"}),
    );
    assert_eq!(f.record("codex-id")["awaitingUser"], true);

    // Matching tool_use_id clears the open wait.
    f.send(
        Agent::Codex,
        "PostToolUse",
        &json!({
            "session_id": "codex-id",
            "tool_name": "request_user_input",
            "tool_use_id": "call_q2"
        }),
    );
    assert!(f.record("codex-id").get("awaitingUser").is_none());
    assert!(f.record("codex-id").get("awaitingUserToolUseId").is_none());

    // A non-compact SessionStart on the same binding clears an open wait.
    f.send(
        Agent::Codex,
        "PreToolUse",
        &json!({
            "session_id": "codex-id",
            "tool_name": "request_user_input",
            "tool_use_id": "call_q3"
        }),
    );
    assert_eq!(f.record("codex-id")["awaitingUser"], true);
    f.send(
        Agent::Codex,
        "SessionStart",
        &json!({"session_id": "codex-id", "source": "startup"}),
    );
    assert!(f.record("codex-id").get("awaitingUser").is_none());
    assert!(f.record("codex-id").get("awaitingUserToolUseId").is_none());
}
