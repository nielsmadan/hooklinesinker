use crate::agents::{ChildTracking, profile};
use crate::children::ChildEvent;
use crate::consumers::ConsumerStore;
use crate::details::{Details, EventTraits, HookScope};
use crate::lifecycle::{ChildClaim, SessionContext, awaits_user, clears_children};
use crate::normalize::{HookEnvironment, Normalized, canonical_native_input, normalize};
use crate::processes::ProcessLookup;
use crate::processes::Timestamp;
use crate::protocol::{Agent, StatusEvent};
use crate::sinks::{
    HttpClient, SinkFanout, SinkState, SinkStates, next_sink_state, sink_backing_off, status_sink,
};
use crate::state::{
    CurrentStatus, HealthKind, HealthProblem, IngestSessionOutcome, IngestSignals, ResetOutcome,
    StatusStore, SweepOutcome,
};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read};
use std::path::{Component, Path};
use std::time::{Duration, Instant};

// A sweep backlog is unbounded, each sink send costs up to ~600ms of ureq timeouts, and
// Codex caps a hook at 3s. Deliver what fits and record the rest as a health problem.
const SINK_FANOUT_BUDGET: Duration = Duration::from_millis(1_000);
pub(crate) const INGEST_BUDGET: Duration = Duration::from_millis(1_500);
const STATE_WRITE_RESERVE: Duration = Duration::from_millis(100);

pub(crate) fn read_capped(reader: &mut impl Read, limit: u64) -> io::Result<String> {
    let mut buf = Vec::new();
    reader.take(limit + 1).read_to_end(&mut buf)?;
    if buf.len() as u64 > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("stdin exceeded the {limit}-byte cap"),
        ));
    }
    String::from_utf8(buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

pub(crate) struct IngestOutcome {
    pub problem: Option<String>,
}

pub(crate) struct IngestContext<'a> {
    pub store: &'a StatusStore,
    pub liveness: &'a dyn ProcessLookup,
    pub consumers: Option<&'a ConsumerStore>,
    pub http_client: &'a dyn HttpClient,
    pub now: Timestamp,
}

fn antigravity_cli_root(input: &str) -> bool {
    let Ok(native) = serde_json::from_str::<serde_json::Value>(input) else {
        return false;
    };
    let Some(id) = native
        .get("conversationId")
        .and_then(serde_json::Value::as_str)
    else {
        return false;
    };
    if native
        .get("rootConversationId")
        .and_then(serde_json::Value::as_str)
        != Some(id)
        || id.trim().is_empty()
        || id.contains(['/', '\\'])
        || matches!(id, "." | "..")
    {
        return false;
    }
    let Some(path) = native
        .get("transcriptPath")
        .and_then(serde_json::Value::as_str)
        .map(Path::new)
    else {
        return false;
    };
    let logs_dir = Path::new(".gemini/antigravity-cli/brain")
        .join(id)
        .join(".system_generated/logs");
    path.is_absolute()
        && !path.components().any(|part| part == Component::ParentDir)
        && path
            .file_name()
            .is_some_and(|name| name == "transcript.jsonl" || name == "transcript_full.jsonl")
        && path.parent().is_some_and(|dir| dir.ends_with(logs_dir))
}

pub(crate) fn handle_ingest(
    ctx: &IngestContext,
    agent: Agent,
    event: &str,
    input: &str,
    env: &HookEnvironment,
    hook_pid: u32,
) -> IngestOutcome {
    if agent == Agent::Goose && ctx.liveness.goose_non_cli_host(hook_pid) {
        return IngestOutcome { problem: None };
    }
    if agent == Agent::Claude
        && ctx
            .liveness
            .nearest_agent(hook_pid)
            .is_some_and(|(host, _)| matches!(host, Agent::Devin | Agent::Copilot | Agent::Cursor))
    {
        return IngestOutcome { problem: None };
    }
    if agent == Agent::Antigravity
        && (!ctx
            .liveness
            .nearest_agent(hook_pid)
            .is_some_and(|(host, _)| host == agent)
            || !antigravity_cli_root(input))
    {
        return IngestOutcome { problem: None };
    }
    if agent == Agent::Cursor
        && !ctx
            .liveness
            .nearest_agent(hook_pid)
            .is_some_and(|(host, _)| host == agent)
    {
        return IngestOutcome { problem: None };
    }
    let process = ctx.liveness.owner_of(hook_pid, agent);
    if matches!(agent, Agent::Antigravity | Agent::Cursor) && process.is_none() {
        return IngestOutcome { problem: None };
    }
    match canonical_native_input(agent, event, input) {
        Ok(input) => handle_normalized(
            ctx,
            agent,
            event,
            &input,
            normalize(agent, event, &input, env, process).map(|mut normalized| {
                if agent == Agent::Codex
                    && let Normalized::Recordable(status, details, traits) = &mut normalized
                    && !traits.subagent_origin
                    && let Some(home) = &env.codex_home
                    && let Some(title) = crate::codex::session_title(home, &status.session.id)
                {
                    details.title = crate::details::Field::Set(title);
                }
                normalized
            }),
        ),
        Err(error) => handle_normalized(ctx, agent, event, input, Err(error)),
    }
}

pub(crate) fn handle_normalized(
    ctx: &IngestContext,
    agent: Agent,
    event: &str,
    input: &str,
    normalized: io::Result<Normalized>,
) -> IngestOutcome {
    let store = ctx.store;
    let mut forwarded: Option<StatusEvent> = None;
    let mut convergence_needed = false;
    let mut problems: Vec<HealthProblem> = Vec::new();
    let mut retired = SweepOutcome::default();
    let mut swept_with_ingest = false;

    let outcome = normalized.and_then(|normalized| match normalized {
        Normalized::Ignored => Ok(()),
        Normalized::Unrecognized => {
            problems.push(HealthProblem::new(
                HealthKind::Ingest,
                format!(
                    "unrecognized {} event \"{event}\"; no status was recorded",
                    agent.as_str()
                ),
            ));
            Ok(())
        }
        Normalized::ForwardOnly(status_event) => {
            forwarded = Some(status_event);
            Ok(())
        }
        Normalized::Recordable(mut status_event, details, traits) => {
            let session_outcome = record_session(
                ctx,
                agent,
                event,
                input,
                &mut status_event,
                &details,
                traits,
            )?;
            if session_outcome.forward {
                forwarded = Some(status_event);
                convergence_needed = needs_convergence(agent, traits.scope);
            }
            retired = session_outcome.retired;
            swept_with_ingest = true;
            Ok(())
        }
    });

    let ingest_failed = outcome.is_err();
    if let Err(e) = outcome {
        problems.push(HealthProblem::new(HealthKind::Ingest, e.to_string()));
    }
    problems.extend(
        retired
            .problems
            .into_iter()
            .map(|message| HealthProblem::new(HealthKind::Sweep, message)),
    );
    let mut swept = retired.events;
    // A failed ingest has usually just timed out on the store lock; retrying the sweep would
    // wait on the same lock a second time and blow the host's hook budget.
    if !swept_with_ingest && !ingest_failed {
        match store.sweep(ctx.liveness) {
            Ok(outcome) => {
                problems.extend(
                    outcome
                        .problems
                        .into_iter()
                        .map(|message| HealthProblem::new(HealthKind::Sweep, message)),
                );
                swept.extend(outcome.events);
            }
            Err(e) => {
                problems.push(HealthProblem::new(
                    HealthKind::Sweep,
                    format!("sweep failed: {e}"),
                ));
            }
        }
    }

    let deadline = delivery_deadline(store);
    let fan_out = fan_out_to_sinks(ctx, forwarded.as_ref(), swept, deadline);
    problems.extend(fan_out.problems);
    if convergence_needed
        && fan_out.had_status_sink
        && Instant::now() < deadline
        && let Some(sent) = forwarded.as_ref()
    {
        problems.extend(converge_on_stored_status(ctx, sent, deadline));
    }
    let messages: Vec<String> = problems.iter().map(|p| p.message.clone()).collect();
    let mut problem = (!messages.is_empty()).then(|| messages.join("; "));
    if !problems.is_empty()
        && let Err(e) = store.record_health_many(problems)
    {
        let health_error = format!("failed to record health problems: {e}");
        problem = Some(match problem {
            Some(existing) => format!("{existing}; {health_error}"),
            None => health_error,
        });
    }

    IngestOutcome { problem }
}

// A consumer whose sink is down must not turn a completed reset into a failed one.
pub(crate) fn reset_sessions(ctx: &IngestContext) -> io::Result<ResetOutcome> {
    let mut outcome = ctx.store.reset(ctx.liveness)?;
    let deadline = delivery_deadline(ctx.store);
    let delivery = fan_out_to_sinks(ctx, None, outcome.ended.clone(), deadline).problems;
    if !delivery.is_empty()
        && let Err(e) = ctx.store.record_health_many(delivery)
    {
        outcome
            .problems
            .push(format!("failed to record health problems: {e}"));
    }
    Ok(outcome)
}

fn delivery_deadline(store: &StatusStore) -> Instant {
    delivery_deadline_from(Instant::now(), store.deadline())
}

// The sink state and health writes after delivery share the store deadline, so delivery leaves
// them a slice of it.
fn delivery_deadline_from(now: Instant, store_deadline: Option<Instant>) -> Instant {
    let deadline = now + SINK_FANOUT_BUDGET;
    store_deadline.map_or(deadline, |limit| {
        deadline.min(limit.checked_sub(STATE_WRITE_RESERVE).unwrap_or(limit))
    })
}

fn record_session(
    ctx: &IngestContext,
    agent: Agent,
    event: &str,
    input: &str,
    status_event: &mut StatusEvent,
    details: &Details,
    traits: EventTraits,
) -> io::Result<IngestSessionOutcome> {
    let mut context = SessionContext::parse(agent, event, input)?;
    if status_event
        .process
        .as_ref()
        .is_some_and(|process| !ctx.liveness.has_exclusive_session(process, agent))
    {
        context = context.in_shared_process();
    }
    let signals = IngestSignals {
        context,
        claim: ChildClaim::parse(agent, event, input, &status_event.session.id)?,
        child: ChildEvent {
            event,
            mapped: status_event.phase,
            running: status_event.running,
            awaiting_user: awaits_user(agent, event, input),
        },
        clears_children: clears_children(event, input),
        details,
        traits,
    };
    ctx.store
        .ingest_session(status_event, &signals, ctx.liveness)
}

fn needs_convergence(agent: Agent, scope: HookScope) -> bool {
    scope == HookScope::OpenCodeServer
        || agent == Agent::Cursor
        || !matches!(profile(agent).child_tracking, ChildTracking::Untracked)
}

fn resend_labelled(status: &StatusEvent) -> StatusEvent {
    StatusEvent {
        event: format!("resend:{}", status.event),
        ..status.clone()
    }
}

fn should_resend(current: &StatusEvent, sent: &StatusEvent) -> bool {
    let newer = current
        .revision
        .as_ref()
        .zip(sent.revision.as_ref())
        .is_some_and(|(current, sent)| {
            current.ledger_id() == sent.ledger_id() && current.sequence() > sent.sequence()
        });
    newer
        || current.phase != sent.phase
        || current.running != sent.running
        || current.session != sent.session
        || current.activity != sent.activity
        || current.terminal != sent.terminal
        || current.tmux != sent.tmux
}

// Fan-out runs unlocked, so a concurrent ingest can deliver an older aggregate after ours.
fn converge_on_stored_status(
    ctx: &IngestContext,
    sent: &StatusEvent,
    deadline: Instant,
) -> Vec<HealthProblem> {
    match ctx.store.reconcile_delivery(sent, deadline) {
        Ok(Some(CurrentStatus::Stored(current))) if should_resend(&current, sent) => {
            fan_out_to_sinks(ctx, Some(&resend_labelled(&current)), Vec::new(), deadline).problems
        }
        Ok(Some(CurrentStatus::Removed {
            removal,
            adopted_by: Some(root),
        })) => {
            fan_out_to_sinks(ctx, Some(&resend_labelled(&root)), vec![removal], deadline).problems
        }
        Ok(Some(CurrentStatus::Removed {
            removal,
            adopted_by: None,
        })) => fan_out_to_sinks(ctx, Some(&removal), Vec::new(), deadline).problems,
        Ok(_) => Vec::new(),
        Err(e) => vec![HealthProblem::new(
            HealthKind::Ingest,
            format!("failed to reconcile the session status after delivery: {e}"),
        )],
    }
}

struct FanOutOutcome {
    problems: Vec<HealthProblem>,
    had_status_sink: bool,
}

fn fan_out_to_sinks(
    ctx: &IngestContext,
    forwarded: Option<&StatusEvent>,
    swept: Vec<StatusEvent>,
    deadline: Instant,
) -> FanOutOutcome {
    let mut problems = Vec::new();
    if forwarded.is_none() && swept.is_empty() {
        return FanOutOutcome {
            problems,
            had_status_sink: false,
        };
    }
    let Some(consumers) = ctx.consumers else {
        return FanOutOutcome {
            problems,
            had_status_sink: false,
        };
    };

    let snapshot = match consumers.snapshot_until(deadline) {
        Ok(snapshot) => snapshot,
        Err(e) => {
            problems.push(HealthProblem::new(
                HealthKind::SinkFanout,
                format!("sink consumer lookup failed: {e}"),
            ));
            return FanOutOutcome {
                problems,
                had_status_sink: false,
            };
        }
    };
    for problem in snapshot.problems {
        problems.push(HealthProblem::new(
            HealthKind::SinkFanout,
            format!("sink consumer lookup failed: {problem}"),
        ));
    }
    let status_consumers = snapshot.consumers;
    if !status_consumers
        .iter()
        .any(|consumer| status_sink(consumer).is_some())
    {
        return FanOutOutcome {
            problems,
            had_status_sink: false,
        };
    }

    let stored_states = ctx
        .store
        .claim_sink_retries(&status_consumers, ctx.now)
        .unwrap_or_else(|e| {
            problems.push(HealthProblem::new(
                HealthKind::SinkFanout,
                format!("failed to read sink states: {e}"),
            ));
            SinkStates::new()
        });
    let mut delivery = SinkDelivery::new(
        SinkFanout::new(ctx.http_client),
        &status_consumers,
        stored_states,
        ctx.now,
        deadline,
    );
    if let Some(event) = forwarded {
        delivery.send(event, Backoff::Respect);
    }
    for swept_event in swept {
        delivery.send(&synthetic_swept_event(swept_event), Backoff::ThisIngestOnly);
    }
    let finished = delivery.finish();
    problems.extend(finished.problems);
    let undelivered = finished.undelivered;
    if !finished.changes.is_empty()
        && let Err(e) = ctx.store.update_sink_states(&finished.changes)
    {
        problems.push(HealthProblem::new(
            HealthKind::SinkFanout,
            format!("failed to record sink states: {e}"),
        ));
    }
    if undelivered > 0 {
        problems.push(HealthProblem::new(
            HealthKind::SinkFanout,
            format!(
                "sink fan-out exceeded its {}ms budget; {undelivered} sink delivery attempt(s) were skipped",
                SINK_FANOUT_BUDGET.as_millis()
            ),
        ));
    }
    FanOutOutcome {
        problems,
        had_status_sink: true,
    }
}

// A removal is sent once, so it still gets one attempt while its sink backs off; a consumer
// that recovered inside the window would otherwise keep the dead row.
#[derive(Clone, Copy)]
enum Backoff {
    Respect,
    ThisIngestOnly,
}

struct SinkDelivery<'a, C: HttpClient> {
    fanout: SinkFanout<C>,
    consumers: &'a [crate::protocol::Consumer],
    stored: SinkStates,
    states: SinkStates,
    failed: BTreeSet<String>,
    now: Timestamp,
    deadline: Instant,
    problems: Vec<HealthProblem>,
    undelivered: usize,
}

struct DeliveryOutcome {
    problems: Vec<HealthProblem>,
    undelivered: usize,
    changes: BTreeMap<String, Option<SinkState>>,
}

impl<'a, C: HttpClient> SinkDelivery<'a, C> {
    fn new(
        fanout: SinkFanout<C>,
        consumers: &'a [crate::protocol::Consumer],
        stored: SinkStates,
        now: Timestamp,
        deadline: Instant,
    ) -> Self {
        Self {
            fanout,
            consumers,
            states: stored.clone(),
            stored,
            failed: BTreeSet::new(),
            now,
            deadline,
            problems: Vec::new(),
            undelivered: 0,
        }
    }

    // A sink that failed earlier in this ingest is skipped, so a hook pays one timeout at most.
    fn send(&mut self, event: &StatusEvent, backoff: Backoff) {
        let reachable: Vec<_> = self
            .consumers
            .iter()
            .filter(|consumer| !self.failed.contains(&consumer.name))
            .filter(|consumer| match backoff {
                Backoff::Respect => !consumer.sink.as_deref().is_some_and(|sink| {
                    sink_backing_off(self.states.get(&consumer.name), sink, self.now)
                }),
                Backoff::ThisIngestOnly => true,
            })
            .cloned()
            .collect();
        let outcome = self
            .fanout
            .send_until(event, &reachable, Some(self.deadline));
        self.undelivered += outcome.undelivered;
        for name in &outcome.delivered {
            self.record(name, Ok(()));
        }
        for problem in outcome.problems {
            self.record(&problem.consumer, Err(&problem.message));
            self.failed.insert(problem.consumer.clone());
            // Doctor classifies by kind, not by this message's wording.
            let message = format!("sink {} failed: {}", problem.consumer, problem.message);
            self.problems.push(HealthProblem::new(
                HealthKind::Sink {
                    consumer: problem.consumer,
                },
                message,
            ));
        }
    }

    fn record(&mut self, name: &str, result: Result<(), &str>) {
        let Some(sink) = self
            .consumers
            .iter()
            .find(|consumer| consumer.name == name)
            .and_then(|consumer| consumer.sink.as_deref())
        else {
            return;
        };
        match next_sink_state(self.states.get(name), sink, result, self.now) {
            Some(state) => self.states.insert(name.to_string(), state),
            None => self.states.remove(name),
        };
    }

    fn finish(self) -> DeliveryOutcome {
        let changes = self
            .consumers
            .iter()
            .map(|consumer| &consumer.name)
            .filter(|name| self.states.get(*name) != self.stored.get(*name))
            .map(|name| (name.clone(), self.states.get(name).cloned()))
            .collect();
        DeliveryOutcome {
            problems: self.problems,
            undelivered: self.undelivered,
            changes,
        }
    }
}

fn synthetic_swept_event(mut swept: StatusEvent) -> StatusEvent {
    // The `swept` event name is part of the protocol 1 consumer contract.
    swept.event = "swept".to_string();
    swept.observed_at = crate::processes::now_rfc3339();
    swept
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_leaves_the_state_writes_a_slice_of_the_store_deadline() {
        let now = Instant::now();
        assert_eq!(
            [
                delivery_deadline_from(now, None),
                delivery_deadline_from(now, Some(now + Duration::from_millis(1_500))),
                delivery_deadline_from(now, Some(now + Duration::from_millis(500))),
            ],
            [
                now + SINK_FANOUT_BUDGET,
                now + SINK_FANOUT_BUDGET,
                now + Duration::from_millis(400),
            ]
        );
    }

    #[test]
    fn convergence_applies_to_hosts_that_can_deliver_out_of_order() {
        for (agent, scope, expected) in [
            (Agent::Droid, HookScope::Standard, true),
            (Agent::Claude, HookScope::Standard, false),
            (Agent::Cursor, HookScope::Standard, true),
            (Agent::Opencode, HookScope::Standard, false),
            (Agent::Opencode, HookScope::OpenCodeServer, true),
        ] {
            assert_eq!(
                needs_convergence(agent, scope),
                expected,
                "{agent:?} {scope:?}"
            );
        }
    }

    #[test]
    fn convergence_detects_details_and_navigation_changes() {
        let sent: StatusEvent = serde_json::from_value(serde_json::json!({
            "protocol": 1,
            "bindingId": "b",
            "agent": "codex",
            "event": "PreToolUse",
            "phase": "working",
            "running": true,
            "observedAt": "2026-10-30T00:00:00Z",
            "session": {"id": "a", "cwd": "/tmp", "transcriptPath": null},
            "process": null,
            "terminal": null,
            "tmux": null,
            "git": null,
            "remoteHost": null
        }))
        .unwrap();
        assert!(!should_resend(&sent, &sent));

        let mut counted = sent.clone();
        counted.activity.subagents = 2;
        assert!(should_resend(&counted, &sent));

        let mut switched = sent.clone();
        switched.session.model = Some("gpt-5.5-codex".into());
        assert!(should_resend(&switched, &sent));

        let mut attached = sent.clone();
        attached.terminal = Some(crate::protocol::TerminalIdentity {
            session_id: Some("new-tab".into()),
            terminal_type: Some("iterm2".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        });
        assert!(should_resend(&attached, &sent));

        let mut moved = sent.clone();
        moved.tmux = Some(crate::protocol::TmuxIdentity {
            pane: Some("%0".into()),
            session_name: Some("work".into()),
            socket: None,
        });
        assert!(should_resend(&moved, &sent));
    }
}
