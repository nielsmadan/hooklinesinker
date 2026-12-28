use crate::agents::{ChildTracking, profile};
use crate::children::ChildEvent;
use crate::consumers::{ConsumerRegistration, ConsumerSnapshot, ConsumerStore};
use crate::details::{Details, EventTraits, HookScope};
use crate::environment::{self, EnvSource};
use crate::lifecycle::{ChildClaim, SessionContext, awaits_user, clears_children};
use crate::normalize::{HookEnvironment, Normalized, canonical_native_input, normalize};
use crate::processes::{ProcessLiveness, ProcessLookup, Timestamp};
use crate::protocol::{Agent, StatusEvent};
use crate::sinks::{HttpClient, SinkFanout, SinkStates, sink_backing_off, status_sink};
use crate::state::{
    CurrentStatus, HealthKind, HealthProblem, IngestSessionOutcome, IngestSignals, ResetOutcome,
    StatusStore, SweepOutcome,
};
use std::collections::{BTreeSet, HashMap};
use std::io::{self, Read};
use std::path::{Component, Path};
use std::time::{Duration, Instant};

// A sweep backlog is unbounded, each sink send costs up to ~600ms of ureq timeouts, and
// Codex caps a hook at 3s. Deliver what fits and record the rest as a health problem.
const SINK_FANOUT_BUDGET: Duration = Duration::from_millis(1_000);
pub(crate) const INGEST_BUDGET: Duration = Duration::from_millis(1_500);
const STATE_WRITE_RESERVE: Duration = Duration::from_millis(100);
const HEALTH_WRITE_RESERVE: Duration = Duration::from_millis(50);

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

// Ingest diagnostics other than the stdin read failure report without source provenance.
const fn ingest_kind() -> HealthKind {
    HealthKind::Ingest {
        agent: None,
        event: None,
    }
}

pub(crate) struct IngestContext<'a> {
    pub store: &'a StatusStore,
    pub liveness: &'a dyn ProcessLookup,
    pub consumers: Option<&'a ConsumerStore>,
    pub http_client: &'a dyn HttpClient,
    pub now: Timestamp,
}

pub(crate) struct RefreshContext<'a> {
    pub store: &'a StatusStore,
    pub liveness: &'a dyn ProcessLiveness,
    pub consumers: Option<&'a ConsumerStore>,
    pub http_client: &'a dyn HttpClient,
    pub now: Timestamp,
}

#[derive(Clone, Copy)]
struct FanOutContext<'a> {
    store: &'a StatusStore,
    consumers: Option<&'a ConsumerStore>,
    http_client: &'a dyn HttpClient,
    now: Timestamp,
}

impl<'a> From<&IngestContext<'a>> for FanOutContext<'a> {
    fn from(ctx: &IngestContext<'a>) -> Self {
        Self {
            store: ctx.store,
            consumers: ctx.consumers,
            http_client: ctx.http_client,
            now: ctx.now,
        }
    }
}

impl<'a> From<&RefreshContext<'a>> for FanOutContext<'a> {
    fn from(ctx: &RefreshContext<'a>) -> Self {
        Self {
            store: ctx.store,
            consumers: ctx.consumers,
            http_client: ctx.http_client,
            now: ctx.now,
        }
    }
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
                    && status.running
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
                ingest_kind(),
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
        problems.push(HealthProblem::new(ingest_kind(), e.to_string()));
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
    let fan_out = fan_out_to_sinks(
        ctx.into(),
        forwarded.as_slice(),
        &swept_events(swept),
        deadline,
        &BTreeSet::new(),
    );
    problems.extend(fan_out.problems);
    if convergence_needed
        && fan_out.had_status_sink
        && Instant::now() < deadline
        && let Some(sent) = forwarded.as_ref()
    {
        problems.extend(converge_status(ctx, sent, deadline, &fan_out.failed));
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
    let delivery = fan_out_to_sinks(
        ctx.into(),
        &[],
        &swept_events(outcome.ended.clone()),
        deadline,
        &BTreeSet::new(),
    )
    .problems;
    if !delivery.is_empty()
        && let Err(e) = ctx.store.record_health_many(delivery)
    {
        outcome
            .problems
            .push(format!("failed to record health problems: {e}"));
    }
    Ok(outcome)
}

pub(crate) struct RefreshTmuxOutcome {
    pub refreshed: usize,
    pub problems: Vec<String>,
    pub failed: bool,
}

pub(crate) fn refresh_tmux_sessions(
    ctx: &RefreshContext,
    env: &dyn EnvSource,
    socket: &str,
) -> RefreshTmuxOutcome {
    if socket.is_empty() {
        return RefreshTmuxOutcome {
            refreshed: 0,
            problems: vec!["tmux socket path is empty".to_string()],
            failed: true,
        };
    }
    let snapshot = match ctx.store.live_tmux_sessions(socket, ctx.liveness) {
        Ok(snapshot) => snapshot,
        Err(e) => {
            return RefreshTmuxOutcome {
                refreshed: 0,
                problems: vec![format!("failed to read live sessions: {e}")],
                failed: true,
            };
        }
    };
    let mut problems = snapshot.problems;
    if snapshot.sessions.is_empty() {
        return RefreshTmuxOutcome {
            refreshed: 0,
            problems,
            failed: false,
        };
    }
    let deadline = delivery_deadline(ctx.store);
    let Some(tmux_reports) = environment::query_tmux_socket_until(env, socket, Some(deadline))
    else {
        problems.push(format!("tmux lookup failed for socket {socket}"));
        return RefreshTmuxOutcome {
            refreshed: 0,
            problems,
            failed: true,
        };
    };
    let mut session_terminals = HashMap::new();
    let refreshed_events: Vec<StatusEvent> = snapshot
        .sessions
        .into_iter()
        .filter_map(|status| {
            tmux_reports.refresh_status_until(
                env,
                socket,
                status,
                &mut session_terminals,
                Some(deadline),
            )
        })
        .collect();
    if refreshed_events.is_empty() {
        return RefreshTmuxOutcome {
            refreshed: 0,
            problems,
            failed: false,
        };
    }
    let fan_out = fan_out_to_sinks(
        ctx.into(),
        &refreshed_events,
        &[],
        deadline,
        &BTreeSet::new(),
    );
    let refreshed = fan_out.delivered_events;
    let mut health_problems = fan_out.problems;
    if fan_out.had_status_sink && refreshed > 0 && Instant::now() < deadline {
        health_problems.extend(reconcile_tmux_refresh(
            ctx,
            env,
            socket,
            &refreshed_events,
            deadline,
            &fan_out.failed,
        ));
    }
    problems.extend(health_problems.iter().map(|p| p.message.clone()));
    if !health_problems.is_empty()
        && let Err(e) = ctx.store.record_health_many(health_problems)
    {
        problems.push(format!("failed to record health problems: {e}"));
    }
    RefreshTmuxOutcome {
        refreshed,
        problems,
        failed: false,
    }
}

fn reconcile_tmux_refresh(
    ctx: &RefreshContext,
    env: &dyn EnvSource,
    socket: &str,
    sent: &[StatusEvent],
    deadline: Instant,
    failed_sinks: &BTreeSet<String>,
) -> Vec<HealthProblem> {
    let reconciled = match ctx.store.reconcile_deliveries(sent, deadline) {
        Ok(reconciled) => reconciled,
        Err(e) => {
            return vec![HealthProblem::new(
                HealthKind::SinkFanout,
                format!("failed to reconcile tmux refresh after delivery: {e}"),
            )];
        }
    };
    if reconciled.is_empty() || Instant::now() >= deadline {
        return Vec::new();
    }
    let fresh_tmux = environment::query_tmux_socket_until(env, socket, Some(deadline));
    let mut session_terminals = HashMap::new();
    let mut corrections = Vec::new();
    let mut removals = Vec::new();
    for (index, status) in reconciled {
        match status {
            CurrentStatus::Stored(mut current) => {
                if !environment::matches_tmux_socket(&current, socket) {
                    continue;
                }
                if current.running {
                    if let Some(reports) = fresh_tmux.as_ref()
                        && let Some(updated) = reports.refresh_status_until(
                            env,
                            socket,
                            current.clone(),
                            &mut session_terminals,
                            Some(deadline),
                        )
                    {
                        current = updated;
                    } else if current.revision == sent[index].revision
                        && current.observed_at == sent[index].observed_at
                    {
                        current.terminal.clone_from(&sent[index].terminal);
                    }
                }
                if should_resend(&current, &sent[index]) {
                    corrections.push(resend_labelled(&current));
                }
            }
            CurrentStatus::Removed {
                removal,
                adopted_by: Some(root),
            } => {
                let mut root = *root;
                if environment::matches_tmux_socket(&root, socket) {
                    if root.running
                        && let Some(reports) = fresh_tmux.as_ref()
                        && let Some(updated) = reports.refresh_status_until(
                            env,
                            socket,
                            root.clone(),
                            &mut session_terminals,
                            Some(deadline),
                        )
                    {
                        root = updated;
                    }
                    corrections.push(resend_labelled(&root));
                }
                removals.push(synthetic_swept_event(removal));
            }
            CurrentStatus::Removed {
                removal,
                adopted_by: None,
            } => {
                removals.push(removal);
            }
        }
    }
    if (corrections.is_empty() && removals.is_empty()) || Instant::now() >= deadline {
        return Vec::new();
    }
    fan_out_to_sinks(ctx.into(), &corrections, &removals, deadline, failed_sinks).problems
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
fn converge_status(
    ctx: &IngestContext,
    sent: &StatusEvent,
    deadline: Instant,
    failed_sinks: &BTreeSet<String>,
) -> Vec<HealthProblem> {
    match ctx.store.reconcile_delivery(sent, deadline) {
        Ok(Some(CurrentStatus::Stored(current))) if should_resend(&current, sent) => {
            fan_out_to_sinks(
                ctx.into(),
                std::slice::from_ref(&resend_labelled(&current)),
                &[],
                deadline,
                failed_sinks,
            )
            .problems
        }
        Ok(Some(CurrentStatus::Removed {
            removal,
            adopted_by: Some(root),
        })) => {
            fan_out_to_sinks(
                ctx.into(),
                std::slice::from_ref(&resend_labelled(&root)),
                std::slice::from_ref(&synthetic_swept_event(removal)),
                deadline,
                failed_sinks,
            )
            .problems
        }
        Ok(Some(CurrentStatus::Removed {
            removal,
            adopted_by: None,
        })) => {
            fan_out_to_sinks(
                ctx.into(),
                &[],
                std::slice::from_ref(&removal),
                deadline,
                failed_sinks,
            )
            .problems
        }
        Ok(_) => Vec::new(),
        Err(e) => vec![HealthProblem::new(
            HealthKind::SinkFanout,
            format!("failed to reconcile the session status after delivery: {e}"),
        )],
    }
}

struct FanOutOutcome {
    problems: Vec<HealthProblem>,
    had_status_sink: bool,
    delivered_events: usize,
    failed: BTreeSet<String>,
}

impl FanOutOutcome {
    fn skipped(problems: Vec<HealthProblem>, already_failed: &BTreeSet<String>) -> Self {
        Self {
            problems,
            had_status_sink: false,
            delivered_events: 0,
            failed: already_failed.clone(),
        }
    }
}

fn fan_out_to_sinks(
    ctx: FanOutContext<'_>,
    forwarded: &[StatusEvent],
    removals: &[StatusEvent],
    deadline: Instant,
    already_failed: &BTreeSet<String>,
) -> FanOutOutcome {
    let mut problems = Vec::new();
    if forwarded.is_empty() && removals.is_empty() {
        return FanOutOutcome::skipped(problems, already_failed);
    }
    let Some(consumers) = ctx.consumers else {
        return FanOutOutcome::skipped(problems, already_failed);
    };

    let (snapshot, stored_states) = match consumers.with_snapshot(Some(deadline), |mut snapshot| {
        snapshot
            .registrations
            .retain(|registration| status_sink(&registration.consumer).is_some());
        let states = if snapshot.registrations.is_empty() {
            Ok(SinkStates::new())
        } else {
            ctx.store
                .claim_sink_retries(&snapshot.registrations, ctx.now, Some(deadline))
        };
        Ok((snapshot, states))
    }) {
        Ok(delivery) => delivery,
        Err(e) => {
            problems.push(HealthProblem::new(
                HealthKind::SinkFanout,
                format!("sink consumer lookup failed: {e}"),
            ));
            return FanOutOutcome::skipped(problems, already_failed);
        }
    };
    for problem in &snapshot.problems {
        problems.push(HealthProblem::new(
            HealthKind::SinkFanout,
            format!("sink consumer lookup failed: {problem}"),
        ));
    }
    if snapshot.registrations.is_empty() {
        return FanOutOutcome::skipped(problems, already_failed);
    }

    let stored_states = stored_states.unwrap_or_else(|e| {
        problems.push(HealthProblem::new(
            HealthKind::SinkFanout,
            format!("failed to read sink states: {e}"),
        ));
        SinkStates::new()
    });
    let mut delivery = SinkDelivery::new(
        SinkFanout::new(ctx.http_client),
        &snapshot.registrations,
        stored_states,
        already_failed.clone(),
        ctx.now,
        deadline,
    );
    let mut delivered_events = 0;
    for event in forwarded {
        if delivery.send(event, Backoff::Respect) {
            delivered_events += 1;
        }
    }
    for removal in removals {
        delivery.send(removal, Backoff::ThisIngestOnly);
    }
    let finished = delivery.finish();
    problems.extend(finished.problems);
    let undelivered = finished.undelivered;
    if !finished.outcomes.is_empty() {
        problems.extend(persist_sink_outcomes(
            ctx,
            consumers,
            &snapshot,
            &finished.outcomes,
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
        delivered_events,
        failed: finished.failed,
    }
}

fn persist_sink_outcomes(
    ctx: FanOutContext<'_>,
    consumers: &ConsumerStore,
    snapshot: &ConsumerSnapshot,
    outcomes: &[(String, Result<(), String>)],
) -> Vec<HealthProblem> {
    let deadline = ctx
        .store
        .deadline()
        .map(|limit| limit.checked_sub(HEALTH_WRITE_RESERVE).unwrap_or(limit));
    let mut problems = Vec::new();
    if let Err(e) = consumers.with_snapshot(deadline, |current| {
        problems.extend(
            current
                .problems
                .iter()
                .filter(|problem| !snapshot.problems.contains(problem))
                .map(|problem| {
                    HealthProblem::new(
                        HealthKind::SinkFanout,
                        format!("sink consumer lookup failed: {problem}"),
                    )
                }),
        );
        let outcomes = outcomes.iter().filter_map(|(name, result)| {
            let registration = snapshot
                .registrations
                .iter()
                .find(|registration| &registration.consumer.name == name)?;
            current.registrations.contains(registration).then(|| {
                (
                    registration,
                    result.as_ref().copied().map_err(String::as_str),
                )
            })
        });
        ctx.store.record_sink_outcomes(outcomes, ctx.now, deadline)
    }) {
        problems.push(HealthProblem::new(
            HealthKind::SinkFanout,
            format!("failed to record sink states: {e}"),
        ));
    }
    problems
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
    registrations: &'a [ConsumerRegistration],
    states: SinkStates,
    outcomes: Vec<(String, Result<(), String>)>,
    failed: BTreeSet<String>,
    now: Timestamp,
    deadline: Instant,
    problems: Vec<HealthProblem>,
    undelivered: usize,
}

struct DeliveryOutcome {
    problems: Vec<HealthProblem>,
    undelivered: usize,
    outcomes: Vec<(String, Result<(), String>)>,
    failed: BTreeSet<String>,
}

impl<'a, C: HttpClient> SinkDelivery<'a, C> {
    const fn new(
        fanout: SinkFanout<C>,
        registrations: &'a [ConsumerRegistration],
        states: SinkStates,
        failed: BTreeSet<String>,
        now: Timestamp,
        deadline: Instant,
    ) -> Self {
        Self {
            fanout,
            registrations,
            states,
            outcomes: Vec::new(),
            failed,
            now,
            deadline,
            problems: Vec::new(),
            undelivered: 0,
        }
    }

    // A sink that failed earlier in this ingest is skipped, so a hook pays one timeout at most.
    fn send(&mut self, event: &StatusEvent, backoff: Backoff) -> bool {
        let reachable: Vec<_> = self
            .registrations
            .iter()
            .filter(|registration| !self.failed.contains(&registration.consumer.name))
            .filter(|registration| {
                if matches!(backoff, Backoff::Respect)
                    && let Some(state) = self.states.get(&registration.consumer.name)
                    && state.matches(registration)
                {
                    return !sink_backing_off(Some(state), &state.sink, self.now);
                }
                true
            })
            .map(|registration| &registration.consumer)
            .cloned()
            .collect();
        let outcome = self
            .fanout
            .send_until(event, &reachable, Some(self.deadline));
        self.undelivered += outcome.undelivered;
        let delivered = !outcome.delivered.is_empty();
        self.outcomes
            .extend(outcome.delivered.into_iter().map(|name| (name, Ok(()))));
        for problem in outcome.problems {
            let message = format!("sink {} failed: {}", problem.consumer, problem.message);
            self.outcomes
                .push((problem.consumer.clone(), Err(problem.message)));
            self.failed.insert(problem.consumer.clone());
            self.problems.push(HealthProblem::new(
                HealthKind::Sink {
                    consumer: problem.consumer,
                },
                message,
            ));
        }
        delivered
    }

    fn finish(self) -> DeliveryOutcome {
        DeliveryOutcome {
            problems: self.problems,
            undelivered: self.undelivered,
            outcomes: self.outcomes,
            failed: self.failed,
        }
    }
}

fn swept_events(events: Vec<StatusEvent>) -> Vec<StatusEvent> {
    events.into_iter().map(synthetic_swept_event).collect()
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

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("hls-ingest-{label}-{}-{n}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Default)]
    struct RecordingClient {
        bodies: std::sync::Mutex<Vec<serde_json::Value>>,
    }

    impl HttpClient for RecordingClient {
        fn post_json(&self, _url: &str, body: &[u8], _timeout: Duration) -> Result<u16, String> {
            self.bodies
                .lock()
                .unwrap()
                .push(serde_json::from_slice(body).unwrap());
            Ok(200)
        }
    }

    struct NoProcessLookup;

    impl ProcessLiveness for NoProcessLookup {
        fn process_is_alive(&self, _identity: &crate::protocol::ProcessIdentity) -> bool {
            false
        }
    }

    impl ProcessLookup for NoProcessLookup {
        fn owner_of(
            &self,
            _hook_pid: u32,
            _agent: Agent,
        ) -> Option<crate::protocol::ProcessIdentity> {
            None
        }
    }

    struct EmptyEnv;

    impl EnvSource for EmptyEnv {
        fn var(&self, _name: &str) -> Option<String> {
            None
        }

        fn command_output(&self, _program: &str, _args: &[&str]) -> Option<String> {
            None
        }

        fn local_hostname(&self) -> String {
            "host".into()
        }
    }

    fn setup_backing_off_sink(
        root: &Path,
        now: Timestamp,
    ) -> (StatusStore, ConsumerStore, StatusEvent) {
        let store = StatusStore::open(root).unwrap();
        let consumers = ConsumerStore::open(root).unwrap();
        let sink = "http://127.0.0.1:7483/hook";
        consumers
            .register(&crate::protocol::Consumer {
                name: "recovering".into(),
                protocol: crate::protocol::PROTOCOL_VERSION,
                capabilities: vec![crate::protocol::Capability::Status],
                sink: Some(sink.into()),
            })
            .unwrap();
        let snapshot = consumers.snapshot().unwrap();
        store
            .record_sink_outcomes(
                std::iter::once((&snapshot.registrations[0], Err("connection refused"))),
                now,
                None,
            )
            .unwrap();
        let sent: StatusEvent = serde_json::from_value(serde_json::json!({
            "protocol": 1,
            "bindingId": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "agent": "codex",
            "event": "UserPromptSubmit",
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
        (store, consumers, sent)
    }

    #[test]
    fn convergence_removal_without_adoption_attempts_recovering_sinks_during_backoff() {
        let dir = TempDir::new("converge-backoff");
        let now = Timestamp::parse("2026-10-30T00:00:00Z").unwrap();
        let (store, consumers, sent) = setup_backing_off_sink(&dir.0, now);
        let client = RecordingClient::default();
        let liveness = NoProcessLookup;
        let ctx = IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now,
        };

        let problems = converge_status(
            &ctx,
            &sent,
            Instant::now() + Duration::from_secs(1),
            &BTreeSet::new(),
        );
        assert!(problems.is_empty(), "{problems:?}");
        let bodies = client.bodies.lock().unwrap();
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0]["bindingId"], sent.binding_id);
        assert_eq!(bodies[0]["event"], "UserPromptSubmit");
        assert_eq!(bodies[0]["running"], false);
        assert!(!store.sink_states().unwrap()["recovering"].is_failing());
    }

    #[test]
    fn tmux_reconciliation_removal_without_adoption_attempts_recovering_sinks_during_backoff() {
        let dir = TempDir::new("tmux-backoff");
        let now = Timestamp::parse("2026-10-30T00:00:00Z").unwrap();
        let (store, consumers, sent) = setup_backing_off_sink(&dir.0, now);
        let client = RecordingClient::default();
        let liveness = NoProcessLookup;
        let ctx = RefreshContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now,
        };

        let problems = reconcile_tmux_refresh(
            &ctx,
            &EmptyEnv,
            "/tmp/tmux-1000/default",
            std::slice::from_ref(&sent),
            Instant::now() + Duration::from_secs(1),
            &BTreeSet::new(),
        );
        assert!(problems.is_empty(), "{problems:?}");
        let bodies = client.bodies.lock().unwrap();
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0]["bindingId"], sent.binding_id);
        assert_eq!(bodies[0]["event"], "UserPromptSubmit");
        assert_eq!(bodies[0]["running"], false);
        assert!(!store.sink_states().unwrap()["recovering"].is_failing());
    }

    #[test]
    fn codex_session_end_skips_the_session_index_scan() {
        let dir = TempDir::new("codex-end-skip");
        let codex_home = dir.0.join("codex");
        std::fs::create_dir_all(&codex_home).unwrap();
        std::fs::write(
            codex_home.join("session_index.jsonl"),
            "{\"id\":\"s\",\"thread_name\":\"Should not be scanned on end\"}\n",
        )
        .unwrap();
        let store = StatusStore::open(&dir.0).unwrap();
        let consumers = ConsumerStore::open(&dir.0).unwrap();
        consumers
            .register(&crate::protocol::Consumer {
                name: "sink".into(),
                protocol: crate::protocol::PROTOCOL_VERSION,
                capabilities: vec![crate::protocol::Capability::Status],
                sink: Some("http://127.0.0.1:7483/hook".into()),
            })
            .unwrap();
        let client = RecordingClient::default();
        let liveness = NoProcessLookup;
        let ctx = IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now: Timestamp::parse("2026-10-30T00:00:00Z").unwrap(),
        };
        let env = HookEnvironment {
            codex_home: Some(codex_home),
            cwd: "/tmp".into(),
            host: "host".into(),
            ..HookEnvironment::default()
        };

        let outcome = handle_ingest(
            &ctx,
            Agent::Codex,
            "SessionEnd",
            r#"{"session_id":"s"}"#,
            &env,
            1,
        );
        assert_eq!(outcome.problem, None);
        let bodies = client.bodies.lock().unwrap().clone();
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0]["event"], "SessionEnd");
        assert_eq!(bodies[0]["running"], false);
        assert!(bodies[0]["session"].get("title").is_none());
    }

    #[test]
    fn post_delivery_reconciliation_errors_record_as_sink_fanout() {
        let dir = TempDir::new("reconcile-error-kind");
        let now = Timestamp::parse("2026-10-30T00:00:00Z").unwrap();
        let (store, consumers, sent) = setup_backing_off_sink(&dir.0, now);
        std::fs::write(
            dir.0
                .join("status")
                .join(format!("{}.json", sent.binding_id)),
            b"{not valid json",
        )
        .unwrap();
        let client = RecordingClient::default();
        let liveness = NoProcessLookup;
        let ingest_ctx = IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now,
        };
        let ingest_problems = converge_status(
            &ingest_ctx,
            &sent,
            Instant::now() + Duration::from_secs(1),
            &BTreeSet::new(),
        );
        assert_eq!(ingest_problems.len(), 1);
        assert_eq!(ingest_problems[0].kind, HealthKind::SinkFanout);
        assert!(ingest_problems[0].is_sink_failure());

        let refresh_ctx = RefreshContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now,
        };
        let refresh_problems = reconcile_tmux_refresh(
            &refresh_ctx,
            &EmptyEnv,
            "/tmp/tmux-1000/default",
            std::slice::from_ref(&sent),
            Instant::now() + Duration::from_secs(1),
            &BTreeSet::new(),
        );
        assert_eq!(refresh_problems.len(), 1);
        assert_eq!(refresh_problems[0].kind, HealthKind::SinkFanout);
        assert!(refresh_problems[0].is_sink_failure());
    }

    #[test]
    fn convergence_skips_sinks_that_already_failed_in_this_ingest() {
        let dir = TempDir::new("converge-skip-failed");
        let now = Timestamp::parse("2026-10-30T00:00:00Z").unwrap();
        let (store, consumers, sent) = setup_backing_off_sink(&dir.0, now);
        consumers
            .register(&crate::protocol::Consumer {
                name: "healthy".into(),
                protocol: crate::protocol::PROTOCOL_VERSION,
                capabilities: vec![crate::protocol::Capability::Status],
                sink: Some("http://127.0.0.1:7484/hook".into()),
            })
            .unwrap();
        let client = RecordingClient::default();
        let liveness = NoProcessLookup;
        let ctx = IngestContext {
            store: &store,
            liveness: &liveness,
            consumers: Some(&consumers),
            http_client: &client,
            now,
        };
        let already_failed = BTreeSet::from(["recovering".to_string()]);
        let problems = converge_status(
            &ctx,
            &sent,
            Instant::now() + Duration::from_secs(1),
            &already_failed,
        );
        assert!(problems.is_empty(), "{problems:?}");
        let bodies = client.bodies.lock().unwrap();
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0]["bindingId"], sent.binding_id);
        // The already-failed sink was skipped, so its backoff state remains failing.
        assert!(store.sink_states().unwrap()["recovering"].is_failing());
    }
}
