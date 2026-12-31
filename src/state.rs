use crate::agents::{ChildTracking, EventSource, SubagentSource, profile};
use crate::children::{
    ChildEvent, Children, aggregate_phase, all_idle, child_key, child_phase, completion_holds_root,
    with_child,
};
use crate::consumers::ConsumerRegistration;
use crate::details::{
    DetailKind, Details, EventTraits, HookScope, Transition, child_activity, kept_session,
    merged_activity, merged_session, subagent_count,
};
use crate::lifecycle::{
    ChildClaim, OPENCODE_PLUGIN_UNLOADED, SessionContext, UserWaitResolution, is_prompt_event,
    tracks_prompt_time,
};
use crate::persistence::{
    LockGuard, json_record_paths, read_json_file, read_json_records, write_json_private,
    write_private_atomic,
};
use crate::processes::{ProcessLiveness, Timestamp};
use crate::protocol::{
    Activity, Agent, Phase, ProcessIdentity, SessionIdentity, StatusEvent, StatusRevision,
};
use crate::revisions::{
    RevisionAllocator, read_clock, require_initialization_evidence, require_uninitialized,
};
use crate::sinks::{SinkStates, claim_due_retries, next_sink_state};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::Instant;

const MAX_HEALTH_PROBLEMS: usize = 50;
// Expired diagnostics must not replay as current faults on every read.
const HEALTH_PROBLEM_TTL_SECS: u64 = 600;
const UNVERIFIABLE_RECORD_TTL_SECS: u64 = 24 * 60 * 60;
const SHARED_RECORD_TTL_SECS: u64 = 24 * 60 * 60;
const MAX_PROMPT_TIMES: usize = 512;
const PROMPT_TIME_TTL_SECS: u64 = 30 * 24 * 60 * 60;
const MAX_PROMPT_TIMES_BYTES: u64 = 128 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PromptTimeEntry {
    prompt_at: Timestamp,
    updated_at: Timestamp,
}

impl PromptTimeEntry {
    const fn is_fresh(self, now: Timestamp) -> bool {
        now.seconds_since(self.updated_at) <= PROMPT_TIME_TTL_SECS
    }
}

type PromptTimeMap = BTreeMap<String, PromptTimeEntry>;

// Doctor recovers the last sink failure from the health log, so the failing subsystem is
// part of the record rather than a prefix on its message.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum HealthKind {
    Sink {
        consumer: String,
    },
    SinkFanout,
    // Emitting harness and hook event of the failing ingest; absent when not identified.
    Ingest {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<Agent>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event: Option<String>,
        // Present when a numbered attempt did not reach the ledger.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<LedgerFailure>,
    },
    Sweep,
    #[default]
    #[serde(other)]
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum LedgerFailureCause {
    // The lock was never taken, so the event is known not to have been committed.
    Busy,
    #[serde(other)]
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AttemptNumber {
    attempt: u8,
    max_attempts: u8,
}

impl AttemptNumber {
    // "2/4": the caller's second of at most four tries.
    pub(crate) fn parse(value: &str) -> Option<Self> {
        let (attempt, max_attempts) = value.split_once('/')?;
        let (attempt, max_attempts) = (attempt.parse().ok()?, max_attempts.parse().ok()?);
        (1..=max_attempts).contains(&attempt).then_some(Self {
            attempt,
            max_attempts,
        })
    }

    const fn is_last(self) -> bool {
        self.attempt >= self.max_attempts
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LedgerFailure {
    pub cause: LedgerFailureCause,
    #[serde(flatten)]
    pub number: AttemptNumber,
}

#[derive(Debug)]
pub(crate) struct LedgerError {
    pub cause: LedgerFailureCause,
    pub source: io::Error,
}

impl From<io::Error> for LedgerError {
    fn from(source: io::Error) -> Self {
        Self {
            cause: LedgerFailureCause::Error,
            source,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HealthProblem {
    pub observed_at: Timestamp,
    pub message: String,
    // Protocol 1 records predate the field and read back as `Other`.
    #[serde(default)]
    pub kind: HealthKind,
}

impl HealthProblem {
    pub(crate) fn new(kind: HealthKind, message: impl Into<String>) -> Self {
        Self {
            observed_at: Timestamp::now(),
            message: message.into(),
            kind,
        }
    }

    pub(crate) fn missed_ledger(agent: Agent, event: Option<&str>, failure: LedgerFailure) -> Self {
        let source = event.map_or_else(
            || agent.as_str().to_string(),
            |event| format!("{} {event}", agent.as_str()),
        );
        let cause = match failure.cause {
            LedgerFailureCause::Busy => "status ledger stayed locked",
            LedgerFailureCause::Error => "status ledger update failed",
        };
        let AttemptNumber {
            attempt,
            max_attempts,
        } = failure.number;
        Self::new(
            HealthKind::Ingest {
                agent: Some(agent),
                event: event.map(str::to_string),
                failure: Some(failure),
            },
            format!("{source}: {cause} (attempt {attempt} of at most {max_attempts})"),
        )
    }

    // Another attempt follows unless newer activity made this one obsolete.
    pub(crate) const fn is_retried(&self) -> bool {
        matches!(
            self.kind,
            HealthKind::Ingest {
                failure: Some(LedgerFailure {
                    cause: LedgerFailureCause::Busy,
                    number,
                }),
                ..
            } if !number.is_last()
        )
    }

    pub(crate) const fn is_sink_failure(&self) -> bool {
        matches!(self.kind, HealthKind::Sink { .. } | HealthKind::SinkFanout)
    }

    pub(crate) const fn is_ingest_failure(&self) -> bool {
        matches!(self.kind, HealthKind::Ingest { .. })
    }

    pub(crate) const fn is_recent_problem(&self, now: Timestamp) -> bool {
        self.is_recent(now)
    }

    const fn is_recent(&self, now: Timestamp) -> bool {
        now.seconds_since(self.observed_at) <= HEALTH_PROBLEM_TTL_SECS
    }
}

struct StatusSnapshot {
    records: Vec<(PathBuf, StoredStatus)>,
    problems: Vec<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct StoredStatusWire {
    #[serde(flatten)]
    status: StatusEvent,
    #[serde(default, alias = "claudeParallel")]
    parallel: Option<bool>,
    #[serde(
        default,
        alias = "claudeRetired",
        skip_serializing_if = "std::ops::Not::not"
    )]
    retired: bool,
    #[serde(default)]
    own_phase: Option<Phase>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    move_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    children: Children,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    held: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retained: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    awaiting_user_tool_use_id: Option<String>,
}

// `parallel` and `own_phase` are resolved once, at the read boundary: a legacy record
// without them infers them there, so nothing downstream carries the optional forms.
#[derive(Clone)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent lifecycle markers on one record"
)]
struct StoredStatus {
    status: StatusEvent,
    own_phase: Phase,
    move_seq: Option<u64>,
    children: Children,
    held: bool,
    parallel: bool,
    retired: bool,
    retained: bool,
    awaiting_user_tool_use_id: Option<String>,
}

impl From<StoredStatusWire> for StoredStatus {
    fn from(wire: StoredStatusWire) -> Self {
        let parallel = wire
            .parallel
            .unwrap_or_else(|| profile(wire.status.agent).event_source == EventSource::OpenCode);
        Self {
            own_phase: wire.own_phase.unwrap_or(wire.status.phase),
            move_seq: wire.move_seq,
            children: wire.children,
            held: wire.held,
            status: wire.status,
            parallel,
            retired: wire.retired,
            retained: wire.retained,
            awaiting_user_tool_use_id: wire.awaiting_user_tool_use_id,
        }
    }
}

impl StoredStatus {
    fn is_withdrawn(&self) -> bool {
        self.retired
            && self.status.agent == Agent::Opencode
            && self.status.event == OPENCODE_PLUGIN_UNLOADED
    }

    // An ended binding keeps no protection, so the age sweep applies to it as usual.
    const fn holds_retention(&self) -> bool {
        self.retained && !self.retired
    }

    fn write(&self, path: &Path) -> io::Result<()> {
        let wire = StoredStatusWire {
            status: self.status.clone(),
            parallel: Some(self.parallel),
            retired: self.retired,
            own_phase: Some(self.own_phase),
            move_seq: self.move_seq,
            children: self.children.clone(),
            held: self.held,
            retained: self.retained,
            awaiting_user_tool_use_id: self.awaiting_user_tool_use_id.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&wire)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        write_private_atomic(path, &bytes)
    }
}

#[derive(Default)]
pub(crate) struct SweepOutcome {
    pub events: Vec<StatusEvent>,
    pub problems: Vec<String>,
}

pub(crate) struct ResetOutcome {
    pub removed: usize,
    pub ended: Vec<StatusEvent>,
    pub problems: Vec<String>,
}

pub(crate) struct LiveSessionsSnapshot {
    pub sessions: Vec<StatusEvent>,
    pub problems: Vec<String>,
}

pub(crate) enum CurrentStatus {
    Stored(StatusEvent),
    Removed {
        removal: StatusEvent,
        adopted_by: Option<Box<StatusEvent>>,
    },
}

pub(crate) struct IngestSignals<'a> {
    pub context: SessionContext,
    pub claim: ChildClaim,
    pub child: ChildEvent<'a>,
    pub awaiting_user_tool_use_id: Option<String>,
    pub resolves_user_wait: UserWaitResolution,
    pub clears_children: bool,
    pub details: &'a Details,
    pub traits: EventTraits,
}

pub(crate) struct IngestSessionOutcome {
    pub forward: bool,
    pub retired: SweepOutcome,
}

enum SessionDisposition {
    Ignore,
    Store(StoreMode),
}

// Retirement is exclusive-mode business only, so a parallel session cannot carry the flag.
enum StoreMode {
    Parallel,
    Exclusive { retire_superseded: bool },
}

impl StoreMode {
    const fn is_parallel(&self) -> bool {
        matches!(self, Self::Parallel)
    }

    const fn retires_superseded(&self) -> bool {
        matches!(
            self,
            Self::Exclusive {
                retire_superseded: true
            }
        )
    }
}

pub(crate) struct StatusStore {
    bindings_dir: PathBuf,
    lock_path: PathBuf,
    health_path: PathBuf,
    ingest_failures_path: PathBuf,
    ingest_failures_lock_path: PathBuf,
    sinks_path: PathBuf,
    revision_path: PathBuf,
    prompt_times_path: PathBuf,
    deadline: Option<Instant>,
}

impl StatusStore {
    pub(crate) fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref();
        let bindings_dir = root.join("status");
        crate::paths::ensure_private_dir(root)?;
        crate::paths::ensure_private_dir(&bindings_dir)?;
        Ok(Self {
            lock_path: root.join("status.lock"),
            health_path: root.join("health.json"),
            ingest_failures_path: root.join("ingest-failures.json"),
            ingest_failures_lock_path: root.join("ingest-failures.lock"),
            sinks_path: root.join("sinks.json"),
            revision_path: root.join("revisions.json"),
            prompt_times_path: root.join("prompt-times.json"),
            bindings_dir,
            deadline: None,
        })
    }

    pub(crate) const fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub(crate) const fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    fn lock(&self) -> io::Result<LockGuard> {
        self.lock_before(None)
    }

    fn lock_before(&self, deadline: Option<Instant>) -> io::Result<LockGuard> {
        self.deadline.into_iter().chain(deadline).min().map_or_else(
            || LockGuard::acquire(&self.lock_path),
            |deadline| LockGuard::acquire_until(&self.lock_path, deadline),
        )
    }

    fn lock_ledger(&self) -> io::Result<LockedLedger<'_>> {
        self.lock().map(|guard| self.locked_ledger(guard))
    }

    fn locked_ledger(&self, guard: LockGuard) -> LockedLedger<'_> {
        LockedLedger {
            store: self,
            revisions: RevisionAllocator::new(&self.revision_path),
            _guard: guard,
        }
    }

    fn binding_path(&self, binding_id: &str) -> io::Result<PathBuf> {
        if binding_id.len() != 64
            || !binding_id
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "binding ID must be 64 lowercase hexadecimal characters",
            ));
        }
        Ok(self.bindings_dir.join(format!("{binding_id}.json")))
    }

    #[cfg(test)]
    pub(crate) fn record(&self, event: &StatusEvent) -> io::Result<()> {
        let _guard = self.lock()?;
        let path = self.binding_path(&event.binding_id)?;
        let bytes = serde_json::to_vec_pretty(event)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        write_private_atomic(&path, &bytes)
    }

    pub(crate) fn ingest_session(
        &self,
        event: &mut StatusEvent,
        signals: &IngestSignals<'_>,
        liveness: &(impl ProcessLiveness + ?Sized),
    ) -> Result<IngestSessionOutcome, LedgerError> {
        let mut ledger = self.lock_ledger().map_err(|source| LedgerError {
            cause: if source.kind() == io::ErrorKind::TimedOut {
                LedgerFailureCause::Busy
            } else {
                LedgerFailureCause::Error
            },
            source,
        })?;
        Ok(ledger.ingest_session(event, signals, liveness)?)
    }

    pub(crate) fn reconcile_delivery(
        &self,
        sent: &StatusEvent,
        deadline: Instant,
    ) -> io::Result<Option<CurrentStatus>> {
        Ok(self
            .reconcile_deliveries(std::slice::from_ref(sent), deadline)?
            .into_iter()
            .next()
            .map(|(_, status)| status))
    }

    pub(crate) fn reconcile_deliveries(
        &self,
        sent: &[StatusEvent],
        deadline: Instant,
    ) -> io::Result<Vec<(usize, CurrentStatus)>> {
        let lock_deadline = self.deadline.map_or(deadline, |limit| limit.min(deadline));
        let guard = LockGuard::acquire_until(&self.lock_path, lock_deadline)?;
        let mut ledger = self.locked_ledger(guard);
        let mut snapshot: Option<StatusSnapshot> = None;
        let mut reconciled = Vec::new();
        for (index, event) in sent.iter().enumerate() {
            if Instant::now() >= lock_deadline {
                break;
            }
            let path = self.binding_path(&event.binding_id)?;
            match fs::read(&path) {
                Ok(bytes) => {
                    let wire = serde_json::from_slice::<StoredStatusWire>(&bytes).map_err(|e| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("failed to parse status record {}: {e}", path.display()),
                        )
                    })?;
                    reconciled.push((index, CurrentStatus::Stored(wire.status)));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound && !event.running => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    let adopted_by = if matches!(
                        profile(event.agent).child_tracking,
                        ChildTracking::LinkedSessions { .. }
                    ) {
                        if Instant::now() >= lock_deadline {
                            break;
                        }
                        if snapshot.is_none() {
                            snapshot = Some(self.read_all()?);
                        }
                        snapshot
                            .as_ref()
                            .and_then(|snap| {
                                find_linked_root(
                                    &snap.records,
                                    event,
                                    &child_key(&event.session.id),
                                )
                            })
                            .filter(|root| !root.retired)
                            .map(|root| Box::new(root.status.clone()))
                    } else {
                        None
                    };
                    if Instant::now() >= lock_deadline {
                        break;
                    }
                    // Reassert the binding's absence before a later hook can recreate it.
                    let removal = ledger.removal_event(event.clone())?;
                    reconciled.push((
                        index,
                        CurrentStatus::Removed {
                            removal,
                            adopted_by,
                        },
                    ));
                }
                Err(e) => return Err(e),
            }
        }
        Ok(reconciled)
    }
}

fn has_revisions(records: &[(PathBuf, StoredStatus)]) -> bool {
    records
        .iter()
        .any(|(_, stored)| stored.status.revision.is_some())
}

struct LockedLedger<'a> {
    store: &'a StatusStore,
    revisions: RevisionAllocator<'a>,
    _guard: LockGuard,
}

impl LockedLedger<'_> {
    fn ingest_session(
        &mut self,
        event: &mut StatusEvent,
        signals: &IngestSignals<'_>,
        liveness: &(impl ProcessLiveness + ?Sized),
    ) -> io::Result<IngestSessionOutcome> {
        let snapshot = self.store.read_all()?;
        if let Some(earlier) = binding_before_host_rename(event, &snapshot.records) {
            event.binding_id.clone_from(&earlier.binding_id);
            event.process.clone_from(&earlier.process);
        }
        let previous = snapshot.records.iter().find_map(|(_, stored)| {
            (stored.status.binding_id == event.binding_id).then_some(stored)
        });
        if !matches_session_location(event, previous, signals) {
            let previous = previous.cloned();
            return self.store_update(event, previous.as_ref(), None, snapshot, liveness);
        }
        match signals.traits.kind {
            DetailKind::Annotation => {
                let current = previous.filter(|stored| !stored.retired).cloned();
                return self.ingest_annotation(current, signals, snapshot, liveness);
            }
            DetailKind::RefreshOrCreate if previous.is_none_or(StoredStatus::is_withdrawn) => {}
            DetailKind::Refresh | DetailKind::RefreshOrCreate => {
                let (target, update) =
                    refreshed_target(&snapshot.records, event, previous, signals);
                return self.store_update(event, target.as_ref(), update, snapshot, liveness);
            }
            DetailKind::Status => {}
        }
        if let ChildClaim::Agent { child_key, starts } = &signals.claim
            && let Some(root) = previous
        {
            let root = root.clone();
            let update = (!root.retired)
                .then(|| child_update(&root, event, child_key, *starts, signals))
                .flatten();
            return self.store_update(event, Some(&root), update, snapshot, liveness);
        }
        if let ChildClaim::Spawned {
            child_key,
            parent_session_id,
        } = &signals.claim
            && let Some(root) = find_spawn_root(&snapshot.records, event, parent_session_id)
        {
            let root = root.clone();
            let stray = previous.cloned();
            let update = attach_child(&root, event, child_key, Phase::Working, true, signals);
            return self.ingest_spawned_child(
                event,
                &root,
                update,
                stray.as_ref(),
                snapshot,
                liveness,
            );
        }
        if let ChildClaim::MaybeLinked { child_key } = &signals.claim
            && previous.is_none_or(|stored| stored.retired)
            && let Some(root) = find_linked_root(&snapshot.records, event, child_key)
        {
            let root = root.clone();
            let update = (!root.retired)
                .then(|| child_update(&root, event, child_key, false, signals))
                .flatten();
            return self.store_update(event, Some(&root), update, snapshot, liveness);
        }
        let previous = previous.cloned();
        self.ingest_root(event, previous.as_ref(), signals, snapshot, liveness)
    }

    fn ingest_root(
        &mut self,
        event: &mut StatusEvent,
        previous: Option<&StoredStatus>,
        signals: &IngestSignals<'_>,
        snapshot: StatusSnapshot,
        liveness: &(impl ProcessLiveness + ?Sized),
    ) -> io::Result<IngestSessionOutcome> {
        let SessionDisposition::Store(mode) = session_disposition(event, previous, signals.context)
        else {
            // Ingest is the only sweeper, so a hook for a retired binding still owes the
            // ledger its pass or dead bindings for other agents go unannounced.
            return Ok(IngestSessionOutcome {
                forward: false,
                retired: self.reconcile_existing_records(
                    None,
                    snapshot.records,
                    snapshot.problems,
                    false,
                    liveness,
                ),
            });
        };
        let rootless = rootless_child(event, &signals.claim, signals.child);
        let from_child = rootless.is_some();
        let (own_phase, children) = rootless.unwrap_or_else(|| {
            (
                resolve_root_own_phase(event, previous, signals),
                root_children(event, previous, signals),
            )
        });
        event.phase = aggregate_phase(own_phase, &children, false);
        let earlier = earlier_session(event, previous, &snapshot.records, mode.is_parallel());
        (event.session, event.activity) = recorded_details(
            event,
            previous,
            earlier.as_ref(),
            own_phase,
            &children,
            from_child,
            signals,
        );
        let mut snapshot_problems = snapshot.problems;
        event.last_prompt_at = self.resolve_last_prompt_at(
            event,
            previous,
            &snapshot.records,
            from_child,
            signals,
            &mut snapshot_problems,
        );
        let (awaiting_user, awaiting_user_tool_use_id) =
            resolve_awaiting_user(event, previous, from_child, signals);
        event.awaiting_user = awaiting_user;
        let move_seq = match signals.context {
            SessionContext::Relocated(seq) => Some(seq),
            _ => previous.and_then(|stored| stored.move_seq),
        };
        let retained = previous.is_some_and(StoredStatus::holds_retention) && event.running;
        *event = self.persist_session(StoredStatus {
            status: event.clone(),
            own_phase,
            move_seq,
            children,
            held: false,
            parallel: mode.is_parallel(),
            retired: !event.running,
            retained,
            awaiting_user_tool_use_id,
        })?;
        let withdraws = matches!(signals.claim, ChildClaim::Root)
            && event.running
            && !profile(event.agent)
                .child_tracking
                .is_child_event(&event.event);
        let (records, problems) = if withdraws {
            withdraw_retention(event, snapshot.records, snapshot_problems)
        } else {
            (snapshot.records, snapshot_problems)
        };
        let retired = self.reconcile_existing_records(
            Some(event),
            records,
            problems,
            mode.retires_superseded(),
            liveness,
        );
        Ok(IngestSessionOutcome {
            forward: true,
            retired,
        })
    }

    fn ingest_annotation(
        &mut self,
        current: Option<StoredStatus>,
        signals: &IngestSignals<'_>,
        snapshot: StatusSnapshot,
        liveness: &(impl ProcessLiveness + ?Sized),
    ) -> io::Result<IngestSessionOutcome> {
        let committed = current
            .map(|stored| {
                let path = self.store.binding_path(&stored.status.binding_id)?;
                self.write_status(&path, annotated(&stored, signals.details, &signals.traits))
            })
            .transpose()?;
        Ok(IngestSessionOutcome {
            forward: false,
            retired: self.reconcile_existing_records(
                committed.as_ref().map(|stored| &stored.status),
                snapshot.records,
                snapshot.problems,
                false,
                liveness,
            ),
        })
    }

    fn store_update(
        &mut self,
        event: &mut StatusEvent,
        root: Option<&StoredStatus>,
        update: Option<ChildUpdate>,
        snapshot: StatusSnapshot,
        liveness: &(impl ProcessLiveness + ?Sized),
    ) -> io::Result<IngestSessionOutcome> {
        let Some(ChildUpdate { stored, visible }) = update else {
            let current = root.filter(|root| !root.retired).map(|root| &root.status);
            return Ok(IngestSessionOutcome {
                forward: false,
                retired: self.reconcile_existing_records(
                    current,
                    snapshot.records,
                    snapshot.problems,
                    false,
                    liveness,
                ),
            });
        };
        let path = self.store.binding_path(&stored.status.binding_id)?;
        *event = self.write_status(&path, stored)?.status;
        let retired = self.reconcile_existing_records(
            Some(event),
            snapshot.records,
            snapshot.problems,
            false,
            liveness,
        );
        Ok(IngestSessionOutcome {
            forward: visible,
            retired,
        })
    }

    // A stray record already reached the sinks, so its deletion is reported too.
    fn ingest_spawned_child(
        &mut self,
        event: &mut StatusEvent,
        root: &StoredStatus,
        update: Option<ChildUpdate>,
        stray: Option<&StoredStatus>,
        mut snapshot: StatusSnapshot,
        liveness: &(impl ProcessLiveness + ?Sized),
    ) -> io::Result<IngestSessionOutcome> {
        if stray.is_some() && update.is_some() {
            self.revisions
                .ensure(2, || self.store.has_revised_statuses())?;
        }
        let removal = if let Some(stray) = stray {
            let path = self.store.binding_path(&stray.status.binding_id)?;
            let removal = self.remove_announced_status(&path, stray.status.clone())?;
            snapshot
                .records
                .retain(|(_, stored)| stored.status.binding_id != stray.status.binding_id);
            Some(removal)
        } else {
            None
        };
        let Some(ChildUpdate { stored, visible }) = update else {
            let mut retired = self.reconcile_existing_records(
                Some(&root.status),
                snapshot.records,
                snapshot.problems,
                false,
                liveness,
            );
            if let Some(removal) = removal {
                retired.events.push(removal);
                *event = child_labelled(&root.status, event);
            }
            return Ok(IngestSessionOutcome {
                forward: stray.is_some(),
                retired,
            });
        };
        let path = self.store.binding_path(&stored.status.binding_id)?;
        *event = self.write_status(&path, stored)?.status;
        let mut retired = self.reconcile_existing_records(
            Some(event),
            snapshot.records,
            snapshot.problems,
            false,
            liveness,
        );
        retired.events.extend(removal);
        Ok(IngestSessionOutcome {
            forward: visible || stray.is_some(),
            retired,
        })
    }

    fn persist_session(&mut self, stored: StoredStatus) -> io::Result<StatusEvent> {
        let path = self.store.binding_path(&stored.status.binding_id)?;
        if !stored.status.running && stored.status.process.is_none() {
            return self.remove_announced_status(&path, stored.status);
        }
        Ok(self.write_status(&path, stored)?.status)
    }

    fn next_revision(&mut self) -> io::Result<StatusRevision> {
        self.revisions.next(|| self.store.has_revised_statuses())
    }

    fn write_status(&mut self, path: &Path, mut stored: StoredStatus) -> io::Result<StoredStatus> {
        stored.status.revision = Some(self.next_revision()?);
        stored.write(path)?;
        Ok(stored)
    }

    fn resolve_last_prompt_at(
        &self,
        event: &StatusEvent,
        previous: Option<&StoredStatus>,
        records: &[(PathBuf, StoredStatus)],
        from_child: bool,
        signals: &IngestSignals<'_>,
        problems: &mut Vec<String>,
    ) -> Option<String> {
        if !tracks_prompt_time(event.agent) || from_child {
            return None;
        }
        let is_root_prompt = matches!(signals.claim, ChildClaim::Root)
            && !signals.traits.subagent_origin
            && event.running
            && is_prompt_event(event.agent, &event.event);
        if !event.running && previous.is_none() {
            return None;
        }
        let existing_from_previous = previous
            .and_then(|stored| stored.status.last_prompt_at.as_deref())
            .and_then(Timestamp::parse);
        if !is_root_prompt
            && previous.is_some_and(|stored| !stored.retired)
            && let Some(ts) = existing_from_previous
        {
            return Some(ts.to_string());
        }
        let now = Timestamp::now();
        let key = prompt_time_key(event.agent, &event.session.id, event.remote_host.as_deref());
        let from_snapshot = same_conversation_prompt_time(event, records);
        let incoming = is_root_prompt
            .then(|| Timestamp::parse(&event.observed_at))
            .flatten();
        let read_result = read_prompt_times(&self.store.prompt_times_path);
        let stored_ts = match &read_result {
            Ok(Some(map)) => map
                .get(&key)
                .copied()
                .filter(|entry| entry.is_fresh(now))
                .map(|entry| entry.prompt_at),
            Ok(None) => None,
            Err(e) => {
                problems.push(e.to_string());
                None
            }
        };
        let best = [incoming, existing_from_previous, from_snapshot, stored_ts]
            .into_iter()
            .flatten()
            .max();
        if is_root_prompt
            && let Some(best_ts) = best
            && let Ok(maybe_map) = read_result
        {
            let had_existing = maybe_map.is_some();
            let mut map = maybe_map.unwrap_or_default();
            let current_entry = map.get(&key).copied().filter(|entry| entry.is_fresh(now));
            if current_entry.is_none_or(|entry| entry.prompt_at < best_ts) {
                map.insert(
                    key,
                    PromptTimeEntry {
                        prompt_at: best_ts,
                        updated_at: now,
                    },
                );
                prune_prompt_times(&mut map, now);
                persist_prompt_times_with(
                    &self.store.prompt_times_path,
                    &map,
                    had_existing,
                    write_json_private,
                    problems,
                );
            }
        }
        best.map(|ts| ts.to_string())
    }

    fn removal_event(&mut self, mut status: StatusEvent) -> io::Result<StatusEvent> {
        status.running = false;
        status.awaiting_user = false;
        status.revision = Some(self.next_revision()?);
        Ok(status)
    }

    fn remove_announced_status(
        &mut self,
        path: &Path,
        status: StatusEvent,
    ) -> io::Result<StatusEvent> {
        let removal = self.removal_event(status)?;
        remove_record(path)?;
        Ok(removal)
    }

    fn remove_unannounced_status(&self, path: &Path, revised: bool) -> io::Result<()> {
        if revised {
            require_initialization_evidence(&self.store.revision_path)?;
        }
        remove_record(path)
    }

    fn remove_status(
        &mut self,
        path: &Path,
        stored: Option<StoredStatus>,
        sweepable: bool,
    ) -> io::Result<Option<StatusEvent>> {
        let revised = stored
            .as_ref()
            .is_some_and(|stored| stored.status.revision.is_some());
        if let Some(status) = stored.filter(|_| sweepable).and_then(ended_status) {
            self.remove_announced_status(path, status).map(Some)
        } else {
            self.remove_unannounced_status(path, revised)?;
            Ok(None)
        }
    }

    fn reconcile_existing_records(
        &mut self,
        current: Option<&StatusEvent>,
        records: Vec<(PathBuf, StoredStatus)>,
        problems: Vec<String>,
        retire_superseded: bool,
        liveness: &(impl ProcessLiveness + ?Sized),
    ) -> SweepOutcome {
        let mut outcome = SweepOutcome {
            events: Vec::new(),
            problems,
        };
        let now = Timestamp::now();
        let prechecked = PrecheckedLiveness::new(
            liveness,
            records
                .iter()
                .filter(|(_, stored)| {
                    !current.is_some_and(|event| {
                        event.binding_id == stored.status.binding_id
                            || is_same_session_in_process(event, &stored.status)
                    })
                })
                .filter_map(|(_, stored)| stored.status.process.as_ref()),
        );
        for (path, mut stored) in records {
            if current.is_some_and(|event| event.binding_id == stored.status.binding_id) {
                continue;
            }
            if current.is_some_and(|event| is_same_session_in_process(event, &stored.status)) {
                if let Err(e) =
                    self.remove_unannounced_status(&path, stored.status.revision.is_some())
                {
                    outcome.problems.push(removal_problem(&path, &e));
                }
                continue;
            }
            if retire_superseded
                && !stored.parallel
                && !stored.retired
                && current.is_some_and(|event| is_superseded_record(event, &stored.status))
            {
                stored.status.running = false;
                stored.status.awaiting_user = false;
                stored.awaiting_user_tool_use_id = None;
                stored.retired = true;
                stored.children = all_idle(&stored.children);
                stored.held = false;
                stored.status.phase = aggregate_phase(stored.own_phase, &stored.children, false);
                if profile(stored.status.agent).subagent_source == SubagentSource::TrackedChildren {
                    stored.status.activity.subagents = 0;
                }
                if !matches!(stored.status.phase, Phase::Working | Phase::Permission) {
                    stored.status.activity.tool = None;
                }
                match self.write_status(&path, stored) {
                    Ok(committed) => {
                        outcome.events.push(committed.status.clone());
                        stored = committed;
                    }
                    Err(e) => {
                        outcome.problems.push(format!(
                            "failed to retire superseded status record {}: {e}",
                            path.display()
                        ));
                        continue;
                    }
                }
            }
            if is_sweepable(&stored, &prechecked, now) {
                match self.remove_status(&path, Some(stored), true) {
                    Ok(removal) => outcome.events.extend(removal),
                    Err(e) => outcome.problems.push(removal_problem(&path, &e)),
                }
            }
        }
        outcome
    }
}

impl StatusStore {
    // Writes only the private flag, so the status, its revision and observedAt stay as they were.
    pub(crate) fn retain<L: ProcessLiveness + ?Sized>(
        &self,
        binding_id: &str,
        liveness: &L,
    ) -> io::Result<()> {
        let _guard = self.lock()?;
        let path = self.binding_path(binding_id)?;
        let snapshot = self.read_all()?;
        if !snapshot.problems.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "the status ledger has unreadable records, so the binding's eligibility cannot be established: {}",
                    snapshot.problems.join("; ")
                ),
            ));
        }
        let Some((_, target)) = snapshot
            .records
            .iter()
            .find(|(record_path, _)| *record_path == path)
        else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no status record for binding {binding_id}"),
            ));
        };
        if let Some(reason) = retention_refusal(target, binding_id, liveness) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("binding {binding_id} cannot be retained: {reason}"),
            ));
        }
        if snapshot
            .records
            .iter()
            .any(|(other_path, other)| *other_path != path && shares_generation(target, other))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "binding {binding_id} cannot be retained: another live binding shares its process"
                ),
            ));
        }
        if target.retained {
            return Ok(());
        }
        StoredStatus {
            retained: true,
            ..target.clone()
        }
        .write(&path)
    }

    #[cfg(test)]
    pub(crate) fn end(&self, binding_id: &str) -> io::Result<()> {
        let _guard = self.lock()?;
        remove_record(&self.binding_path(binding_id)?)
    }

    fn read_all(&self) -> io::Result<StatusSnapshot> {
        let scanned = read_json_records(&self.bindings_dir, "status", |path, bytes| {
            serde_json::from_slice::<StoredStatusWire>(bytes)
                .map(StoredStatus::from)
                .map_err(|e| format!("failed to parse status record {}: {e}", path.display()))
        })?;
        Ok(StatusSnapshot {
            records: scanned.records,
            problems: scanned.problems,
        })
    }

    fn has_revised_statuses(&self) -> io::Result<bool> {
        self.read_all()
            .map(|snapshot| has_revisions(&snapshot.records))
    }

    #[cfg(test)]
    fn read_complete(&self) -> io::Result<Vec<(PathBuf, StatusEvent)>> {
        let snapshot = self.read_all()?;
        if !snapshot.problems.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                snapshot.problems.join("; "),
            ));
        }
        Ok(snapshot
            .records
            .into_iter()
            .filter(|(_, stored)| !stored.retired)
            .map(|(path, stored)| (path, stored.status))
            .collect())
    }

    #[cfg(test)]
    pub(crate) fn running<L: ProcessLiveness + ?Sized>(
        &self,
        liveness: &L,
    ) -> io::Result<Vec<StatusEvent>> {
        let _guard = self.lock()?;
        Ok(self
            .read_complete()?
            .into_iter()
            .filter(|(_, event)| is_live(event, liveness))
            .map(|(_, event)| event)
            .collect())
    }

    pub(crate) fn dead_records<L: ProcessLiveness + ?Sized>(
        &self,
        liveness: &L,
    ) -> io::Result<usize> {
        let _guard = self.lock()?;
        let snapshot = self.read_all()?;
        if !snapshot.problems.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                snapshot.problems.join("; "),
            ));
        }
        let now = Timestamp::now();
        let prechecked = PrecheckedLiveness::new(
            liveness,
            snapshot
                .records
                .iter()
                .filter(|(_, stored)| !stored.retired)
                .filter_map(|(_, stored)| stored.status.process.as_ref()),
        );
        Ok(snapshot
            .records
            .iter()
            .filter(|(_, stored)| !stored.retired && is_sweepable(stored, &prechecked, now))
            .count())
    }

    pub(crate) fn sweep<L: ProcessLiveness + ?Sized>(
        &self,
        liveness: &L,
    ) -> io::Result<SweepOutcome> {
        let mut ledger = self.lock_ledger()?;
        let snapshot = self.read_all()?;
        Ok(ledger.reconcile_existing_records(
            None,
            snapshot.records,
            snapshot.problems,
            false,
            liveness,
        ))
    }

    pub(crate) fn reset<L: ProcessLiveness + ?Sized>(
        &self,
        liveness: &L,
    ) -> io::Result<ResetOutcome> {
        let mut ledger = self
            .lock_ledger()
            .map_err(|e| io::Error::new(e.kind(), format!("failed to lock the ledger: {e}")))?;
        let listed = json_record_paths(&self.bindings_dir, "status").map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("failed to list {}: {e}", self.bindings_dir.display()),
            )
        })?;
        let now = Timestamp::now();
        let mut outcome = ResetOutcome {
            removed: 0,
            ended: Vec::new(),
            problems: listed.problems,
        };
        let entries: Vec<_> = listed
            .paths
            .iter()
            .map(|path| (path, read_stored(path)))
            .collect();
        let prechecked = PrecheckedLiveness::new(
            liveness,
            entries
                .iter()
                .filter_map(|(_, stored)| stored.as_ref())
                .filter(|stored| !stored.retired)
                .filter_map(|stored| stored.status.process.as_ref()),
        );
        for (path, stored) in entries {
            let sweepable = stored
                .as_ref()
                .is_some_and(|stored| !stored.retired && is_sweepable(stored, &prechecked, now));
            match ledger.remove_status(path, stored, sweepable) {
                Ok(removal) => {
                    outcome.removed += 1;
                    outcome.ended.extend(removal);
                }
                Err(e) => outcome.problems.push(removal_problem(path, &e)),
            }
        }
        if let Err(e) = remove_record(&self.prompt_times_path) {
            outcome.problems.push(format!(
                "failed to remove prompt-time metadata {}: {e}",
                self.prompt_times_path.display()
            ));
        }
        Ok(outcome)
    }

    pub(crate) fn record_health(&self, problem: HealthProblem) -> io::Result<()> {
        self.record_health_many([problem])
    }

    pub(crate) fn record_health_many(
        &self,
        new_problems: impl IntoIterator<Item = HealthProblem>,
    ) -> io::Result<()> {
        let _guard = self.lock()?;
        let mut problems = self.read_health_locked()?;
        for problem in new_problems {
            problems.retain(|p| p.kind != problem.kind || p.message != problem.message);
            problems.push(problem);
        }
        cap_health_problems(&mut problems);
        write_json_private(&self.health_path, &problems)
    }

    pub(crate) fn health_problems(&self) -> io::Result<Vec<HealthProblem>> {
        let _guard = self.lock()?;
        Ok(self.with_ingest_failures(self.read_health_locked()?))
    }

    // Kept apart from health.json, which every released binary updates under the ledger lock.
    pub(crate) fn record_ingest_failure(
        &self,
        problem: HealthProblem,
        deadline: Instant,
    ) -> io::Result<()> {
        let _guard = LockGuard::acquire_until(&self.ingest_failures_lock_path, deadline)?;
        let mut problems = self.read_ingest_failures()?;
        problems.push(problem);
        cap_health_problems(&mut problems);
        write_json_private(&self.ingest_failures_path, &problems)
    }

    fn read_ingest_failures(&self) -> io::Result<Vec<HealthProblem>> {
        read_json_file(&self.ingest_failures_path).map(Option::unwrap_or_default)
    }

    fn with_ingest_failures(&self, mut problems: Vec<HealthProblem>) -> Vec<HealthProblem> {
        problems.extend(self.read_ingest_failures().unwrap_or_else(|e| {
            vec![HealthProblem::new(
                HealthKind::Other,
                format!("failed to read ingest failures: {e}"),
            )]
        }));
        problems.sort_by_key(|problem| problem.observed_at);
        problems
    }

    fn read_health_locked(&self) -> io::Result<Vec<HealthProblem>> {
        read_json_file(&self.health_path).map(Option::unwrap_or_default)
    }

    pub(crate) fn sink_states(&self) -> io::Result<SinkStates> {
        let _guard = self.lock()?;
        self.read_sink_states_locked()
    }

    // Returns the states as read, so the caller tries the retries it claimed for itself.
    pub(crate) fn claim_sink_retries(
        &self,
        registrations: &[ConsumerRegistration],
        now: Timestamp,
        deadline: Option<Instant>,
    ) -> io::Result<SinkStates> {
        let _guard = self.lock_before(deadline)?;
        let states = self.read_sink_states_locked()?;
        let claimed = claim_due_retries(&states, registrations, now);
        if claimed != states {
            write_json_private(&self.sinks_path, &claimed)?;
        }
        Ok(states)
    }

    pub(crate) fn record_sink_outcomes<'a>(
        &self,
        outcomes: impl Iterator<Item = (&'a ConsumerRegistration, Result<(), &'a str>)>,
        now: Timestamp,
        deadline: Option<Instant>,
    ) -> io::Result<()> {
        let mut outcomes = outcomes.peekable();
        if outcomes.peek().is_none() {
            return Ok(());
        }
        let _guard = self.lock_before(deadline)?;
        let mut states = self.read_sink_states_locked()?;
        let mut changed = false;
        for (registration, outcome) in outcomes {
            let name = &registration.consumer.name;
            let previous = states.get(name);
            if let Some(state) = next_sink_state(previous, registration, outcome, now)
                && previous != Some(&state)
            {
                states.insert(name.clone(), state);
                changed = true;
            }
        }
        if changed {
            write_json_private(&self.sinks_path, &states)?;
        }
        Ok(())
    }

    pub(crate) fn forget_sink_state(&self, consumer: &str) -> io::Result<()> {
        let _guard = self.lock()?;
        let mut states = self.read_sink_states_locked()?;
        if states.remove(consumer).is_some() {
            write_json_private(&self.sinks_path, &states)?;
        }
        Ok(())
    }

    fn read_sink_states_locked(&self) -> io::Result<SinkStates> {
        read_json_file(&self.sinks_path).map(Option::unwrap_or_default)
    }

    pub(crate) fn parse_problems(&self) -> io::Result<Vec<String>> {
        let _guard = self.lock()?;
        let StatusSnapshot {
            records,
            mut problems,
        } = self.read_all()?;
        let check = read_clock(&self.revision_path).and_then(|clock| {
            if clock.is_none() {
                require_uninitialized(&self.revision_path, || Ok(has_revisions(&records)))
            } else {
                Ok(())
            }
        });
        if let Err(e) = check {
            problems.push(e.to_string());
        }
        if let Err(e) = read_prompt_times(&self.prompt_times_path) {
            problems.push(e.to_string());
        }
        Ok(problems)
    }

    pub(crate) fn live_tmux_sessions<L: ProcessLiveness + ?Sized>(
        &self,
        socket: &str,
        liveness: &L,
    ) -> io::Result<LiveSessionsSnapshot> {
        let _guard = self.lock()?;
        let snapshot = self.read_all()?;
        let prechecked = PrecheckedLiveness::new(
            liveness,
            snapshot
                .records
                .iter()
                .filter(|(_, stored)| !stored.retired)
                .map(|(_, stored)| &stored.status)
                .filter(|event| crate::environment::matches_tmux_socket(event, socket))
                .filter_map(|event| event.process.as_ref()),
        );
        let mut sessions: Vec<_> = snapshot
            .records
            .into_iter()
            .filter(|(_, stored)| !stored.retired)
            .map(|(_, stored)| stored.status)
            .filter(|event| crate::environment::matches_tmux_socket(event, socket))
            .filter(|event| is_live(event, &prechecked))
            .collect();
        sessions.sort_by(|a, b| recency_key(a).cmp(&recency_key(b)));
        Ok(LiveSessionsSnapshot {
            sessions,
            problems: snapshot.problems,
        })
    }

    #[cfg(test)]
    pub(crate) fn sessions_envelope<L: ProcessLiveness + ?Sized>(
        &self,
        liveness: &L,
    ) -> SessionsEnvelope {
        match self.read_sessions_envelope(liveness) {
            Ok(envelope) => envelope,
            Err(e) => SessionsEnvelope {
                sessions: Vec::new(),
                problems: vec![HealthProblem::new(
                    HealthKind::Other,
                    format!("failed to read running sessions: {e}"),
                )],
            },
        }
    }

    // Do not delete dead records here; ingest must emit their sink removal events.
    pub(crate) fn read_sessions_envelope<L: ProcessLiveness + ?Sized>(
        &self,
        liveness: &L,
    ) -> io::Result<SessionsEnvelope> {
        let _guard = self.lock()?;
        let snapshot = self.read_all()?;
        let prechecked = PrecheckedLiveness::new(
            liveness,
            snapshot
                .records
                .iter()
                .filter(|(_, stored)| !stored.retired)
                .filter_map(|(_, stored)| stored.status.process.as_ref()),
        );
        let mut sessions: Vec<_> = snapshot
            .records
            .into_iter()
            .filter(|(_, stored)| !stored.retired)
            .map(|(path, stored)| (path, stored.status))
            .filter(|(_, event)| is_live(event, &prechecked))
            .map(|(_, event)| event)
            .collect();
        // Consumers replay these in order, so the newest record for a terminal lands last.
        sessions.sort_by(|a, b| recency_key(a).cmp(&recency_key(b)));
        let mut problems: Vec<_> = snapshot
            .problems
            .into_iter()
            .map(|message| HealthProblem::new(HealthKind::Other, message))
            .collect();
        // Sink failures belong to doctor's sink checks, not to every sessions caller.
        let now = Timestamp::now();
        match self
            .read_health_locked()
            .map(|problems| self.with_ingest_failures(problems))
        {
            Ok(recorded) => {
                problems.extend(
                    recorded
                        .into_iter()
                        .filter(|p| p.is_recent(now) && !p.is_sink_failure()),
                );
            }
            Err(e) => problems.push(HealthProblem::new(
                HealthKind::Other,
                format!("failed to read health problems: {e}"),
            )),
        }
        Ok(SessionsEnvelope { sessions, problems })
    }
}

struct ChildUpdate {
    stored: StoredStatus,
    visible: bool,
}

fn child_update(
    root: &StoredStatus,
    event: &StatusEvent,
    child_key: &str,
    starts: bool,
    signals: &IngestSignals<'_>,
) -> Option<ChildUpdate> {
    let child_stop = profile(event.agent).child_tracking.child_stop()?;
    attach_child(
        root,
        event,
        child_key,
        child_phase(child_stop, signals.child),
        starts,
        signals,
    )
}

// A refresh only changes details: a linked child's refresh keeps that child's phase.
fn refreshed_target(
    records: &[(PathBuf, StoredStatus)],
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    signals: &IngestSignals<'_>,
) -> (Option<StoredStatus>, Option<ChildUpdate>) {
    let linked = match &signals.claim {
        ChildClaim::MaybeLinked { child_key } if previous.is_none_or(|stored| stored.retired) => {
            find_linked_root(records, event, child_key).map(|root| (root, child_key))
        }
        _ => None,
    };
    let update = match linked {
        Some((root, child_key)) if !root.retired => root
            .children
            .get(child_key)
            .and_then(|&phase| attach_child(root, event, child_key, phase, false, signals)),
        Some(_) => None,
        None => previous
            .filter(|stored| !stored.retired)
            .and_then(|stored| refreshed(stored, event, signals)),
    };
    let target = linked.map(|(root, _)| root).or(previous).cloned();
    (target, update)
}

fn refreshed(
    stored: &StoredStatus,
    event: &StatusEvent,
    signals: &IngestSignals<'_>,
) -> Option<ChildUpdate> {
    let mut next = merge_details(stored, signals.details, &signals.traits);
    if next.status == stored.status {
        return None;
    }
    next.status.event.clone_from(&event.event);
    next.status.observed_at.clone_from(&event.observed_at);
    Some(ChildUpdate {
        stored: next,
        visible: true,
    })
}

fn child_labelled(root: &StatusEvent, child: &StatusEvent) -> StatusEvent {
    StatusEvent {
        event: format!("child:{}", child.event),
        observed_at: child.observed_at.clone(),
        ..root.clone()
    }
}

fn attach_child(
    root: &StoredStatus,
    event: &StatusEvent,
    child_key: &str,
    phase: Phase,
    create: bool,
    signals: &IngestSignals<'_>,
) -> Option<ChildUpdate> {
    let agent = profile(event.agent);
    // tracks_child_entries owns the waits-only rule: an agent counting work from its
    // payload stores waits only, while its child events — tracked or not — still report
    // through this event's aggregate alone.
    let tracks_entries = agent.subagent_source.tracks_child_entries();
    let create = create && tracks_entries;
    let stored = with_child(&root.children, child_key, phase, create);
    if stored.is_none() && tracks_entries {
        return None;
    }
    let stored_children = stored.unwrap_or_else(|| root.children.clone());
    let mut aggregated = stored_children.clone();
    if !tracks_entries {
        aggregated.insert(child_key.to_string(), phase);
    }
    let held = root.held
        || agent.child_tracking.completion_wakes_root()
            && agent.child_tracking.child_stop() == Some(event.event.as_str())
            && completion_holds_root(
                root.own_phase,
                root.children.get(child_key).copied(),
                phase,
                &aggregated,
            );
    let mut status = root.status.clone();
    status.phase = aggregate_phase(root.own_phase, &aggregated, held);
    status.activity = child_activity(
        &root.status.activity,
        signals.details,
        Transition {
            before: Some(root.status.phase),
            after: status.phase,
        },
        &signals.traits,
        subagent_count(
            agent.subagent_source,
            &aggregated,
            Some(&root.status.activity),
            &signals.traits,
        ),
    );
    if same_process(event.process.as_ref(), root.status.process.as_ref()) {
        status.terminal.clone_from(&event.terminal);
        status.tmux.clone_from(&event.tmux);
        status.git.clone_from(&event.git);
        status.remote_host.clone_from(&event.remote_host);
    }
    let visible = status != root.status;
    if !visible && stored_children == root.children && held == root.held {
        return None;
    }
    Some(ChildUpdate {
        stored: StoredStatus {
            status: child_labelled(&status, event),
            own_phase: root.own_phase,
            move_seq: root.move_seq,
            children: stored_children,
            held,
            parallel: root.parallel,
            retired: root.retired,
            retained: root.holds_retention(),
            awaiting_user_tool_use_id: root.awaiting_user_tool_use_id.clone(),
        },
        visible,
    })
}

fn annotated(stored: &StoredStatus, details: &Details, traits: &EventTraits) -> StoredStatus {
    merge_details(
        stored,
        details,
        &EventTraits {
            turn_start: false,
            ..traits.clone()
        },
    )
}

fn merge_details(stored: &StoredStatus, details: &Details, traits: &EventTraits) -> StoredStatus {
    let mut status = stored.status.clone();
    status.session = merged_session(
        &status.session,
        Some(&stored.status.session),
        details,
        traits,
    );
    status.activity = merged_activity(
        Some(&stored.status.activity),
        details,
        traits,
        Transition::steady(stored.own_phase),
        Transition::steady(stored.status.phase),
        subagent_count(
            profile(status.agent).subagent_source,
            &stored.children,
            Some(&stored.status.activity),
            traits,
        ),
    );
    StoredStatus {
        status,
        ..stored.clone()
    }
}

fn recorded_details(
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    earlier_session: Option<&SessionIdentity>,
    own_phase: Phase,
    children: &Children,
    from_child: bool,
    signals: &IngestSignals<'_>,
) -> (SessionIdentity, Activity) {
    let earlier_activity = previous.map(|stored| &stored.status.activity);
    let subagents = subagent_count(
        profile(event.agent).subagent_source,
        children,
        earlier_activity,
        &signals.traits,
    );
    let aggregate = Transition {
        before: previous.map(|stored| stored.status.phase),
        after: event.phase,
    };
    if from_child {
        return (
            kept_session(&event.session, earlier_session),
            child_activity(
                &earlier_activity.cloned().unwrap_or_default(),
                signals.details,
                aggregate,
                &signals.traits,
                subagents,
            ),
        );
    }
    (
        merged_session(
            &event.session,
            earlier_session,
            signals.details,
            &signals.traits,
        ),
        merged_activity(
            earlier_activity,
            signals.details,
            &signals.traits,
            Transition {
                before: previous.map(|stored| stored.own_phase),
                after: own_phase,
            },
            aggregate,
            subagents,
        ),
    )
}

fn earlier_session(
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    records: &[(PathBuf, StoredStatus)],
    parallel: bool,
) -> Option<SessionIdentity> {
    match previous {
        Some(stored) => Some(stored.status.session.clone()),
        None if parallel => None,
        None => superseded_session(event, records),
    }
}

fn recency_key(event: &StatusEvent) -> (Option<Timestamp>, Option<(&str, u64)>, &str) {
    (
        Timestamp::parse(&event.observed_at),
        event
            .revision
            .as_ref()
            .map(|revision| (revision.ledger_id(), revision.sequence())),
        event.binding_id.as_str(),
    )
}

// After `/clear` the new conversation runs on the same model and settings, under a new title.
fn superseded_session(
    event: &StatusEvent,
    records: &[(PathBuf, StoredStatus)],
) -> Option<SessionIdentity> {
    records
        .iter()
        .map(|(_, stored)| stored)
        .filter(|stored| !stored.parallel && is_superseded_record(event, &stored.status))
        .max_by(|a, b| recency_key(&a.status).cmp(&recency_key(&b.status)))
        .map(|stored| SessionIdentity {
            title: None,
            ..stored.status.session.clone()
        })
}

// Same-process candidate wins; otherwise the most recently observed one does.
fn best_root<'a>(
    candidates: impl Iterator<Item = &'a StoredStatus>,
    process: Option<&ProcessIdentity>,
) -> Option<&'a StoredStatus> {
    candidates.max_by(|a, b| {
        let a_in = same_process(a.status.process.as_ref(), process);
        let b_in = same_process(b.status.process.as_ref(), process);
        (a_in, recency_key(&a.status)).cmp(&(b_in, recency_key(&b.status)))
    })
}

// The parent is a running root, or already a child of one (grandchild spawn).
fn find_spawn_root<'a>(
    records: &'a [(PathBuf, StoredStatus)],
    event: &StatusEvent,
    parent_session_id: &str,
) -> Option<&'a StoredStatus> {
    let parent_key = child_key(parent_session_id);
    best_root(
        records.iter().map(|(_, stored)| stored).filter(|stored| {
            stored.status.agent == event.agent
                && !stored.retired
                && ((stored.status.session.id == parent_session_id && stored.status.running)
                    || stored.children.contains_key(&parent_key))
        }),
        event.process.as_ref(),
    )
}

// Includes retired roots so a late child event is ignored.
fn find_linked_root<'a>(
    records: &'a [(PathBuf, StoredStatus)],
    event: &StatusEvent,
    child_key: &str,
) -> Option<&'a StoredStatus> {
    best_root(
        records.iter().map(|(_, stored)| stored).filter(|stored| {
            stored.status.agent == event.agent && stored.children.contains_key(child_key)
        }),
        event.process.as_ref(),
    )
}

fn rootless_child(
    event: &StatusEvent,
    claim: &ChildClaim,
    child: ChildEvent<'_>,
) -> Option<(Phase, Children)> {
    let ChildClaim::Agent { child_key, .. } = claim else {
        return None;
    };
    let agent = profile(event.agent);
    let child_stop = agent.child_tracking.child_stop()?;
    let phase = child_phase(child_stop, child);
    // A waits-only agent's rootless non-permission child event reports through its own
    // record: returning None lets ingest treat it as that record's own root event.
    let create = agent.subagent_source.tracks_child_entries();
    Some((
        Phase::Idle,
        with_child(&Children::new(), child_key, phase, create)?,
    ))
}

fn resolve_root_own_phase(
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    signals: &IngestSignals<'_>,
) -> Phase {
    if signals.traits.preserve_permission
        && event.running
        && previous.is_some_and(|stored| stored.own_phase == Phase::Permission)
    {
        Phase::Permission
    } else if matches!(
        signals.context,
        SessionContext::Selected
            | SessionContext::SelectedParallel
            | SessionContext::StartedParallel
    ) && crate::agents::profile(event.agent).retains_phase_on_selection
        && let Some(previous) = previous
    {
        previous.own_phase
    } else if matches!(signals.context, SessionContext::Relocated(_))
        && let Some(previous) = previous.filter(|stored| !stored.retired)
    {
        previous.own_phase
    } else {
        event.phase
    }
}

fn root_children(
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    signals: &IngestSignals<'_>,
) -> Children {
    let Some(previous) = previous else {
        return Children::new();
    };
    if signals.clears_children {
        Children::new()
    } else if !event.running
        || profile(event.agent).child_tracking.root_interrupt() == Some(event.event.as_str())
    {
        all_idle(&previous.children)
    } else {
        let liveness = signals.traits.child_liveness.as_ref();
        previous
            .children
            .iter()
            .map(|(key, phase)| {
                let phase = if liveness.is_some_and(|liveness| liveness.shows_gone(key)) {
                    Phase::Idle
                } else {
                    *phase
                };
                (key.clone(), phase)
            })
            .collect()
    }
}

fn matches_session_location(
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    signals: &IngestSignals<'_>,
) -> bool {
    match signals.context {
        SessionContext::Relocated(seq) => previous
            .and_then(|stored| stored.move_seq)
            .is_none_or(|current| seq > current),
        SessionContext::Withdrawn => previous.is_some_and(|stored| {
            !stored.retired && stored.status.session.cwd == event.session.cwd
        }),
        _ => {
            signals.traits.scope != HookScope::OpenCodeServer
                || previous.is_none_or(|stored| {
                    stored.move_seq.is_none() || stored.status.session.cwd == event.session.cwd
                })
        }
    }
}

fn session_disposition(
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    context: SessionContext,
) -> SessionDisposition {
    let resume = matches!(
        context,
        SessionContext::Selected | SessionContext::SelectedParallel
    );
    if previous.is_some_and(|stored| stored.retired && !stored.is_withdrawn()) && !resume {
        return SessionDisposition::Ignore;
    }
    let parallel = matches!(
        context,
        SessionContext::SelectedParallel | SessionContext::Relocated(_) | SessionContext::Withdrawn
    ) || !resume
        && (previous.is_some_and(|stored| stored.parallel)
            || (previous.is_none() && matches!(context, SessionContext::Background))
            || matches!(
                context,
                SessionContext::Parallel | SessionContext::StartedParallel
            ));
    SessionDisposition::Store(if parallel {
        StoreMode::Parallel
    } else {
        StoreMode::Exclusive {
            retire_superseded: !matches!(context, SessionContext::Background)
                && event.running
                && event.process.is_some(),
        }
    })
}

fn cap_health_problems(problems: &mut Vec<HealthProblem>) {
    let mut sink_excess = problems
        .iter()
        .filter(|p| p.is_sink_failure())
        .count()
        .saturating_sub(MAX_HEALTH_PROBLEMS);
    let mut non_sink_excess = problems
        .iter()
        .filter(|p| !p.is_sink_failure())
        .count()
        .saturating_sub(MAX_HEALTH_PROBLEMS);
    if sink_excess == 0 && non_sink_excess == 0 {
        return;
    }
    problems.retain(|p| {
        let excess = if p.is_sink_failure() {
            &mut sink_excess
        } else {
            &mut non_sink_excess
        };
        if *excess > 0 {
            *excess -= 1;
            false
        } else {
            true
        }
    });
}

pub(crate) struct SessionsEnvelope {
    pub sessions: Vec<StatusEvent>,
    pub problems: Vec<HealthProblem>,
}

struct PrecheckedLiveness<'a, L: ProcessLiveness + ?Sized> {
    inner: &'a L,
    checked: HashMap<u32, Vec<(String, String, bool)>>,
}

impl<'a, L: ProcessLiveness + ?Sized> PrecheckedLiveness<'a, L> {
    fn new<'b>(inner: &'a L, identities: impl IntoIterator<Item = &'b ProcessIdentity>) -> Self {
        let identities: Vec<&'b ProcessIdentity> = identities.into_iter().collect();
        if identities.is_empty() {
            return Self {
                inner,
                checked: HashMap::new(),
            };
        }
        let results = inner.processes_alive(&identities);
        let mut checked: HashMap<u32, Vec<(String, String, bool)>> =
            HashMap::with_capacity(identities.len());
        for (identity, alive) in identities.into_iter().zip(results) {
            let entries = checked.entry(identity.pid).or_default();
            if let Some((_, _, existing)) = entries.iter_mut().find(|(started_at, host, _)| {
                started_at == &identity.started_at && host == &identity.host
            }) {
                *existing = alive;
            } else {
                entries.push((identity.started_at.clone(), identity.host.clone(), alive));
            }
        }
        Self { inner, checked }
    }
}

impl<L: ProcessLiveness + ?Sized> ProcessLiveness for PrecheckedLiveness<'_, L> {
    fn process_is_alive(&self, identity: &ProcessIdentity) -> bool {
        self.checked
            .get(&identity.pid)
            .and_then(|entries| {
                entries.iter().find_map(|(started_at, host, alive)| {
                    (started_at.as_str() == identity.started_at.as_str()
                        && host.as_str() == identity.host.as_str())
                    .then_some(*alive)
                })
            })
            .unwrap_or_else(|| self.inner.process_is_alive(identity))
    }
}

fn is_live(event: &StatusEvent, liveness: &(impl ProcessLiveness + ?Sized)) -> bool {
    event
        .process
        .as_ref()
        .is_some_and(|identity| liveness.process_is_alive(identity))
}

fn read_stored(path: &Path) -> Option<StoredStatus> {
    let bytes = fs::read(path).ok()?;
    serde_json::from_slice::<StoredStatusWire>(&bytes)
        .ok()
        .map(StoredStatus::from)
}

fn removal_problem(path: &Path, error: &io::Error) -> String {
    format!("failed to remove status record {}: {error}", path.display())
}

fn ended_status(stored: StoredStatus) -> Option<StatusEvent> {
    (stored.status.process.is_some() && !stored.retired).then_some(stored.status)
}

fn remove_record(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn same_process(a: Option<&ProcessIdentity>, b: Option<&ProcessIdentity>) -> bool {
    a.zip(b).is_some_and(|(a, b)| a.is_same_process(b))
}

fn is_same_session_in_process(a: &StatusEvent, b: &StatusEvent) -> bool {
    a.agent == b.agent
        && a.session.id == b.session.id
        && a.remote_host == b.remote_host
        && same_process(a.process.as_ref(), b.process.as_ref())
}

fn is_superseded_record(current: &StatusEvent, previous: &StatusEvent) -> bool {
    let pane = current.tmux.as_ref().and_then(|tmux| tmux.pane.as_deref());
    // Attaching or detaching tmux changes the reported terminal within one process.
    previous.agent == current.agent
        && previous.session.id != current.session.id
        && same_process(previous.process.as_ref(), current.process.as_ref())
        && previous.tmux.as_ref().and_then(|tmux| tmux.pane.as_deref()) == pane
        && (pane.is_some() || previous.terminal == current.terminal)
        && previous.remote_host == current.remote_host
}

// The binding hashes the hostname, which macOS renames as networks change; a session keeps
// the binding it already has so consumers never see it re-keyed.
fn binding_before_host_rename<'a>(
    event: &StatusEvent,
    records: &'a [(PathBuf, StoredStatus)],
) -> Option<&'a StatusEvent> {
    if records
        .iter()
        .any(|(_, stored)| stored.status.binding_id == event.binding_id)
    {
        return None;
    }
    records
        .iter()
        .map(|(_, stored)| &stored.status)
        .filter(|status| is_same_session_in_process(event, status))
        .max_by(|a, b| recency_key(a).cmp(&recency_key(b)))
}

fn is_dead(event: &StatusEvent, liveness: &(impl ProcessLiveness + ?Sized)) -> bool {
    event
        .process
        .as_ref()
        .is_some_and(|identity| !liveness.process_is_alive(identity))
}

fn is_sweepable(
    stored: &StoredStatus,
    liveness: &(impl ProcessLiveness + ?Sized),
    now: Timestamp,
) -> bool {
    let event = &stored.status;
    if is_dead(event, liveness) {
        return true;
    }
    // A verified-live process outranks its own timestamp: a backward clock step or a corrupt
    // observedAt must not delete the record and announce the session as gone.
    let Some(observed) = Timestamp::parse(&event.observed_at) else {
        return event.process.is_none();
    };
    let age = now.seconds_since(observed);
    event.process.is_none() && (observed > now || age > UNVERIFIABLE_RECORD_TTL_SECS)
        || stored.parallel && !stored.holds_retention() && age > SHARED_RECORD_TTL_SECS
}

// Only a different session of the same agent and process generation supersedes retention.
fn supersedes_retention(root: &StatusEvent, stored: &StoredStatus) -> bool {
    stored.holds_retention()
        && stored.status.agent == root.agent
        && stored.status.session.id != root.session.id
        && same_process(stored.status.process.as_ref(), root.process.as_ref())
}

// A failed write keeps the record retained, as on disk, and reports the problem.
fn withdraw_retention(
    root: &StatusEvent,
    records: Vec<(PathBuf, StoredStatus)>,
    mut problems: Vec<String>,
) -> (Vec<(PathBuf, StoredStatus)>, Vec<String>) {
    let records = records
        .into_iter()
        .map(|(path, stored)| {
            if !supersedes_retention(root, &stored) {
                return (path, stored);
            }
            let withdrawn = StoredStatus {
                retained: false,
                ..stored.clone()
            };
            match withdrawn.write(&path) {
                Ok(()) => (path, withdrawn),
                Err(e) => {
                    problems.push(format!(
                        "failed to withdraw retention from status record {}: {e}",
                        path.display()
                    ));
                    (path, stored)
                }
            }
        })
        .collect();
    (records, problems)
}

// A live, local, parallel root of an agent whose hooks name their own sessions.
fn retention_refusal(
    stored: &StoredStatus,
    binding_id: &str,
    liveness: &(impl ProcessLiveness + ?Sized),
) -> Option<&'static str> {
    let event = &stored.status;
    if event.binding_id != binding_id {
        Some("its record names another binding")
    } else if stored.retired || !event.running {
        Some("the binding has ended")
    } else if !stored.parallel || !matches!(event.agent, Agent::Codex | Agent::Antigravity) {
        Some("only parallel Codex and Antigravity roots can be retained")
    } else if profile(event.agent)
        .child_tracking
        .is_child_event(&event.event)
    {
        Some("its record was started by child activity, not a root")
    } else if event.remote_host.is_some() {
        Some("its hook ran over SSH, so its record names a remote host")
    } else if !is_live(event, liveness) {
        Some("its process is not verifiably alive")
    } else {
        None
    }
}

fn prompt_time_key(agent: Agent, session_id: &str, remote_host: Option<&str>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(agent.as_str().as_bytes());
    hasher.update(b"\0");
    hasher.update(session_id.as_bytes());
    hasher.update(b"\0");
    if let Some(remote) = remote_host {
        hasher.update(remote.as_bytes());
    }
    let digest = hasher.finalize();
    digest
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

fn read_prompt_times(path: &Path) -> io::Result<Option<PromptTimeMap>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(io::Error::new(
                e.kind(),
                format!(
                    "failed to read prompt-time metadata {}: {e}",
                    path.display()
                ),
            ));
        }
    };
    if !metadata.is_file() || metadata.len() > MAX_PROMPT_TIMES_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "failed to parse prompt-time metadata {}: expected a small regular file",
                path.display()
            ),
        ));
    }
    let mut bytes = Vec::new();
    let file = File::open(path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "failed to read prompt-time metadata {}: {e}",
                path.display()
            ),
        )
    })?;
    let opened = file.metadata().map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "failed to read prompt-time metadata {}: {e}",
                path.display()
            ),
        )
    })?;
    if !opened.is_file() || opened.len() > MAX_PROMPT_TIMES_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "failed to parse prompt-time metadata {}: expected a small regular file",
                path.display()
            ),
        ));
    }
    file.take(MAX_PROMPT_TIMES_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "failed to read prompt-time metadata {}: {e}",
                    path.display()
                ),
            )
        })?;
    if bytes.len() as u64 > MAX_PROMPT_TIMES_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "failed to parse prompt-time metadata {}: exceeds the size limit",
                path.display()
            ),
        ));
    }
    serde_json::from_slice(&bytes).map(Some).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "failed to parse prompt-time metadata {}: {e}",
                path.display()
            ),
        )
    })
}

fn prune_prompt_times(map: &mut PromptTimeMap, now: Timestamp) {
    map.retain(|_, entry| entry.is_fresh(now));
    while map.len() > MAX_PROMPT_TIMES {
        let Some(oldest_key) = map
            .iter()
            .min_by(|(a_key, a), (b_key, b)| {
                (a.updated_at, a.prompt_at, a_key.as_str()).cmp(&(
                    b.updated_at,
                    b.prompt_at,
                    b_key.as_str(),
                ))
            })
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        map.remove(&oldest_key);
    }
}

fn same_conversation_prompt_time(
    event: &StatusEvent,
    records: &[(PathBuf, StoredStatus)],
) -> Option<Timestamp> {
    records
        .iter()
        .filter(|(_, stored)| {
            stored.status.agent == event.agent
                && stored.status.session.id == event.session.id
                && stored.status.remote_host == event.remote_host
        })
        .filter_map(|(_, stored)| stored.status.last_prompt_at.as_deref())
        .filter_map(Timestamp::parse)
        .max()
}

fn persist_prompt_times_with(
    path: &Path,
    map: &PromptTimeMap,
    had_existing: bool,
    write: impl FnOnce(&Path, &PromptTimeMap) -> io::Result<()>,
    problems: &mut Vec<String>,
) {
    if let Err(e) = write(path, map) {
        problems.push(format!(
            "failed to write prompt-time metadata {}: {e}",
            path.display()
        ));
        if had_existing && let Err(inv_err) = remove_record(path) {
            problems.push(format!(
                "failed to invalidate stale prompt-time metadata {}: {inv_err}",
                path.display()
            ));
        }
    }
}

fn resolve_awaiting_user(
    event: &StatusEvent,
    previous: Option<&StoredStatus>,
    from_child: bool,
    signals: &IngestSignals<'_>,
) -> (bool, Option<String>) {
    if event.agent != Agent::Codex || from_child || !event.running {
        return (false, None);
    }
    if matches!(signals.claim, ChildClaim::Root) && signals.child.awaiting_user {
        return (true, signals.awaiting_user_tool_use_id.clone());
    }
    let active_previous = previous.filter(|stored| !stored.retired && stored.status.awaiting_user);
    if matches!(signals.claim, ChildClaim::Root) {
        if signals.clears_children {
            return (false, None);
        }
        match &signals.resolves_user_wait {
            UserWaitResolution::Force => return (false, None),
            UserWaitResolution::ToolUse { tool_use_id } => {
                let Some(prev) = active_previous else {
                    return (false, None);
                };
                let matches_open = match (
                    prev.awaiting_user_tool_use_id.as_deref(),
                    tool_use_id.as_deref(),
                ) {
                    (Some(open_id), Some(post_id)) => open_id == post_id,
                    (Some(_), None) => false,
                    (None, _) => true,
                };
                return if matches_open {
                    (false, None)
                } else {
                    (true, prev.awaiting_user_tool_use_id.clone())
                };
            }
            UserWaitResolution::None => {}
        }
    }
    active_previous.map_or((false, None), |stored| {
        (true, stored.awaiting_user_tool_use_id.clone())
    })
}

fn shares_generation(stored: &StoredStatus, other: &StoredStatus) -> bool {
    !other.retired
        && other.status.agent == stored.status.agent
        && same_process(
            stored.status.process.as_ref(),
            other.status.process.as_ref(),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::details::Field;
    use serde_json::{Value, json};

    fn attach_signals(details: &Details) -> IngestSignals<'_> {
        IngestSignals {
            context: SessionContext::Foreground,
            claim: ChildClaim::Root,
            child: ChildEvent {
                event: "",
                mapped: Phase::Working,
                running: true,
                awaiting_user: false,
            },
            awaiting_user_tool_use_id: None,
            resolves_user_wait: UserWaitResolution::None,
            clears_children: false,
            details,
            traits: EventTraits::default(),
        }
    }

    fn legacy_record() -> Value {
        json!({
            "protocol": 1,
            "bindingId": "0".repeat(64),
            "agent": "codex",
            "event": "PreToolUse",
            "phase": "working",
            "running": true,
            "observedAt": "2026-10-08T00:00:00Z",
            "session": {"id": "a", "cwd": "/tmp", "transcriptPath": null},
            "process": null,
            "terminal": null,
            "tmux": null,
            "git": null,
            "remoteHost": null,
            "parallel": false
        })
    }

    fn written(stored: &StoredStatus, name: &str) -> Value {
        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().join(format!("{name}.json"));
        stored.write(&path).unwrap();
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap()
    }

    #[test]
    fn kilo_legacy_records_and_roundtrips_keep_parallel_roots() {
        let mut record = legacy_record();
        record["agent"] = json!("kilo");
        record.as_object_mut().unwrap().remove("parallel");
        let stored =
            StoredStatus::from(serde_json::from_value::<StoredStatusWire>(record).unwrap());
        assert!(stored.parallel);
        let reread = StoredStatus::from(
            serde_json::from_value::<StoredStatusWire>(written(&stored, "kilo")).unwrap(),
        );
        assert!(reread.parallel);
        assert_eq!(reread.own_phase, Phase::Working);
    }

    #[test]
    fn legacy_records_resolve_own_phase_from_their_phase() {
        let stored = StoredStatus::from(
            serde_json::from_value::<StoredStatusWire>(legacy_record()).unwrap(),
        );
        assert_eq!(stored.own_phase, Phase::Working);
        assert_eq!(stored.children, Children::new());
        assert!(!stored.held);
    }

    #[test]
    fn records_write_own_phase_and_omit_empty_children() {
        let stored = StoredStatus::from(
            serde_json::from_value::<StoredStatusWire>(legacy_record()).unwrap(),
        );
        let empty = written(&stored, "empty");
        assert_eq!(empty["ownPhase"], "working");
        assert!(empty.get("children").is_none());
        assert!(empty.get("held").is_none());

        let held = written(
            &StoredStatus {
                held: true,
                ..stored.clone()
            },
            "held",
        );
        assert_eq!(held["held"], true);

        let key = crate::children::child_key("worker");
        let with_child = StoredStatus {
            children: Children::from([(key.clone(), Phase::Working)]),
            ..stored
        };
        let value = written(&with_child, "child");
        assert_eq!(value["ownPhase"], "working");
        assert_eq!(value["children"], json!({ key.as_str(): "working" }));
        assert_eq!(key.len(), 16);
    }

    fn candidate_root(pid: u32, observed_at: &str) -> StoredStatus {
        let mut record = legacy_record();
        record["session"]["id"] = json!("p");
        record["observedAt"] = json!(observed_at);
        record["process"] = json!({"pid": pid, "startedAt": "2026-10-08T00:00:00Z", "host": "h"});
        StoredStatus::from(serde_json::from_value::<StoredStatusWire>(record).unwrap())
    }

    fn root_event(session_id: &str, pid: u32) -> StatusEvent {
        let mut value = legacy_record();
        value["session"]["id"] = json!(session_id);
        value["process"] = json!({"pid": pid, "startedAt": "2026-10-08T00:00:00Z", "host": "h"});
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn only_a_different_session_on_the_same_generation_supersedes_retention() {
        let retained = StoredStatus {
            retained: true,
            ..candidate_root(7, "2026-10-08T00:00:00Z")
        };
        assert!(supersedes_retention(&root_event("c", 7), &retained));
        assert!(!supersedes_retention(&root_event("p", 7), &retained));
        assert!(!supersedes_retention(&root_event("c", 8), &retained));
        let mut other_agent = root_event("c", 7);
        other_agent.agent = Agent::Antigravity;
        assert!(!supersedes_retention(&other_agent, &retained));
        let ended = StoredStatus {
            retired: true,
            ..retained
        };
        assert!(!supersedes_retention(&root_event("c", 7), &ended));
        let unretained = candidate_root(7, "2026-10-08T00:00:00Z");
        assert!(!supersedes_retention(&root_event("c", 7), &unretained));
    }

    #[test]
    fn a_failed_withdrawal_keeps_the_record_retained_and_reports_it() {
        let fixture = tempfile::tempdir().unwrap();
        let blocked = fixture.path().join("missing/record.json");
        let retained = StoredStatus {
            retained: true,
            ..candidate_root(7, "2026-10-08T00:00:00Z")
        };
        let (records, problems) = withdraw_retention(
            &root_event("c", 7),
            vec![(blocked.clone(), retained)],
            Vec::new(),
        );
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, blocked);
        assert!(records[0].1.retained);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].starts_with("failed to withdraw retention from status record"));
    }

    #[test]
    fn spawned_children_prefer_the_parent_in_their_own_process() {
        let elsewhere = candidate_root(1, "2026-10-08T00:00:05Z");
        let same_process = candidate_root(2, "2026-10-08T00:00:00Z");
        let records = vec![
            (PathBuf::from("elsewhere"), elsewhere),
            (PathBuf::from("same-process"), same_process),
        ];
        let mut event_value = legacy_record();
        event_value["session"]["id"] = json!("c");
        event_value["process"] =
            json!({"pid": 2, "startedAt": "2026-10-08T00:00:00Z", "host": "h"});
        let event: StatusEvent = serde_json::from_value(event_value).unwrap();

        let found = find_spawn_root(&records, &event, "p").unwrap();
        assert_eq!(found.status.process.as_ref().unwrap().pid, 2);
    }

    #[test]
    fn spawned_children_find_their_parent_across_a_host_rename() {
        let elsewhere = candidate_root(1, "2026-10-08T00:00:05Z");
        let same_process = candidate_root(2, "2026-10-08T00:00:00Z");
        let records = vec![
            (PathBuf::from("elsewhere"), elsewhere),
            (PathBuf::from("same-process"), same_process),
        ];
        let mut event_value = legacy_record();
        event_value["session"]["id"] = json!("c");
        event_value["process"] =
            json!({"pid": 2, "startedAt": "2026-10-08T00:00:00Z", "host": "renamed"});
        let event: StatusEvent = serde_json::from_value(event_value).unwrap();

        let found = find_spawn_root(&records, &event, "p").unwrap();
        assert_eq!(found.status.process.as_ref().unwrap().pid, 2);
    }

    #[test]
    fn child_events_from_a_renamed_host_refresh_the_root_terminal() {
        let root = candidate_root(2, "2026-10-08T00:00:00Z");
        let mut event_value = legacy_record();
        event_value["process"] =
            json!({"pid": 2, "startedAt": "2026-10-08T00:00:00Z", "host": "renamed"});
        event_value["terminal"] = json!({
            "sessionId": "w1t0p0:moved",
            "terminalType": "iterm2",
            "kittyListenOn": null,
            "kittyPid": null
        });
        let event: StatusEvent = serde_json::from_value(event_value).unwrap();

        let details = Details::default();
        let update = attach_child(
            &root,
            &event,
            "k",
            Phase::Working,
            true,
            &attach_signals(&details),
        )
        .unwrap();
        let terminal = update.stored.status.terminal.unwrap();
        assert_eq!(terminal.session_id.as_deref(), Some("w1t0p0:moved"));
    }

    #[test]
    fn spawned_children_fall_back_to_the_most_recently_observed_candidate() {
        let older = candidate_root(1, "2026-10-08T00:00:00Z");
        let newer = candidate_root(2, "2026-10-08T00:00:05Z");
        let records = vec![
            (PathBuf::from("older"), older),
            (PathBuf::from("newer"), newer),
        ];
        let mut event_value = legacy_record();
        event_value["session"]["id"] = json!("c");
        event_value["process"] =
            json!({"pid": 3, "startedAt": "2026-10-08T00:00:00Z", "host": "h"});
        let event: StatusEvent = serde_json::from_value(event_value).unwrap();

        let found = find_spawn_root(&records, &event, "p").unwrap();
        assert_eq!(found.status.process.as_ref().unwrap().pid, 2);
    }

    #[test]
    fn children_without_a_known_process_keep_the_root_terminal() {
        let mut record = legacy_record();
        record["terminal"] = json!({
            "sessionId": "w1t0p0:root",
            "terminalType": "iterm2",
            "kittyListenOn": null,
            "kittyPid": null
        });
        let root = StoredStatus::from(serde_json::from_value::<StoredStatusWire>(record).unwrap());
        let mut event_value = legacy_record();
        event_value["session"]["id"] = json!("c");
        event_value["terminal"] = json!({
            "sessionId": "w1t0p0:elsewhere",
            "terminalType": "iterm2",
            "kittyListenOn": null,
            "kittyPid": null
        });
        let event: StatusEvent = serde_json::from_value(event_value).unwrap();

        let details = Details::default();
        let update = attach_child(
            &root,
            &event,
            "k",
            Phase::Permission,
            true,
            &attach_signals(&details),
        )
        .unwrap();
        assert_eq!(
            update.stored.status.terminal.unwrap().session_id.as_deref(),
            Some("w1t0p0:root")
        );
        assert_eq!(update.stored.status.phase, Phase::Permission);
    }

    #[test]
    fn an_annotation_keeps_the_hold_children_and_phase() {
        let mut stored = candidate_root(2, "2026-10-08T00:00:00Z");
        stored.own_phase = Phase::Idle;
        stored.held = true;
        stored.children = Children::from([("k".to_string(), Phase::Idle)]);
        stored.status.phase = Phase::Working;
        stored.status.activity.tool = Some("Bash".into());

        let annotated = annotated(
            &stored,
            &Details {
                model: Field::Set("opus".into()),
                ..Details::default()
            },
            &EventTraits {
                kind: DetailKind::Annotation,
                turn_start: true,
                ..EventTraits::default()
            },
        );
        assert!(annotated.held);
        assert_eq!(annotated.own_phase, Phase::Idle);
        assert_eq!(annotated.children, stored.children);
        assert_eq!(annotated.status.phase, Phase::Working);
        assert_eq!(annotated.status.event, stored.status.event);
        assert_eq!(annotated.status.session.model.as_deref(), Some("opus"));
        assert_eq!(annotated.status.activity.tool.as_deref(), Some("Bash"));
        assert_eq!(
            annotated.status.activity.turns,
            stored.status.activity.turns
        );
    }

    #[test]
    fn records_without_details_load_with_empty_details() {
        let stored = StoredStatus::from(
            serde_json::from_value::<StoredStatusWire>(legacy_record()).unwrap(),
        );
        assert_eq!(stored.status.activity, Activity::default());
        assert_eq!(stored.status.session.model, None);
    }

    #[test]
    fn records_from_before_turns_load_with_zero_turns() {
        let mut record = legacy_record();
        record["activity"] = json!({"tool": "Bash", "subagents": 1});
        let stored =
            StoredStatus::from(serde_json::from_value::<StoredStatusWire>(record).unwrap());
        assert_eq!(stored.status.activity.turns, 0);
        assert_eq!(stored.status.activity.subagents, 1);
    }

    #[test]
    fn records_from_before_background_reporting_load_with_unknown_activity() {
        let mut record = legacy_record();
        record["activity"] =
            json!({"tool": "Bash", "problem": "interrupted", "subagents": 1, "turns": 2});
        let stored =
            StoredStatus::from(serde_json::from_value::<StoredStatusWire>(record).unwrap());
        assert_eq!(stored.status.activity.tool.as_deref(), Some("Bash"));
        assert_eq!(stored.status.activity.turns, 2);
        assert_eq!(stored.status.activity.background_tasks, None);
        assert_eq!(stored.status.activity.scheduled_wakeups, None);
        assert_eq!(stored.status.activity.background_task_ids, None);
        assert_eq!(stored.status.activity.scheduled_wakeup_ids, None);
    }

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("hls-state-{label}-{}-{n}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn sink_and_session_health_problems_have_independent_caps() {
        let dir = TempDir::new("health-caps");
        let store = StatusStore::open(&dir.0).unwrap();

        store
            .record_health(HealthProblem::new(
                HealthKind::Ingest {
                    agent: None,
                    event: None,
                    failure: None,
                },
                "ingest-fault",
            ))
            .unwrap();
        let sink_burst = (0..=MAX_HEALTH_PROBLEMS).map(|i| {
            HealthProblem::new(
                if i % 2 == 0 {
                    HealthKind::SinkFanout
                } else {
                    HealthKind::Sink {
                        consumer: "push".into(),
                    }
                },
                format!("sink-{i:02}"),
            )
        });
        store.record_health_many(sink_burst).unwrap();

        let after_sink_burst = store.health_problems().unwrap();
        assert_eq!(after_sink_burst.len(), MAX_HEALTH_PROBLEMS + 1);
        assert_eq!(
            after_sink_burst[0].kind,
            HealthKind::Ingest {
                agent: None,
                event: None,
                failure: None,
            }
        );
        assert_eq!(after_sink_burst[0].message, "ingest-fault");
        assert_eq!(after_sink_burst[1].message, "sink-01");
        assert_eq!(
            after_sink_burst.last().unwrap().message,
            format!("sink-{MAX_HEALTH_PROBLEMS:02}")
        );

        let session_burst = (0..=MAX_HEALTH_PROBLEMS).map(|i| {
            HealthProblem::new(
                if i % 2 == 0 {
                    HealthKind::Ingest {
                        agent: None,
                        event: None,
                        failure: None,
                    }
                } else {
                    HealthKind::Sweep
                },
                format!("session-{i:02}"),
            )
        });
        store.record_health_many(session_burst).unwrap();

        let after_session_burst = store.health_problems().unwrap();
        let sink_entries: Vec<&str> = after_session_burst
            .iter()
            .filter(|p| p.is_sink_failure())
            .map(|p| p.message.as_str())
            .collect();
        let non_sink_entries: Vec<&str> = after_session_burst
            .iter()
            .filter(|p| !p.is_sink_failure())
            .map(|p| p.message.as_str())
            .collect();
        assert_eq!(sink_entries.len(), MAX_HEALTH_PROBLEMS);
        assert_eq!(non_sink_entries.len(), MAX_HEALTH_PROBLEMS);
        assert_eq!(sink_entries[0], "sink-01");
        assert_eq!(non_sink_entries[0], "session-01");
        assert_eq!(
            non_sink_entries.last().unwrap(),
            &format!("session-{MAX_HEALTH_PROBLEMS:02}")
        );
    }

    #[test]
    fn ingest_health_kind_provenance_is_typed_and_optional() {
        let plain = serde_json::to_value(HealthKind::Ingest {
            agent: None,
            event: None,
            failure: None,
        })
        .unwrap();
        assert_eq!(plain, serde_json::json!({ "type": "ingest" }));

        let identified = serde_json::to_value(HealthKind::Ingest {
            agent: Some(Agent::Claude),
            event: Some("SessionStart".into()),
            failure: None,
        })
        .unwrap();
        assert_eq!(
            identified,
            serde_json::json!({ "type": "ingest", "agent": "claude", "event": "SessionStart" })
        );

        let legacy: HealthKind =
            serde_json::from_value(serde_json::json!({ "type": "ingest" })).unwrap();
        assert_eq!(
            legacy,
            HealthKind::Ingest {
                agent: None,
                event: None,
                failure: None,
            }
        );
        assert!(
            HealthProblem::new(legacy, "legacy").is_ingest_failure(),
            "a legacy ingest record must stay an ingest failure"
        );
        let round_tripped: HealthKind = serde_json::from_value(identified).unwrap();
        assert_eq!(
            round_tripped,
            HealthKind::Ingest {
                agent: Some(Agent::Claude),
                event: Some("SessionStart".into()),
                failure: None,
            }
        );
    }

    #[test]
    fn untracked_or_over_capacity_child_events_do_not_mutate_the_root() {
        let mut root = candidate_root(2, "2026-10-08T00:00:00Z");
        root.own_phase = Phase::Idle;
        root.status.phase = Phase::Idle;
        root.status.activity.tool = None;

        let mut child_event = root_event("p", 2);
        child_event.event = "PreToolUse".into();
        child_event.terminal = Some(crate::protocol::TerminalIdentity {
            session_id: Some("w1t0p0:child".into()),
            terminal_type: Some("iterm2".into()),
            kitty_listen_on: None,
            kitty_pid: None,
        });
        let details = Details {
            tool: Field::Set("Bash".into()),
            ..Details::default()
        };

        // Untracked non-permission child event must be ignored without leaking tool or env.
        assert!(
            attach_child(
                &root,
                &child_event,
                "unknown",
                Phase::Working,
                false,
                &attach_signals(&details),
            )
            .is_none()
        );

        // At capacity with all children non-idle, a 65th child must also be ignored cleanly.
        root.own_phase = Phase::Working;
        root.status.phase = Phase::Working;
        root.status.activity.tool = Some("Read".into());
        root.children = (0..crate::children::MAX_CHILDREN)
            .map(|i| (format!("c{i:02}"), Phase::Working))
            .collect();
        assert!(
            attach_child(
                &root,
                &child_event,
                "overflow",
                Phase::Working,
                true,
                &attach_signals(&details),
            )
            .is_none()
        );
        assert!(
            attach_child(
                &root,
                &child_event,
                "overflow",
                Phase::Permission,
                false,
                &attach_signals(&details),
            )
            .is_none()
        );
    }

    struct AlwaysAlive;

    impl ProcessLiveness for AlwaysAlive {
        fn process_is_alive(&self, _identity: &ProcessIdentity) -> bool {
            true
        }
    }

    fn opencode_signals<'a>(
        event: &'a str,
        context: SessionContext,
        kind: DetailKind,
        turn_start: bool,
        details: &'a Details,
    ) -> IngestSignals<'a> {
        IngestSignals {
            context,
            claim: ChildClaim::Root,
            child: ChildEvent {
                event,
                mapped: Phase::Idle,
                running: true,
                awaiting_user: false,
            },
            awaiting_user_tool_use_id: None,
            resolves_user_wait: UserWaitResolution::None,
            clears_children: false,
            details,
            traits: EventTraits {
                kind,
                scope: HookScope::OpenCodeServer,
                turn_start,
                ..EventTraits::default()
            },
        }
    }

    #[test]
    fn stale_location_opencode_refresh_or_create_does_not_mutate_moved_session() {
        let dir = TempDir::new("st-b1-moved-inbox");
        let store = StatusStore::open(&dir.0).unwrap();
        let liveness = AlwaysAlive;
        let details = Details::default();
        let binding_id = "1".repeat(64);
        let process = ProcessIdentity {
            pid: 42,
            started_at: "2026-10-08T00:00:00Z".into(),
            host: "h".into(),
        };
        let make_event = |event_name: &str, cwd: &str, observed_at: &str| -> StatusEvent {
            let mut value = legacy_record();
            value["bindingId"] = json!(binding_id);
            value["agent"] = json!("opencode");
            value["event"] = json!(event_name);
            value["phase"] = json!("idle");
            value["observedAt"] = json!(observed_at);
            value["session"]["cwd"] = json!(cwd);
            value["process"] = json!(process);
            serde_json::from_value(value).unwrap()
        };

        let mut initial = make_event("session.created", "/old", "2026-10-08T00:00:00Z");
        let create_sig = opencode_signals(
            "session.created",
            SessionContext::Parallel,
            DetailKind::Status,
            false,
            &details,
        );
        assert!(
            store
                .ingest_session(&mut initial, &create_sig, &liveness)
                .unwrap()
                .forward
        );

        let mut moved = make_event("session.moved", "/new", "2026-10-08T00:00:05Z");
        let move_sig = opencode_signals(
            "session.moved",
            SessionContext::Relocated(1),
            DetailKind::Status,
            false,
            &details,
        );
        assert!(
            store
                .ingest_session(&mut moved, &move_sig, &liveness)
                .unwrap()
                .forward
        );
        let moved_revision = moved.revision.clone();

        // Delayed session.inbox.delivered from the stale /old directory must be ignored.
        let mut stale_inbox = make_event("session.inbox.delivered", "/old", "2026-10-08T00:00:06Z");
        let inbox_sig = opencode_signals(
            "session.inbox.delivered",
            SessionContext::Parallel,
            DetailKind::RefreshOrCreate,
            true,
            &details,
        );
        assert!(
            !store
                .ingest_session(&mut stale_inbox, &inbox_sig, &liveness)
                .unwrap()
                .forward
        );
        let after_stale = store.running(&liveness).unwrap();
        assert_eq!(after_stale.len(), 1);
        assert_eq!(after_stale[0].session.cwd, "/new");
        assert_eq!(after_stale[0].event, "session.moved");
        assert_eq!(after_stale[0].observed_at, "2026-10-08T00:00:05Z");
        assert_eq!(after_stale[0].activity.turns, 0);
        assert_eq!(after_stale[0].revision, moved_revision);

        // Delivery from the current /new directory updates turns and forwards normally.
        let mut fresh_inbox = make_event("session.inbox.delivered", "/new", "2026-10-08T00:00:07Z");
        assert!(
            store
                .ingest_session(&mut fresh_inbox, &inbox_sig, &liveness)
                .unwrap()
                .forward
        );
        let after_fresh = store.running(&liveness).unwrap();
        assert_eq!(after_fresh[0].session.cwd, "/new");
        assert_eq!(after_fresh[0].event, "session.inbox.delivered");
        assert_eq!(after_fresh[0].activity.turns, 1);
        assert_ne!(after_fresh[0].revision, moved_revision);
    }

    #[test]
    fn same_second_observed_at_ties_break_by_revision_then_binding_id() {
        let dir = TempDir::new("st-b2-ties");
        let store = StatusStore::open(&dir.0).unwrap();
        let liveness = AlwaysAlive;
        let same_second = "2026-10-08T00:00:00Z";
        let socket = "/tmp/tmux-1000/default";
        let make_live = |binding_id: String, session_id: &str, seq: Option<u64>, model: &str| {
            let mut value = legacy_record();
            value["bindingId"] = json!(binding_id);
            value["observedAt"] = json!(same_second);
            value["session"]["id"] = json!(session_id);
            value["session"]["model"] = json!(model);
            value["process"] = json!({"pid": 9, "startedAt": "2026-10-08T00:00:00Z", "host": "h"});
            value["tmux"] = json!({"pane": "%1", "sessionName": "dev", "socket": socket});
            let mut event: StatusEvent = serde_json::from_value(value).unwrap();
            event.revision = seq.map(|s| StatusRevision::new("ledger-1".into(), s));
            event
        };

        // Binding "000...0" sorts earlier by filename/bindingId, but committed later (seq 2).
        let newer = make_live("0".repeat(64), "newer", Some(2), "new-model");
        let older = make_live("f".repeat(64), "older", Some(1), "old-model");
        store.record(&newer).unwrap();
        store.record(&older).unwrap();

        let envelope = store.sessions_envelope(&liveness);
        let ids: Vec<&str> = envelope
            .sessions
            .iter()
            .map(|s| s.session.id.as_str())
            .collect();
        assert_eq!(ids, ["older", "newer"]);

        let tmux = store.live_tmux_sessions(socket, &liveness).unwrap();
        let tmux_ids: Vec<&str> = tmux
            .sessions
            .iter()
            .map(|s| s.session.id.as_str())
            .collect();
        assert_eq!(tmux_ids, ["older", "newer"]);

        let to_stored = |event: StatusEvent| StoredStatus {
            own_phase: event.phase,
            move_seq: None,
            children: Children::new(),
            held: false,
            parallel: false,
            retired: false,
            retained: false,
            awaiting_user_tool_use_id: None,
            status: event,
        };
        let records = vec![
            (PathBuf::from("newer"), to_stored(newer.clone())),
            (PathBuf::from("older"), to_stored(older.clone())),
        ];
        let replacement = make_live("a".repeat(64), "fresh", Some(3), "unused");
        assert_eq!(
            superseded_session(&replacement, &records)
                .unwrap()
                .model
                .as_deref(),
            Some("new-model")
        );
        assert_eq!(
            best_root(records.iter().map(|(_, s)| s), None)
                .unwrap()
                .status
                .session
                .id,
            "newer"
        );

        let mut renamed_older = older;
        renamed_older.session.id = "same".into();
        let mut renamed_newer = newer;
        renamed_newer.session.id = "same".into();
        let rename_records = vec![
            (PathBuf::from("newer"), to_stored(renamed_newer.clone())),
            (PathBuf::from("older"), to_stored(renamed_older)),
        ];
        let mut after_rename = make_live("b".repeat(64), "same", None, "unused");
        after_rename.process.as_mut().unwrap().host = "renamed".into();
        assert_eq!(
            binding_before_host_rename(&after_rename, &rename_records)
                .unwrap()
                .binding_id,
            renamed_newer.binding_id
        );

        // Without revisions, same-second ties break deterministically by bindingId.
        let unrevised_a = make_live("a".repeat(64), "a", None, "m-a");
        let unrevised_b = make_live("b".repeat(64), "b", None, "m-b");
        assert!(recency_key(&unrevised_a) < recency_key(&unrevised_b));
    }

    #[test]
    fn foreground_supersession_clears_stale_subagents_and_tool_on_idle_retired_roots() {
        let dir = TempDir::new("st-b4-retire");
        let store = StatusStore::open(&dir.0).unwrap();
        let liveness = AlwaysAlive;
        let process = ProcessIdentity {
            pid: 77,
            started_at: "2026-10-08T00:00:00Z".into(),
            host: "h".into(),
        };
        let old_binding = "2".repeat(64);
        let new_binding = "3".repeat(64);

        // Seed an exclusive Codex root with own_phase=Idle, one working child, subagents=1, tool=Bash.
        let mut old_event = root_event("old-session", 77);
        old_event.binding_id = old_binding.clone();
        old_event.phase = Phase::Working;
        old_event.process = Some(process.clone());
        old_event.activity.subagents = 1;
        old_event.activity.tool = Some("Bash".into());
        let old_stored = StoredStatus {
            status: old_event,
            own_phase: Phase::Idle,
            move_seq: None,
            children: Children::from([("child-1".to_string(), Phase::Working)]),
            held: true,
            parallel: false,
            retired: false,
            retained: false,
            awaiting_user_tool_use_id: None,
        };
        old_stored
            .write(&store.binding_path(&old_binding).unwrap())
            .unwrap();

        // A new exclusive foreground session on the same process supersedes the old root.
        let mut new_event = root_event("new-session", 77);
        new_event.binding_id = new_binding;
        new_event.phase = Phase::Idle;
        new_event.process = Some(process);
        let details = Details::default();
        let signals = IngestSignals {
            context: SessionContext::Foreground,
            claim: ChildClaim::Root,
            child: ChildEvent {
                event: "SessionStart",
                mapped: Phase::Idle,
                running: true,
                awaiting_user: false,
            },
            awaiting_user_tool_use_id: None,
            resolves_user_wait: UserWaitResolution::None,
            clears_children: false,
            details: &details,
            traits: EventTraits::default(),
        };
        let outcome = store
            .ingest_session(&mut new_event, &signals, &liveness)
            .unwrap();
        assert!(outcome.forward);
        assert_eq!(outcome.retired.events.len(), 1);
        let retired = &outcome.retired.events[0];
        assert_eq!(retired.binding_id, old_binding);
        assert!(!retired.running);
        assert_eq!(retired.phase, Phase::Idle);
        assert_eq!(retired.activity.subagents, 0);
        assert_eq!(retired.activity.tool, None);

        // Verify persisted retired record matches as well.
        let on_disk = read_stored(&store.binding_path(&old_binding).unwrap()).unwrap();
        assert!(on_disk.retired);
        assert!(!on_disk.held);
        assert_eq!(on_disk.children.get("child-1"), Some(&Phase::Idle));
        assert_eq!(on_disk.status.phase, Phase::Idle);
        assert_eq!(on_disk.status.activity.subagents, 0);
        assert_eq!(on_disk.status.activity.tool, None);
    }

    struct CountingLiveness {
        live_pids: Vec<u32>,
        truncate_batch: bool,
        single_calls: std::cell::RefCell<Vec<u32>>,
        batch_calls: std::cell::RefCell<Vec<Vec<u32>>>,
    }

    impl CountingLiveness {
        fn new(live_pids: Vec<u32>, truncate_batch: bool) -> Self {
            Self {
                live_pids,
                truncate_batch,
                single_calls: std::cell::RefCell::new(Vec::new()),
                batch_calls: std::cell::RefCell::new(Vec::new()),
            }
        }

        fn reset_counts(&self) {
            self.single_calls.borrow_mut().clear();
            self.batch_calls.borrow_mut().clear();
        }
    }

    impl ProcessLiveness for CountingLiveness {
        fn process_is_alive(&self, identity: &ProcessIdentity) -> bool {
            self.single_calls.borrow_mut().push(identity.pid);
            self.live_pids.contains(&identity.pid)
        }

        fn processes_alive(&self, identities: &[&ProcessIdentity]) -> Vec<bool> {
            let mut pids: Vec<u32> = identities.iter().map(|id| id.pid).collect();
            pids.sort_unstable();
            self.batch_calls.borrow_mut().push(pids);
            let mut results: Vec<bool> = identities
                .iter()
                .map(|id| self.live_pids.contains(&id.pid))
                .collect();
            if self.truncate_batch {
                results.truncate(1);
            }
            results
        }
    }

    #[test]
    fn ledger_queries_batch_liveness() {
        let dir = TempDir::new("st-batch-liveness");
        let store = StatusStore::open(&dir.0).unwrap();
        let socket_a = "/tmp/tmux-1000/socket-a";
        let socket_b = "/tmp/tmux-1000/socket-b";
        let write_record = |binding_id: String, pid: u32, socket: &str, retired: bool| {
            let mut value = legacy_record();
            value["bindingId"] = json!(binding_id);
            value["session"]["id"] = json!(format!("sess-{pid}"));
            value["process"] =
                json!({"pid": pid, "startedAt": "2026-10-08T00:00:00Z", "host": "h"});
            value["tmux"] =
                json!({"pane": format!("%{pid}"), "sessionName": "dev", "socket": socket});
            let event: StatusEvent = serde_json::from_value(value).unwrap();
            StoredStatus {
                own_phase: event.phase,
                move_seq: None,
                children: Children::new(),
                held: false,
                parallel: false,
                retired,
                retained: false,
                awaiting_user_tool_use_id: None,
                status: event,
            }
            .write(&store.binding_path(&binding_id).unwrap())
            .unwrap();
        };

        write_record("1".repeat(64), 101, socket_a, false);
        write_record("2".repeat(64), 102, socket_a, false);
        write_record("3".repeat(64), 103, socket_b, false);
        write_record("4".repeat(64), 104, socket_a, true);

        let liveness = CountingLiveness::new(vec![101, 103], false);

        assert_eq!(store.dead_records(&liveness).unwrap(), 1);
        assert_eq!(*liveness.batch_calls.borrow(), vec![vec![101, 102, 103]]);
        assert_eq!(*liveness.single_calls.borrow(), [] as [u32; 0]);

        liveness.reset_counts();
        let envelope = store.read_sessions_envelope(&liveness).unwrap();
        assert_eq!(envelope.sessions.len(), 2);
        assert_eq!(*liveness.batch_calls.borrow(), vec![vec![101, 102, 103]]);
        assert_eq!(*liveness.single_calls.borrow(), [] as [u32; 0]);

        liveness.reset_counts();
        let tmux = store.live_tmux_sessions(socket_a, &liveness).unwrap();
        assert_eq!(tmux.sessions.len(), 1);
        assert_eq!(tmux.sessions[0].session.id, "sess-101");
        assert_eq!(*liveness.batch_calls.borrow(), vec![vec![101, 102]]);
        assert_eq!(*liveness.single_calls.borrow(), [] as [u32; 0]);

        liveness.reset_counts();
        let swept = store.sweep(&liveness).unwrap();
        assert_eq!(swept.events.len(), 1);
        assert_eq!(
            *liveness.batch_calls.borrow(),
            vec![vec![101, 102, 103, 104]]
        );
        assert_eq!(*liveness.single_calls.borrow(), [] as [u32; 0]);

        write_record("5".repeat(64), 105, socket_a, true);
        liveness.reset_counts();
        let reset = store.reset(&liveness).unwrap();
        assert_eq!(reset.removed, 3);
        assert_eq!(*liveness.batch_calls.borrow(), vec![vec![101, 103]]);
        assert_eq!(*liveness.single_calls.borrow(), [] as [u32; 0]);
    }

    #[test]
    fn prechecked_liveness_falls_back_when_batch_is_short() {
        let p1 = ProcessIdentity {
            pid: 201,
            started_at: "2026-10-08T00:00:00Z".into(),
            host: "h".into(),
        };
        let p2 = ProcessIdentity {
            pid: 202,
            started_at: "2026-10-08T00:00:00Z".into(),
            host: "h".into(),
        };
        let truncated = CountingLiveness::new(vec![201, 202], true);
        let prechecked = PrecheckedLiveness::new(&truncated, [&p1, &p2]);
        assert!(prechecked.process_is_alive(&p1));
        assert!(prechecked.process_is_alive(&p2));
        assert_eq!(*truncated.single_calls.borrow(), vec![202]);
    }

    #[test]
    fn prune_prompt_times_drops_expired_entries_and_caps_at_limit() {
        let base = Timestamp::parse("2026-12-29T00:00:00Z").unwrap();
        let now = base.after_seconds(PROMPT_TIME_TTL_SECS + 10);
        let mut map = PromptTimeMap::new();
        map.insert(
            "expired".into(),
            PromptTimeEntry {
                prompt_at: base,
                updated_at: base,
            },
        );
        for index in 0..(MAX_PROMPT_TIMES + 5) {
            let offset = u64::try_from(index).unwrap();
            let updated_at = base.after_seconds(20 + offset);
            map.insert(
                format!("k-{index:04}"),
                PromptTimeEntry {
                    prompt_at: updated_at,
                    updated_at,
                },
            );
        }
        prune_prompt_times(&mut map, now);
        assert!(!map.contains_key("expired"));
        assert_eq!(map.len(), MAX_PROMPT_TIMES);
        for evicted in 0..5 {
            assert!(!map.contains_key(&format!("k-{evicted:04}")));
        }
        assert!(map.contains_key("k-0005"));
        assert!(map.contains_key(&format!("k-{:04}", MAX_PROMPT_TIMES + 4)));
    }

    #[test]
    fn corrupt_and_oversized_prompt_times_report_problems_without_failing_ingest() {
        let dir = TempDir::new("st-corrupt-prompt-times");
        let store = StatusStore::open(&dir.0).unwrap();
        fs::write(&store.prompt_times_path, b"not valid json").unwrap();

        let problems = store.parse_problems().unwrap();
        assert!(
            problems
                .iter()
                .any(|p| p.contains("failed to parse prompt-time metadata")),
            "expected prompt-time parse problem, got {problems:?}"
        );

        let details = Details::default();
        let mut event = root_event("sess-corrupt", 88);
        event.agent = Agent::Claude;
        event.event = "UserPromptSubmit".into();
        event.phase = Phase::Working;
        event.observed_at = "2026-12-29T12:15:00Z".into();
        let signals = IngestSignals {
            context: SessionContext::Foreground,
            claim: ChildClaim::Root,
            child: ChildEvent {
                event: "UserPromptSubmit",
                mapped: Phase::Working,
                running: true,
                awaiting_user: false,
            },
            awaiting_user_tool_use_id: None,
            resolves_user_wait: UserWaitResolution::None,
            clears_children: false,
            details: &details,
            traits: EventTraits {
                turn_start: true,
                ..EventTraits::default()
            },
        };
        let outcome = store
            .ingest_session(&mut event, &signals, &AlwaysAlive)
            .unwrap();
        assert!(outcome.forward);
        assert_eq!(
            event.last_prompt_at.as_deref(),
            Some("2026-12-29T12:15:00Z")
        );
        assert!(
            outcome
                .retired
                .problems
                .iter()
                .any(|p| p.contains("failed to parse prompt-time metadata")),
            "expected problem to be surfaced: {:?}",
            outcome.retired.problems
        );

        // Reset removes prompt-times.json so subsequent reads start clean.
        let reset = store.reset(&AlwaysAlive).unwrap();
        assert_eq!(reset.problems, Vec::<String>::new());
        assert!(!store.prompt_times_path.exists());
        assert_eq!(store.parse_problems().unwrap(), Vec::<String>::new());

        // Oversized prompt-times.json is also rejected cleanly.
        let oversized = vec![b' '; usize::try_from(MAX_PROMPT_TIMES_BYTES + 1).unwrap()];
        fs::write(&store.prompt_times_path, oversized).unwrap();
        assert!(read_prompt_times(&store.prompt_times_path).is_err());

        // Symlinked prompt-times.json is rejected cleanly.
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            fs::remove_file(&store.prompt_times_path).unwrap();
            let target = dir.0.join("elsewhere.json");
            fs::write(&target, b"{}").unwrap();
            symlink(&target, &store.prompt_times_path).unwrap();
            assert!(read_prompt_times(&store.prompt_times_path).is_err());
        }
    }

    #[test]
    fn prompt_times_write_failure_invalidates_stale_entry_and_reports_invalidation_failure() {
        let dir = TempDir::new("st-prompt-write-fail");
        let store = StatusStore::open(&dir.0).unwrap();
        let old_ts = Timestamp::parse("2026-12-29T12:00:00Z").unwrap();
        let new_ts = Timestamp::parse("2026-12-29T12:30:00Z").unwrap();
        let key = prompt_time_key(Agent::Codex, "conv-fail", None);

        let mut old_map = PromptTimeMap::new();
        old_map.insert(
            key.clone(),
            PromptTimeEntry {
                prompt_at: old_ts,
                updated_at: Timestamp::now(),
            },
        );
        write_json_private(&store.prompt_times_path, &old_map).unwrap();
        assert!(store.prompt_times_path.exists());

        // When persisting a newer map fails, stale prompt-times.json is removed so a cold rebind
        // starts unknown rather than recovering the stale timestamp.
        let mut new_map = PromptTimeMap::new();
        new_map.insert(
            key,
            PromptTimeEntry {
                prompt_at: new_ts,
                updated_at: Timestamp::now(),
            },
        );
        let mut problems = Vec::new();
        persist_prompt_times_with(
            &store.prompt_times_path,
            &new_map,
            true,
            |_, _| Err(io::Error::other("simulated disk full")),
            &mut problems,
        );
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("failed to write prompt-time metadata"));
        assert!(!store.prompt_times_path.exists());

        // A cold rebind for the same conversation now sees unknown (None), not stale old_ts.
        let details = Details::default();
        let mut resumed = root_event("conv-fail", 91);
        resumed.agent = Agent::Codex;
        resumed.event = "SessionStart".into();
        resumed.phase = Phase::Idle;
        resumed.observed_at = "2026-12-29T12:35:00Z".into();
        let resume_signals = IngestSignals {
            context: SessionContext::Selected,
            claim: ChildClaim::Root,
            child: ChildEvent {
                event: "SessionStart",
                mapped: Phase::Idle,
                running: true,
                awaiting_user: false,
            },
            awaiting_user_tool_use_id: None,
            resolves_user_wait: UserWaitResolution::None,
            clears_children: false,
            details: &details,
            traits: EventTraits::default(),
        };
        let outcome = store
            .ingest_session(&mut resumed, &resume_signals, &AlwaysAlive)
            .unwrap();
        assert!(outcome.forward);
        assert_eq!(resumed.last_prompt_at, None);

        // When invalidation itself also fails, both the write and invalidation failures are reported.
        #[cfg(unix)]
        {
            let locked_dir = dir.0.join("readonly");
            fs::create_dir_all(&locked_dir).unwrap();
            let locked_path = locked_dir.join("prompt-times.json");
            write_json_private(&locked_path, &old_map).unwrap();
            let _readonly =
                crate::dir_permissions::DirectoryPermissions::set_mode(&locked_dir, 0o500);

            let mut both_problems = Vec::new();
            persist_prompt_times_with(
                &locked_path,
                &new_map,
                true,
                write_json_private,
                &mut both_problems,
            );

            assert!(
                both_problems
                    .iter()
                    .any(|p| p.contains("failed to write prompt-time metadata")),
                "expected write problem: {both_problems:?}"
            );
            assert!(
                both_problems
                    .iter()
                    .any(|p| p.contains("failed to invalidate stale prompt-time metadata")),
                "expected invalidation problem: {both_problems:?}"
            );
        }
    }

    #[test]
    fn ingest_failures_keep_only_the_newest_fifty() {
        let dir = TempDir::new("ingest-failure-cap");
        let store = StatusStore::open(&dir.0).unwrap();
        for index in 0..=MAX_HEALTH_PROBLEMS {
            store
                .record_ingest_failure(
                    HealthProblem::new(HealthKind::Other, format!("failure-{index:02}")),
                    Instant::now() + std::time::Duration::from_secs(5),
                )
                .unwrap();
        }

        let problems = store.health_problems().unwrap();
        assert_eq!(problems.len(), MAX_HEALTH_PROBLEMS);
        assert_eq!(problems[0].message, "failure-01");
    }

    #[test]
    fn attempt_numbers_need_a_position_within_their_total() {
        for (value, expected) in [
            ("1/4", Some((1, 4))),
            ("4/4", Some((4, 4))),
            ("0/4", None),
            ("5/4", None),
            ("1", None),
            ("one/4", None),
            ("1/900", None),
            ("", None),
        ] {
            assert_eq!(
                AttemptNumber::parse(value).map(|n| (n.attempt, n.max_attempts)),
                expected,
                "{value:?}"
            );
        }
    }
}
