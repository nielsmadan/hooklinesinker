# Status lifecycle

Hooklinesinker stores the latest status per agent/process binding and sends it to
registered sinks. It has no daemon, event history, delivery queue, or retry worker. The Pi
adapter alone repeats [an idle write that missed the ledger](hooks-and-adapters.md#pi).

## Ingest and identity

The flow starts in [`run_ingest`](../src/app.rs), which delegates to
[`handle_ingest_with_env`](../src/ingest.rs). That application layer normalizes the event and
updates [`StatusStore`](../src/state.rs):

1. Read at most 1 MiB of native JSON, check host ancestry and root identity where applicable, and
   parse and classify the event before spawning environment probes so ignored, unrecognized, and
   invalid hooks run zero tmux, Git, or hostname subprocesses. For recordable or forward-only
   events, gather terminal, tmux, Git, and remote-host context bounded against the ingest deadline
   (at most 350 ms for probes, reserving 1,000 ms for commit, sweep, sink delivery, and
   post-delivery state writes; tmux and Git probes run concurrently when both apply), and discover
   the owning agent by walking only the hook process's ancestors. A bounded tmux
   invocation lists panes and clients for the pane's socket. Among clients of sessions containing
   the pane, the most recently active client with an identifiable terminal is preferred (tmux 3.8
   and later). If client metadata is unavailable, the selected session's environment supplies the
   terminal variables, which tmux updates on attach according to `update-environment`. A detached
   pane has a null terminal. An unknown attachment state or an attached pane with unavailable
   terminal variables keeps its inherited terminal.
   `sessions --json` repeats the check for every record with a tmux pane, batching pane and client
   reports per socket and caching session-environment fallbacks per session for the duration of
   the read. It can recover the terminal of a reattached pane before another hook runs. A record
   without a socket keeps its stored terminal unless the default server reports a detached pane
   in the stored tmux session. Commands run with `$TMUX` removed, and `tmux` is looked up in
   `/opt/homebrew/bin`, `/usr/local/bin` and `/usr/bin` when it is not on `PATH`, since apps
   started from Finder get launchd's `PATH`. To refresh terminal identity on attach, include
   `ITERM_SESSION_ID`, `KITTY_WINDOW_ID`, `KITTY_LISTEN_ON`, `KITTY_PID`, and `WEZTERM_PANE`
   in tmux's `update-environment`.
2. Map command-hook events through `events.rs` and adapter-specific events through
   `normalize.rs` to a phase update, removal, or ignored event. Event names outside an
   agent's vocabulary become ingest diagnostics.
3. Write or remove the binding, retire superseded foreground bindings, then
   sweep bindings whose processes have died.
4. Send the normalized event and synthetic removals to registered status sinks.

`session.id` identifies an agent conversation. `bindingId` hashes the agent,
session ID, host, PID, and process start time. Different recorded process identities
give one conversation separate bindings. macOS renames the host as networks change
(`MacBookPro.fritz.box`, then `…local`). When an event's binding has no record but the same
agent, session ID, remote host, PID, and start time already have one, the event takes over that
record's `bindingId` and `process`, so the session keeps its binding, children, and retired
marker, and consumers never see it re-keyed. Other records of that session and process, left
by versions that re-keyed on a rename, are deleted without a removal event: a `running:false`
carrying the live session's terminal and session ID would remove its row in consumers that key
on the terminal. `process.startedAt` is the operating system's process start time from sysinfo,
formatted as RFC 3339 in UTC to whole seconds. [`SystemProcessLookup`](../src/processes.rs)
checks both PID and that start time. A different start second distinguishes a reused PID.
Reuse within the same reported second produces the same process identity. `SystemProcessLookup` walks only the hook process's ancestors on demand via `sysinfo`'s targeted
PID refreshes (`ProcessesToUpdate::Some`), caching visited ancestors across one ingest without
reading full-table `argv`. On macOS, liveness checks during `ingest` sweeps, `sessions`,
`sessions reset`, `sessions refresh-tmux`, `sessions retain`, and `doctor` query
`sysctl` (`CTL_KERN`, `KERN_PROC`, `KERN_PROC_PID`) directly for only the PID, process state,
and whole-second start time, keeping existing `process.startedAt` identities compatible.
Confirmed absence (including zombies and implausible PIDs) or a mismatched start second
treats the binding as dead (excluded by reads, refused by retain, counted by doctor, and
swept on ingest or reset), while an unreadable process (such as a refused or unexpected
`sysctl` result) is treated conservatively as still alive and eligible. On other platforms,
multi-record ledger liveness checks batch their distinct PIDs into targeted
`ProcessesToUpdate::Some` refreshes without reading `argv`, while single-PID checks on
`SystemProcessLiveness` and `SystemProcessLookup` refresh only the requested PID.

Ancestor detection accepts executable names and script paths under Node, Bun,
or Deno. An unrecognized launcher can leave `process` null. A nonempty-session
record with no process identity is retained as unverifiable diagnostic state for
up to 24 hours. It is excluded from running results, then the next ingest sweep
removes it without emitting a synthetic removal event.

An empty session ID is different: `normalize` returns it as forward-only, so the event
reaches sinks but cannot enter the ledger. OpenCode 1.x and Kilo use this path on plugin
load so consumers can update a terminal row before a conversation ID becomes available.

Foreground bindings replace one another within the same agent, PID, process start
time, terminal, tmux pane, and remote-host context. The host is not compared, for the same
renaming reason. Inside tmux the pane stands in
for the terminal, because attaching or detaching changes the reported terminal within one
process. Tmux session names are navigation metadata: renames or failed name lookups do
not change binding identity.
A different nonempty foreground session ID retires the previous foreground binding
immediately, regardless of its phase. For exclusive CLI sessions, the first status
update can replace a binding even if the new session's start hook was missed.
An empty session ID, missing process identity, or end event cannot replace another
binding. The new record is written before retirement, under the same ledger lock;
successful retirements produce `swept` events for sinks even if another retirement fails.

[`lifecycle.rs`](../src/lifecycle.rs) interprets agent-specific signals for the shared
ledger transaction in `state.rs`:

| Agent | Foreground selection and replacement | Parallel protection |
|---|---|---|
| Claude | Ordinary activity; `SessionStart source: resume` reactivates a retired binding | `source: fork` starts parallel; `agent_id` attaches to the root's tracked children, where a child's open permission wait is kept and cleared (only waits are tracked — a child's ordinary work holds the session through the `Stop` background list, not the map) |
| Codex | Ordinary activity, including a root `source: fork`; `source: resume` reactivates | Any event carrying `agent_id` attaches to the root's tracked children instead of starting its own binding (only `SubagentStart` creates a new entry there); an `agent_id` with no known root starts a parallel binding that tracks that one child; app-server and legacy mcp-server modes stay independent |
| Droid | Ordinary activity; `SessionStart source: resume` reactivates | A child `SessionStart` naming its parent's (or grandparent's) `calling_session_id` attaches to that root instead of starting its own session; distinct owner processes stay independent; ambiguous same-process sessions are retained conservatively |
| Qwen | Ordinary activity, including `source: branch`; `source: resume` reactivates | ACP/serve modes and attributed `source_type`/`source_id` sessions stay independent |
| Devin | `SessionStart source: resume` reactivates a retired binding; root prompt/start/stop boundaries update its own phase | Same-process conversations remain independent; `SessionEnd` removes only the named session |
| Goose | Ordinary activity; `SessionStart` selects/reactivates a binding | `acp`, `serve`, and `gateway`/`gw` shared-process modes stay independent (standalone `goose serve`/`goosed` callbacks are ignored) |
| Copilot | `SessionStart source: resume` reactivates an independent binding; activity updates its own phase | Same-process conversations (including `--acp` and `--host-environment`) remain independent; `SessionEnd` removes only the named session; marked child callbacks are ignored |
| Cursor | Asynchronous `sessionStart` preserves a live phase; it cannot reactivate an ended binding | Conversations remain independent; `conversation_id` is stable across generations; resume in a new process gets a new binding; `sessionEnd` removes only the named binding |
| Antigravity | Provisional: `SessionStart source: resume` reactivates an independent root; activity updates its own phase | Separate roots on one CLI process remain independent; child callbacks (`rootConversationId != conversationId`) are ignored |
| Kimi | Ordinary activity; `SessionStart source: resume` reactivates | ACP, web and wire launch modes stay independent |
| Pi | UI session activity, including new/fork; `session_start reason: resume` reactivates | Adapter suppresses contexts with `hasUI: false` |
| OpenCode / Kilo | `tui.session.select` selects/reactivates an independent binding | Selection and activity never retire another conversation |

Recognized child activity cannot replace another binding. When it introduces a separate binding,
that binding is marked parallel; child activity on an existing parent preserves its role.
Parallel markers survive ordinary updates. An explicit foreground resume can select a
previously parallel binding. Resume in a recognized shared server remains independent.
OpenCode selection retains the last known phase rather than resetting a busy or waiting
session to idle; a newly observed selection starts idle.

OpenCode selection marks the selected binding parallel and preserves every other live
conversation. After selecting A then B, A's activity, permission requests, and deletion still
reach the ledger and sinks. Selection is navigation, not an exclusive-session lifecycle
boundary. The backend plugin does not observe ordinary session-picker navigation; accurate
display selection would require a separate TUI integration. See the
[external identity and navigation evidence](reference/agent-hook-events.md#opencode-selection-is-navigation).
OpenCode 2.x reports the server PID and session directory, but no client navigation identity.
Plugin unload withdraws the live row without deleting the session; subsequent activity
in the same server process can restore it. A delivered user prompt preserves the phase
of a live row or starts one at the adapter's current phase if the ledger was reset.

**Droid task children:** a child `SessionStart` whose `calling_session_id` differs from its own
`session_id` (verified against a local capture, 2026-10-06, droid 0.218.2) attaches to that
parent's root — or, for a grandchild, to the root whose tracked children already include the
parent's digest — instead of starting its own session; see
[child agents](#child-agents). A `SessionStart` without `calling_session_id` is always a root. A
same-process Droid session with a different ID and no such marker is still retained as parallel,
since exclusivity among those is unverified.
The [cross-agent reference](reference/agent-hook-events.md#session-identity-subagents-and-shared-processes)
distinguishes documented contracts, inspected source, and unresolved behavior. Current
regression tests exercise synthetic metadata; they do not verify real subagents across agents.

Server-mode protection in
[`processes.rs`](../src/processes.rs) checks known launch arguments; in-process mode changes
or custom multiplexing wrappers without those arguments cannot be identified reliably.

Retired and explicitly ended bindings retain a private marker until their owning process
exits. They are excluded from session results and dead-binding counts. Subsequent hooks
for them, including delayed startup, status, and end hooks, are discarded without sink
delivery. Explicit resume/selection reactivates them. Ingest sweeps discard markers after
process exit without sending duplicate removals; reads never delete them.
Parallel records sharing a long-lived host process expire after 24 hours without an update;
the sweep emits one removal for live records (and silently expires retired parallel records
after 24 hours without emitting a duplicate removal), preventing abandoned server sessions
from accumulating forever.
A launcher can exempt one Codex or Antigravity root from that expiry; see [Retention](#retention).

Lifecycle decisions follow ingest order. Native hooks provide no sequence number to
distinguish a delayed resume from an intentional return, or an unseen delayed session
from a new one. Parallel protection depends on observed native metadata and recognized
launch mode. Pre-upgrade records without role metadata are treated as foreground except
for OpenCode and Kilo, whose legacy records remain independent. Existing `claudeParallel` and
`claudeRetired` markers are accepted on upgrade. Lifecycle markers remain private and do
not change the consumer wire protocol.

[`gather_environment_until`](../src/environment.rs) supplies optional navigation metadata within
the remaining probe budget. Environment and Git probes use the effective hook directory
(`effective_hook_cwd_value`, resolving native `cwd`, Goose `working_dir`, or Cursor/Devin
project/workspace directories before falling back to the hook process's directory), or for
OpenCode 2.x server events, the server session directory (`opencode_server_cwd_value`) without
probing local terminal or tmux state. Missing or timed-out metadata does not prevent a status
update.

## Liveness and phase

`running` and `phase` answer separate questions. A live process can be idle,
working, waiting for permission, or compacting. `phase` is an aggregate of the session's own
latest mapped hook event and any child agents it is tracking (see
[Child agents](#child-agents) below); process inspection cannot reconstruct a missed
working-to-idle event. Each input to the aggregate stays at its previous value until another
relevant event arrives.

Only ingest removes ledger records, apart from an explicit
[`sessions reset`](#reset). `running()`, `sessions --json`, and `doctor`
filter or count dead bindings without deleting them. The next ingest sweep
removes each dead binding and emits an event named `swept`, with `running: false`
and a fresh `observedAt`. Sweeping preserves the last phase, so consumers must
honor `running: false` independently of phase. When a superseded foreground
binding is retired instead, its emitted `swept` event recomputes `phase` from
`ownPhase` with all tracked children set `idle` and clears `activity.subagents`
(for Codex and Droid, whose count comes from the children map) and `activity.tool` (when the resulting phase is no
longer `working` or `permission`).

Keeping deletion inside ingest preserves the removal event for push consumers.
A poll between process exit and the next hook cannot consume that event. If no
further hook arrives, dead files remain while live-session reads exclude them. A sweep
retains successful removals alongside per-record failures and sends those removal events
even if another record could not be read or deleted.

Devin and Copilot permission waits survive both unrelated `PreToolUse` and `PostToolUse` callbacks.
Without a documented resolution event or tool-call identifier, denial, cancellation, or
completion cannot prove the outstanding wait ended. The next root `UserPromptSubmit`,
`Stop`, or `SessionStart` clears it. `PostCompaction` preserves phase because it reports
completed compaction. This conservative policy can retain permission longer than the host
actually waits; it never sends an approval to the host.

### Child agents

Claude reports `permission` while waiting for an answer to a question or for tool
approval. The binding stays running. Tool completion, tool failure, or a new user
prompt reports `working`. A Claude Code `Interrupt` reports `idle` when
the turn ends. A marked child event keeps the root's own phase and other children's waits
intact: its phase joins that one event's aggregate and its tool feeds `activity.tool`, the
child's own open wait is cleared by that same event, and a child's own permission request
opens a tracked wait (below) instead of overwriting the root.

A session can track child agents (Codex subagents, Claude subagents' permission waits,
Droid Task children) on its own ledger
record. The aggregate rule: `permission` if the session's own phase or any tracked child is
`permission`; else `working` if the session's own phase is `idle` or `unknown` and any child is
`working` or `compacting` or the session is held for a wake (below); else the session's own
phase. A child that has already finished (`idle`) keeps its entry — so a late event for it is
still recognised — but never holds the session working.

The private record carries `ownPhase` (the session's own latest mapped phase), `children`
(child key → phase, omitted when empty) and `held` (omitted when false; a record without it
reads as not held); none of them reaches the wire. `sessions --json` and sink
bodies only ever see the resolved `phase`. A child key is the first 8 bytes of a SHA-256 digest
of the child's native session or agent ID, hex-encoded (a provisional entry, below, prefixes it
with `prov:`) — raw child IDs are never stored, and a root turn-end's `background_tasks[]`
entries of the child types have their ids matched against these keys by the same digest, so a
child's list id is never stored raw either. At
most 64 children are tracked per session; a new child past that cap first evicts an idle entry,
and is not tracked at all if none is idle.

Only a child's start event creates its entry (Codex `SubagentStart`; Droid's child
`SessionStart` with `calling_session_id`). Every other child event can only update an existing
entry — an idle one may be reopened — and otherwise changes nothing, with one exception: a
child's own permission request, seen before its start event (or without one ever arriving),
creates a provisional entry so the approval prompt is not lost. A provisional entry is promoted
to a normal one by the child's start event, is otherwise cleared by that child's next
non-permission event, and never holds the session `working` on its own. Claude's start never
creates an entry — its children map holds a child only while a permission wait is open, so
every Claude wait is provisional and cleared by the child's next non-permission event or by
disappearance evidence from a root turn-end payload.

A child's phase follows its own event: its stop event or `running: false` sets it `idle`; a
mapped `permission` sets it `permission` (this includes Codex `PreToolUse` for
`request_user_input`, which the ordinary event mapping marks `idle` but which counts as
`permission` once it is a tracked child waiting on the user); anything else mapped `working` or
`compacting` sets it `working`; everything else sets it `idle`. A child event never changes the
session's own phase or `session` details and never creates a ledger record for the child
itself; its tool does feed the session's `activity.tool` (see [session details](#session-details)).
The update is persisted when anything in the session's forwarded status other than `event` and
`observedAt` changed, or the child map or hold did; it reaches sinks only in the first case. That
includes `activity.subagents`, so a child starting or stopping is forwarded even when the
aggregate phase stays the same; a change to the child map or hold alone is written but not
forwarded. The forwarded
event carries the session's own binding ID, session, and process, with `event` set to `child:` followed by the child's event name (so a
consumer never sees a bare `UserPromptSubmit` from a child) and `observedAt` from the child
event. When the child event comes from the session's own process, its `terminal`, `tmux`,
`git`, and `remote_host` are refreshed from the child event, which keeps a tmux attach/detach
reported correctly.

Fan-out to sinks runs after the ledger lock is released, so two concurrent children can deliver
out of order. After fan-out, Hooklinesinker re-reads the session's stored record. It sends the
record once more if the revision is newer in the same ledger or if its phase, `running`,
`session`, `activity`, `terminal` or `tmux` changed. The recheck uses the first fan-out's
remaining budget and runs only when a status sink is configured. If the record is gone because a Droid child's
stray record was folded into its parent meanwhile, the parent's status is sent first and the
stray's removal (`swept`) second, so the parent keeps a row the stray had taken over.
A resent record keeps its original revision and prefixes its event name with `resend:`
(e.g. `resend:UserPromptSubmit`). A correction for an already removed record gets a new
revision that confirms its absence under the lock. There is no timer or retry loop beyond
that single re-check.

A session's own `SessionStart` clears its `children`, except `source: compact`, which Codex runs
mid-turn after compaction while the children keep running. Retirement — a superseded binding, or
`SessionEnd` with a process identity — keeps the child keys but sets every one `idle`, so a late
child event is still recognised (and ignored) rather than mistaken for a new session; physical
removal deletes the record and its children together. There is no time-based expiry for a child
that never stops: it holds the session `working` until the session's own `Interrupt` (Codex),
its next `SessionStart`, or its `SessionEnd`. Codex's `interrupt_agent` is known not to send a
`SubagentStop` (upstream: [openai/codex#38142](https://github.com/openai/codex/issues/38142)),
so an interrupted subagent otherwise keeps holding its parent working until one of those events
arrives.

Each agent sources child tracking differently:

- **Codex** shares its root `session_id` across children, each carrying its own `agent_id`.
  `SubagentStart`/`SubagentStop` attach and release a child; the root's `Interrupt` releases
  every child at once.
- **Factory Droid** children are separate sessions linked by `calling_session_id`, including
  grandchildren (a child whose `calling_session_id` names another tracked child). A child event
  that beats its own `SessionStart` is stored as a stray root in the meantime; once the
  `SessionStart` attaches it to its real parent, that stray record is deleted and reported to
  sinks as a `swept` event — the same cleanup OpenCode does for a late `parentID`.
  Droid wakes an idle parent with a `UserPromptSubmit` once a background Task child finishes,
  so a child's own `Stop` that takes it from non-`idle` to `idle` and would otherwise settle the
  aggregate `idle` while the parent's own phase is `idle` or `unknown` instead sets `held`: the
  aggregate stays `working`, and what is forwarded is only the lower `activity.subagents`. A child that goes idle any other way (its
  `SessionEnd` when a task is killed, an `idle_prompt` `Notification`) releases the parent as
  before, since no wake follows it. Any event of the parent's own (the wake,
  its `Stop`, `SessionStart`, `SessionEnd`) or its retirement clears `held`; root
  `PostToolUse` refreshes (`DetailKind::Refresh`) and other children's
  events do not, and a child's `permission` still outranks it. If the wake never comes, the
  parent reads `working` until its next own event. Codex completions do not wake the parent,
  so Codex never holds (`completion_wakes_root` in [`agents.rs`](../src/agents.rs)).
- **Claude Code** tracks only waits: a child's permission request (with or without a seen
  `SubagentStart`) holds a provisional entry that keeps the aggregate `permission` across the
  root's own prompts, tools, `Stop` and `StopFailure`, and another child's activity. The
  child's next non-permission event clears its wait; a root `Stop` or `StopFailure` whose
  `background_tasks[]` is a well-formed array clears every wait the list cannot still show
  live — an entry that names the child finished, an empty list, or only different identified
  live children. A live entry without an ID, or an absent or malformed list, keeps every
  wait the list does not itself name finished. `Stop` stays `working` instead of settling `idle` when `background_tasks[]` still
  lists an entry of type `subagent`, `workflow`, `teammate`, `MCP task`, or `cloud session`
  with no `status` field or a `status` of `running`/`pending`; a child's ordinary work never
  enters the map, so `StopFailure` and `Interrupt` settle `idle` with their problem unless a
  child waits, and Claude's `SubagentStop` stays outside the installed vocabulary. A root
  `Interrupt` settles only the root's own dialog; child waits are independent of it.
  Non-child background work (a live `shell`, `monitor`, or future-type task) and
  session-scoped scheduled wakeups do **not** hold the session `working`: a root `Stop` with
  only those settles `idle` while `activity.backgroundTasks` and `activity.scheduledWakeups`
  (with their ID lists) explain what will wake it again — see
  [session details](#session-details). An untracked child event still reports through the
  root — its phase joins that one event's aggregate and its tool feeds `activity.tool` —
  with no entry stored. A child's next non-permission event clears its own wait and leaves
  every other wait open, and a root `Stop` or `StopFailure` reports `permission` while any
  wait remains.
- **Pi** and **OpenCode** track children inside their adapters instead of this ledger — see
  [hooks and adapters](hooks-and-adapters.md).

## Session details

Each record carries optional session details: `session.title`, `session.model`,
`session.effort`, `session.permissionMode`, and an `activity` object with `tool`, `problem`,
`subagents`, `contextPercent`, `turns`, and — for Claude root stops — `backgroundTasks`,
`scheduledWakeups`, `backgroundTaskIds` and `scheduledWakeupIds`. Normalization reads them from the hook input in a
second, lenient pass over the JSON, so a missing or wrongly typed detail is skipped and never
fails the event. For each value it records one of three outcomes: absent (keep the stored value),
an explicit JSON `null` (clear it), or a value (set it). Text is trimmed, stripped of control and
format characters (Unicode Cc and Cf, except the zero-width joiner that emoji sequences use),
capped at 120 Unicode scalars, and, when the cap cut it, stripped of a trailing joiner or
combining mark; text that ends up empty clears the value. A percentage is any JSON number,
rounded and clamped to 0–100.

Codex titles come from its local session-name index during ingestion, with renames picked up
on the next root hook. Missing or unreadable names keep the stored title; see
[the lookup rules](hooks-and-adapters.md#session-details).

[`ingest_session`](../src/state.rs) merges these with the binding's stored record under the
ledger lock, using the merge rules in [`details.rs`](../src/details.rs), and every stored and forwarded record carries the merged values:

- **`session.title`, `model`, `effort`, `permissionMode`** keep the stored value unless the
  event sets or clears them. A model that replaces a different known model clears `effort`,
  unless the same event also sets it. Events from a subagent (a Claude event carrying an
  `agent_id`, and every child event) never change these four.
- **A new binding** is merged against the stored record it supersedes, the previous foreground
  conversation of the same agent and process (Claude's `/clear`), including one already
  retired by its `SessionEnd`. It takes `model`, `effort` and `permissionMode` from it, never
  `title` or anything in `activity`.
- **`activity.tool`** is cleared when a turn starts, then the event's own value applies; it is
  cleared when the session's own phase or its aggregate phase leaves `working` or `permission`,
  and otherwise kept. A
  child's tool feeds the session's tool, and is cleared when the aggregate phase leaves
  `working` or `permission`.
- **`activity.problem`** is a snake_case token for a failed or interrupted turn. It persists
  through idle until the next turn starts. Antigravity clears it on the next model invocation.
- **`activity.contextPercent`** keeps the stored value unless the event sets or clears it. A
  compaction clears it: any event that maps to `compacting` (`PreCompact`, Pi's
  `session_before_compact`) and a `SessionStart` whose `source` is `clear` or `compact`.
- **`activity.subagents`** counts the tracked children that are not `idle` for Codex and Droid.
  For Claude it is the number of live entries in `background_tasks[]` when the event carries
  that array, and otherwise the stored count, reset to 0 when a turn starts. Other agents report
  0.
- **`activity.backgroundTasks` and `activity.scheduledWakeups`** are read only from a Claude
  root `Stop` or `StopFailure`. `backgroundTasks` counts the live entries in `background_tasks[]`
  whose task type is not a child type — `shell`, `monitor`, and future task-type
  strings (a missing `status` counts as live, as with children; terminal and malformed statuses
  and non-task values are excluded). `scheduledWakeups` is the length of `session_crons[]`.
  A present empty array yields zero; a missing, null, or non-array value yields unknown, so the
  field is omitted even after a stop that reported it. Every root turn start clears both counts
  (and the ID lists below) back to unknown; unrelated events keep the last stop's values.
- **`activity.backgroundTaskIds` and `activity.scheduledWakeupIds`** name the locally
  actionable pending work: the `id` of a live `background_tasks[]` entry whose exact `type` is
  `shell`, and the `id` of an object in `session_crons[]` — the only two ID sources Hooklinesinker
  ever publishes from either array. A published ID is a plain token
  (`[A-Za-z0-9][A-Za-z0-9_-]*`, 1–64 ASCII bytes); invalid values are skipped, at most ten IDs
  are published across both lists (shell IDs first, source order within each list), and an empty
  list is omitted. The counts above are independent of ID validity and the cap, and entries of
  unknown, `monitor`, and child types publish no IDs. A consumer explaining why an
  `idle` Claude row has not ended, or deciding whether to close or retire it, reads these
  fields — they describe the last observed root stop, so a consumer re-checks on later events
  before acting; the policy is the consumer's own.
- **`activity.turns`** counts observed turn starts for the binding: `UserPromptSubmit` for most
  command-hook hosts, `TurnStarted` for Kimi, `beforeSubmitPrompt` for Cursor, and `agent_start`
  for Pi. [OpenCode 2.x](hooks-and-adapters.md#opencode) counts delivered root user prompts without
  changing phase; OpenCode 1.x, Kilo, and Antigravity do not increment the count. It starts at 0
  for a new binding, including after `/clear`. Held stops, child events, and annotations never
  count a turn. Records from older binaries read as 0.
- **`lastPromptAt`** records the RFC 3339 UTC-second timestamp of the most recent observed root
  prompt event for Claude (`UserPromptSubmit`), Codex (`UserPromptSubmit`), and Pi (`agent_start`,
  compatible with existing Pi adapters). Other harnesses and legacy records omit it. Non-prompt
  events, child events, and turn counters never fabricate a timestamp, and a new or forked native
  session ID starts unknown. Because native captures and adapter payloads can lack a reliable
  human-versus-automatic distinction, indistinguishable automated turns also update `lastPromptAt`
  conservatively. When updates race or arrive out of order, the newest timestamp wins. To survive
  unrelated hooks, daemon restarts (new process generation / `bindingId`), and sweeps between the
  old and resumed binding, Hooklinesinker persists a bounded private (`0600`) index at
  `prompt-times.json` under the state root, keyed by a SHA-256 digest of
  `(agent, session.id, remote_host)` with a 512-entry cap and 30-day TTL. Unrelated events on an
  already-prompted live binding perform no extra reads or writes to `prompt-times.json`. Corrupt,
  oversized, symlinked, or unreadable metadata degrades to unknown (`lastPromptAt` omitted) while
  recording a health/parse problem without failing ingest; if persisting a newer prompt fails, the
  stale `prompt-times.json` file is removed (and any failure to remove it is reported) so a later
  cold rebind falls back to unknown rather than a known-stale time. Consumers that treat an unknown
  `lastPromptAt` as ineligible stay safe across upgrades, resets, expiry, and unreadable metadata;
  because a failed invalidation is reported as a metadata health problem, consumers should treat
  reported `problems` as a reason to defer consequential action.
- **`awaitingUser`** latches `true` on a root Codex `PreToolUse` with
  `tool_name="request_user_input"`. That `PreToolUse` event maps to `idle`, though the current
  `phase` can change on an unrelated event while `awaitingUser` stays `true`. Child
  `request_user_input` events continue to map to `permission` on the root without setting
  `awaitingUser`. The marker persists across unrelated root or child events (including `Stop`,
  unrelated tool callbacks, and mid-turn `compact` `SessionStart`) and polling. It clears (and is
  omitted on the wire) on a matching root `PostToolUse` with `tool_name="request_user_input"`
  (matched by native `tool_use_id` when available, so an older, different, or missing-ID
  `PostToolUse` cannot clear a newer ID-tracked wait), root `Interrupt`, root `UserPromptSubmit`,
  non-compact `SessionStart`, or an ended, retired, or swept binding. Limitation: if Codex cancels
  or abandons a question without emitting a matching `PostToolUse`, `Interrupt`,
  `UserPromptSubmit`, or `SessionEnd`, `awaitingUser` remains conservatively latched until one of
  those events or process exit.

Some events only annotate a session. They are recorded but not forwarded, so a model switch or similar refresh adds no delivery and cannot change a phase: the stored record
takes their details and keeps its phase, hold, children and retirement state, and the values
reach consumers with the session's next forwarded event. An annotation for a binding with no
live record changes nothing and creates no record, and one without a session ID is ignored.

Droid's, Devin's, and Antigravity's `PostToolUse`, and Goose's and Copilot's `PostToolUse` and
`PostToolUseFailure`, are refreshes: they change details the same way, clearing the tool, and
are forwarded when that changes the stored record. Each keeps the session's phase (for Droid, a
linked child's refresh keeps that child's phase and is forwarded as `child:PostToolUse`). A
refresh with nothing to change, or for a binding with no live record, sends nothing.

## Reset

`sessions reset` removes status records and `prompt-times.json` under the ledger lock. On success it clears live,
dead, retired and unreadable records, while keeping the revision clock, consumer registrations,
the health log, hooks and installed binaries. If reset can’t assign a revision to a dead
binding it needs to announce, it leaves that record for a later retry. The result reports the
problem and counts only successful removals. Reset can still remove records that need no
announcement. Reset also removes the retained flag with its record: when the binding reappears, its
launcher must call `sessions retain` again. If both the clock and its initialization marker are missing, reset also keeps
revised records until recovery so it can still tell that the ledger was initialized.

Reset announces dead sessions the way the ingest sweep would. After releasing the lock it sends
a `swept` event with `running: false` for each removed record the sweep would have removed and
announced, so no push consumer keeps a dead row that no later event would clear. These are
attempted even while a sink backs off. A sink that fails is recorded in the health log, as
during ingest, and does not fail the reset.

Reset sends nothing for live sessions. A `running:false` carries the session's terminal, and a
consumer keyed on terminal identity would delete a live row that the session's next hook
recreates moments later. A consumer that offers reset should [refresh its snapshot](consumer-integration.md#reset-for-a-consumer).
An in-flight hook that rechecks delivery can still send a correction: if reset removes its
record before the recheck, the hook can report `running:false` under a new revision.

Each running session reappears at its next hook, normally under the same `bindingId`, since the
binding is derived from the session and its process. A session whose host was renamed since it
started gets a new `bindingId`, because the record that carried its original binding across the
rename is gone. Until then, state that only the ledger held is gone. Child agents that were
already running no longer hold their root working: only a child's start event creates its
entry, so the root reads its own phase until children started after the reset report. A binding
retired before the reset is no longer protected from late hooks; a late end hook for it is
stored as retired again and forwarded as `running:false`.

## Retention

`hooklinesinker sessions retain <binding-id> [--json]` keeps one live parallel root past the
24-hour sweep. The launcher calls it once, after its managed worker is ready, with the binding ID it
verified at readiness. The launcher provides that root identity; Hooklinesinker does not
authenticate the caller and cannot check it from the ledger. `retain` checks the latest ledger event
for that binding. Only a parallel Codex or Antigravity root with a live, local process
is eligible. The call is refused, exiting 1 and giving the reason (in `problems` with
`--json`), when the binding is missing or has ended, is not parallel, belongs to another agent, has
a current event that names a child boundary (`SubagentStart` or `SubagentStop`), has a remote host
(the SSH refusal applies when the record names a remote host, the checked field), has
no verifiably live process, shares its process with another live binding of the same agent, or when
the ledger holds an unreadable record. The current event is not a complete record of how the binding
began, so this check does not replace the launcher's evidence. A repeat call succeeds while the
binding remains eligible, since ambiguity is rejected before the idempotent path.

A refusal for an unreadable record means the ledger is damaged. The caller reports that refusal and
retries the call after the ledger recovers.

Retention writes one private flag. The status, phase, `observedAt` and revision stay as they were,
retain emits no event, and `sessions --json` shows nothing new. Later updates to the same live
binding keep the flag. Ending the binding clears it, and process death or reuse removes the binding
as usual. Unretained parallel records keep the 24-hour TTL. Status payloads remain on protocol 1.

A different root withdraws retention. When Hooklinesinker records a running root with a different
native session ID on the same agent and process generation, the earlier binding's flag is cleared
before that ingest's sweep. The earlier binding then follows the ordinary age rule and can expire
in the same ingest. An ended root, child activity under a root, and a root in another process
generation do not withdraw it. If the flag write fails, the binding stays retained and the failure
is recorded as a sweep health record. A withdrawn binding can be retained again only after the
competing binding has ended or been removed.

Limit: a switch to a new root that emits no hook is invisible to Hooklinesinker. The old root keeps
its retention until a hook for the new root arrives or the old process ends. Retention does not
choose the foreground session, and the launcher owns shutdown decisions; retention only keeps the
row visible.

## Tmux refresh

`hooklinesinker sessions refresh-tmux --socket PATH [--json]` re-sends live sessions on one tmux
server to registered status sinks with their current terminal identity. A tmux client-change hook
(`client-attached`, `client-detached`, `client-session-changed`) can invoke it once so idle
sessions update without waiting for the next agent hook.

The command reads live, unretired ledger records that carry a tmux pane and match `PATH` by exact
string equality (spaces in `PATH` are preserved; other sockets are isolated even when pane IDs
collide). It queries the whole socket once via the same batched `list-panes`/`list-clients` lookup
and `show-environment` fallback used by `sessions --json`, so switching sessions updates both the
session left behind and the destination. When the last client detaches, the running binding is
delivered with `terminal: null`; when another identifiable client remains attached, that client
supplies the terminal. Only `terminal` changes in the delivered payload: `bindingId`, `event`,
`phase`, `running`, `process.host`, `observedAt`, and `revision` stay as stored. Refresh leaves
live session records and liveness untouched—it does not treat a refresh as a harness event, sweep
dead records, or renew liveness (post-delivery reconciliation can still allocate a removal revision
if a delivered binding was removed in the meantime). It delivers even when the refreshed terminal
matches the raw ledger record because a sink may have observed an earlier refresh.

If the tmux lookup fails or is unavailable, nothing is delivered—an unavailable report never
establishes that a pane detached—and the command exits `1`.

Output contract:

- **Plain text:** `refreshed N session` / `refreshed N sessions` on stdout (omitted on fatal
  failure); any problems on stderr.
- **JSON (`--json`):** `{"protocol": 1, "socket": PATH, "refreshed": N, "problems": [...]}` where
  `refreshed` counts live bindings delivered to at least one status sink.
- **Exit code:** `1` when `--socket` is empty, the state store cannot be opened or read, or the
  tmux lookup fails; `0` otherwise, including when no live sessions match or when a sink is
  unreachable or backing off.

Refresh shares ingest's 1.5-second cooperative deadline (1-second fan-out budget, 100 ms
state-write reserve, 600 ms per-request limit) and `sinks.json` backoff. All tmux queries—initial
lookup, sequential `show-environment` fallbacks, and reconciliation lookup—are bounded by that
1-second delivery deadline. Consumer-store and sink failures are recorded under `Sink` /
`SinkFanout` health kinds so `doctor` surfaces them while `sessions --json` stays ledger-only.

**If the SSH tunnel closes first:** when a remote client disconnects by dropping its SSH tunnel
before tmux fires `client-detached`, the sink POST times out within the request budget, records
backoff in `sinks.json` (10 seconds, doubling to 60) and a sink problem for `doctor`, skips the
remaining sessions in that refresh, and exits `0`. The remote consumer cannot receive the detach
push over the closed tunnel and recovers through its own disconnect handling or a `sessions --json`
snapshot once reconnected.

**Concurrency and remaining race window:** after initial delivery, if time remains in the budget,
refresh reconciles once—re-reading the delivered bindings from the ledger and re-querying the
requested socket—and sends `resend:` corrections (or removals) for any binding still scoped to
`PATH` whose stored state or terminal changed during delivery. A hook commit or tmux client change
that lands after that single reconciliation check, or after the 1.5-second budget expires, is not
pushed by this one-shot command; the next hook, next `refresh-tmux`, or a consumer snapshot
recovers it.

## Consumer contract and delivery

[`protocol.rs`](../src/protocol.rs) defines the [consumer wire contract](consumer-integration.md#protocol-1).
A single protocol major covers query envelopes, consumer registrations, and status records.
Incompatible wire changes need a protocol bump and coordinated Juggler and ringleader releases.
The crate exports this protocol model and the CLI entry point; stores, hook reconciliation,
normalization, and lifecycle operations remain internal.

Every status write, including a silent annotation, gets a `revision` under the ledger lock.
Announced removals get one too, whether they retire a record or delete it. The private
[revision clock](../src/revisions.rs) durably reserves sequences before use, so a second
process can never reuse numbers left over from an earlier lock holder. A failed write can
leave a gap. `doctor` reports an unreadable, invalid, or unexpectedly missing clock under
`status_parse_problems`. Commits that need a revision fail rather than sending an unordered
update, but snapshots can still show the last readable status.

Restore the current clock from an intact copy of that ledger's state, then retry. Don’t replace
it with an older copy or reconstruct it from visible records: a removed binding may already
have used a higher revision. If the current clock is lost, start with a fresh state directory,
[register your consumers](consumer-integration.md) there, and hydrate them from that new
source instead of merging it with the old one.

Revisions order ledger commits, not native hook occurrences, timestamps, or HTTP arrivals.
A sink can receive a newer revision before an older one. See
[ordering updates](consumer-integration.md#ordering-updates) for how consumers reconcile them.

[`SinkFanout`](../src/sinks.rs) posts one event per request, sequentially across
consumers with the `status` capability and a sink. Delivery is best effort and
never retried. Registration accepts plain HTTP only for loopback hosts; remote
sinks require HTTPS. Ureq configures separate 200 ms connection, response-receive, and
body-receive timeouts, plus a request-wide limit of at most 600 ms, capped by the
remaining delivery budget. A failed sink does not undo ledger updates.

A failed delivery starts a backoff for that consumer's sink, kept per consumer in
`sinks.json` with the sink URL, failure count and next attempt: 10 seconds, doubling to
at most 60. While it lasts, live events are not sent to that sink, and within one ingest
a sink that has failed is not tried again. `swept` events still get one attempt per
ingest, because each is sent only once and a consumer that recovered inside the window
would otherwise keep the dead row. When the window ends, the first ingest to read the
state claims the retry by pushing it one window forward, so concurrent hooks do not all
pay the timeout. Overlapping delivery results take effect in the order they are
recorded under the state lock. Each failure increments the current count, a success
clears the backoff, and a failure recorded after a success starts a fresh window.
Each `install` starts a fresh registration, including an install with the same sink
URL. A result from an earlier registration is ignored when updating retry state.
The request itself runs outside the registry and state locks.
Events skipped by the backoff are not recorded. `doctor` reports each failing sink
in `sink_state`. See
[decision 0008](decisions/0008-sink-backoff.md).

Live and swept events share a one-second fan-out budget, with the live event attempted
first. Ingest also has a 1.5-second cooperative deadline from dispatch: storage lock
waits, consumer lookup, delivery, convergence and health recording all use its remaining
time, and delivery stops 100 ms before it so the sink state and health writes still fit.
Error reporting cannot restart a wait after the budget expires, except that recording a
numbered Pi attempt may wait up to 50 ms for its own lock. Deliveries skipped for
lack of budget are reported as health problems when the remaining time permits persistence.
Environment probes (`gather_environment_until` / `gather_server_environment_until`) share that
cooperative deadline: they are capped at 350 ms and stop whenever 1,000 ms or less remains,
skipping probes entirely if stdin or earlier work already consumed that slice. Ignored,
unrecognized, and invalid hooks bypass environment probes altogether. Targeted ancestor discovery
queries only the hook's parent chain on demand. Stalled stdin or blocking filesystem operations
still rely on the host's outer timeout.
The OpenCode 1.x, Kilo and Pi adapters retain at most 32 pending ingest calls. OpenCode 2.x
waits for the hooks from one event to finish before consuming the next event, so a busy
queue does not drop a turn increment or a deletion.

## Privacy and failures

The capped raw input exists in memory while parsing. `NativeEvent` extracts
session ID, transcript path, tool name, working directory, notification type, and whether
Claude's `background_tasks[]` still names a live child agent (one boolean, derived from each
entry's `type` and `status`). The same lenient pass also derives, from a Claude root
`Stop`/`StopFailure` only, the live non-child count in `background_tasks[]`, the length of
`session_crons[]`, and the two permitted ID kinds — the `id` of a live `shell` task and of a
`session_crons` object, validated as plain tokens and capped; commands, descriptions, prompts,
schedules, and every other field of those arrays are discarded with the rest.
Lifecycle handling also reads native `source`, `agent_id`, `source_type`, `source_id`,
`calling_session_id`, and Pi `reason`, retaining only parallel/retired flags and, for a tracked
child, its opaque key digest and phase, alongside private status. Raw payloads are never
persisted or forwarded; tool inputs, outputs, prompts, task names/results, and
`background_tasks[]` descriptions or commands do not enter status records, and a child's raw
session or agent ID is never stored, only its digest. JSON errors report position without the
offending value, and sink URL and TOML parse errors are redacted so credentials or config values
never enter `health.json` or stderr. A read-failure diagnostic names the harness and, when
the `--event` argument matches that harness's known vocabulary, the event name. The
argument is never echoed otherwise. A transcript path is metadata; ingest does not open the transcript.
[Session details](#session-details) are read from named fields in a separate lenient pass and
pass a sanitizer before they are stored; prompt text, tool input and output, message bodies and
tool error text are never read.

Handled ingest failures exit zero and record health when the store is available; ingest
also prints the joined problem to stderr, which agent hosts ignore. An event name outside
an agent's vocabulary is itself recorded, so a vocabulary change is visible rather than
silent. Store-open and stdin-read failures return before normalization and sweeping.
The health log enforces independent 50-entry caps for sink failures (`sink`/`sinkFanout`) and
non-sink problems (`ingest`/`sweep`/`other`), so a burst of sink failures cannot evict recent
ingest or sweep diagnostics; a repeat of an identical `(kind, message)` problem refreshes its
entry instead of consuming another slot. Numbered Pi attempts that miss the ledger go to
`ingest-failures.json` instead, under `ingest-failures.lock`, so they can be recorded while
`status.lock` is held. The file keeps the newest 50 entries, one per attempt. Each entry has
a `kind.failure` with `cause`, `attempt`, and `maxAttempts`. A `busy` attempt can be retried
until `maxAttempts` or until newer activity takes its place. An `error` ends retries.
The entries carry no session ID, path or event content. `doctor` reads both files. Among
numbered attempts, final misses and non-retriable errors fail its ingest check.

A `sink` failure identifies an individual consumer. `sinkFanout` covers consumer store open
and lookup, retry state, the delivery budget, and post-delivery convergence failures. The
remaining kinds are `ingest`, `sweep`, and `other`. Records written before the `kind` field
read back as `other`.
`observedAt` is parsed once, at deserialization, so an unparseable timestamp fails the
health read and is reported rather than replaying forever as a current fault.
`sessions --json` includes `sweep` and `other` problems from the last ten minutes of
`health.json`. A missed hook can leave a session absent or stale until its next update.
`doctor` reports ingest failures, each sink's state, and the most recent sink failure in
`last_sink_error`.
Ledger writes use a lock and atomic replacement, with private state permissions.
Session envelopes retain valid records and report unreadable or malformed records in
`problems`; malformed health JSON is also reported, rather than treated as an empty log.
Consumer lookup follows the same partial-read policy for sink delivery: valid sinks still
receive events while damaged registrations produce health diagnostics.

Unlike `revisions.json`, `health.json`, `ingest-failures.json` and `sinks.json` hold only
diagnostics and retry windows. If `doctor` reports one as corrupt or unreadable, delete it
under `$XDG_STATE_HOME/hooklinesinker/` (clearing the health log or sink backoff state; the
next write recreates it cleanly) and re-run `doctor` to confirm recovery.

[`tests/integration.rs`](../tests/integration.rs) covers identity, PID reuse,
unverifiable records, empty-ID fanout, late hooks, resume, and fork isolation,
privacy, and polling before a later sweep;
[`tests/lifecycle.rs`](../tests/lifecycle.rs) covers cross-agent replacement, independent
sessions, marker migration and wire privacy; [`tests/cli.rs`](../tests/cli.rs) covers
envelopes, ingest failure exits and reset.
See [hooks and adapters](hooks-and-adapters.md) for event production and host
timeouts, and [installation](installation.md) for consumer registration.

## Goose CLI lifecycle

`SessionStart` selects an idle conversation, including reopening an earlier native session ID
(the native payload has no `source: resume` discriminator). `UserPromptSubmit` starts a
working turn; `PreToolUse` reports working and the tool name. `PostToolUse` and
`PostToolUseFailure` clear the tool and refresh the record without ending the turn.
`Stop` settles idle and `SessionEnd` removes that session. Process death uses the normal
PID/start-time sweep. Foreground CLI conversations replace earlier foreground bindings;
recognized ACP/gateway shared processes preserve independent conversations. Goose exposes
no subscribed permission-wait or compaction state; child count remains unreported.


## Copilot CLI lifecycle

Copilot uses root session IDs across startup, new, and resume boundaries. Same-process
conversations remain independent, including ACP and headless modes; a delayed `/clear`
`SessionEnd` removes only the old ID. The owning `copilot` process supplies liveness.
Notifications carrying `permission_prompt` or `elicitation_dialog` begin a wait. Both tool
starts and tool completions preserve that wait, including failure, denial, and cancellation;
the next root prompt/start/stop clears it. A wait may outlast the actual dialog because no
verified correlation joins the notification to a resolution. Asynchronous notification delivery
can also arrive after a root boundary; there is no invented ordering or resolution signal.

Callbacks positively marked as children are ignored, keeping the root phase intact. Full
child aggregation is unavailable. A root `Stop` therefore reports only root settlement.
Inherited Claude project hooks are ignored when the nearest recognized producer is Copilot;
an actual inner Claude process and callbacks with unknown provenance retain Claude behavior.

## Antigravity provisional lifecycle

The provisional hooks require a positive CLI ancestor, a path in the CLI transcript subtree,
and an explicit self-root ID (`rootConversationId == conversationId`). Child, unclassified,
or malformed-JSON callbacks are dropped silently by the CLI-root prefilter (`antigravity_cli_root_value`)
without recording health and cannot create their own rows or update the root. Separate roots on
one CLI process remain independent. A shared backend cannot keep a closed CLI session alive.

For a root, `SessionStart` reports idle, `PreInvocation` reports working without adding a user
turn, and `PostToolUse` refreshes details. `Stop` reports idle only for boolean `fullyIdle: true`.
False holds working; missing or ill-typed values leave state unchanged and record health.
A child stopping is not a substitute for root settlement. Missing root hooks after background
work or cancellation still block support; see [integration limits](hooks-and-adapters.md#antigravity-cli--provisional-support-blocked).
A root can be kept past the sweep with `sessions retain`; see [Retention](#retention).


## Kilo CLI lifecycle

Kilo shares OpenCode's independent plugin sessions and phase-preserving selection. Legacy stored
Kilo records default to parallel roots, and serialization preserves that classification. The
plugin aggregates root/child permission and working states before ingest; Rust receives root IDs
and no child count. `offline` means working/retry, while `scheduled` means idle unless children
are working or awaiting permission. Background completion holds working until the root's next
authoritative event, enabled by default and disabled by
`KILO_EXPERIMENTAL_BACKGROUND_SUBAGENTS=false`.

`session.compacted` is a completion annotation and preserves the prior phase. Each root deletion
removes only that conversation. The native plugin disposal callback attempts known-root deletions
with bounded concurrency and a shared deadline; failed helpers or exhausted cleanup can leave
stale records while the backend remains alive.
PID/start-time liveness remains available when the process exits without clean disposal.
