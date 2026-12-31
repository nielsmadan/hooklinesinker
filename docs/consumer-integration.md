# Integrating with Hooklinesinker

A consumer is an app or script that reads session status. Use the same CLI for both modes:
poll for a snapshot, or register a webhook and use snapshots to recover missed updates. Apps
share the installed agent hooks; they don’t need to add their own handlers.

[Poll](#poll-for-current-state) · [Subscribe](#subscribe-to-status-updates) ·
[Protocol 1](#protocol-1) · [Reset](#reset-for-a-consumer) · [Bundle the CLI](#bundle-the-cli)

## Poll for current state

1. Ship or locate the binary, then run `hooklinesinker install --consumer mytool`. Choose a
   stable, distinct name for your app. To switch a previously registered push consumer to
   polling, use `--no-sink`; leaving out `--sink` preserves the old endpoint.
2. With the user’s approval, run `hooks install --agent AGENT` for the agents they want to track.
   Hook installation changes agent configuration. See [installation](installation.md) for
   activation, trust, and upgrades.
3. Run `hooklinesinker sessions --json` when you need the current state. Validate the envelope,
   read the records you understand, and surface `problems` even if the command exits zero.

This is the [shell example](../examples/README.md#cli-poll) and
[ringleader](https://github.com/nielsmadan/ringleader)’s approach.

## Subscribe to status updates

1. Start an HTTP listener bound to loopback. Hooklinesinker sends one `StatusEvent` as the JSON
   body of each `POST`. Respond with 2xx promptly and do slower work after acknowledging. For
   non-loopback hosts, the sink URL must use HTTPS. URLs containing `userinfo@` credentials are
   rejected; avoid embedding secret tokens in query strings as well (sink URLs are stored in the
   consumer registry and `sinks.json`, though URL errors are redacted).
2. Register the URL (swap in your actual port and path):

   ```sh
   hooklinesinker install --consumer mytool --sink http://127.0.0.1:4870/hook
   ```

3. Install or refresh the approved agent hooks as for polling. Read `sessions --json` after
   the listener is ready to populate the current live set. Apply the same compatibility rules
   to snapshot records and POST bodies. Within a ledger, key rows by `bindingId` and use
   [revisions](#ordering-updates) to reject older records, including delayed removals.
   A current `running: false` record removes its binding regardless of phase.
4. Poll again to recover missed updates. A missing row has no revision to compare. Prune
   only rows you knew about when the poll started and that haven’t been updated since.
   Skip pruning if the poll fails, reports `problems`, or contains records you can’t decode
   or account for. You can still merge valid records from a supported response. Re-register
   and hydrate when your listener restarts; registering again clears sink backoff.

Delivery is best effort, not an event history. Connection, response, and body each have a 200 ms
limit within a shared request and fan-out budget. A failed delivery isn’t retried; later live
events skip the failing sink for 10 seconds, doubling to at most 60, until a successful attempt
or re-registration. Sweep removals still get one attempt within the shared budget. Sink failure
doesn’t undo the state write: `doctor` reports `sink_state` and `last_sink_error`, while the
snapshot stays available. See [delivery details](status-lifecycle.md#consumer-contract-and-delivery).

Try the [Node example](../examples/README.md#sink-server) to see registration, hydration and
POST delivery. It applies records in arrival order; apps that merge both sources should use
[the ordering rules below](#ordering-updates).

## Protocol 1

[`src/protocol.rs`](../src/protocol.rs) defines the wire contract. CLI JSON envelopes and
individual status records have a `protocol` major. Refuse an envelope with a major you don’t
speak, skip records with unsupported majors, and report `problems` rather than treating an
unreadable store as “no sessions.”

A `sessions --json` response looks like this. Each webhook has the shape of one record in the
`sessions` array, without the envelope:

```json
{
  "protocol": 1,
  "sessions": [
    {
      "protocol": 1,
      "bindingId": "example-binding",
      "agent": "claude",
      "event": "PreToolUse",
      "phase": "working",
      "running": true,
      "observedAt": "2026-12-19T13:00:00Z",
      "revision": { "ledgerId": "e4957eef5f85615085397b2f981bc9d2", "sequence": 123 },
      "session": {
        "id": "example-session",
        "cwd": "/projects/widget",
        "transcriptPath": null,
        "permissionMode": "default"
      },
      "activity": { "tool": "Read", "subagents": 0, "turns": 3 },
      "process": { "pid": 42, "startedAt": "2026-12-19T12:55:00Z", "host": "workstation" },
      "terminal": null,
      "tmux": null,
      "git": { "branch": "main", "repo": "widget" },
      "remoteHost": null
    }
  ],
  "problems": []
}
```

### Identity and phase

- **Key a live row on `bindingId` within its source.** `(agent, session.id)` identifies a
  conversation, but the same conversation can run in more than one process. If you accept more
  than one ledger, scope rows as well as ordering by ledger; two ledgers can emit the same
  `bindingId`. Associate each webhook registration and poll command with its source so you
  can place unrevisioned records and empty snapshots, too. Legacy and revisioned records
  for the same binding can come from the same source. A record with an empty `session.id`
  can arrive by webhook before the conversation is known; it isn’t stored or returned in snapshots.
- **Branch on `running` and `phase`, not `event`.** Phases are `idle`, `working`, `permission`,
  `compacting`, and `unknown`. Treat an unfamiliar phase as `unknown`. The same phase may be
  sent again with updated details. `event` is a diagnostic label: it may be a native name, a
  `child:` update, a `resend:` correction, or a synthetic `swept` removal.
- **Display the reported phase.** With agents that expose child activity, a child can keep
  its root `working` or surface a permission wait. The exact policy varies by agent. See
  [child agents](status-lifecycle.md#child-agents).
- **Allow missing terminal identity.** Detached tmux panes and OpenCode 2.x server sessions can
  have no terminal. Use the [tmux rules](status-lifecycle.md#ingest-and-identity) if you need to
  resolve a session to a particular tab or pane.

Snapshots list live records oldest `observedAt` first, breaking same-second ties
deterministically by `revision` (`ledgerId`, then `sequence`) and then `bindingId`. They filter
out dead processes without removing their records; a later hook can still sweep and announce the
removal to push consumers.

### Ordering updates

When present, `revision` gives the order in which the ledger committed updates, even when
`observedAt` is the same. `ledgerId` is opaque. `sequence` is a positive, JavaScript-safe
integer that increases within that ledger; gaps are normal. The ID and counter survive process
restarts and `sessions reset`.

Keep the highest sequence for each (`ledgerId`, `bindingId`) pair. Ignore a smaller sequence
for that pair, even if it arrived later. After applying `running: false`, keep that sequence
so an older live record cannot bring the row back. An update to one binding does not make
updates to another binding stale. If you keep this guarantee for an active source, the
watermarks grow with the number of bindings seen. Neither a poll nor reset marks a cutoff at
which it’s safe to forget them. Discard them when retiring a source and no longer accepting
its outstanding deliveries.

A stored status has the same revision in a snapshot, a `sessions refresh-tmux` delivery, and a
`resend:` correction. Equal revisions identify the same committed status; a snapshot or
`sessions refresh-tmux` can still refresh tmux terminal metadata without creating a new
revision. When a record lacks `revision` (older producers, older stored records, or forward-only
events), fall back to `observedAt` until you’ve seen a valid revision for that source and
binding. After that, an unrevisioned record can’t supersede it. If you deliberately switch to an
older producer, hydrate it as a new source. Treat a malformed revision as a bad record, not a
legacy record. Do not compare sequences across ledger IDs.

### Optional details and compatibility

Keys use camelCase; `agent` values use the [CLI selectors](../README.md#agents). When
available, top-level optional fields on `StatusEvent` add:

- **`lastPromptAt`**: RFC 3339 UTC timestamp at second precision (e.g. `2026-12-29T12:15:00Z`)
  for the most recent observed root prompt event. Scoped to Claude and Codex `UserPromptSubmit`
  and Pi `agent_start` (compatible with existing Pi adapters); omitted when unknown, on legacy
  stored records, and for other harnesses. Native hook captures and adapter payloads can lack a
  reliable human-versus-automatic distinction, so indistinguishable automated turns also advance
  `lastPromptAt` conservatively.
- **`awaitingUser`**: boolean literal `true` when a Codex root has an open `request_user_input`
  wait, and omitted when resolved or unknown. The question's `PreToolUse` event maps to `idle`,
  though the current `phase` can change on an unrelated event while `awaitingUser` stays `true`.

When available, `session` adds `title`, `model`, `effort`, and
`permissionMode`. `activity` carries the current `tool`, failure `problem` (a snake_case token),
`contextPercent` (0–100), `subagents`, and `turns`. Current records include the two counts,
with zero when unknown or not yet counted; older records may omit `activity`. Turn counts cover
observed turns for the binding, not the conversation’s complete history. OpenCode
2.x counts delivered root user prompts; legacy OpenCode and Kilo don’t count turns.

For a Claude root `Stop` or `StopFailure`, `activity` also carries `backgroundTasks` and
`scheduledWakeups` — the number of live non-child background tasks (`shell`, `monitor`,
and future task types) and of session-scoped scheduled wakeups — plus
`backgroundTaskIds` and `scheduledWakeupIds` naming the locally actionable ones (live `shell`
tasks and `session_crons` entries; at most ten plain-token IDs across both lists, shell IDs
first). Treat an omitted count or ID list as unknown, not zero: an older build, or a stop whose
host sent no usable array, omits it, while a present zero means the host reported none. Both
counts and ID lists clear at the session’s next root turn start, and an unrelated event keeps
the last stop’s values. These fields describe the last observed root stop, not the instant of a
query or poll: a later stop re-reports them, and a consumer re-checks on later events before
acting. An `idle` Claude row whose last stop carried `backgroundTasks` or `scheduledWakeups`
above zero was paused on that work, not ended; what you conclude from it is your own policy. See
[session details](status-lifecycle.md#session-details).

Values are merged before delivery, so consumers display what a record carries rather than
merging raw events. Detail-only changes such as a model switch may appear in the snapshot
before the next push update. See [session details](status-lifecycle.md#session-details) for
how fields are sourced, sanitized, and cleared.

New optional fields don’t require a new protocol major. Rust’s `Agent` enum is closed despite
protocol 1 adding agent values over time: upgrade your decoder or skip unknown agents before
performing typed decoding. Use the CLI below the app boundary instead of reading private state
files. Prompts, tool inputs and outputs, and transcript contents aren’t sent, but status can
include paths, titles, and machine and terminal details. Register only endpoints you trust, and
avoid putting credentials or secret tokens in sink URLs.

### Nested identity, problem, and CLI envelope schemas

Nested optional identity objects inside `StatusEvent` (each field is `string | null`):

- **`TerminalIdentity`** (`terminal`): `{ "sessionId", "terminalType", "kittyListenOn", "kittyPid" }`.
- **`TmuxIdentity`** (`tmux`): `{ "pane", "sessionName", "socket" }` (`socket` defaults to `null` on older records).

`problems` uses structured `HealthProblem` objects in `sessions --json`, and plain `string[]`
in every other JSON envelope:

- **`HealthProblem`** (`sessions --json` `problems[]`): `{ "observedAt": "<RFC3339 UTC>", "message": "<string>", "kind": { "type": "ingest"[, "agent": "<agent>"][, "event": "<event>"] } | { "type": "sweep" | "other" | "sinkFanout" } | { "type": "sink", "consumer": "<name>" } }`. Sink kinds are filtered out of `sessions --json` and reported by `doctor` instead. On the `ingest` kind the optional `agent` names the emitting harness. The optional `event` names the hook event and is recorded only alongside a known harness and only when the event is in that harness's known vocabulary. `ingest` records written before these fields existed carry neither.
  On a Pi idle write that did not reach the ledger, the `ingest` kind also carries `"failure": { "cause": "busy" | "error", "attempt": <n>, "maxAttempts": <n> }`. `busy` means the ledger lock stayed held. Below `maxAttempts`, another attempt followed unless newer activity replaced it; at `maxAttempts`, the adapter gave up. `error` is not repeated. Problems are listed for ten minutes. If Pi became stuck on `working` within that time without such an entry, no failed write was recorded: an async run is still held as `working`, Pi did not report the settlement, the adapter or binary is older than this field, or the helper was stopped or never started.

CLI `--json` envelopes and exit contracts (every envelope starts with `"protocol": 1`):

| Command | Payload fields (besides `protocol`) | Exit code & stderr |
|---|---|---|
| `version --json` | `version: string` | Always `0`. |
| `sessions --json` | `sessions: StatusEvent[]`, `problems: HealthProblem[]` | Always prints JSON and exits `0` (even on store open/read failure, reported in `problems`). Plain text prints `problem:` on stderr and exits `1` on open/read failure. |
| `consumers --json` | `consumers: [{ name, protocol, capabilities, sink }]`, `problems: string[]` | Always prints JSON and exits `0` (store open/read failure reported in `problems`). Plain text exits `1` on open/read failure. |
| `sessions reset --json` | `removed: number`, `problems: string[]` | Prints `problems` to stderr too; exits `1` if `problems` is non-empty, `0` otherwise. |
| `sessions retain <id> --json` | `bindingId: string`, `retained: boolean`, `problems: string[]` | Prints `problems` to stderr; exits `0` when `retained` is `true`, `1` when refused or failed. |
| `sessions refresh-tmux --socket PATH --json` | `socket: string`, `refreshed: number`, `problems: string[]` | Prints `problems` to stderr; exits `1` on empty socket, store open/read failure, or tmux lookup failure; exits `0` otherwise (including sink failures). |
| `hooks status --agent AGENT --json` | `agent`, `state` (`missing \| installed \| drifted \| unsupported`), `path`, `entries: [{ event, groupIndex, command }]`, optional `reason` | Exits `0` with JSON on success; exits `1` with a stderr message (no JSON) on error reading status. |
| `doctor --json` | `version: string`, `checks: [{ name, ok, detail }]`, `exitCode: 0 \| 1` | Exits with `exitCode` (`0` if every check is `ok`, `1` otherwise). Checks (11): `version`, `permissions`, `active_executable`, `active_version_target`, `consumer_parse_problems`, `hook_status`, `status_parse_problems`, `dead_records`, `last_sink_error`, `sink_state`, `ingest_problems`. |

## Reset for a consumer

`sessions reset --json` deletes the shared status records, leaving hooks, consumers, and the
active binary in place:

```json
{ "protocol": 1, "removed": 3, "problems": [] }
```

Exit 0 means the reset completed, including an empty ledger. Exit 1 means the reset failed or
could only remove some records. The JSON is still printed and counts actual removals;
`problems` contains strings, also written to stderr. Refresh your view with a new snapshot
on either outcome, keeping the last seen revisions. Reset doesn’t announce removals for live
rows or return a delivery cutoff: an unseen pre-reset POST can still arrive afterward, and a
post-reset hook can arrive before the reset response. Running sessions reappear on their next
hook. See [reset semantics and recovery](status-lifecycle.md#reset).

## Bundle the CLI

- **Node or Electron:** package the binary for each target, for example via `extraResources`.
  Spawn with `child_process.execFile` and an argument array. Run a sink in the main process.
- **Tauri or Rust:** ship a sidecar (`externalBin`) or spawn the binary with `std::process::Command`.
- **Native macOS:** bundle an auxiliary executable under `Contents/MacOS` and use `Process`
  with an argument array. Sign the nested binary as part of your app’s signing process.

Use the [release assets and attestations](installation.md#get-the-binary) when pinning a binary.
Consumers with an independently managed binary can [declare its path](installation.md#declare-a-deployed-executable)
instead of promoting a private copy. Don’t pin a private `versions/` path inside your own hook
configuration: the active path is managed by `hooks install`.
