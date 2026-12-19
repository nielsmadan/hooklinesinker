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
   non-loopback hosts, the sink URL must use HTTPS.
2. Register the URL (swap in your actual port and path):

   ```sh
   hooklinesinker install --consumer mytool --sink http://127.0.0.1:4870/hook
   ```

3. Install or refresh the approved agent hooks as for polling. Read `sessions --json` after
   the listener is ready to populate the current live set. Apply the same compatibility rules
   to snapshot records and POST bodies. Key rows by `bindingId`; guard newer events against an
   older snapshot racing them. When a record has `running: false`, remove that binding regardless
   of its phase.
4. Poll again to reconcile the whole set after a gap, including removing rows no longer in the
   live snapshot. Re-register and hydrate when your listener restarts. A new registration for
   its name clears sink backoff.

Delivery is best effort, not an event history. Connection, response, and body each have a 200 ms
limit within a shared request and fan-out budget. A failed delivery isn’t retried; later live
events skip the failing sink for 10 seconds, doubling to at most 60, until a successful attempt
or re-registration. Sweep removals still get one attempt within the shared budget. Sink failure
doesn’t undo the state write: `doctor` reports `sink_state` and `last_sink_error`, while the
snapshot stays available. See [delivery details](status-lifecycle.md#consumer-contract-and-delivery).

Try the [Node example](../examples/README.md#sink-server). This is how
[Juggler](https://github.com/nielsmadan/juggler) receives status updates.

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

- **Key a live row on `bindingId`.** `(agent, session.id)` identifies a conversation, but the
  same conversation can run in more than one process. A record with an empty `session.id` can
  arrive by webhook before the conversation is known; it isn’t stored or returned in snapshots.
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

Snapshots list live records oldest `observedAt` first. They filter out dead processes without
removing their records; a later hook can still sweep and announce the removal to push consumers.

### Optional details and compatibility

Keys use camelCase; `agent` values use the [CLI selectors](../README.md#agents). When
available, `session` adds `title`, `model`, `effort`, and
`permissionMode`. `activity` carries the current `tool`, failure `problem` (a snake_case token),
`contextPercent` (0–100), `subagents`, and `turns`. Current records include the two counts,
with zero when unknown or not yet counted; older records may omit `activity`. Turn counts cover
observed turns for the binding, not the conversation’s complete history. OpenCode
2.x counts delivered root user prompts; legacy OpenCode and Kilo don’t count turns.

Values are merged before delivery, so consumers display what a record carries rather than
merging raw events. Detail-only changes such as a model switch may appear in the snapshot
before the next push update. See [session details](status-lifecycle.md#session-details) for
how fields are sourced, sanitized, and cleared.

New optional fields don’t require a new protocol major. Rust’s `Agent` enum is closed despite
protocol 1 adding agent values over time: upgrade your decoder or skip unknown agents before
performing typed decoding. Use the CLI below the app boundary instead of reading private state
files. Prompts, tool inputs and outputs, and transcript contents aren’t sent, but status can
include paths, titles, and machine and terminal details. Register only endpoints you trust.

## Reset for a consumer

`sessions reset --json` deletes the shared status records, leaving hooks, consumers, and the
active binary in place:

```json
{ "protocol": 1, "removed": 3, "problems": [] }
```

Exit 0 means the reset completed, including an empty ledger. Exit 1 means the reset failed or
could only remove some records. The JSON is still printed and counts actual removals;
`problems` contains strings, also written to stderr. On success, clear your own cached rows if
your app initiated the reset. Hooklinesinker attempts sweep notifications for dead records,
not removals for live rows. Other consumers can refresh their snapshots; running sessions
reappear on their next hook. See [reset semantics](status-lifecycle.md#reset).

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
