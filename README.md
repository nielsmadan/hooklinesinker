# hooklinesinker

I am working on an app ([Juggler](https://github.com/nielsmadan/juggler)) and a CLI ([ringleader](https://github.com/nielsmadan/ringleader)) that both consume agent status hook events from multiple agents. I did not want to register both the app and the CLI in every hook config for every agent. So I built this little CLI utility. Hook events from any supported agent (Claude Code, Codex, OpenCode, Pi, Factory Droid, Qwen Code, Kimi Code CLI, Devin CLI, Goose CLI, GitHub Copilot CLI, Kilo CLI) get sent to hooklinesinker, which keeps its own queryable state on session status and forwards normalized events. Other apps can register with hooklinesinker to receive the the events directly as well.

Eleven CLI agents are supported. Antigravity CLI has [provisional hooks](docs/hooks-and-adapters.md#antigravity-cli--provisional-support-blocked), included in configuration management but not counted as supported. The hooks distinguish roots from children, but can miss when a root becomes idle; hls remains hooks-only. See [why Antigravity support is blocked](docs/decisions/0006-antigravity-hooks-cannot-establish-reliable-status.md) before revisiting the integration.

Cursor CLI hooks are implemented; see the [Cursor contract](docs/hooks-and-adapters.md#cursor-cli)
and [native validation status](docs/reference/agent-validation.md) before enabling them.

This is just a little piece of plumbing, but if you're building anything that needs agent lifecycle status hook events, it might save you some time. It can be installed standalone or integrated into your own app. See [Integrating](#integrating).

Before long I will probably need some other hook event and add it here as well, but so far it's status only. If you have a use case, let me know and it might motivate me to add it.

Today's consumers:

- **[Juggler](https://github.com/nielsmadan/juggler)** bundles it and subscribes to a sink.
- **[ringleader](https://github.com/nielsmadan/ringleader)** bundles it and polls `sessions --json`.
- You can also install it on its own — see *Standalone install*.

[Install](#install) · [Commands](#commands) · [Protocol](#protocol-1) ·
[Integrating](#integrating) · [Paths](#paths) · [Diagnostics](#diagnostics) ·
[Development](#development) · [Releasing](#releasing)

For implementation flows, design decisions, and manual check procedures, start at the
[documentation index](docs/overview.md).

## Install

You normally do not install this yourself. A consumer ships the binary and activates it on
request (`rl data presence install`, or Juggler's integration hub). The first activation copies
the binary into `~/.local/share/hooklinesinker/versions/<version>/`, points
`~/.local/share/hooklinesinker/bin/hooklinesinker` at it, and registers the consumer.

### Standalone install

```sh
just install                              # build and install the current checkout via Cargo
hooklinesinker install --consumer me       # activate + register
hooklinesinker hooks install --agent claude
hooklinesinker sessions --json
```

Re-running `just install` replaces the Cargo-installed command with the current source build.
`just uninstall` removes that Cargo installation. Consumer registration and the shared active
binary have their own lifecycle: `hooklinesinker uninstall --consumer me` removes your consumer,
and the hooks and active binary are removed when the last consumer leaves.

`hooklinesinker install --consumer NAME` is idempotent and cooperative: a newer protocol-compatible
binary that is already active is reused rather than downgraded. Hook configuration is updated
separately with `hooks install --agent AGENT`, which reconciles owned entries in place.
See [installation](docs/installation.md) for the three installation lifecycles.

## Commands

```sh
hooklinesinker version [--json]                  # version + protocol major
hooklinesinker --version                         # standard CLI version string
hooklinesinker sessions [--json]                 # every live session (the point of all this)
hooklinesinker sessions reset [--json]           # delete every session record; hooks and consumers stay
hooklinesinker consumers [--json]                # who is registered
hooklinesinker doctor [--json]                   # every self-check; nonzero on a real fault
hooklinesinker install --consumer NAME [--sink URL | --no-sink] [--executable PATH | --no-executable]
hooklinesinker uninstall --consumer NAME
hooklinesinker hooks install|status|uninstall --agent claude|codex|opencode|pi|droid|qwen|kimi|devin|goose|copilot|kilo|antigravity|cursor
hooklinesinker ingest --agent AGENT --event EVENT   # what the installed hooks call
```

`sessions` and `consumers` print a human-readable summary by default. Use `--json` for the
versioned consumer interface.

## Protocol 1

Everything a consumer reads is versioned by a `protocol` major. Consumers must refuse an
envelope whose `protocol` is not one they speak, and skip individual records whose own
`protocol` they do not speak, rather than guessing.

`sessions --json` emits:

```json
{
  "protocol": 1,
  "sessions": [
    {
      "protocol": 1,
      "bindingId": "…",
      "agent": "claude",
      "event": "PreToolUse",
      "phase": "working",
      "running": true,
      "observedAt": "2026-09-04T00:00:00Z",
      "session": {
        "id": "…",
        "cwd": "/path",
        "transcriptPath": null,
        "model": "claude-opus-4-1",
        "effort": "high",
        "permissionMode": "default"
      },
      "activity": { "tool": "Bash", "subagents": 1, "turns": 3 },
      "process": { "pid": 42, "startedAt": "…", "host": "…" },
      "terminal": { "sessionId": "…", "terminalType": "iterm", "kittyListenOn": null, "kittyPid": null },
      "tmux": { "pane": "%1", "sessionName": "main", "socket": "/private/tmp/tmux-501/default" },
      "git": { "branch": "main", "repo": "hooklinesinker" },
      "remoteHost": null
    }
  ],
  "problems": [{ "observedAt": "…", "message": "…" }]
}
```

Keys are camelCase. `agent` is kebab-case (`claude`, `codex`, `opencode`, `pi`, `droid`, `qwen`,
`kimi`, `devin`, `goose`, `copilot`, `kilo`, `antigravity`, `cursor`). `phase` is snake_case (`idle`, `working`, `permission`, `compacting`, `unknown`).
Rust deserialization maps unfamiliar phase values to `unknown` when the rest of the record can
be decoded; consumers in other languages should provide the same fallback.
Protocol 1 retains its wire fields when implemented agents are added. Older Rust SDKs use a
closed `Agent` enum: upgrade before consuming newly implemented agent values, including `devin`, `goose`, `copilot`, `kilo`, `cursor`, and provisional `antigravity` records, or skip unknown-agent records
before typed decoding; exhaustive matches may also need updating. This does not add an
unknown-agent fallback to ingestion. Release-time crate compatibility remains a separate review.

`event` carries each agent's own spelling and has no single casing: PascalCase for the native
agents (`SessionStart`) plus Copilot’s lowercase `notification`, snake_case for Pi (`session_start`), dot-case for OpenCode and Kilo
(`session.created`), plus the synthetic `swept`. A corrective re-send after fan-out carries the
stored event prefixed `resend:` (for example `resend:UserPromptSubmit`) instead of repeating it
verbatim. Branch on `phase` and `running`, which are normalized; treat `event` as a diagnostic
label rather than a dispatch key. A session can be forwarded again without a phase change, for
example when a child starts a tool while the parent waits on a permission prompt, so act on a
change of `phase` rather than on every record that carries it.

`phase` aggregates a session with any child agents it is tracking (Codex subagents, Droid Task
children) — a child's own activity can hold an idle parent `working` or surface its permission
request, but a child never gets its own row in `sessions --json`. A child-caused update carries
an `event` value prefixed `child:` (for example `child:PermissionRequest`), so a consumer can
tell it apart from the parent's own events. Claude's background tasks are tracked separately
from that mechanism: a live one just holds `Stop` at `working` instead of settling `idle`, with
no `child:` prefix and no permission surfacing. See
[status lifecycle](docs/status-lifecycle.md#child-agents) for the aggregation rule.

**Session details** are optional additions to protocol 1. `session` may carry `title`, `model`,
`effort` and `permissionMode`, which describe the conversation; `activity` carries `tool` (the
tool running now), `problem` (a snake_case token such as `rate_limit_error` or `interrupted`
from the last failed turn), `subagents` (always present, 0 when none run or the agent cannot
report them), `contextPercent` (0–100) and `turns` (always present: the turns started since
the session began, 0 for a new conversation). A key is absent when nothing is known, and records
written by older binaries have no `activity`; decode every detail leniently. Values are sticky:
each record carries the latest known value until an event sets or clears it, so a consumer
displays what it receives rather than merging events itself. Some events only update details
(a model switch, for example); they change the stored record but are not sent, and their values
arrive with the session's next event. Droid's `PostToolUse` is the exception: it clears the tool
and is sent when that changes the record, without changing `phase`. Text is sanitized (control and format characters removed,
at most 120 characters); prompts, tool input and output, and message bodies are never read. See
[session details](docs/status-lifecycle.md#session-details) for the merge rules.

Codex session names are read from its local session index (`CODEX_HOME`, default `~/.codex`)
and exposed as `session.title`. A rename is picked up on the next root hook event.

**A session id is only unique within one agent.** Key on `(agent, session.id)`, or on
`bindingId`, which also separates two terminals driving the same native session.

`terminal` is null for a tmux pane without an attached client. For an attached pane, tmux 3.8
and later can report the terminal environment of its clients. The most recently active client
with a recognized terminal identity is preferred. On older tmux, the session environment is used
when available. Include `ITERM_SESSION_ID`, `KITTY_WINDOW_ID`, `KITTY_LISTEN_ON`, `KITTY_PID` and
`WEZTERM_PANE` in tmux's `update-environment` to refresh it on attach. That environment is shared
among clients and can retain the identity of the last client that updated it after that client leaves.
The inherited terminal identity is the fallback when the tmux query yields no terminal identity.

`sessions --json` refreshes terminal identity for tmux panes, including sessions that attached or
detached since their last hook. A record whose tmux server cannot be reached keeps the terminal it
had. `tmux.socket` is null when the agent ran without `$TMUX`. Such a record keeps its stored
terminal and withholds it only when the default tmux server reports a detached pane in the same
tmux session.

An event whose `session.id` is empty (an agent announcing itself before its session id exists)
is delivered to sinks but never stored, so it can never appear in `sessions --json`.

`sessions --json` lists records oldest `observedAt` first, so a consumer replaying them in
order ends on the newest record for each terminal.

`sessions --json` and `doctor` never mutate the ledger; `sessions reset` is the one
explicit exception. A record whose process is gone is
filtered out of both, and removed by the next `ingest`, which fans out one `running:false`
event as it goes, so a poll landing between the kill and the next hook event cannot swallow
that notification.

Ingest also retires a previous foreground binding when the agent signals its replacement
in the same process and terminal. Retired bindings ignore late hooks and can be explicitly
resumed. Independent server sessions and recognized child sessions are preserved. OpenCode
sessions remain independent when another conversation is selected. The
[status lifecycle](docs/status-lifecycle.md) documents identity checks and fork handling.

`sessions reset --json` deletes every session record, live, dead or retired, and emits:

```json
{ "protocol": 1, "removed": 3, "problems": [] }
```

It exits 1 when the state store could not be opened, the ledger lock was not released within
10 seconds (retry later), the status directory could not be listed, or a record could not be
removed; and 0 otherwise, including when there was nothing to remove. The envelope is printed
on exit 1 too, with `removed` counting what was deleted. Its problems are plain strings, as in
`consumers --json`, and are also written to stderr as `problem: …` lines in both modes, so a
caller that treats a nonzero exit as failure can show them without parsing stdout. Without
`--json`, the `removed` line is printed only when the reset ran.
Consumer registrations, hooks, the health log and the active binary are kept. Reset announces
each dead session with the same `swept` event as the ingest sweep and sends nothing for live
ones: each reappears with its next hook, normally under the same `bindingId` (see
[reset](docs/status-lifecycle.md#reset) for the exceptions).

`problems` is never dropped on the floor: a consumer that cannot answer must say so rather than
report an empty, healthy-looking result.

**Sinks.** A consumer that registers with `--sink URL` gets each event POSTed as JSON to that URL
as it happens, instead of polling. Plain HTTP is accepted only for loopback hosts; remote sinks
must use HTTPS. A failed delivery is not retried; it is recorded in the health log and starts a
backoff for that consumer's sink (10 seconds, doubling to at most a minute) during which live
events are not sent to it; `swept` events still get one attempt. The first successful delivery
clears the backoff, and so does a new `install` for the consumer. `doctor` reports each sink's
state (`sink_state`) and the last failure (`last_sink_error`); sink failures are left out of
`sessions --json` problems, which describe the ledger. Network timeouts bound each delivery
phase; handled delivery failures do not fail the agent hook. See
[decision 0008](docs/decisions/0008-sink-backoff.md).

## Integrating

Two models, matching the two consumers above. Runnable, integration-tested examples live in
[`examples/`](examples/).

### Pull — CLIs, scripts, anything short-lived

Do not register a sink; ask when you care.

1. Locate or ship the binary (see *Bundling* below) and run
   `hooklinesinker install --consumer yourname` once (`yourname` must start with a lowercase
   letter or digit, and contain only lowercase letters, digits, `_` or `-`). It is idempotent
   and cooperative, so running it on every startup is safe.
2. Run `hooklinesinker hooks install --agent <agent>` for the agents your users approve. It
   edits their agent config, so ask first.
3. When you need state, run `hooklinesinker sessions --json` and parse the envelope: refuse a
   `protocol` you do not speak, skip records you do not understand, key on `(agent, session.id)`
   or `bindingId`, and surface `problems` instead of treating them as an empty result.

This is ringleader's model (`ringleader/presence.py`).

### Push — long-running apps (menu bar, Electron, Tauri, native)

Register a sink and receive every event as it happens.

1. Start a loopback-only HTTP server. Each event arrives as one `POST` with a `StatusEvent` JSON
   body. Answer 2xx fast: the sender has separate 200 ms connection, response and body timeouts
   and never retries, and a failed or slow answer pauses deliveries to your sink for up to a
   minute. Do your real work after responding.
2. Register: `hooklinesinker install --consumer yourname --sink http://127.0.0.1:PORT/hook`.
3. Hydrate: after your server is listening, run `sessions --json` once, applying the same
   protocol refusal, per-record skip, and `problems` handling as the Pull model, and feed the
   records through the same code path as live events, deduplicating by `bindingId` — a live
   event racing your hydration must not create two rows.
4. A `running:false` event removes the binding it names. Missed events are recoverable by
   re-running `sessions --json`; sink delivery is best-effort by design. Re-run `install` and
   hydrate whenever your server starts listening again: that clears any backoff on your sink.
5. `sessions reset` sends a `swept` event for each dead session and nothing for live ones. A
   consumer that offers a reset drops its own rows once the command succeeds; other push
   consumers keep live rows until each session's next event or their next hydration.

This is Juggler's model (`juggler/Services/HooklinesinkerClient.swift`, `HookServer.swift`).

### Bundling

- **Node / Electron**: ship per-platform binaries (e.g. `extraResources`), spawn with
  `child_process.execFile` (argument arrays, never a shell string); the sink server is a plain
  `http.createServer` in the main process. `examples/sink-server/` is exactly this pattern as a
  single dependency-free script.
- **Tauri / Rust**: ship it as a sidecar (`externalBin`) or spawn via `std::process::Command`;
  any small HTTP listener works for the sink.
- **Native macOS (Swift)**: bundle as an auxiliary executable under `Contents/MacOS`, spawn via
  `Process` with argument arrays, and mind code signing/notarization if you distribute: the
  nested binary is signed as part of your app. Juggler is the worked example.
- **Everywhere**: talk to it only through its CLI JSON (never read the state files directly).
  `SHA256SUMS` only proves transit integrity, so also verify authenticity with
  `gh attestation verify hooklinesinker-<artifact> --repo nielsmadan/hooklinesinker` before executing it.

## Paths

| Path | Holds |
|---|---|
| `$XDG_DATA_HOME/hooklinesinker/versions/<v>/hooklinesinker` | each installed version |
| `$XDG_DATA_HOME/hooklinesinker/bin/hooklinesinker` | symlink to the active version |
| `$XDG_STATE_HOME/hooklinesinker/status/` | latest recorded status per binding; dead records await ingest sweeping |
| `$XDG_STATE_HOME/hooklinesinker/consumers/` | one JSON record per consumer |
| `$XDG_STATE_HOME/hooklinesinker/health.json` | recent problems |
| `$XDG_STATE_HOME/hooklinesinker/sinks.json` | per-consumer sink failures and backoff |
| `$XDG_STATE_HOME/hooklinesinker/executable.json` | a declared active executable, when one is set |
| `~/.factory/hooks.json` | Factory Droid hooks (top-level event map, no `hooks` wrapper) |
| `$QWEN_HOME/settings.json` (default `~/.qwen`) | Qwen Code hooks |
| `$KIMI_CODE_HOME/config.toml` (default `~/.kimi-code`) | Kimi Code CLI hooks (`[[hooks]]`) |
| `~/.config/devin/config.json` | Devin CLI hooks (nested `hooks`) |
| `$GOOSE_PATH_ROOT/.agents/plugins/hooklinesinker/hooks/hooks.json` (default `~/.agents/plugins/...`) | Goose CLI plugin hooks |
| `$COPILOT_HOME/hooks/hooklinesinker.json` (default `~/.copilot/hooks/hooklinesinker.json`) | GitHub Copilot CLI version 1 direct hooks |
| `~/.cursor/hooks.json` | Cursor CLI version 1 direct hooks |
| `~/.gemini/config/hooks.json` | Antigravity provisional hooks |

Without `XDG_*` set these fall back to `~/.local/share` and `~/.local/state`. Both roots are
created `0700`.

Hooks are written into each agent's own configuration, and nowhere else:
`~/.claude/settings.json`, `~/.codex/hooks.json`,
`$OPENCODE_CONFIG_DIR/plugins/hooklinesinker-opencode.ts`,
`$KILO_CONFIG_DIR/plugins/hooklinesinker-kilo.ts` (default `$XDG_CONFIG_HOME/kilo` or `~/.config/kilo`),
`$PI_CODING_AGENT_DIR/extensions/hooklinesinker-pi.ts`, `~/.factory/hooks.json`,
`$QWEN_HOME/settings.json`, `$KIMI_CODE_HOME/config.toml`, `~/.config/devin/config.json`, Goose’s `.agents/plugins/hooklinesinker/hooks/hooks.json`, `$COPILOT_HOME/hooks/hooklinesinker.json`, and `~/.gemini/config/hooks.json` (Antigravity provisional hooks). Entries this tool wrote are
identified by their `command` naming this binary (and the generated OpenCode/Kilo/Pi plugin files
also carry an ownership marker), so an install reconciles its own entries and leaves
everyone else's alone. An entry or plugin that a config manager renders with a home-relative
path to the active binary counts as installed and is left as written; see
[hooks and adapters](docs/hooks-and-adapters.md#configuration-ownership).

Kimi's hook events (`TurnStarted`, `SessionHeartbeat`, etc.) require Kimi Code CLI **0.32.0** or
later; `hooks install --agent kimi` writes hooks regardless, but they only fire on a new-enough
CLI.

Droid reads its hooks at startup, so a `droid` session that was already running when the hooks
were installed will not report anything until it is restarted (it warns about the change in its
`/hooks` UI).

Codex's `Interrupt` hook returns an interrupted turn to idle while keeping its session live.
Existing installations need `hooks install --agent codex` again to register this event, then
approval in Codex's `/hooks` or the consumer's trust UI. Codex caps `Interrupt` and `SessionEnd`
at three seconds, including the timeout used in their trust hashes.
Codex's `config.toml` (including its `trusted_hash` machinery) is **not** touched. Trusting a
hook is the host application's business.

Codex's `SubagentStart`/`SubagentStop` hooks are what let a parent session stay `working` while
its subagents run (see [status lifecycle](docs/status-lifecycle.md#child-agents)). Existing
installations need the same `hooks install --agent codex` plus trust approval as above; Juggler
re-trusts newly registered entries automatically for users who had already trusted its hooks,
but first-time trust still goes through Juggler's "Enable in Codex" or `/hooks` directly.

## Consumer ownership

A consumer is a name plus a protocol, a capability list, and an optional sink. Registration is
additive and removal is scoped:

- `install --consumer X` adds X and activates a compatible binary. Running it again from a second
  tool adds only that tool's registration.
- `uninstall --consumer X` removes X. An unknown name is an error. Hooks and the active binary
  stay as long as **any** other consumer is registered.
- Removing the last consumer uninstalls the hooks for every agent and drops the active
  binary symlink and any declared executable.
- `install --consumer X --executable PATH` makes a deployed binary the active executable
  instead of a private copy; see [declaring an executable](docs/installation.md#declare-a-deployed-executable).

Removing one consumer preserves the installation used by the others. After the last consumer
leaves, old version directories and stored state remain; see [removal](docs/installation.md#remove-a-consumer).

## The privacy boundary

The state above is private to this binary. Consumers read it **only** through the CLI's JSON
commands, never by opening the files, so the protocol is the whole contract and the on-disk
shape stays free to change. Nothing is sent anywhere except to a sink URL a consumer explicitly
registered.

## Diagnostics

```sh
hooklinesinker doctor           # version, permissions, active executable and version, hook drift, sinks, parse faults
hooklinesinker doctor --json    # the same, machine-readable, with an exitCode field
hooklinesinker hooks status --agent codex --json
hooklinesinker consumers --json
```

`doctor` exits nonzero on a real fault (unparseable records, drifted or unsupported hooks, a
state root with the wrong permissions) and zero otherwise. Its `dead_records` check counts
records whose process is gone; it does not remove them.

When the ledger holds records that are wrong rather than dead, `hooklinesinker sessions reset`
clears it for every consumer. Running sessions come back with their next hook. Push consumers
keep the rows they already show, including the wrong ones, until they hydrate again; use the
consumer's own reset when it offers one (Juggler: Settings → General → Reset Sessions), or
restart it after resetting from the shell.

## Development

Install Rust with rustfmt and Clippy, Just, Lefthook, Python 3.9+, and Node 22.12+ with npm
(Node 24 recommended), then run:

```sh
just setup
just check
```

`just setup` installs the pinned adapter tools and Git hooks. `just check` runs TypeScript,
explicit-`any` lint, Python tooling tests, Rust formatting, Clippy, and Cargo tests.
For focused checks, adapter development, and local shared-binary iteration, see
[development and releases](docs/development-and-releases.md).

## Releasing

```sh
just release --dry-run
just release
```

Install [curtains](https://github.com/nielsmadan/curtaincall) first, then run from a clean,
current `main` checkout. It proposes a version from Git tags, runs checks, and asks for
confirmation before preparing and pushing the release commit and tag.
It needs Git credentials; GitHub CLI authentication is used only inside Actions.

The tag workflow builds and automatically publishes the release with macOS/Linux binaries
and `SHA256SUMS`. Wait for both CI and the release workflow to succeed. See
[the release procedure](docs/development-and-releases.md#prepare-and-publish-a-release)
for overrides, artifact verification, consumer updates, and failure recovery.
