# Native CLI validation

Eleven agents are supported. Antigravity and Cursor have hook configuration profiles but
are not counted as supported. Configuration status reports the installed artifact’s state,
not host discovery, trust, authentication, or successful hook delivery.

Cursor’s implementation was checked against the installed CLI `2026.11.05-86047df` on
2026-11-07, including the bundle's hook loader, response validation, and lifecycle call sites.
Fixture coverage includes generated
commands, neutral responses on handled failures, configuration preservation/drift,
conversation identity, project-directory precedence, startup ordering, tool/stop
transitions, resume, parallel conversations, child isolation and producer detection.
Controlled Node owners also exercise the installed command through real process lookup,
including compact options, persisted session identity and malformed-JSON diagnostics.
Privacy regressions inspect both stored records and sink bodies. Held-lock fixtures cover
ingestion, consumer lookup, convergence and health reporting under the shared deadline.
An isolated generated-hook install/status/uninstall and native `--version` succeeded.
The no-tools `--print` prompt exited 1 with `Authentication required`, before any
native hooks arrived. Native startup/prompt/tool success and failure/stop/resume/exit,
foreign-deny precedence, compaction and child-isolation checks remain blocked on
authentication. Supply an already-injected `CURSOR_API_KEY` to the isolated smoke
process to continue; do not copy credential stores. Native delivery remains a required
validation gate; source inspection and payload fixtures do not close it.

The five additions were initially checked on 2026-11-01; the Antigravity row includes
follow-up probes on 2026-11-13–14 and 2026-12-19. Versions are evidence pins, not minimum-version promises.

| CLI | Contract pin | Native observation | Remaining native checks |
|---|---|---|---|
| Devin | 3000.11.234, build `92c83011d113`; bundled hook documentation | Version/help and isolated auth status; prompt stopped at login | Discovery, inherited Claude suppression, tool/permission/stop/end delivery and owner death |
| Goose | 1.57.0; source `30bba95105e59bc3e7df624cf6b4d433690cfe12` | Version/help; prompt stopped because no provider was configured | Discovery and complete turn/tool/failure/session-end delivery; desktop remains outside scope |
| GitHub Copilot | 1.0.105; official hook reference | Version/help; prompt stopped during account-validation network request, including after public CA retry | Discovery, sandbox access, inherited Claude suppression, permission notifications, `/clear`, and crash/timeout handling |
| Antigravity | `agy` 1.6.1, following 1.5.8 and 1.5.9 | Native hooks carried a root ID and `transcript_full.jsonl`. An ordinary late-finishing child and a targeted child kill both let the root reach idle. An early child message reproduced the missing final root `Stop`. | Provisional: root idle settlement and cancellation remain unreliable. Interactive Esc, nested children, approval waits, backend survival and host timeout/crash handling were not retested. |
| Kilo | 7.8.25; source `b3b2f3d1d9460e3de0bcf528d757c0e8ac4cbb2c` | Generated standalone plugin loaded; explicit-model turn succeeded; actual Kilo PID and native disposal removal observed | Background children/wake settlement, overlapping permissions, compaction and long-lived shared backend teardown |

The Kilo turn used `openrouter/openai/gpt-4.1-mini`. Its default provider selection
failed before that successful explicit-model run.

## Antigravity CLI recheck

### agy 1.6.2 interactive

On 2026-12-23, real `agy` 1.6.2 and Hooklinesinker 1.8.0 ran in disposable homes with
a loopback Gemini endpoint. The fixture scripted model responses and used the native
interactive CLI, including its ordinary per-terminal language server.

- The ledger was empty before the first prompt. That prompt's root `SessionStart`
  recorded the native UUID under the independently checked CLI PID and start time.
  A `SessionStart` probe named `aaa-order-probe` saw an empty ledger. A probe named
  `zz-callboard-autojoin` saw the committed root before `PreInvocation`, including
  with the canonical Hooklinesinker command installed. A separate multiline
  `--prompt-interactive` fixture exposed its first-line marker in the native hook's
  `lastUserInput` at both probe positions.
- A plain turn reached idle on the root's `Stop(fullyIdle: true)`. A child that reported
  only on completion also settled through a final root `Stop(true)`. With an early
  child update, the root emitted a second `Stop(false)` before the child emitted its own
  `Stop(true)`. The root still showed working 15 seconds after the child hook.
- Esc interrupted a turn while the model request was outstanding. The root stayed
  working, with neither `PostInvocation` nor `Stop` observed during the next ten
  seconds with the CLI alive.
- Immediately after `/new` the original row remained visible. A prompt in the new
  conversation added a second root under the same process generation. Bellhop 0.5.0
  reported both conversations reachable. Selecting the original through `/resume`
  left both records unchanged until the next prompt ran under the original UUID.
  Both rows disappeared from live polling after the CLI exited.

Capture the original UUID during startup and match its `process.pid` and
`process.startedAt` to the launch. The ledger records observations of each root, and
multiple roots can share a process and a reachable language server. An in-flight turn
with no fresh root `Stop(true)` has unknown settlement. Verify exit independently
against the pinned process generation.

### agy 1.6.1 loopback recheck

On 2026-12-19 the real `agy` 1.6.1 ran in an isolated home against a loopback model
fixture. The model was scripted, but the CLI created, messaged, and stopped real child
conversations. The [1.5.22 release notes](https://github.com/google-antigravity/antigravity-cli/releases/tag/1.5.22)
record the fix: “Fixed custom `hooks.json` command hooks omitting `rootConversationId` (including inside subagents) and `PostToolUse result` fields from their JSON input payloads.”

- When the child sent an update before completing, the root ran again and emitted a second
  `Stop(fullyIdle: false)`. The child then emitted `Stop(fullyIdle: true)`, but no later root
  `Stop` arrived within 15 seconds with the CLI still alive. This reproduced both with the
  recorder alone and with the generated Hooklinesinker hooks installed.
- Cancelling an active ACP turn returned `cancelled`, but emitted no settling hook during
  10 seconds with the process alive. [#1348](https://github.com/google-antigravity/antigravity-cli/issues/1348)
  is the related interactive interruption report: “After Esc or Ctrl+C, no hook runs at all:
  no `Stop`, no `PostInvocation`, and nothing later, not even when the next prompt is sent.”

With the generated hooks installed, both `sessions --json` and a recording sink saw only the
root, under the real CLI PID. A plain turn reached idle and an ordinary late child settled
through the root's `Stop(true)`. An early child update still left the root working. After
the CLI exited, the root was no longer reported as live.

An earlier helper-only probe found that a held status lock delayed neutral `Stop` output by
10.518 seconds. Ingest now shares a 1.5-second deadline across lock waits and delivery;
controlled Cursor and Antigravity CLI fixtures require neutral responses before the
five-second host deadline while the lock stays held. SIGTERM produced no neutral output
in the earlier probe. See [ADR 0006](../decisions/0006-antigravity-hooks-cannot-establish-reliable-status.md)
for the remaining support criteria.

## OpenCode 2.x adapter

The generated plugin was exercised on OpenCode 2.5.1 and 1.19.6 with isolated
configuration, a loopback model and a recording sink. These are tested versions, not
minimum-version guarantees. Both use the same install command and plugin file.

- **2.5.1:** polling and sink delivery agreed on phase and delivered root-user counts.
  The check covered child work and resume, independent roots, compaction, interruption
  and recovery, deletion, fork, move and in-process reload. A user prompt queued before
  restart counted when delivered after restart; a synthetic item delivered alongside
  it did not. One server serving two repositories reported each session's Git identity,
  with no terminal or tmux attributed to either session.
- **1.19.6:** a request through the native server reported working and idle, with zero
  turns and the existing terminal attribution. Kilo 7.8.25 passed the same legacy
  lifecycle check and removed its root on disposal.

The adapter harness additionally exercises explicit selection, overlapping permissions,
location filtering and hook backlog. Those are fixture checks, not native observations.

## What fixtures establish

Before Cursor was added, the built CLI was exercised for the other twelve profiles: missing/install/status,
byte-preserving reinstallation, uninstall, two-consumer retention, and final-consumer
removal. Controlled processes exercised normalized lifecycle, PID attribution, polling
and loopback-sink parity, malformed input recovery, delayed sinks, and owner death.
Those process fixtures are not native-agent executions. The native command profiles
ran their installed shell commands; OpenCode, Kilo and Pi also have installed-artifact
adapter harness coverage for host callbacks, queues, permissions and disposal.

Ownership fixtures cover foreign-handler preservation, unsupported namespaces and
execution overrides, duplicate/timeout drift, and repair. The actual pre-feature
1.3.0 binary was used to install the existing seven profiles before refreshing with
the expanded build. Both builds report 1.3.0, so a healthy equal-version activation
correctly reused the older binary; an isolated missing-binary repair activated the
new build before the twelve-profile refresh. This is not evidence of a newer-version
promotion; use the [two-version upgrade procedure](../tests/shared-upgrade/README.md)
when release binaries are available.

Existing-seven native agents were not prompted again for this change. Their coverage
is the CLI regression checks and the existing adapter/lifecycle suites. No fixture
or failed authentication attempt is counted as native delivery evidence.

## Repeating a native check

Use the [isolated smoke procedure](../tests/native-agent-smoke/README.md). It supplies
complete commands and environment isolation without depending on retained scratch
scripts or copying credential stores. A blocked check stays blocked until its stated
prerequisite exists; it does not justify changing the user's active configuration.

Protocol remains 1. Older Rust SDKs have a closed `Agent` enum: upgrade before typed
decoding of `devin`, `goose`, `copilot`, `kilo`, `cursor`, or `antigravity`, or skip unknown-agent
records before decoding. Exhaustive matches may need changes. See the
[wire compatibility contract](../consumer-integration.md#protocol-1).
