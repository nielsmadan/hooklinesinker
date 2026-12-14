# Native CLI validation

Eleven agents are supported; Antigravity is a twelfth configuration profile with
provisional lifecycle support. Configuration status reports owned artifact integrity,
not host discovery, trust, authentication, or successful hook delivery.

Cursor is the thirteenth configuration profile. Its implementation was checked against
the installed CLI `2026.11.05-86047df` on 2026-11-07, including the bundle's hook loader,
response validation and lifecycle call sites. Fixture coverage includes generated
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
follow-up probes on 2026-11-13–14. Versions are evidence pins, not minimum-version promises.

| CLI | Contract pin | Native observation | Remaining native checks |
|---|---|---|---|
| Devin | 3000.11.234, build `92c83011d113`; bundled hook documentation | Version/help and isolated auth status; prompt stopped at login | Discovery, inherited Claude suppression, tool/permission/stop/end delivery and owner death |
| Goose | 1.57.0; source `30bba95105e59bc3e7df624cf6b4d433690cfe12` | Version/help; prompt stopped because no provider was configured | Discovery and complete turn/tool/failure/session-end delivery; desktop remains outside scope |
| GitHub Copilot | 1.0.105; official hook reference | Version/help; prompt stopped during account-validation network request, including after public CA retry | Discovery, sandbox access, inherited Claude suppression, permission notifications, `/clear`, and crash/timeout handling |
| Antigravity | `agy` 1.5.8 and 1.5.9 (1.1.11 and 1.4.12 earlier) | Authenticated print/interactive probes captured CLI-owned callbacks, separate child conversations, and parent `Stop(false)` without a later settling event; 1.5.8 sent `transcript_full.jsonl` | Unsupported: idle settlement and child identity are insufficient. Cancellation, killed-child settlement, backend lifetime, and host timeout/crash handling remain unverified. See the [decision](../decisions/0006-antigravity-hooks-cannot-establish-reliable-status.md). |
| Kilo | 7.8.25; source `b3b2f3d1d9460e3de0bcf528d757c0e8ac4cbb2c` | Generated standalone plugin loaded; explicit-model turn succeeded; actual Kilo PID and native disposal removal observed | Background children/wake settlement, overlapping permissions, compaction and long-lived shared backend teardown |

The Kilo turn used `openrouter/openai/gpt-4.1-mini`. Its default provider selection
failed before that successful explicit-model run. Antigravity's successful callback delivery
does not establish lifecycle support; the local transcript-path fix was withdrawn. An earlier helper-only probe found that a held status
lock delayed neutral `Stop` output by 10.518 seconds. Ingest now shares a 1.5-second
deadline across lock waits and delivery; controlled Cursor and Antigravity CLI fixtures
require their neutral responses before the five-second host deadline while the lock stays
held. SIGTERM produced no neutral output in the earlier probe. Host handling of termination
and timeouts remains unverified. See [the Antigravity support gates](../hooks-and-adapters.md#antigravity-cli--provisional-support-blocked).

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

The built CLI was exercised for all twelve profiles: missing/install/status,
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
[wire compatibility contract](../../README.md#protocol-1).
