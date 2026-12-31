# AGENTS.md

Rust CLI that owns agent status hooks for 13 CLI agents — 11 supported (Claude Code, Codex,
OpenCode, Pi, Factory Droid, Qwen Code, Kimi Code CLI, Devin CLI, Goose CLI, GitHub Copilot
CLI, Kilo CLI) plus Cursor and Antigravity (configuration-managed; Antigravity provisional and
blocked) — keeps a ledger of live sessions, and serves it to registered consumers (Juggler,
ringleader). `README.md` documents the surface; this file is the working brief.

## Commands

```sh
just setup           # cargo fetch --locked, npm ci, lefthook install, just doctor
just doctor          # check Rust tools, Python, Node, npm, and Git hooks
just install         # install or replace the Cargo-installed CLI on PATH
just uninstall       # remove the Cargo-installed CLI
just check           # adapter checks, Python script tests, rustfmt, Clippy, Cargo tests
just check-adapters  # strict TypeScript checks and type-aware Oxlint
just check-dist      # assemble dist/ from downloaded build artifacts and verify binary version
just test            # cargo test --locked (unit + integration + lifecycle + cli + examples + ts_adapters)
just lint            # Clippy (--locked --all-targets --all-features -D warnings) + npm run lint
just format          # cargo fmt
just build-release   # build dist/ artifacts for requested/all four targets + SHA256SUMS
just refresh-active  # release-build and atomically replace the active private binary (local iteration)
just release         # propose/confirm version via curtains, update Cargo/CHANGELOG, push tag
just release --dry-run  # preview release notes and version without checks, edits, or push
just clean           # cargo clean and remove dist/
```

`cargo test --test ts_adapters` needs Node 22.6+ for type stripping; without it those tests
print `SKIP` and pass, so a green run on a Node-less machine proves less than it looks.
Development tooling requires Python 3.9+, Node 22.12+ with npm, and `npm ci`. `lefthook.yml`
runs `rustfmt --edition 2024 --check` and `cargo clippy --locked` on staged `.rs` files at
`pre-commit`, and runs `curtains run -- just check` at `pre-push` (falling back to `just check`
when `curtains` is absent). CI runs `just check` on Linux, runs `cargo test --locked` and the
Python script tests (`scripts/test_*.py`) on macOS (`aarch64-apple-darwin`), builds all four
release targets, and runs `just check-dist` on `main` and manual dispatch.

`just release minor`, `just release patch`, and exact versions use the same confirmation flow.
Release from a clean `main` checkout with complete history and matching origin tags. After
checks and confirmation, `curtains` runs `scripts/prepare_release.py` (updating `Cargo.toml`
and `Cargo.lock`), prepends the `CHANGELOG.md` entry, creates a signed commit and annotated
tag, and atomically pushes `main` and the tag. Check both CI and the release workflow; never
replace a public tag. See [development and releases](docs/development-and-releases.md).

`just install` manages only Cargo's binary on `PATH`. Consumer registration, sink settings, and
shared binary activation use `hooklinesinker install --consumer NAME [--sink URL | --no-sink]
[--executable PATH | --no-executable]`; remove a consumer with
`hooklinesinker uninstall --consumer NAME`; manage agent config with
`hooklinesinker hooks install|status|uninstall --agent AGENT`; inspect or maintain state with
`sessions [--json]`, `sessions reset`, `sessions retain <binding-id>`, and
`sessions refresh-tmux --socket PATH`.

## Protocol

One `protocol` major (currently 1) versions everything a consumer reads. `src/protocol.rs` is
the wire contract: camelCase keys, kebab-case agents, snake_case phases. Every committed record
and announced removal carries an optional monotonic `StatusRevision` (`{ ledgerId, sequence }`,
reserved durably in `revisions.json`). Consumers refuse envelopes with an unknown `protocol`
and skip individual records with one.

Changing a field in `src/protocol.rs` changes an installed-binary-to-installed-app contract —
Juggler decodes it in `HooklinesinkerStatus.swift`, ringleader in `presence.py`. Additive
optional fields are safe; anything else needs a protocol bump and both consumers updated.

## Promises

Never narrow these 10 load-bearing invariants:

1. **`ingest` always exits 0, bounded by timeouts.** Host timeouts live in `src/events.rs`
   (converted via `HookTarget::timeout_value` in `src/agents.rs`), ingest's 1.5s cooperative
   budget and 1s fan-out budget live in `src/ingest.rs`, and the TypeScript adapters enforce
   2s kill timers and bounded queues in `adapters/*.ts`. Handled failures go to `health.json`
   (numbered Pi attempts to `ingest-failures.json`, under its own lock) and stderr, never as a nonzero exit into the host.
2. **Status-only privacy boundary.** No daemon, no event history, no transcripts, prompts, or
   tool I/O persisted or forwarded. JSON errors report position only; sink URLs (userinfo
   rejected) and TOML parse errors are redacted before hitting `health.json` or stderr.
3. **Reconcile, never overwrite foreign hooks.** Command-hook installers classify owned
   handlers (canonical path, home-relative spelling on POSIX-shell hosts, prior declared paths
   in `executable-history.json`, or standalone basename `hooklinesinker` invocations) and
   preserve foreign entries and shell wrappers verbatim. TypeScript installers match the
   `// hooklinesinker-generated protocol=1` marker and refuse foreign, different-protocol, or
   non-UTF-8 files. `HookState::Unsupported` is always left untouched.
4. **Never touch Codex's `config.toml`.** Its `trusted_hash` entries belong to the host app;
   Hooklinesinker owns `~/.codex/hooks.json` only.
5. **Kimi `config.toml` safety.** Its installer uses `toml_edit`, writes only the strict
   `{event, command, timeout}` shape, verifies rendered TOML re-parses before writing and
   on-disk TOML afterward, leaves non-array-of-tables `hooks` `Unsupported`, and preserves
   foreign entries and wrappers. Per ADR 0007, cross-path drift/removal matches owned
   `hooklinesinker ingest --agent kimi --event <E>` commands (canonical, prior declared, or
   basename `hooklinesinker`) so `--executable` switches replace rather than duplicate them.
6. **Only `ingest` and `sessions reset` sweep or delete ledger records.** `running()`,
   `sessions`, `sessions refresh-tmux`, and `doctor` filter or count dead bindings without
   deleting files so push consumers never lose a `swept` removal event. `sessions reset` wipes
   all records, announces dead ones as `swept`, and sends nothing for live ones.
7. **Empty or whitespace-only `session.id` is never stored in the ledger.** Such events are
   normalized as forward-only for sinks (consumers key rows on terminal identity) and kept out
   of `status/`.
8. **Protocol 1 wire stability.** State under `$XDG_STATE_HOME/hooklinesinker` is private;
   consumers read only through CLI JSON envelopes and webhooks. Private lifecycle markers
   (`parallel`, `retired`, `ownPhase`, `moveSeq`, `children`, `held`, `retained`) never leak
   onto wire payloads.
9. **Scoped uninstall and shared non-downgrading binary.** `uninstall --consumer X` removes
   only X; owned hooks, the active symlink, and executable declarations/history are removed
   only when the last consumer leaves. `install` never downgrades a newer same-major active
   binary, and honors `--executable` declarations (requiring non-group/world-writable paths
   and ancestors) until `--no-executable` or last-consumer removal.
10. **Best-effort sink delivery isolated from session health.** Failing sinks back off per
    consumer in `sinks.json` (10s doubling to 60s; `swept` removals still get one attempt per
    ingest). Consumer-store, retry-state, delivery, budget, and convergence faults record
    `HealthKind::Sink`/`SinkFanout`, have their own 50-entry cap independent of session health
    (`ingest`/`sweep`/`other`), are excluded from `sessions --json`, and remain informational
    (`ok: true`) in `doctor`.

## Layout

25 Rust files under `src/` (23 flat + `src/hooks/{antigravity,direct}.rs`), 2 embedded
TypeScript adapters, and 5 Rust integration suites (`Cargo.toml` sets `autotests = false`;
`tests/{integration,lifecycle}.rs` are loaded via `#[path]` from `src/lib.rs`):

| Path | Holds |
|---|---|
| `src/main.rs`, `lib.rs`, `cli.rs`, `app.rs` | Entry point, module graph, Clap CLI, command dispatch, `doctor` |
| `src/protocol.rs` | Wire types, `PROTOCOL_VERSION`, `Agent`/`Phase`/`Capability`, JSON envelopes |
| `src/agents.rs`, `events.rs` | Cross-cutting `AgentProfile` inventory, command-hook event tables, host timeouts |
| `src/hooks.rs`, `hooks/{direct,antigravity}.rs` | Config paths, ownership classification, JSON/TOML/TS reconciliation |
| `src/ingest.rs`, `normalize.rs`, `codex.rs` | Capped stdin read, ingest/refresh/reset flows, canonicalization/normalization, Codex title index |
| `src/lifecycle.rs`, `details.rs`, `children.rs` | Session-role hints, tri-state detail merging/sanitization, tracked child aggregation |
| `src/state.rs`, `revisions.rs`, `persistence.rs` | Status ledger, sweeps, retention, health log, monotonic revision clock, private atomic I/O & locks |
| `src/processes.rs`, `environment.rs` | Targeted ancestor discovery, batched liveness, budgeted tmux/terminal/Git/SSH probes |
| `src/install.rs`, `consumers.rs`, `sinks.rs`, `paths.rs` | Versioned activation, `--executable` declarations, consumer registry, HTTP sink fan-out/backoff, XDG roots |
| `adapters/opencode-hooklinesinker.ts` | Embedded TypeScript plugin shared by OpenCode (1.x & 2.x) and Kilo |
| `adapters/pi-hooklinesinker.ts` | Embedded TypeScript extension for Pi |
| `tests/{integration,lifecycle,cli,examples,ts_adapters}.rs` | Internal `#[path]` suites, CLI/example tests, Node-backed adapter tests (`tests/adapters_harness.mjs`) |

## Smoke List

Before shipping significant CLI, hook, install, or ledger changes, run these 7 isolated
real-binary checks with temporary `HOME`, `XDG_DATA_HOME`, and `XDG_STATE_HOME`:

1. **Install & doctor:** `install --consumer` + `doctor --json` passes cleanly (`0700` roots, active binary).
2. **Claude hooks & foreign preservation:** `hooks install --agent claude` preserves foreign handlers/settings and reports `installed` idempotently.
3. **Live-process ingest & sessions:** live-process `ingest` records status, `sessions --json` returns it with a valid `revision`, and reads never delete dead records.
4. **HTTP sink & dead-sink isolation:** local sink receives POSTs; dead sink triggers `sinks.json` backoff and stays isolated from `sessions --json` and `doctor` exit code.
5. **Reset & scoped uninstall:** `sessions reset --json` clears records cleanly; partial `uninstall` keeps shared hooks/binary while last-consumer `uninstall` tears them down.
6. **Kimi TOML & OpenCode TS hooks:** `hooks install/status/uninstall` preserves foreign Kimi TOML and manages OpenCode's marked TypeScript plugin.
7. **Retain refusal & `--executable`:** `sessions retain` refuses ineligible/ambiguous bindings (exit 1); `install --executable` / `--no-executable` switches and tracks `executable-history.json`.

## Documentation

Project docs live in `docs/`; start at [docs/overview.md](docs/overview.md).
Update the relevant guides in `docs/` whenever user-visible behavior, schemas, or workflows
change. Decision records (`docs/decisions/`) and dated test observations preserve history; add
new records rather than rewriting past findings.
