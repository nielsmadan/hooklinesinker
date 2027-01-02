# Development and releases

## Prepare and check the checkout

Install Rust with rustfmt and Clippy, Just, Lefthook, Python 3.9+, and Node 22.12+ with npm;
also install [`curtains`](https://github.com/nielsmadan/curtaincall) if you cut releases (or
want `pre-push` to record a passed check so `just release` can skip rerunning it; without
`curtains`, `pre-push` runs `just check` directly).
CI uses Node 24. [`just setup`](../Justfile) runs `cargo fetch --locked`, `npm ci`,
`lefthook install`, then `just doctor`. Setup verifies prerequisites; it does not run tests.
[`just doctor`](../scripts/doctor.sh) checks those local tools (except `curtains`) and installed
Git hooks without installing anything. This is distinct from `hooklinesinker doctor`, which
diagnoses an installation.

Repository agent instructions live in [`loadout/instructions/main.md`](../loadout/instructions/main.md)
(configured by [`loadout/config.toml`](../loadout/config.toml)); in a fresh clone or worktree,
run `loadout sync` if you want local `AGENTS.md` / `CLAUDE.md` files rendered.

| Command | Coverage |
|---|---|
| `just check` | Adapter checks, Python development/release-tool tests, Rust formatting, Clippy and Cargo tests. |
| `just check-dist` | Assemble `dist/` from downloaded build artifacts and check the binary version. |
| `just check-adapters` | TypeScript type checking and adapter lint. |
| `just test` | Cargo unit, CLI, integration, example and adapter tests. |
| `just lint` | Clippy for all targets/features with warnings denied, plus adapter lint. |
| `just format` | Rust formatting. |

The [Lefthook configuration](../lefthook.yml) runs `pre-commit` only when `.rs` files are
staged: `rustfmt --edition 2024 --check` on the staged files and `cargo clippy --locked
--all-targets --all-features -- -D warnings` across the crate (TypeScript and Python checks do
not run at commit time). `pre-push` runs `just check` through `curtains run -- just check` when
`curtains` is on `PATH`, and falls back to `just check` directly when it is not. The
[CI workflow](../.github/workflows/ci.yml) runs `just check` on Linux, runs `cargo test --locked`
and the Python script tests on macOS (`aarch64-apple-darwin`), and builds the four release
targets on pushes to `main` and pull requests; on pushes to `main` and manual dispatch it also
uploads those binaries and runs `just check-dist`.

[`Cargo.toml`](../Cargo.toml) enables Clippy's nursery and pedantic groups with lower
priority than individual overrides. `missing_errors_doc`, `must_use_candidate`, and
`redundant_pub_crate` are allowed for the internal library. Rust denies unsafe code (with one
scoped macOS `sysctl` exception for process liveness) and warns on unreachable
public items. Scoped exceptions carry reasons at their use sites;
new nursery suggestions should be checked for false positives before applying them.

[`package.json`](../package.json) uses TypeScript, Node types, Oxlint, and its type-aware
plugin. Run `npm ci` after their lockfile changes. [`tsconfig.json`](../tsconfig.json)
uses strict checking, `noUncheckedIndexedAccess`, `noEmit`, and erasable TypeScript syntax.
Oxlint runs type-aware correctness, suspicious, and performance rules and rejects explicit
`any`. These tools add no runtime dependencies to the installed
adapters, whose host interfaces cover the methods they use and validate dynamic payloads.

[`tests/ts_adapters.rs`](../tests/ts_adapters.rs) drives the
[Node harness](../tests/adapters_harness.mjs) against stub hosts and a recording executable.
A normal Cargo run prints one `SKIP` notice if Node is missing or older than 22.6. Source-level
checks still run in that case. Use Node 22.6 or newer to exercise the installed adapters.

## Codebase layout and adding an agent

`src/` contains 25 Rust files (23 flat modules plus `src/hooks/{antigravity,direct}.rs`).
[`Cargo.toml`](../Cargo.toml) sets `autotests = false`: `tests/cli.rs`, `tests/examples.rs`,
and `tests/ts_adapters.rs` are declared integration targets, while `tests/integration.rs` and
`tests/lifecycle.rs` are loaded via `#[path]` from `src/lib.rs` so they can test `pub(crate)`
internals directly.

| Module(s) | Responsibility |
|---|---|
| `main.rs`, `lib.rs`, `cli.rs`, `app.rs` | Binary entry point, module wiring, Clap CLI definition, subcommand dispatch, `doctor` |
| `protocol.rs` | Public Protocol 1 wire types, `Agent`/`Phase`/`Capability` enums, CLI JSON envelopes |
| `agents.rs`, `events.rs` | Per-agent cross-cutting profiles (`AgentProfile`), command-hook event tables, host timeouts |
| `hooks.rs`, `hooks/{direct,antigravity}.rs` | Config discovery, ownership classification, JSON/TOML/TypeScript hook reconciliation |
| `ingest.rs`, `normalize.rs`, `codex.rs` | Capped stdin read, ingest/refresh/reset orchestration, payload canonicalization & normalization, Codex title lookup |
| `lifecycle.rs`, `details.rs`, `children.rs` | Session-role hints, tri-state detail merging/sanitization, tracked child aggregation |
| `state.rs`, `revisions.rs`, `persistence.rs` | Status ledger, sweeps, retention, health log, monotonic revision clock, private atomic I/O & locks |
| `processes.rs`, `environment.rs` | Targeted ancestor discovery, batched liveness, budgeted tmux/terminal/Git/SSH probes |
| `install.rs`, `consumers.rs`, `sinks.rs`, `paths.rs` | Shared versioned activation, declared executables, consumer registry, HTTP sink fan-out/backoff, XDG roots |

When adding a new agent:

1. **Wire & profile:** Add the variant to `Agent` (`Agent::ALL`, `as_str`) in `src/protocol.rs`,
   define its command-hook events (if native) in `src/events.rs`, and add its `AgentProfile` in
   `src/agents.rs`.
2. **Hooks or adapter:** Add path resolution and backend wiring in `src/hooks.rs` (or a new
   `src/hooks/` helper / `adapters/*.ts` template), preserving foreign handlers and unsupported
   shapes.
3. **Ingest & lifecycle:** Wire payload canonicalization, session details, and effective `cwd`
   in `src/normalize.rs`, lifecycle/child rules in `src/lifecycle.rs`, and ancestor/shared-host
   recognition in `src/processes.rs` and `src/ingest.rs`.
4. **Tests:** Add unit tests alongside the new code plus end-to-end coverage in
   `tests/integration.rs`, `tests/lifecycle.rs`, `tests/cli.rs`, and (for TypeScript adapters)
   `tests/ts_adapters.rs`.
5. **Docs:** Update `README.md`, [installation](installation.md),
   [hooks and adapters](hooks-and-adapters.md), [status lifecycle](status-lifecycle.md),
   [agent hook events](reference/agent-hook-events.md), and
   [native validation](reference/agent-validation.md).

## Iterate on the active helper

`just install` refreshes Cargo's command; `install --consumer NAME` separately promotes it
into the shared installation. Promotion reuses equal versions. For local iteration,
`just refresh-active` builds release mode and atomically replaces the binary targeted by the
existing active symlink. It affects all consumers, requires an existing activation, and
refuses to run while an executable is declared, since hooks then do not use the private copy.
It neither advances the version nor refreshes hook configuration or TypeScript adapter files;
run hook installation separately when those change. See [installation](installation.md).

## Build distributable artifacts

[`just build-release`](../scripts/build-release.sh) recreates `dist/`, builds
`aarch64-apple-darwin`, `x86_64-apple-darwin`, `aarch64-unknown-linux-gnu` and
`x86_64-unknown-linux-gnu`, then writes `SHA256SUMS`. Both Apple targets become
`hooklinesinker-macos-universal` through `lipo`; Linux binaries are named
`hooklinesinker-linux-aarch64` and `hooklinesinker-linux-x86_64`.

Install the requested Rust targets and appropriate cross linkers first; a complete local
build also needs Apple's tooling. Pass targets to build only what the host supports, e.g.
`just build-release x86_64-unknown-linux-gnu`. A macOS artifact requires both Apple targets.
`just check-dist [binaries]` assembles the same files from downloaded
`binaries/binary-<target>/hooklinesinker` build artifacts (`scripts/build-release.sh --binaries`)
and checks that the universal binary's version equals `Cargo.toml`'s; CI and the publish job both use it.
Verify a staged artifact against its `SHA256SUMS`. For published binaries, verify the GitHub
attestation before executing or bundling them; see [release downloads](installation.md#get-the-binary).

## Prepare and publish a release

Releases use [`curtains`](https://github.com/nielsmadan/curtaincall) 2.4 or later; install it
first, as its README describes. Run from clean `main` with complete Git history, Git 2.45+,
configured Git commit/tag signing (`"sign": true` in [`scripts/release.json`](../scripts/release.json)),
and Git credentials able to push. The fetched `origin/main` must be an ancestor of `HEAD`; local
commits ahead of origin are allowed and included in the push, but curtains never fetches.
Every `vMAJOR.MINOR.PATCH` tag must exist both locally and on origin and point to the same
commit. Origin must use one matching fetch/push destination. Policy lives in
[`scripts/release.json`](../scripts/release.json); curtains enforces it without requiring a
local GitHub CLI or GitHub token.

```sh
just release
just release minor
just release 1.2.0
just release --dry-run
just release patch --yes
```

Curtains derives its base from the latest numeric `vMAJOR.MINOR.PATCH` tag, not from
`Cargo.toml`. Features propose minor, fixes propose patch, and breaking changes propose
major (minor during `0.x`); maintenance-only changes need an explicit bump. The initial
proposal is `1.0.0`. Editing the Cargo version alone does not advance the release baseline.

The normal command runs `just check` (skipped when the pre-push hook passed it on the same tree
in the last four hours), then shows the proposal for confirmation. Enter `y`
to proceed, a version or `patch`/`minor`/`major` to revise it, or Enter to cancel.
`--dry-run` reads local/origin state, but skips the tool check, tests, edits and publication. `--yes` confirms unattended use; other nonterminal invocations fail.

After confirmation, it rechecks the checkout and remote state. Then
[`prepare_release.py`](../scripts/prepare_release.py) updates `Cargo.toml` and uses offline
Cargo metadata to update `Cargo.lock` with the existing resolution, and curtains adds the
release's entry to the top of `CHANGELOG.md`: the `feat`, `fix` and `perf` commits since the
previous release, and breaking changes. `--dry-run` prints that entry; earlier entries are never
rewritten. Curtains creates a signed release commit and signed annotated tag, then atomically
pushes `main` and that tag.
It prints a tag-filtered Actions URL and returns after the push.
The [tag workflow](../.github/workflows/release.yml) installs `curtains` with the
`nielsmadan/curtaincall` action and runs `curtains ci validate-tag`, which requires an annotated
tag whose commit is on `origin/main`. It then runs adapter, Python, formatting, Clippy, and Rust
tests with `just check`, while a build matrix compiles all four targets in parallel. The
publish job waits for both, assembles the three artifacts and checksum manifest, verifies the
macOS binary's compiled version matches the tag, revalidates the tag, takes the release notes
from the version's `CHANGELOG.md` entry as tagged plus a compare link (`curtains ci notes`), and
attests the three binaries, then publishes with `curtains ci publish` using a job-scoped
contents-write token. The release stays a draft until every asset is uploaded. Local success
confirms the push, not finished artifacts.

Wait for both CI and the release workflow to succeed, then verify the published assets. Consumers
must separately update their helper version/source pins and verify release artifacts in their
own repositories; publishing does not update Juggler or ringleader automatically.

A release that registers new hook events for an agent whose consumer gates on them (Codex
`SubagentStart`/`SubagentStop` and Juggler's Codex trust) must reach users only after that
consumer's matching change has shipped: the shared installation is never downgraded, so whichever
consumer bundles the newer helper first activates it for all of them.

Failed preparation or push leaves local files, commits or tags available for inspection.
If preparation reports an uncached crate during offline metadata resolution, run
`cargo fetch --locked` before retrying and inspect the release files left by the failed run.
A failed workflow leaves the remote tag in place. Inspect the Actions failure and fix or
rerun the workflow; never replace a public tag. Curtains does not automatically resume.
If publication failed, rerun only the failed publish job: `curtains ci publish` then completes
the existing draft from the same built artifacts, and refuses assets whose digest differs from
those already uploaded, which a fresh build would produce.
