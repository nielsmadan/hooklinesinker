# Installation and consumer ownership

A standalone install has three steps: get the CLI, register a consumer, and install hooks in
the agents you use. If you use Juggler or ringleader, enable the integration there instead;
they supply the binary, and all registered consumers share one active installation.

[Get the binary](#get-the-binary) · [Register a consumer](#activate-a-candidate) ·
[Install hooks](#install-or-refresh-hooks) · [Troubleshoot](#troubleshoot-missing-sessions) ·
[Remove a consumer](#remove-a-consumer) · [Paths](#agent-configuration-paths)

## Get the binary

Choose an asset from [GitHub Releases](https://github.com/nielsmadan/hooklinesinker/releases/latest):

| System | Asset |
|---|---|
| macOS, Apple silicon or Intel | `hooklinesinker-macos-universal` |
| Linux (glibc), ARM64 | `hooklinesinker-linux-aarch64` |
| Linux (glibc), x86-64 | `hooklinesinker-linux-x86_64` |

From a download directory, set `asset` to the matching name. With an authenticated GitHub CLI:

```sh
asset=hooklinesinker-macos-universal
repo=nielsmadan/hooklinesinker
gh release download --repo "$repo" --pattern "$asset" &&
  gh attestation verify "$asset" --repo "$repo" &&
  mkdir -p "$HOME/.local/bin" &&
  install -m 755 "$asset" "$HOME/.local/bin/hooklinesinker"
```

If you downloaded the asset in a browser, start with the verification step on that file. The
optional `SHA256SUMS` from the same release checks downloads against the manifest; the GitHub
attestation verifies build provenance. If needed, add `~/.local/bin` to your `PATH` with
`export PATH="$HOME/.local/bin:$PATH"`, then run `hooklinesinker version`.

To build from a checkout instead, run `cargo install --path . --locked` at the repository root
with the [pinned Rust toolchain](../rust-toolchain.toml). [`just install`](../Justfile) also
forces replacement of Cargo’s installed copy. Neither method registers a consumer or touches
agent configuration.

## Activate a candidate

```sh
hooklinesinker install --consumer local
```

A consumer is a name, protocol, capability list, and optional sink. Names start with a lowercase
letter or digit and contain only lowercase letters, digits, `_`, or `-`. The CLI registers the
`status` capability. Use `consumers --json` to inspect the shared registry; unreadable or invalid
entries are reported in `problems`.

Re-registering updates only that name. Omitting `--sink` keeps any existing sink; set
`--sink URL` to change it or `--no-sink` to clear it. Non-loopback sinks must use HTTPS. See
[subscriber setup](consumer-integration.md#subscribe-to-status-updates) for push delivery.

By default, [`Installer`](../src/install.rs) picks the active version from the binary you invoked
and the current installation:

| Existing active installation | Result |
|---|---|
| None | Copy the candidate into `versions/` and activate it. |
| Same protocol, candidate is newer | Copy it and atomically switch the active symlink. |
| Same protocol, candidate is equal or older | Keep the current binary if usable; repair it from the candidate otherwise. |
| Different protocol major | Refuse before registering the consumer. |

The version comes from the binary’s compiled Cargo package version. Registration and activation
share a lock with final-consumer cleanup, so consumers cannot downgrade a newer version or
register in the middle of cleanup. Invalid registrations don’t change the active binary. Old
version directories survive promotion. To replace a usable development build with another build
of the same version, see [local iteration](development-and-releases.md#iterate-on-the-active-helper).

## Install or refresh hooks

```sh
hooklinesinker hooks install --agent claude
hooklinesinker hooks status --agent claude
```

Pick a [selector](../README.md#agents) for each agent you want to track. This edits the agent’s
[user configuration](#agent-configuration-paths), preserving unrelated entries, leaving
unsupported shapes alone, and preserving symlinked configuration or adapter files (accepting
already-matching live links read-only and naming the link target when a change is needed).
Start a fresh agent session to test it; existing sessions may not have
loaded the hooks. For Codex, approve the new hooks in `/hooks` or in the consumer’s trust UI.
Hooklinesinker never edits Codex’s `config.toml` or its `trusted_hash` entries.

When upgrading, activate the new binary first. Existing command hooks follow the active symlink,
but changed events, timeouts, and the embedded OpenCode, Kilo, and Pi adapters need `hooks install`
again. Use the active binary reported by `install` or `doctor` so the written templates match the
version the hooks will run. Approve newly registered Codex entries again if prompted.

## Troubleshoot missing sessions

```sh
hooklinesinker hooks status --agent claude --json
hooklinesinker doctor
hooklinesinker sessions --json
```

1. If hooks are `missing` or `drifted`, run `hooks install` with the active binary. If the config
   is `unsupported`, inspect the path and reason rather than replacing it with a new file.
2. If hooks are `installed`, check that the host actually loaded them and has an active session.
   For example, Droid loads hooks at startup; Kimi needs CLI 0.32.0 or later for its events;
   Kilo skips external plugins under `--pure` or `KILO_PURE=true`; Goose can disable the plugin
   in its settings. See [hooks and adapters](hooks-and-adapters.md) for host-specific behavior.
3. Check `doctor` for a broken active executable, invalid records, recent non-sink health
   problems, and sink status. It exits nonzero on a failing check. `sink_state` and
   `last_sink_error` remain informational (`ok: true`) when a sink is failing, while unreadable
   or corrupt `sinks.json`, `health.json` or `ingest-failures.json` fails its check. `ingest_problems` surfaces recent
   non-sink health problems (`ingest`, `sweep`, and `other`) from the last ten minutes.
   `dead_records` is a count, not a cleanup action. If a webhook consumer is missing rows but
   `sessions --json` shows them, inspect `sink_state` in `doctor` and have the consumer
   [re-register and poll](consumer-integration.md#subscribe-to-status-updates).

An exited agent doesn’t appear in the live snapshot. If the ledger instead has **incorrect**
records, `hooklinesinker sessions reset` clears the ledger for **all** consumers, including
turn counts. Use the app’s reset action if it has one; a push consumer won’t get removal events
for live rows and may need to reload its snapshot. Running sessions reappear at their next hook.
See [reset semantics](status-lifecycle.md#reset).

## Remove a consumer

```sh
hooklinesinker uninstall --consumer local
```

Removing one registration leaves the hooks and active binary in place if any other consumer
remains. Removing the last consumer cleans up owned hooks (including hooks pointing at previously
declared executables), the active symlink, and any executable declaration or history. Old
versions, stored state, and any deployed executable are kept. Unreadable remaining
registrations block shared cleanup.

During last-consumer cleanup, uninstall reports per-agent hook removal failures (including
symlinked configurations or adapters that still contain owned or legacy hooks) and remaining
unsupported hooks as `problem:` warnings on stderr and finishes. An I/O error removing the
active symlink, executable declaration, executable history, or final registration stops
uninstall and keeps the final registration so you can retry. Unrelated, unsupported, or
symlinked configuration stays untouched.

`hooks uninstall --agent AGENT` removes only that agent’s owned hooks, but affects every
consumer. `just uninstall` removes only Cargo’s installed copy and does not unregister a consumer.

## Agent configuration paths

These are the user paths managed by `hooks install`. Overrides replace the base directory and
must be absolute; a relative `GOOSE_PATH_ROOT` is ignored, matching Goose.

| `--agent` | Default path | Base directory override |
|---|---|---|
| `claude` | `~/.claude/settings.json` | `CLAUDE_CONFIG_DIR` |
| `codex` | `~/.codex/hooks.json` | — |
| `opencode` | `~/.config/opencode/plugins/hooklinesinker-opencode.ts` | `OPENCODE_CONFIG_DIR`, then `$XDG_CONFIG_HOME/opencode` |
| `pi` | `~/.pi/agent/extensions/hooklinesinker-pi.ts` | `PI_CODING_AGENT_DIR` |
| `droid` | `~/.factory/hooks.json` | — |
| `qwen` | `~/.qwen/settings.json` | `QWEN_HOME` |
| `kimi` | `~/.kimi-code/config.toml` | `KIMI_CODE_HOME` |
| `devin` | `~/.config/devin/config.json` | — |
| `goose` | `~/.agents/plugins/hooklinesinker/hooks/hooks.json` | `GOOSE_PATH_ROOT` |
| `copilot` | `~/.copilot/hooks/hooklinesinker.json` | `COPILOT_HOME` |
| `kilo` | `~/.config/kilo/plugins/hooklinesinker-kilo.ts` | `KILO_CONFIG_DIR`, then `$XDG_CONFIG_HOME/kilo` |
| `cursor` | `~/.cursor/hooks.json` | — |
| `antigravity` | `~/.gemini/config/hooks.json` | — |

Cursor and Antigravity are included in configuration management, but see the
[validation record](reference/agent-validation.md) before relying on them for live status.
For home-relative command spellings and foreign handlers, see
[configuration ownership](hooks-and-adapters.md#configuration-ownership).

## Shared paths and isolated checks

The data root is `$XDG_DATA_HOME/hooklinesinker` (default `~/.local/share/hooklinesinker`), and
state is in `$XDG_STATE_HOME/hooklinesinker` (default `~/.local/state/hooklinesinker`).
Relative `XDG_DATA_HOME` or `XDG_STATE_HOME` values are rejected (`InvalidInput`). Both roots
have mode `0700`, and `doctor`’s `permissions` check verifies `0700` on both. Paths relative to
these roots:

| Root | Path | Contents |
|---|---|---|
| Data | `bin/hooklinesinker` | Symlink to the active private binary |
| Data | `versions/<version>/hooklinesinker` | Each retained version |
| Data | `versions/<version>/protocol` | Protocol major marker for each retained version |
| Data | `install.lock` | Lock serializing activation, declaration, and last-consumer cleanup |
| State | `status/` | Latest record per binding |
| State | `status.lock` | Lock serializing ledger, revision clock, health, and sink-state updates |
| State | `consumers/` | Registered consumers |
| State | `consumers.lock` | Lock serializing consumer registry reads and writes |
| State | `ingest-failures.json`, `ingest-failures.lock` | Pi idle writes that missed the ledger, and their own lock, usable while `status.lock` is held |
| State | `health.json`, `sinks.json` | Recent problems and sink backoff |
| State | `revisions.json`, `revisions.initialized` | Status revision clock and initialization marker |
| State | `executable.json` | Declared executable path and its recorded owner UID, if set |
| State | `executable-history.json` | Previously declared executable paths, if any |

Consumers read state through the CLI, not these private files. Separate data and state roots
isolate `install`, `version`, and `consumers` checks. They do **not** isolate agent configuration.
For hook changes or last-consumer removal in a test, isolate `HOME` and any agent config
those hooks use too. See the [isolated smoke procedure](tests/native-agent-smoke/README.md) or
[shared upgrade procedure](tests/shared-upgrade/README.md).

## Declare a deployed executable

If a package manager or deployment tool owns the binary, point the hooks at that copy:

```sh
/opt/bin/hooklinesinker install --consumer rollout --executable /opt/bin/hooklinesinker
/opt/bin/hooklinesinker hooks install --agent claude
```

`--executable PATH` shows who owns the resolved file and records its numeric user ID (UID).
Declare a file whose owner you trust to update it. Hooklinesinker checks the file and path
before running `PATH version --json` to verify protocol compatibility. It accepts path
components owned by root, the current user, or the recorded owner. The declaration and its
ancestors still require root or the current user. Group or world write access is refused,
with an exception for sticky directories such as `/tmp` whose entries meet the same ownership
rules. Relative paths are made absolute and retain their symlinks. A deployer can repoint the
stable path to an updated binary with the same owner.

Older declarations without a recorded UID accept only root and the current user. Run
`install --consumer NAME --executable PATH` once to record the owner of an existing declaration.

Later registrations that omit both flags preserve the declaration. `--no-executable` returns
to the private installation when the shared installation is on the CLI’s protocol major, even
if the declaration is unreadable. Switching to
another declared path or returning to the private copy records the superseded trusted path in
`executable-history.json` first, so hooks naming an earlier declared executable still show as
drifted and are replaced on `hooks install` or removed on uninstall—even if the old binary had a
different basename or was removed. Standalone `hooklinesinker ingest --agent <AGENT> --event <EVENT>`
commands at any other path whose basename is `hooklinesinker` also count as drift, while
unrelated handlers and unregistered paths with other basenames stay untouched. `doctor` reports
the declared path and recorded owner in `active_executable`, and checks the version in
`active_version_target` with a five-second probe. Registration, `doctor` and `hooks install`
refuse a changed owner, including when `--executable` repeats the same path. Installed hooks
invoke the configured path directly. To accept an intentional owner change, clear the
declaration with `install --consumer NAME --no-executable`, then declare the path again.
A missing, unsafe, unresponsive or incompatible binary also fails the version check. With a
declaration in place, private `bin/` and `versions/` can be removed. See
[decision 0007](decisions/0007-declared-active-executable.md).

## Change protocol major

Protocol majors can’t coexist in the shared installation. To migrate:

1. Stop every consumer and save `consumers --json` plus the agents whose hooks are installed.
2. Use the old-major CLI to run `uninstall --consumer NAME` for each registration. The final
   removal clears owned hooks and the active symlink.
3. Register the compatible consumers with the new-major binary, restoring their sink settings.
4. Use the new active binary to install each saved agent’s hooks and approve trust where needed.
5. Verify `version --json`, `consumers --json`, each agent’s `hooks status --json`, and `doctor`.

If verification fails, remove the new-major registrations and restore the old registrations and
hooks with a retained old-major binary. Don’t repoint the active symlink by hand. The installer’s
protocol check protects the consumers that share it.
