# Installation and consumer ownership

There are three separate operations: put a CLI on `PATH`, activate a shared binary and
register a consumer, then install hooks in the selected agents. Consumers can ship their own
candidate binary; all registered consumers share the active installation.

## Activate a candidate

```sh
just install
hooklinesinker install --consumer me
hooklinesinker hooks install --agent claude
hooklinesinker sessions --json
```

[`just install`](../Justfile) uses Cargo to replace its installed command with the current
checkout. It neither activates that build nor changes agent configuration. The CLI's
[`install --consumer`](../src/main.rs) copies the executable being invoked into the shared
installation if promotion is needed, then writes the named consumer's registration.

[`Installer`](../src/install.rs) selects the active candidate as follows:

| Existing active installation | Result |
|---|---|
| None | Activate the candidate. |
| Same protocol, candidate is newer | Copy it and atomically switch the active symlink. |
| Same protocol, candidate is equal or older | Reuse the active binary if it still exists and is executable; otherwise repair from the candidate. |
| Different protocol major | Refuse installation before registering the consumer. |

The version comes from the candidate's compiled Cargo package version. Rebuilding an equal
version does not replace a usable shared binary; see [local iteration](development-and-releases.md).
Old version directories survive promotion. Consumer names, protocols, capabilities and sink
URLs are validated before activation, so a rejected registration leaves the active binary
unchanged.
An installation-wide file lock spans version selection, activation and registration, and
also spans consumer removal through shared cleanup. Concurrent consumers cannot downgrade
a newer activation or register between the last-consumer check and teardown.
Active-version reads also take this lock, so `doctor` waits for installation or removal
to finish before inspecting the symlink.

### Change protocol major

Protocol majors cannot coexist in the shared installation. For a coordinated migration:

1. Stop every consumer and save `hooklinesinker consumers --json` plus the agents whose
   `hooks status` is installed.
2. Use the old-major CLI to run `uninstall --consumer NAME` for every registration. The final
   removal clears owned hooks and the active symlink.
3. Use a new-major binary to run `install --consumer NAME [--sink URL]` for each compatible
   consumer.
4. Invoke the new active binary's `hooks install --agent AGENT` for each saved agent.
5. Verify `version --json`, `consumers --json`, every `hooks status --json`, and `doctor`.

If verification fails, remove all new-major registrations, invoke a retained old-major binary
from `versions/` to restore the old registrations, reinstall its hooks, and repeat the checks.
Never repoint the active symlink manually or leave registrations from different majors; the
installer's refusal is the protection against running consumers against an incompatible helper.

[`ConsumerStore`](../src/consumers.rs) replaces only the registration for the same name;
other names remain registered. Names start with a lowercase letter or digit and otherwise
contain lowercase letters, digits, `_` or `-`. The CLI requests the `status` capability with
its own protocol major. `--sink URL` requires HTTPS unless the HTTP host is loopback; omitting it on
re-registration clears that consumer's sink. Use `consumers --json` to inspect registrations;
records that fail syntax or semantic validation are excluded and reported in `problems`.
Removal validates the same name rules as registration before constructing any file path.
Capabilities are a closed wire enum in [`protocol.rs`](../src/protocol.rs); adding one requires
an explicit protocol and delivery review rather than accepting arbitrary strings.

## Declare a deployed executable

When something else owns the binary (a pinned release under `/opt`, a package manager),
declare it instead of copying it into the private installation:

```sh
/opt/bin/hooklinesinker install --consumer rollout --executable /opt/bin/hooklinesinker
/opt/bin/hooklinesinker hooks install --agent claude
```

`--executable PATH` takes an executable whose `version --json` reports the registering CLI's
protocol major; anything else is refused before the consumer is registered. A relative path is
made absolute against the current directory without resolving symlinks, and recorded in
`$XDG_STATE_HOME/hooklinesinker/executable.json`, so a symlink such as `/opt/bin/hooklinesinker`
keeps working when the release behind it changes. Nothing is copied and the private `bin/`
symlink is left as it is.

Hooks run the declared binary on every agent event, so whoever can replace it must be trusted
as much as the user. The binary, the target it resolves to, and every directory above either
must not be writable by group or others (a sticky directory such as `/tmp` is exempt); the
declaration file itself must not be either. A path that fails this is refused, and a
declaration that later fails it fails `doctor` and every `install`.

While an executable is declared:

- `hooks install` writes the declared path, and `hooks status` and `doctor` treat hooks that
  name it as installed. Hooks that still name the private copy report drifted until
  `hooks install` rewrites them.
- `install --consumer NAME` without `--executable` keeps the declaration: it checks the declared
  binary's protocol and registers the consumer without promoting its own binary.
- `doctor` reports the declared path and its version (`active_executable`,
  `active_version_target`). A missing or non-executable declared binary fails both checks; one
  that does not answer `version --json` within five seconds fails `active_version_target`. The
  probe runs outside the installation lock except during `install`.
- `just refresh-active` refuses to run; replace the declared binary instead.

`install --consumer NAME --no-executable` drops the declaration and activates the invoking binary
as the private copy, as if nothing had been declared. It never reads the declaration, so it also
recovers from a declaration file that cannot be read. With a declaration in place, the private
`bin/` and `versions/` directories can be deleted; the declaration itself lives in the state root.
[Decision 0007](decisions/0007-declared-active-executable.md) records why.

## Install or refresh hooks

`install --consumer` does not install or refresh hooks. Existing command hooks follow the
shared symlink when it changes, but new events, changed timeouts and embedded OpenCode/Kilo/Pi
adapter source require a separate `hooks install --agent AGENT` using the updated helper.
Hook installation requires a usable active shared binary. Run the active binary so its
templates match the command path written into agent configuration.

[`HookManager`](../src/hooks.rs) reconciles owned entries and preserves foreign entries;
unsupported configuration shapes are reported and left alone. `hooks status --agent AGENT
--json` reports configuration state; it does not establish that the host trusts or has loaded
the hooks. Codex trust is handled by Codex's `/hooks` or the consumer's trust UI.
Hooklinesinker never edits Codex's `config.toml` or its `trusted_hash` entries.

See the [README path reference](../README.md#paths) for agent configuration locations and
[hooks and adapters](hooks-and-adapters.md) for ownership, migration and host-specific behavior.

## Remove a consumer

`uninstall --consumer me` removes that registration; an unknown name fails without changing
the shared installation. While another consumer remains, hooks
and the active binary stay. If any remaining registration cannot be read or parsed, cleanup
stops with an error and preserves the shared hooks and binary. After a complete registry
read confirms the last consumer has left, removal attempts hook cleanup for every supported
agent, then removes the registration, the active symlink and any declared executable (the
declared binary itself is not touched). An I/O failure before completion
keeps the last registration so a retry can finish cleanup;
unsupported configurations remain untouched. Version directories, ledger/health files and
installation directories remain. [`Installer::uninstall_consumer`](../src/install.rs) owns
this sequence; [CLI tests](../tests/cli.rs) cover retention of version directories.

`hooks uninstall --agent AGENT` removes that agent's managed hooks independently of consumer
registration and therefore affects every consumer. `just uninstall` removes only Cargo's
installed command; it does not unregister consumers or remove the shared installation.

## Shared paths and isolated checks

[`paths.rs`](../src/paths.rs) puts binaries under `$XDG_DATA_HOME/hooklinesinker` and private
state under `$XDG_STATE_HOME/hooklinesinker`, defaulting to `~/.local/share` and
`~/.local/state`. Both tool roots are `0700`. The stable executable is
`bin/hooklinesinker`, a relative symlink into `versions/<version>/hooklinesinker`.
Consumers read state through the CLI's JSON commands; the files are private implementation.

Separate XDG data/state directories are sufficient for an isolated activation experiment
using only `install`, `version` and `consumers`. They do not relocate agent configuration:
last-consumer `uninstall` and `hooks install|uninstall` can still touch host configuration.
See the [shared-upgrade procedure](tests/shared-upgrade/README.md) for a bounded check.

## Goose CLI plugin

Goose hooks install into `~/.agents/plugins/hooklinesinker/hooks/hooks.json`. An absolute
`GOOSE_PATH_ROOT` replaces the home root; relative values are ignored, matching Goose.
The file contains grouped native commands under `hooks`, with five-second timeouts and
`.*` regex matchers for tool events. No manifest is needed. The installer reconciles only
owned commands and preserves foreign entries; it does not modify Goose plugin settings.
Goose itself auto-discovers new plugin directories and may add them as enabled in its
`config.yaml`. Explicit disabled entries and scoped `enabledPlugins`/`disabledPlugins`
settings can prevent execution even when `hooks status` reports the file installed.

Antigravity's `~/.gemini/config/hooks.json` definition is **provisional** and included in
all-agent configuration management. Its status reason advertises the blocked CLI ownership,
background-settlement, and live timeout validation. An `installed` result establishes the
configuration shape only; it does not establish supported Antigravity session tracking.
See [Antigravity limits](hooks-and-adapters.md#antigravity-cli--provisional-support-blocked).


## Kilo CLI plugin

Kilo installs a standalone generated plugin at
`$KILO_CONFIG_DIR/plugins/hooklinesinker-kilo.ts`. Without that override, the root is
`$XDG_CONFIG_HOME/kilo`, otherwise `~/.config/kilo`. Absolute overrides are required.
`KILO_PURE=true` and `--pure` prevent external plugin loading even when hook status reports
installed. No OpenCode legacy asset is removed by Kilo installation or uninstallation.
Both absolute and home-relative generated binary paths are recognized. See the
[Kilo adapter contract](hooks-and-adapters.md#kilo-cli) for supported states and live coverage.
