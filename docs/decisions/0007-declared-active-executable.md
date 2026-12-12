# 0007 — A deployed binary can be declared the active executable

**Status:** accepted
**Recorded:** 2026-12-12, with `install --executable`.

## Context

[0002](0002-shared-versioned-installation.md) points every hook at the private
`$XDG_DATA_HOME/hooklinesinker/bin/hooklinesinker` symlink. A machine that deploys a pinned
release elsewhere (`/opt/bin/hooklinesinker`, read-only to agents) and renders hooks naming that
path from a config manager saw every agent reported as drifted, although delivery worked, and
tools that read `doctor` showed the whole machine as unhealthy.

## Decision

`install --consumer NAME --executable PATH` records an absolute path as the active executable
in the state root, after checking that `PATH version --json` answers with the registering CLI's
protocol major. Hook installation, `hooks status` and `doctor` use that path in place of the
private symlink. Later installs without the flag keep the declaration and register against it;
`--no-executable` drops it and returns to the private copy. The last consumer's removal drops it
too. `doctor` names the active executable and why it is active.

The path is stored without resolving symlinks (a relative one is made absolute), so a symlink that
a deploy tool repoints stays the hooks' target. Because hooks run it on every agent event, the
binary, its target and their directories must not be writable by group or others, and neither
may the declaration file. The declaration lives in the state root rather than the data root so that
deleting the private installation cannot silently switch hooks back to it.

Rejected: an environment variable (each consumer and every `doctor` caller would need it set);
copying the deployed binary into the private slot (the deploy tool's pin and rollback would no
longer govern what hooks run); treating any binary named `hooklinesinker` as installed (drift
detection would stop catching stale paths).

## Consequences

- Hooklinesinker never repairs a declared binary. A missing or broken one fails `doctor` and
  every `install` until the deploy is fixed or `--no-executable` is used.
- The declared binary's version is probed by running it, so `doctor` and `install` spawn one
  short-lived process when an executable is declared. `install` probes under the installation
  lock; `doctor` and `hooks install` read the declaration under it and probe afterwards.
- A deployment under a directory group members can write, such as an admin-group
  `/usr/local/bin`, is refused rather than trusted.
- Hooks written for the private copy before the declaration, including home-relative spellings
  accepted under [0005](0005-home-relative-ownership.md), report drifted until `hooks install`
  rewrites them. Kimi's TOML hooks follow the same ownership rule as the JSON hosts, so a switch
  replaces them rather than adding a second set.
