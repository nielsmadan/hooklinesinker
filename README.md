<h1 align="center">Hooklinesinker</h1>

<p align="center">
  <img src="assets/logo.svg" alt="A mint-green fishing line and hook with an orange float" width="192" height="192">
</p>

<p align="center">
  <a href="https://github.com/nielsmadan/hooklinesinker/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/nielsmadan/hooklinesinker/ci.yml?branch=main&amp;label=CI" alt="CI"></a>
  <a href="https://github.com/nielsmadan/hooklinesinker/releases/latest"><img src="https://img.shields.io/github/v/release/nielsmadan/hooklinesinker" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/nielsmadan/hooklinesinker" alt="MIT license"></a>
</p>

**Live session status for coding agents.**

Hooklinesinker turns hooks from Claude Code, Codex, OpenCode, and other agents into a shared
view of which sessions are working, idle, or waiting for approval. Query that view from the CLI
or get updates by webhook. Records include project, Git, terminal, and activity details where
available, so a tool can show what needs attention and where to find it.

One set of hooks per agent serves every registered app. There’s no daemon, and Hooklinesinker
doesn’t run agents or read their transcripts. It stores status, not prompts or tool input and
output.

## Install

[Juggler](https://github.com/nielsmadan/juggler) and [ringleader](https://github.com/nielsmadan/ringleader)
bundle Hooklinesinker. Enable the integration from Juggler’s integration hub or run
`rl data presence install` for ringleader. No separate install is needed.

To use it on its own, [install the macOS or Linux binary](docs/installation.md#get-the-binary).
Register a consumer named `local` and enable hooks for an agent you already use:

```sh
hooklinesinker install --consumer local
hooklinesinker hooks install --agent claude
```

Start a fresh Claude Code session and send a prompt. With that session still open, run this
in another terminal:

```sh
hooklinesinker sessions
```

Each row shows the agent, session ID, phase, and working directory. Use `sessions --json` for
scripts and for details beyond the summary. To use another agent, choose its selector
below. For Codex, approve the new hooks in Codex’s `/hooks` before testing.

## Agents

| Agent | `--agent` |
|---|---|
| Claude Code | `claude` |
| Codex | `codex` |
| OpenCode 1.x and 2.x | `opencode` |
| Pi | `pi` |
| Factory Droid | `droid` |
| Qwen Code | `qwen` |
| Kimi Code CLI | `kimi` |
| Devin CLI | `devin` |
| Goose CLI | `goose` |
| GitHub Copilot CLI | `copilot` |
| Kilo CLI | `kilo` |

Supported phases and metadata depend on the host. OpenCode 2.x counts user prompts delivered
to the main conversation and reports each session’s project, but its shared server cannot
identify the client’s terminal or tmux pane. The same install command works for both versions.

[Cursor CLI](docs/hooks-and-adapters.md#cursor-cli) hooks are implemented, but native delivery
hasn’t been verified. [Antigravity CLI](docs/hooks-and-adapters.md#antigravity-cli--provisional-support-blocked)
hooks are provisional: they can miss when a session becomes idle. See the
[native validation record](docs/reference/agent-validation.md) for tested versions and gaps.

## Commands

| To… | Run |
|---|---|
| Read the live session snapshot as JSON | `hooklinesinker sessions --json` |
| See which apps share this installation | `hooklinesinker consumers` |
| Check the installed Claude Code hook configuration | `hooklinesinker hooks status --agent claude` |
| Diagnose missing sessions, hook drift, or sink failures | `hooklinesinker doctor` |
| Keep a managed worker's live parallel root past the 24-hour sweep | `hooklinesinker sessions retain <binding-id>` ([details](docs/status-lifecycle.md#retention)) |
| Re-send live sessions on one tmux server with current terminal identity | `hooklinesinker sessions refresh-tmux --socket <path>` ([details](docs/status-lifecycle.md#tmux-refresh)) |
| Remove the standalone registration | `hooklinesinker uninstall --consumer local` |

An `installed` hook status means the configuration matches, not that the host loaded it. See
[installation and troubleshooting](docs/installation.md#troubleshoot-missing-sessions) if no
rows appear. Removing your registration leaves hooks in place while another consumer uses them.
Run `hooklinesinker --help` for the full command list.

## Integrating

- **Scripts and CLIs** can poll `sessions --json`, as ringleader does. Try the
  [shell example](examples/README.md#cli-poll).
- **Long-running apps** can register an HTTP(S) endpoint and receive status updates, as
  Juggler does. Try the [Node example](examples/README.md#sink-server). Delivery is best effort;
  use the snapshot to recover from missed updates.

The [integration guide](docs/consumer-integration.md) covers both modes, bundling the binary,
and the versioned JSON contract.

## Documentation

- [Installation](docs/installation.md): upgrade, remove or deploy the shared binary; locate agent config files.
- [Status lifecycle](docs/status-lifecycle.md): session identity, child activity, stale records, and sink recovery.
- [Hooks and adapters](docs/hooks-and-adapters.md): host-specific behavior and configuration ownership.
- [Development and releases](docs/development-and-releases.md): build, test, and publish.
- [Documentation index](docs/overview.md): native evidence, test procedures, and design decisions.

Fishing icon by Trimanggolo Mulyo from [Noun Project](https://thenounproject.com/icon/fishing-7322577/)
([CC BY 3.0](https://creativecommons.org/licenses/by/3.0/)), recolored and set in a badge.
