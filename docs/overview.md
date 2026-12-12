# Project documentation

Start with the [README](../README.md) for commands, protocol examples, and consumer integration.
These documents explain the flows and constraints behind that interface.

| When you need to… | Read |
|---|---|
| Understand stale sessions, binding identity, or sink recovery | [Status lifecycle](status-lifecycle.md) |
| Change agent hooks or the embedded TypeScript adapters | [Hooks and adapters](hooks-and-adapters.md) |
| Compare native events, subagent identity, shared processes, and navigation signals | [Agent hook events](reference/agent-hook-events.md) |
| Integrate a consumer or change activation and removal | [Installation](installation.md) |
| Set up checks, ship a release, or update a consumer's pin | [Development and releases](development-and-releases.md) |
| Understand why the protocol exposes only status | [Status-only decision](decisions/0001-status-events-only.md) |
| Understand why consumers share one active version | [Shared installation decision](decisions/0002-shared-versioned-installation.md) |
| Understand how child agents fold into their root session | [Child-agent aggregation decision](decisions/0003-child-agent-aggregation.md) |
| Understand why reset sends no removal events for live sessions | [Explicit session reset decision](decisions/0004-explicit-session-reset.md) |
| Understand why home-relative hook spellings count as installed | [Home-relative ownership decision](decisions/0005-home-relative-ownership.md) |
| Understand why Antigravity cannot be supported through its observed hooks | [Antigravity support decision](decisions/0006-antigravity-hooks-cannot-establish-reliable-status.md) |
| Understand why a deployed binary can replace the private copy | [Declared executable decision](decisions/0007-declared-active-executable.md) |
| Understand why a failing sink backs off and what it still receives | [Sink backoff decision](decisions/0008-sink-backoff.md) |
| Repeat an upgrade check with real release binaries | [Shared upgrade procedure](tests/shared-upgrade/README.md) |
| Check host version pins, native evidence, and validation gaps | [Native CLI validation](reference/agent-validation.md) |
| Repeat one isolated native hook smoke check | [Native smoke procedure](tests/native-agent-smoke/README.md) |

Flow documents track the current code. Decision records preserve rationale; superseding one
requires a new ADR and a link from the old record. Manual test procedures stay current, while
their dated results record only what was observed in that run.
Locally retained implementation plans are historical references.
