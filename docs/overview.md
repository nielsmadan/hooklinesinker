# Hooklinesinker documentation

New here? Start with the [README quickstart](../README.md#install) and get one agent to appear
in `hooklinesinker sessions`.

## Use Hooklinesinker

| When you need to… | Read |
|---|---|
| Download the binary, enable hooks, or diagnose a missing session | [Installation and troubleshooting](installation.md) |
| Find the file Hooklinesinker changes for your agent | [Agent configuration paths](installation.md#agent-configuration-paths) |
| Share, upgrade, remove, or deploy the active binary | [Consumer ownership](installation.md#activate-a-candidate) |
| Check which host versions and behaviors were tested | [Native CLI validation](reference/agent-validation.md) |

## Build a consumer

| When you need to… | Read |
|---|---|
| Poll status, subscribe to a webhook, or bundle the CLI | [Integration guide](consumer-integration.md) |
| Run a polling script or a local sink | [Examples](../examples/README.md) |
| Decode the JSON or decide when to add, update, and remove rows | [Protocol 1](consumer-integration.md#protocol-1) |
| Understand liveness, binding identity, child activity, or delivery failures | [Status lifecycle](status-lifecycle.md) |

## Develop Hooklinesinker

| When you need to… | Read |
|---|---|
| Change native hooks or a TypeScript adapter | [Hooks and adapters](hooks-and-adapters.md) |
| Compare what native events can tell you about a session | [Agent hook events](reference/agent-hook-events.md) |
| Build from source, run checks, or publish a release | [Development and releases](development-and-releases.md) |
| Repeat a native hook test in isolation | [Native smoke procedure](tests/native-agent-smoke/README.md) |
| Check an upgrade between two releases without touching live state | [Shared upgrade procedure](tests/shared-upgrade/README.md) |

## Design decisions

- [0001: Status events only](decisions/0001-status-events-only.md)
- [0002: Shared versioned installation](decisions/0002-shared-versioned-installation.md)
- [0003: Child-agent aggregation](decisions/0003-child-agent-aggregation.md)
- [0004: Explicit session reset](decisions/0004-explicit-session-reset.md)
- [0005: Home-relative hook ownership](decisions/0005-home-relative-ownership.md)
- [0006: Antigravity’s unreliable settlement hooks](decisions/0006-antigravity-hooks-cannot-establish-reliable-status.md)
- [0007: Declared executables](decisions/0007-declared-active-executable.md)
- [0008: Sink backoff](decisions/0008-sink-backoff.md)
- [0009: Status revisions, retention, and tmux refresh](decisions/0009-status-revisions.md)
- [0010: Claude child permission waits](decisions/0010-claude-child-permission-waits.md)
- [0011: Repeated Pi idle writes](decisions/0011-repeated-pi-idle-writes.md)

Guides track current behavior. Decision records and dated test observations describe the
conditions under which they were recorded.
