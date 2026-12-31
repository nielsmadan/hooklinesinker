# 0010 — Track Claude subagents' open permission waits on the root

**Status:** accepted
**Recorded:** 2026-12-31, with the Claude child permission wait implementation (HLS-42).

## Context

A Claude subagent shares its parent's `session_id` and sends its own `agent_id`. When such a
child opened a permission prompt, ingest classified Claude as untracked and wrote the child's
`PermissionRequest` straight onto the root's own phase: the next root `UserPromptSubmit` or a
`Stop` that still listed the subagent live reported `working`, and the open prompt disappeared
from the session's status (verified with installed 1.9.1). Claude's ordinary child work already
holds the session `working` through the `background_tasks[]` list on `Stop`. Claude emits a
`SubagentStop`, but the installed hooks omit it, so a full Codex-style children map's working
entries would outlive a `Stop` whose payload lacks the list with nothing to clear them — a
sticking hold, not a fix.

## Decision

Reuse the shared tracked-child machinery for Claude (SharedSession tracking keyed by
`agent_id`, hashed as every other child key), but track **only permission waits**: a start never
creates an entry, so every Claude wait is provisional and never holds the session `working`. A
child's non-permission event still reports through the root — its phase joins that one event's
aggregate and its tool feeds `activity.tool` — and clears its own wait, leaving other waits
untouched; a missed start (hooks installed mid-session, an unseen `SubagentStart`) loses
nothing. A root `Interrupt` has no release role for Claude: it settles only the root's own
dialog.

Disappearance evidence comes from the root's own payload: a root `Stop` or `StopFailure` whose
`background_tasks[]` is a well-formed array clears every tracked wait the list cannot still show
live — an entry naming the child finished, an empty list, or only different identified live
children. A live entry without an ID, and absent or malformed lists, keep every wait the list
does not itself name finished. `StopFailure` keeps its idle mapping and problem token; a
stopped root still reports `permission` while a child waits.

Rejected: tracking Claude children's working phases (the emitted `SubagentStop` is not
installed, so nothing would clear working entries, and `Stop` payloads without the array would
leave them stuck at `working`); a separate waits-only record shape (the existing children map
and provisional entries already carry it); clearing waits on a root prompt or interrupt (the
user can prompt or interrupt while a background child still waits).

## Consequences

- `activity.subagents` for Claude keeps coming from `background_tasks[]`; a child event can
  never replace it with a count of open prompts.
- The list counts live work, the map counts open prompts, and only the map moves the aggregate
  to `permission`.
- A `background_tasks[]` subagent entry's `id` equals that child's hook `agent_id` — verified
  in a Claude Code 2.1.355 loopback (2026-12-31): `SubagentStart`, child tool hooks and the
  root `Stop` list all used the root session and the same id. Both are matched by child-key
  digest, so the raw id is never stored.
- Claude ingest now also converges after sink fan-out (`needs_convergence` follows tracking),
  so a root event delivered out of order with a child's is corrected by the single re-check.
