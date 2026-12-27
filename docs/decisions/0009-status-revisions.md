# 0009 — Monotonic status revisions, parallel root retention, and tmux refresh

**Status:** accepted
**Recorded:** 2026-12-26, covering status revisions (`src/revisions.rs`), `sessions retain`, and `sessions refresh-tmux`.

## Context

[0001](0001-status-events-only.md) left sink delivery without a cross-process ordering
guarantee: concurrent hook processes and snapshot polls could deliver updates out of order,
break ties inconsistently within the same `observedAt` second, or allow a delayed live event
to resurrect a binding after its removal had already been applied.

Two additional lifecycle needs emerged alongside revisioned snapshots and sinks:

- Managed launchers running a long-lived parallel Codex or Antigravity root needed a way to
  exempt that single root from the 24-hour shared-process sweep without rewriting wire state or
  emitting a synthetic update.
- When a tmux client attaches, detaches, or switches sessions, idle bindings on that socket
  needed to push their refreshed `terminal` identity to sinks immediately instead of waiting
  for the next agent hook or consumer poll.

## Decision

1. **Monotonic status revisions (`src/revisions.rs`):** Protocol 1 `StatusEvent` gains an
   optional `revision: { ledgerId, sequence }` field. Under `status.lock`, `RevisionAllocator`
   persists a 32-digit hexadecimal `ledgerId` and durably reserves blocks of 32 positive,
   JavaScript-safe integers (`1..=2^53 - 1`) in `revisions.json` alongside a
   `revisions.initialized` marker (with the state directory synced) before publishing any
   ledger write or announced removal. If the clock is missing or unreadable on an initialized
   ledger, commits that require a revision fail closed rather than emitting unordered updates
   (and `doctor` reports it under `status_parse_problems`). The clock survives process restarts
   and `sessions reset`. This supersedes [0001](0001-status-events-only.md)’s no-ordering
   premise for revisioned ledgers while keeping Protocol 1 backwards compatible (legacy records
   and forward-only events omit `revision`).
2. **Parallel root retention (`sessions retain <binding-id>`):** Sets a private `retained` flag
   on one live, local, unambiguous parallel Codex or Antigravity root so it bypasses the
   24-hour sweep TTL without changing phase, `observedAt`, or `revision`, and without emitting
   an event. Recording a different running root on the same agent and process generation
   withdraws the earlier binding’s flag before that ingest’s sweep.
3. **Tmux terminal refresh (`sessions refresh-tmux --socket PATH`):** Reads live, unretired
   bindings matching `PATH`, queries that tmux socket once, and re-delivers them to registered
   status sinks with updated `terminal` metadata while keeping `revision`, `observedAt`, and
   `phase` as stored. It runs under ingest’s 1.5-second cooperative budget, honors `sinks.json`
   backoff, reconciles once after delivery, and never mutates live ledger records or sweeps
   dead bindings.

Rejected: relying on `observedAt` timestamps alone (1-second resolution and host clock skew
break ordering); extending the global parallel TTL past 24 hours (abandoned server sessions
would accumulate); advancing `revision` on `sessions refresh-tmux` (terminal attachment is
navigation metadata, not a new ledger commit).

## Consequences

- Consumers that track the highest `(ledgerId, sequence)` per `bindingId` (retaining watermarks
  across `running: false`) can merge snapshots, push deliveries, `resend:` corrections, and
  `sessions refresh-tmux` updates without older events resurrecting or overwriting newer state.
- Sequence gaps are normal after crashes or failed writes; a lost `revisions.json` cannot be
  reconstructed from visible records and requires restoring the clock or starting a fresh state
  directory.
- `sessions retain` keeps its flag strictly private to the ledger; `sessions reset` removes the
  flag with its record, so launchers must re-retain after a reset.
- `sessions refresh-tmux` remains one-shot and best-effort: changes arriving after its single
  reconciliation check or after the 1.5-second budget recover on the next hook, refresh, or
  snapshot.
