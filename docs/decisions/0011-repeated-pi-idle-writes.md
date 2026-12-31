# 0011 — Repeat Pi idle writes that missed the ledger

**Status:** accepted
**Recorded:** 2026-12-31, with the Pi settlement recovery.

## Context

[0001](0001-status-events-only.md) accepts that a missed event leaves a stale status until the
next hook. After a settled Pi turn there may be no next hook: a consumer that waits for idle
before it delivers a message is then the only thing that could start one. Holding `status.lock`
past ingest's 1.5-second deadline reproduced this with Pi 1.11.0. Pi was idle, the ledger said
`working`, and the failure could not be recorded because `health.json` uses the same lock.

## Decision

1. The Pi adapter repeats idle writes, at most three times and in the background. It alone knows
   whether a newer turn, hold or session has made the write obsolete.
2. Only a write that is known not to have happened is repeated: the helper reported `busy`, or
   the adapter's queue was full. A missing receipt is not repeated.
3. The receipt is printed before sink delivery, so a slow sink never causes a second write.
4. The attempt number travels in an environment variable. An older binary ignores it, while it
   would reject an unknown flag.
5. Missed attempts go to a file with its own lock. Released binaries update `health.json` under
   `status.lock`, so moving that file to another lock would lose entries during an upgrade.

Rejected: a longer ingest deadline (it would block Pi's handler and exceed the adapter's limit);
retrying inside `ingest` (it cannot see newer activity in Pi).

## Consequences

- A helper that is stopped before it prints a receipt is not repeated, so a settlement can still
  be lost on a machine too slow to reach the ledger step within two seconds.
- A retry stopped between its commit and its receipt may leave removals it swept unannounced.
- Other agents keep the behavior of 0001.
