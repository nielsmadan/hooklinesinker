# 0008 — A failing sink backs off

**Status:** accepted
**Recorded:** 2026-12-12, with per-consumer sink backoff.

## Context

[0001](0001-status-events-only.md) accepts that sinks lose events: delivery is best effort and
never retried. Each failed delivery still cost its full timeout. A sink reached through an SSH
`RemoteForward` whose remote end is gone accepts the connection and never answers, so every hook
paid about 200–600 ms, and every `sessions --json` caller saw the same failure repeated as a
problem although it concerned one consumer's sink.

## Decision

A failed delivery starts a backoff for that consumer's sink: 10 seconds, doubling to at most 60,
stored per consumer in `sinks.json` with the sink URL. While it lasts, live events are not sent
to that sink, and within one ingest a sink that has failed is not tried again. `swept` events
still get one attempt per ingest, since each is sent only once and a consumer that recovered
inside the window would otherwise keep a dead row. When the window ends, the first ingest to read
the state claims the retry by moving it one window forward, so concurrent hooks do not all pay
the timeout. The first success clears the backoff, and a new `install` for the consumer or a
changed sink URL starts afresh.

Sink failures leave `sessions --json` problems, which describe the ledger. `doctor` reports each
registered sink's state in `sink_state`, and keeps `last_sink_error` for the most recent failure.

Rejected: retrying failed events (0001 rejects a retry queue); a shorter timeout alone (a dead
forward accepts the connection, so only the response timeout fires); skipping `swept` events
during backoff (a consumer that recovered early keeps the row forever).

## Consequences

- A consumer whose sink answers slowly or fails once misses live events for up to the backoff
  window. Each event carries the binding's full status, so its next event after the window
  corrects the row; a consumer that restarts re-runs `install` and hydrates from `sessions --json`.
- Events skipped during backoff are not recorded anywhere; `doctor` shows the backoff instead.
- A dead sink still costs one timeout per backoff window, and one per ingest that sweeps a dead
  session.
