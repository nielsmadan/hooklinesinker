# Examples

Try the two approaches in the [integration guide](../docs/consumer-integration.md). Both are
exercised by the [end-to-end tests](../tests/examples.rs).

Run these commands from the repository root with `hooklinesinker` on `PATH`, or set
`HOOKLINESINKER_BIN` to the binary’s path. The examples register their own consumers but do not
install agent hooks. [Enable an agent’s hooks](../docs/installation.md#install-or-refresh-hooks)
and start a session if you want live rows to appear.

## cli-poll

The shell script registers a consumer and takes one `sessions --json` snapshot. With `jq` it
prints live sessions (agent, phase, session ID, and working directory) and any `problems`. Without
`jq` it prints the raw envelope. It refuses to read an envelope whose `protocol` isn’t `1`.

```sh
examples/cli-poll/poll.sh
```

Each invocation takes one snapshot and exits. Run it again for a fresh view, or wrap it in
`watch examples/cli-poll/poll.sh` if you have `watch` installed.

Environment variables:

- `HOOKLINESINKER_BIN` — path to the binary (default: `hooklinesinker` on `PATH`).
- `HOOKLINESINKER_CONSUMER` — consumer name to register (default: `cli-poll-example`).

## sink-server

The Node script starts a loopback HTTP server, registers it as a sink, and hydrates from
`sessions --json`. It uses the same `bindingId` key for snapshot and live records. A
`running: false` event removes its row. It demonstrates delivery and applies records in
arrival order; see [ordering updates](../docs/consumer-integration.md#ordering-updates) for
merging webhooks and snapshots in an app. No npm dependencies are needed.

```sh
node examples/sink-server/sink-server.mjs
```

Watch stdout for snapshot, add, update, and removal messages. `Ctrl+C` stops the server without
removing the registration.

Environment variables:

- `HOOKLINESINKER_BIN` — path to the binary (default: `hooklinesinker` on `PATH`).
- `HOOKLINESINKER_CONSUMER` — consumer name to register (default: `sink-server-example`).
- `HOOKLINESINKER_HOST` — host to bind (default: `127.0.0.1`).
- `PORT` — port to bind, `0` for an OS-assigned ephemeral port (default: `4870`).

When done, [unregister the examples](../docs/installation.md#remove-a-consumer) you ran using
`hooklinesinker uninstall --consumer cli-poll-example` or
`hooklinesinker uninstall --consumer sink-server-example`. The last consumer’s removal also
removes shared hooks.
