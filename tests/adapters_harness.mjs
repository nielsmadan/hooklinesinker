// Runs copies of the installed TypeScript adapters against stub hosts and a recording executable.
//
//   HLS_TEST_BINARY=<binary> node --experimental-strip-types adapters_harness.mjs <repo-root> <workdir>
//
// Every scenario runs in this one process, sequentially. That is deliberate: the adapters kill
// a hook that outlives HOOK_TIMEOUT_MS, so a scenario racing a dozen sibling node boots would
// lose events to a timeout that has nothing to do with the behaviour under test.
//
// Prints one JSON object on stdout, keyed by scenario:
//   { "<scenario>": { invocations: [{ args, stdin, attempt }], registeredChannels,
//                     subscribedChannels, elapsedMs } }

import { mkdirSync, chmodSync, writeFileSync, readFileSync, existsSync, symlinkSync } from "node:fs";
import { spawn, spawnSync } from "node:child_process";
import { EventEmitter } from "node:events";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { join, relative } from "node:path";
import { pathToFileURL } from "node:url";

const [repoRoot, workdir] = process.argv.slice(2);
const testBinary = process.env.HLS_TEST_BINARY;
if (!repoRoot || !workdir || !testBinary) {
  throw new Error("usage: HLS_TEST_BINARY=<binary> adapters_harness.mjs <repo-root> <workdir>");
}

const PI_ADAPTER = join(repoRoot, "adapters/pi-hooklinesinker.ts");
const OPENCODE_ADAPTER = join(repoRoot, "adapters/opencode-hooklinesinker.ts");

// The shipped budget stays pinned by a Rust test; scenarios that are not timing the budget
// only need it to be far larger than any spawn.
const RELAXED_HOOK_TIMEOUT_MS = 60000;
const HOME_RELATIVE_SUFFIX = ":home-relative";

// Keep every pi scenario's session_start scan off the developer's real pi-subagents temp root.
const PI_EMPTY_ASYNC_ROOT = join(workdir, "pi-empty-async-root");
mkdirSync(PI_EMPTY_ASYNC_ROOT, { recursive: true });
process.env.PI_SUBAGENTS_TEMP_ROOT = PI_EMPTY_ASYNC_ROOT;

function usesProductionBudget(scenario) {
  return scenario.endsWith(":busy-hangs") || scenario === "pi:switch_after_drain_deadline" || scenario.endsWith(":slow-record") || scenario.endsWith(":blocked-hook") || scenario.endsWith(":hang") || scenario.endsWith(":slow") || scenario.endsWith(":stubborn") || scenario.endsWith(":dispose-slow") || scenario.endsWith(":deletion-slow") || scenario.endsWith(":pi-quit-slow") || scenario.endsWith(":dispose_many_roots") || scenario.endsWith(":dispose_full_queue");
}

const FAST_IDLE_RETRY_DELAYS_MS = [100, 120, 140];

function recorderTail(scenario, recordLog) {
  const busy = scenario.match(/:busy-(\d+)$/)?.[1];
  if (busy) {
    return `if [[ -n "$HOOKLINESINKER_INGEST_ATTEMPT" ]] && (( \${HOOKLINESINKER_INGEST_ATTEMPT%%/*} <= ${busy} )); then echo '{"ledger":"busy"}'; fi`;
  }
  if (scenario.endsWith(":receipt-accepted")) return `echo '{"ledger":"accepted"}'`;
  if (scenario.endsWith(":accepted-slow")) {
    return `case "$HOOKLINESINKER_INGEST_ATTEMPT" in
  1/*) echo '{"ledger":"busy"}';;
  2/*) echo '{"ledger":"accepted"}'; sleep 0.5; printf '{"args":["delivered"],"stdin":null}\\n' >> ${JSON.stringify(recordLog)};;
esac`;
  }
  if (scenario.endsWith(":busy-hangs")) {
    return `case "$HOOKLINESINKER_INGEST_ATTEMPT" in 1/*) echo '{"ledger":"busy"}'; exec sleep 30;; esac`;
  }
  if (scenario.endsWith(":first-attempt-slow")) {
    return `case "$HOOKLINESINKER_INGEST_ATTEMPT" in 1/*) sleep 0.6; echo '{"ledger":"busy"}';; esac`;
  }
  if (scenario.endsWith(":slow-record")) {
    return `case "$HOOKLINESINKER_INGEST_ATTEMPT" in
  1/*) sleep 1.2; echo '{"ledger":"busy"}'; sleep 1.2; printf '{"args":["recorded"],"stdin":null}\\n' >> ${JSON.stringify(recordLog)};;
esac`;
  }
  if (scenario.endsWith(":receipt-error")) return `echo '{"ledger":"error"}'`;
  if (scenario.endsWith(":slow-model-select")) {
    return `if [[ "$*" == *model_select* ]]; then sleep 0.6; fi; case "$HOOKLINESINKER_INGEST_ATTEMPT" in 1/*) echo '{"ledger":"busy"}';; esac`;
  }
  if (scenario.endsWith(":blocked-hook")) {
    return `if [[ "$*" == *model_select* ]]; then sleep 1.5; fi; case "$HOOKLINESINKER_INGEST_ATTEMPT" in 1/*) sleep 1.2; echo '{"ledger":"busy"}';; esac`;
  }
  if (scenario.endsWith(":receipt-garbled")) return `echo '{"ledger":"bu'`;
  if (scenario.endsWith(":retry-hangs")) {
    return `case "$HOOKLINESINKER_INGEST_ATTEMPT" in 1/*) echo '{"ledger":"busy"}';; 2/*) exec sleep 10;; esac`;
  }
  if (scenario.endsWith(":deletion-slow")) return 'if [[ "$*" == *session.deleted* ]]; then trap "" TERM; sleep 3600; fi';
  if (scenario.endsWith(":dispose-slow")) return 'if [[ "$*" == *session.status.busy* ]]; then trap "" TERM; sleep 3600; fi';
  if (scenario.endsWith(":pi-quit-slow")) return 'if [[ "$*" == *permission_prompt* ]]; then trap "" TERM; sleep 3600; fi';
  if (scenario.endsWith(":hang")) return "sleep 3600";
  if (scenario.endsWith(":slow")) return "sleep 0.05";
  if (scenario.endsWith(":stubborn")) return "trap '' TERM; sleep 3600";
  return "exit 0";
}

function fixtureCli(env, ...args) {
  const result = spawnSync(testBinary, args, { env, encoding: "utf8" });
  if (result.status !== 0) {
    throw new Error(`hooklinesinker ${args.join(" ")}: ${result.error ?? result.stderr}`);
  }
  return result.stdout;
}

function installAdapters(dir, agents) {
  const config = join(dir, "config");
  const data = join(dir, "data");
  const env = {
    PATH: process.env.PATH,
    HOME: dir,
    XDG_CONFIG_HOME: config,
    XDG_DATA_HOME: data,
    XDG_STATE_HOME: join(dir, "state"),
  };
  const binary = join(data, "hooklinesinker", "bin", "hooklinesinker");
  const declaration = `const HOOKLINESINKER_BIN: string = ${JSON.stringify(binary)};`;
  const paths = {
    pi: join(dir, ".pi", "agent", "extensions", "hooklinesinker-pi.ts"),
    opencode: join(config, "opencode", "plugins", "hooklinesinker-opencode.ts"),
    kilo: join(config, "kilo", "plugins", "hooklinesinker-kilo.ts"),
  };

  fixtureCli(env, "install", "--consumer", "adapter-test");
  const adapters = Object.fromEntries(agents.map((agent) => {
    fixtureCli(env, "hooks", "install", "--agent", agent);
    const path = paths[agent];
    const source = readFileSync(path, "utf8");
    if (!source.includes(declaration)) {
      throw new Error(`${path} does not name the fixture executable`);
    }
    return [agent, { path, source }];
  }));
  return { adapters, binary, declaration, env };
}

const sharedInstallation = installAdapters(join(workdir, "installed adapters"), ["pi", "opencode", "kilo"]);

/// Stages a scenario: a fake binary that records its argv and stdin, and a copy of the adapter
/// pointed at it. A scenario suffixed with ":hang" gets a binary that records and then blocks,
/// so the adapter's own timeout and kill are what have to end the call; ":stubborn" also ignores
/// SIGTERM, so only the follow-up SIGKILL ends it and the hook outlives its deadline.
function stage(assetPath, scenario) {
  const dir = join(workdir, scenario.replaceAll(":", "-") + " quoted path's");
  mkdirSync(dir, { recursive: true });
  const recordLog = join(dir, "invocations.jsonl");
  const pidLog = join(dir, "pids.txt");
  const gate = scenario === "opencode2:burst" ? join(dir, "release") : undefined;
  const block = gate && `if [[ "$*" == *session.status.busy* ]]; then
  gate_dir="\${0%/*}"
  touch "$gate_dir/release.ready" || exit 1
  deadline=$((SECONDS + 15))
  while [[ ! -e "$gate_dir/release" ]]; do
    [[ -d "$gate_dir" ]] || exit 1
    (( SECONDS < deadline )) || exit 1
    /bin/sleep 0.05 || exit 1
  done
fi`;

  // Shell, not node: a second node runtime boot is slow enough to trip the adapter's own
  // HOOK_TIMEOUT_MS. `stdin` is already JSON, so it is embedded as a nested value.
  const recorder = `#!/bin/bash
printf '%s\\n' "$$" >> ${JSON.stringify(pidLog)}
IFS= read -r stdin || true
args=""
for arg in "$@"; do args="$args\${args:+,}\\"$arg\\""; done
printf '{"args":[%s],"stdin":%s,"attempt":"%s"}\\n' "$args" "\${stdin:-null}" "$HOOKLINESINKER_INGEST_ATTEMPT" >> ${JSON.stringify(recordLog)}
${block ?? recorderTail(scenario, recordLog)}
`;
  const agent = assetPath === PI_ADAPTER ? "pi" : scenario.startsWith("kilo:") ? "kilo" : "opencode";
  const home = scenario.endsWith(HOME_RELATIVE_SUFFIX) ? dir : undefined;
  const installation = home === undefined ? sharedInstallation : installAdapters(home, [agent]);
  const { path, source } = installation.adapters[agent];
  const binPath = home === undefined ? join(dir, "fake-hooklinesinker") : installation.binary;
  const binExpression =
    home === undefined
      ? JSON.stringify(binPath)
      : `join(homedir(), ${JSON.stringify(relative(home, binPath))})`;
  let staged = source.replace(
    installation.declaration,
    () => `const HOOKLINESINKER_BIN: string = ${binExpression};`,
  );

  if (home !== undefined) {
    if (agent === "pi") {
      staged = staged.replace('import { tmpdir } from "node:os";', 'import { homedir, tmpdir } from "node:os";');
    } else {
      staged = staged.replace('import { spawn } from "node:child_process";', 'import { spawn } from "node:child_process";\nimport { homedir } from "node:os";\nimport { join } from "node:path";');
    }
    writeFileSync(path, staged);
    const status = fixtureCli(installation.env, "hooks", "status", "--agent", agent, "--json");
    if (JSON.parse(status).state !== "installed") throw new Error(`home-relative status: ${status}`);
  }
  writeFileSync(binPath, recorder);
  chmodSync(binPath, 0o755);

  // Other lifecycle fixtures relax deadlines to avoid load-dependent dropped spawns.
  if (!usesProductionBudget(scenario)) {
    const relaxed = staged.replace(
      /^const HOOK_TIMEOUT_MS = \d+;$/m,
      `const HOOK_TIMEOUT_MS = ${RELAXED_HOOK_TIMEOUT_MS};`,
    );
    if (relaxed === staged) {
      throw new Error(`${assetPath} has no HOOK_TIMEOUT_MS declaration to relax`);
    }
    staged = relaxed;
  }
  if (agent === "pi" && scenario.startsWith("pi:idle_") && !scenario.startsWith("pi:idle_retry_handler")) {
    const fast = staged.replace(
      /^const IDLE_RETRY_DELAYS_MS = \[.*\];$/m,
      `const IDLE_RETRY_DELAYS_MS = ${JSON.stringify(FAST_IDLE_RETRY_DELAYS_MS)};`,
    );
    if (fast === staged) throw new Error(`${assetPath} has no IDLE_RETRY_DELAYS_MS to shorten`);
    staged = fast;
  }

  const adapterPath = join(dir, "adapter.ts");
  writeFileSync(adapterPath, staged);

  const invocations = () => {
    if (!existsSync(recordLog)) return [];
    return readFileSync(recordLog, "utf8")
      .split("\n")
      .filter((line) => line.length > 0)
      .map((line) => JSON.parse(line));
  };
  const pids = () => {
    if (!existsSync(pidLog)) return [];
    return readFileSync(pidLog, "utf8")
      .split("\n")
      .filter((line) => line.length > 0)
      .map((line) => Number.parseInt(line, 10));
  };
  // A distinct path per scenario means a distinct module instance, so no adapter state leaks
  // between scenarios.
  return { adapterPath, invocations, pids, home, gate };
}

function runningPids(pids) {
  return pids.filter((pid) => {
    try {
      process.kill(pid, 0);
      return true;
    } catch {
      return false;
    }
  });
}

async function waitForPidsToExit(pids) {
  const deadline = Date.now() + 1000;
  let running = runningPids(pids);
  while (running.length > 0 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
    running = runningPids(pids);
  }
  return running;
}

// MARK: - Pi

function makePi() {
  const lifecycle = new Map();
  const events = new Map();
  const registeredChannels = [];
  const pi = {
    events: {
      on(channel, handler) {
        registeredChannels.push(channel);
        events.set(channel, handler);
        return () => events.delete(channel);
      },
    },
    on(event, handler) {
      lifecycle.set(event, handler);
    },
    sessionName: undefined,
    getSessionName() {
      return this.sessionName;
    },
  };
  return { pi, lifecycle, events, registeredChannels };
}

async function runPi(scenario, adapterPath, invocations) {
  const module = await import(pathToFileURL(adapterPath).href);
  const { pi, lifecycle, events, registeredChannels } = makePi();
  module.default(pi);
  let handlerMs;

  const ctx = {
    hasUI: true,
    sessionManager: {
      getSessionId: () => "pi-parent",
      getSessionFile: () => "/sessions/pi-parent.jsonl",
    },
  };
  const start = (c = ctx, reason = "startup") => lifecycle.get("session_start")({ reason }, c);
  const shutdown = (reason, c = ctx) => lifecycle.get("session_shutdown")({ reason }, c);
  const prompt = (requestId) => events.get("permissions:ui_prompt")({ requestId });
  const decide = (requestId, resolution) =>
    events.get("permissions:decision")({ requestId, resolution });
  const settle = (c = ctx) => lifecycle.get("agent_settled")({}, c);
  const asyncStarted = (payload) => events.get("subagent:async-started")(payload);
  const asyncComplete = (payload) => events.get("subagent:async-complete")(payload);

  async function waitForInvocationCount(count, timeoutMs = RELAXED_HOOK_TIMEOUT_MS) {
    const deadline = Date.now() + timeoutMs;
    while (invocations().length < count) {
      if (Date.now() > deadline) {
        throw new Error(
          `timed out waiting for ${count} invocations (have ${invocations().length})`,
        );
      }
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  }

  const retriesOver = () =>
    new Promise((resolve) => setTimeout(resolve, 3 * Math.max(...FAST_IDLE_RETRY_DELAYS_MS)));
  const abortedTurn = async (c = ctx) => {
    await start(c);
    await lifecycle.get("agent_start")({}, c);
    await lifecycle.get("agent_settled")({ aborted: true }, c);
  };

  switch (scenario) {
    case "pi:idle_retry_recovers:busy-2":
      await abortedTurn();
      await waitForInvocationCount(5);
      await retriesOver();
      break;

    case "pi:idle_retry_exhausts:busy-99":
      await abortedTurn();
      await waitForInvocationCount(6);
      await retriesOver();
      break;

    case "pi:idle_no_retry:receipt-accepted":
    case "pi:idle_no_retry:receipt-error":
    case "pi:idle_no_retry:receipt-none":
    case "pi:idle_no_retry:receipt-garbled":
      await abortedTurn();
      await retriesOver();
      break;

    case "pi:idle_retry_new_turn:busy-99":
      await abortedTurn();
      await lifecycle.get("agent_start")({}, ctx);
      await retriesOver();
      break;

    case "pi:idle_retry_compaction:busy-99":
      await abortedTurn();
      await lifecycle.get("session_before_compact")({}, ctx);
      await retriesOver();
      break;

    case "pi:idle_retry_quit:busy-99":
      await abortedTurn();
      await shutdown("quit");
      await retriesOver();
      break;

    case "pi:idle_retry_reload:busy-99":
      await abortedTurn();
      await shutdown("reload");
      await retriesOver();
      break;

    case "pi:idle_retry_switch:busy-99": {
      const next = { hasUI: true, sessionManager: { getSessionId: () => "pi-next" } };
      await abortedTurn();
      await start(next, "new");
      await retriesOver();
      break;
    }

    case "pi:idle_retry_in_flight:retry-hangs":
      await abortedTurn();
      await waitForInvocationCount(4);
      await lifecycle.get("agent_start")({}, ctx);
      await retriesOver();
      break;

    case "pi:idle_retry_async_run:busy-1":
      await abortedTurn();
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await waitForInvocationCount(4);
      asyncComplete({ runId: "run-1", triggerTurn: false });
      await waitForInvocationCount(6);
      await retriesOver();
      break;

    case "pi:idle_slow_failure_record:slow-record":
      await abortedTurn();
      await shutdown("reload");
      await waitForInvocationCount(4, 5000);
      break;

    case "pi:idle_retry_full_queue":
      await start();
      for (let index = 0; index < 32; index += 1) prompt(`request-${index}`);
      await settle();
      await waitForInvocationCount(34);
      break;

    case "pi:idle_retry_async_run_in_flight:retry-hangs":
      await abortedTurn();
      await waitForInvocationCount(4);
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await waitForInvocationCount(5);
      await retriesOver();
      break;

    case "pi:idle_retry_async_run_queued:slow-model-select":
      await abortedTurn();
      void lifecycle.get("model_select")({ model: { id: "new-model" } }, ctx);
      await new Promise((resolve) => setTimeout(resolve, 2 * FAST_IDLE_RETRY_DELAYS_MS[0]));
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await waitForInvocationCount(5);
      await retriesOver();
      break;

    case "pi:idle_behind_blocked_hook:blocked-hook": {
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      void lifecycle.get("model_select")({ model: { id: "new-model" } }, ctx);
      const settling = Date.now();
      await settle();
      handlerMs = Date.now() - settling;
      await waitForInvocationCount(5);
      await retriesOver();
      break;
    }

    case "pi:idle_clean_turn_after_problem:busy-99":
      await abortedTurn();
      await lifecycle.get("agent_start")({}, ctx);
      await settle();
      break;

    case "pi:idle_async_run_during_first_attempt:first-attempt-slow":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      void lifecycle.get("agent_settled")({}, ctx);
      await waitForInvocationCount(3);
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await waitForInvocationCount(4);
      await retriesOver();
      break;

    case "pi:idle_queued_hold_new_turn:slow-model-select":
      await abortedTurn();
      void lifecycle.get("model_select")({ model: { id: "new-model" } }, ctx);
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await lifecycle.get("agent_start")({}, ctx);
      break;

    case "pi:idle_hung_failure_record:busy-hangs":
      await abortedTurn();
      await shutdown("reload");
      await new Promise((resolve) => setTimeout(resolve, 2000));
      break;

    case "pi:idle_queued_async_run:blocked-hook":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      void lifecycle.get("model_select")({ model: { id: "new-model" } }, ctx);
      void lifecycle.get("agent_settled")({}, ctx);
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await waitForInvocationCount(4);
      await retriesOver();
      break;

    case "pi:idle_blocked_then_name:blocked-hook": {
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      void lifecycle.get("model_select")({ model: { id: "new-model" } }, ctx);
      void lifecycle.get("agent_settled")({}, ctx);
      const naming = Date.now();
      await lifecycle.get("session_info_changed")({ name: "New name" }, ctx);
      handlerMs = Date.now() - naming;
      await waitForInvocationCount(6, 5000);
      await retriesOver();
      break;
    }

    case "pi:idle_blocked_then_reload:blocked-hook": {
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      void lifecycle.get("model_select")({ model: { id: "new-model" } }, ctx);
      void lifecycle.get("agent_settled")({}, ctx);
      void lifecycle.get("model_select")({ model: { id: "newer-model" } }, ctx);
      const reloading = Date.now();
      await shutdown("reload");
      handlerMs = Date.now() - reloading;
      break;
    }

    case "pi:switch_after_drain_deadline":
      await start();
      await shutdown("new");
      await new Promise((resolve) => setTimeout(resolve, 2100));
      await start(ctx, "new");
      await lifecycle.get("agent_start")({}, ctx);
      break;

    case "pi:idle_hold_keeps_problem:busy-1":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await lifecycle.get("agent_settled")({ aborted: true }, ctx);
      asyncComplete({ runId: "run-1", triggerTurn: false });
      await waitForInvocationCount(5);
      await retriesOver();
      break;

    case "pi:idle_error_keeps_problem:receipt-error":
      await abortedTurn();
      await lifecycle.get("session_compact")({ reason: "manual" }, ctx);
      break;

    case "pi:idle_retry_committed:accepted-slow":
      await abortedTurn();
      await waitForInvocationCount(4);
      await new Promise((resolve) => setTimeout(resolve, 200));
      await lifecycle.get("agent_start")({}, ctx);
      break;

    case "pi:idle_retry_manual_compaction:busy-1":
      await abortedTurn();
      await lifecycle.get("session_before_compact")({}, ctx);
      await lifecycle.get("session_compact")({ reason: "manual" }, ctx);
      await retriesOver();
      break;

    case "pi:spawn_without_streams": {
      await start();
      const childProcess = createRequire(import.meta.url)("node:child_process");
      const realSpawn = childProcess.spawn;
      childProcess.spawn = () => {
        const child = new EventEmitter();
        process.nextTick(() => child.emit("error", new Error("spawn EMFILE")));
        return child;
      };
      syncBuiltinESMExports();
      try {
        await lifecycle.get("agent_start")({}, ctx);
      } finally {
        childProcess.spawn = realSpawn;
        syncBuiltinESMExports();
      }
      await settle();
      break;
    }

    case "pi:idle_retry_async_completion:busy-1":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", pid: process.pid, sessionId: "/sessions/pi-parent.jsonl" });
      await settle();
      asyncComplete({ runId: "run-1", triggerTurn: false });
      await waitForInvocationCount(5);
      await retriesOver();
      break;

    case "pi:idle_retry_details:busy-1": {
      const detailed = { ...ctx, model: { id: "old-model" } };
      await abortedTurn(detailed);
      await lifecycle.get("model_select")({ model: { id: "new-model" } }, detailed);
      await waitForInvocationCount(5);
      await retriesOver();
      break;
    }

    case "pi:idle_retry_handler:busy-99":
      await abortedTurn();
      break;

    case "pi:session_switches":
      await start();
      for (const reason of ["new", "resume", "fork", "reload"]) {
        const next = { hasUI: true, sessionManager: { getSessionId: () => `pi-${reason}` } };
        await shutdown(reason);
        await start(next, reason);
        await lifecycle.get("agent_start")({}, next);
      }
      break;

    case "pi:transcript_path_lifecycle": {
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      prompt("prompt-1");
      decide("prompt-1", "user_approved");
      await settle();

      const fresh = {
        hasUI: true,
        sessionManager: {
          getSessionId: () => "pi-new",
          getSessionFile: () => "/sessions/pi-new.jsonl",
        },
      };
      await shutdown("new");
      await start(fresh, "new");
      await lifecycle.get("agent_start")({}, fresh);
      prompt("prompt-2");
      decide("prompt-2", "user_approved");

      const resumed = {
        hasUI: true,
        sessionManager: {
          getSessionId: () => "pi-resumed",
          getSessionFile: () => "/sessions/pi-resumed.jsonl",
        },
      };
      await shutdown("resume", fresh);
      await start(resumed, "resume");
      await lifecycle.get("agent_start")({}, resumed);

      const fileless = {
        hasUI: true,
        sessionManager: {
          getSessionId: () => "pi-fileless",
          getSessionFile: () => undefined,
        },
      };
      await shutdown("new", resumed);
      await start(fileless, "new");
      await lifecycle.get("agent_start")({}, fileless);
      prompt("prompt-3");
      decide("prompt-3", "user_denied");
      await shutdown("reload", fileless);
      break;
    }

    case "pi:start_without_reason":
    case "pi:start_without_reason:home-relative":
      await lifecycle.get("session_start")({}, ctx);
      break;

    case "pi:details_from_context": {
      pi.sessionName = "Fix login";
      const detailed = {
        ...ctx,
        model: { id: "claude-opus-4" },
        thinkingLevel: "high",
        getContextUsage: () => ({ tokens: 417, contextWindow: 1000, percent: 41.7 }),
      };
      await start(detailed);
      await lifecycle.get("agent_start")({}, detailed);
      await settle(detailed);
      break;
    }

    case "pi:turn_problems": {
      const runStart = () => lifecycle.get("agent_start")({}, ctx);
      const beforeSettle = (outcome, ...llmMessages) =>
        lifecycle.get("agent_before_settle")({ outcome, context: { llmMessages } }, ctx);
      const quotaError = {
        role: "assistant",
        stopReason: "error",
        errorMessage: "You have hit your ChatGPT usage limit (plus plan). Try again in ~30 min.",
      };
      await start();
      await runStart();
      await beforeSettle("error", quotaError);
      await settle();
      await runStart();
      await beforeSettle("error", quotaError, {
        role: "assistant",
        stopReason: "error",
        errorMessage: "500 Synthetic server failure",
      });
      await settle();
      await runStart();
      await beforeSettle("error", quotaError);
      await runStart();
      await beforeSettle("completed", quotaError, { role: "assistant", stopReason: "stop" });
      await settle();
      await runStart();
      await beforeSettle("error", quotaError);
      await lifecycle.get("agent_settled")({ aborted: true }, ctx);
      break;
    }

    case "pi:details_with_throwing_getters": {
      pi.sessionName = "Fix login";
      const stale = { ...ctx };
      for (const key of ["model", "thinkingLevel"]) {
        Object.defineProperty(stale, key, {
          get() {
            throw new Error("stale");
          },
        });
      }
      stale.getContextUsage = () => {
        throw new Error("stale");
      };
      await start(stale);
      break;
    }

    case "pi:details_with_throwing_session_name": {
      pi.getSessionName = () => {
        throw new Error("stale");
      };
      await start({ ...ctx, model: { id: "claude-opus-4" }, thinkingLevel: "high" });
      break;
    }

    case "pi:held_settle_carries_details": {
      const detailed = {
        ...ctx,
        model: { id: "claude-opus-4" },
        thinkingLevel: "high",
        getContextUsage: () => ({ tokens: 417, contextWindow: 1000, percent: 41.7 }),
      };
      await start(detailed);
      await lifecycle.get("agent_start")({}, detailed);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      await lifecycle.get("agent_settled")({ aborted: true }, detailed);
      break;
    }

    case "pi:null_context_percent": {
      const unknown = { ...ctx, getContextUsage: () => ({ tokens: null, contextWindow: 1000, percent: null }) };
      await start(unknown);
      break;
    }

    case "pi:session_info_changed":
      await start();
      await lifecycle.get("session_info_changed")({ name: "Renamed" }, ctx);
      await lifecycle.get("session_info_changed")({ name: undefined }, ctx);
      break;

    case "pi:model_and_effort_selected":
      await start();
      await lifecycle.get("model_select")({ model: { id: "gpt-5" } }, ctx);
      await lifecycle.get("thinking_level_select")({ level: "low" }, ctx);
      break;

    case "pi:aborted_settle":
      await start();
      await lifecycle.get("agent_settled")({ aborted: true }, ctx);
      await lifecycle.get("agent_settled")({ aborted: false }, ctx);
      break;

    case "pi:shutdown_sends_no_details": {
      const detailed = { ...ctx, model: { id: "m" }, thinkingLevel: "high" };
      await start(detailed);
      await shutdown("quit", detailed);
      break;
    }

    case "pi:permission_lifecycle":
      await start();
      prompt("prompt-1");
      decide("prompt-1", "user_denied");
      await shutdown("reload");
      break;

    case "pi:permission_after_switch": {
      await start();
      await shutdown("resume");
      const resumed = {
        hasUI: true,
        sessionManager: { getSessionId: () => "pi-resumed" },
      };
      await start(resumed, "resume");
      prompt("prompt-1");
      decide("prompt-1", "user_approved");
      await shutdown("reload", resumed);
      break;
    }

    case "pi:malformed_permission_payloads":
      await start();
      for (const event of [null, 1, "prompt", [], { requestId: 42 }]) {
        events.get("permissions:ui_prompt")(event);
      }
      prompt("prompt-1");
      for (const event of [null, 1, "decision", [], { resolution: true }]) {
        events.get("permissions:decision")(event);
      }
      decide("prompt-1", "user_denied");
      await shutdown("reload");
      break;

    case "pi:silent_and_orphan_decisions":
      await start();
      // A decision with no pending prompt, then a non-user resolution: neither resolves.
      decide("orphan", "user_approved");
      prompt("prompt-1");
      decide("prompt-1", "policy_allow");
      if (invocations().some((i) => i.args.includes("permission_resolved"))) {
        throw new Error("a silent or orphan decision resolved a pending prompt");
      }
      decide("prompt-1", "user_denied");
      await shutdown("reload");
      break;

    case "pi:settled_discards_prompts":
      await start();
      prompt("prompt-1");
      await lifecycle.get("agent_settled")({}, ctx);
      decide("prompt-1", "user_denied");
      await shutdown("reload");
      break;

    case "pi:child_session_silent": {
      const child = { hasUI: false, sessionManager: { getSessionId: () => "pi-child" } };
      await start(child);
      await lifecycle.get("agent_start")({}, child);
      await lifecycle.get("agent_settled")({}, child);
      await shutdown("quit", child);
      break;
    }

    case "pi:async_runs_hold_working_until_the_woken_parent_settles":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      await settle();
      asyncComplete({ runId: "run-1", triggerTurn: true });
      await lifecycle.get("agent_start")({}, ctx);
      await settle();
      break;

    case "pi:async_run_completing_without_a_wake_settles":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      await settle();
      asyncComplete({ runId: "run-1", triggerTurn: false });
      // The listener settles via a fire-and-forget hook, so wait for it to land.
      await waitForInvocationCount(4);
      break;

    case "pi:dead_async_runs_do_not_hold_working":
      await start();
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: 99999999 });
      await settle();
      break;

    case "pi:invalid_pids_do_not_hold_working":
      await start();
      for (const [index, pid] of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY].entries()) {
        asyncStarted({ id: `bad-${index}`, sessionId: "/sessions/pi-parent.jsonl", pid });
      }
      await settle();
      break;

    case "pi:scan_rejects_symlinks_oversized_and_invalid_pids": {
      const baseDir = join(workdir, scenario.replaceAll(":", "-"));
      const asyncRoot = join(baseDir, "async-root");
      const runsDir = join(asyncRoot, "async-subagent-runs");
      const validPayload = JSON.stringify({
        runId: "valid-target",
        state: "running",
        sessionId: "/sessions/pi-parent.jsonl",
        pid: process.pid,
      });
      const writeStatus = (runId, raw) => {
        const dir = join(runsDir, runId);
        mkdirSync(dir, { recursive: true });
        writeFileSync(join(dir, "status.json"), raw);
      };
      for (const [runId, pid] of [["r-zero", 0], ["r-neg", -1], ["r-float", 1.5]]) {
        writeStatus(
          runId,
          JSON.stringify({
            runId,
            state: "running",
            sessionId: "/sessions/pi-parent.jsonl",
            pid,
          }),
        );
      }
      const externalFile = join(baseDir, "external-status.json");
      writeFileSync(externalFile, validPayload);
      const symlinkFileDir = join(runsDir, "r-symlink-file");
      mkdirSync(symlinkFileDir, { recursive: true });
      symlinkSync(externalFile, join(symlinkFileDir, "status.json"));

      const externalDir = join(baseDir, "external-run");
      mkdirSync(externalDir, { recursive: true });
      writeFileSync(join(externalDir, "status.json"), validPayload);
      symlinkSync(externalDir, join(runsDir, "r-symlink-dir"));

      writeStatus(
        "r-oversized",
        JSON.stringify({
          runId: "r-oversized",
          state: "running",
          sessionId: "/sessions/pi-parent.jsonl",
          pid: process.pid,
          padding: "x".repeat(70 * 1024),
        }),
      );

      const previousTempRoot = process.env.PI_SUBAGENTS_TEMP_ROOT;
      process.env.PI_SUBAGENTS_TEMP_ROOT = asyncRoot;
      try {
        await start();
        await new Promise((resolve) => setTimeout(resolve, 200));
        await settle();
      } finally {
        if (previousTempRoot === undefined) {
          delete process.env.PI_SUBAGENTS_TEMP_ROOT;
        } else {
          process.env.PI_SUBAGENTS_TEMP_ROOT = previousTempRoot;
        }
      }
      break;
    }

    case "pi:scan_rejects_symlinked_or_world_writable_root": {
      const baseDir = join(workdir, scenario.replaceAll(":", "-"));
      const realRoot = join(baseDir, "real-root");
      const validDir = join(realRoot, "async-subagent-runs", "r-valid");
      mkdirSync(validDir, { recursive: true });
      writeFileSync(
        join(validDir, "status.json"),
        JSON.stringify({
          runId: "r-valid",
          state: "running",
          sessionId: "/sessions/pi-parent.jsonl",
          pid: process.pid,
        }),
      );
      const symlinkRoot = join(baseDir, "symlink-root");
      symlinkSync(realRoot, symlinkRoot);

      const worldWritableRoot = join(baseDir, "world-writable-root");
      const wwValidDir = join(worldWritableRoot, "async-subagent-runs", "r-ww");
      mkdirSync(wwValidDir, { recursive: true });
      writeFileSync(
        join(wwValidDir, "status.json"),
        JSON.stringify({
          runId: "r-ww",
          state: "running",
          sessionId: "/sessions/pi-parent.jsonl",
          pid: process.pid,
        }),
      );
      chmodSync(worldWritableRoot, 0o777);

      const previousTempRoot = process.env.PI_SUBAGENTS_TEMP_ROOT;
      try {
        process.env.PI_SUBAGENTS_TEMP_ROOT = symlinkRoot;
        await start();
        await new Promise((resolve) => setTimeout(resolve, 150));
        await settle();

        process.env.PI_SUBAGENTS_TEMP_ROOT = worldWritableRoot;
        await start(ctx, "reload");
        await new Promise((resolve) => setTimeout(resolve, 150));
        await settle();
      } finally {
        chmodSync(worldWritableRoot, 0o755);
        if (previousTempRoot === undefined) {
          delete process.env.PI_SUBAGENTS_TEMP_ROOT;
        } else {
          process.env.PI_SUBAGENTS_TEMP_ROOT = previousTempRoot;
        }
      }
      break;
    }

    case "pi:async_runs_of_other_sessions_are_ignored":
      await start();
      asyncStarted({ id: "run-1", sessionId: "/sessions/someone-else.jsonl", pid: process.pid });
      await settle();
      break;

    case "pi:async_run_finishing_mid_turn_settles_normally":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      asyncComplete({ runId: "run-1", triggerTurn: true });
      await settle();
      break;

    case "pi:async_runs_rebuilt_on_start": {
      const asyncRoot = join(workdir, scenario.replaceAll(":", "-"), "async-root");
      const runsDir = join(asyncRoot, "async-subagent-runs");
      const writeStatus = (runId, status) => {
        const dir = join(runsDir, runId);
        mkdirSync(dir, { recursive: true });
        writeFileSync(join(dir, "status.json"), JSON.stringify(status));
      };
      writeStatus("r1", {
        runId: "r1",
        state: "running",
        sessionId: "/sessions/pi-parent.jsonl",
        pid: process.pid,
      });
      writeStatus("r2", {
        runId: "r2",
        state: "complete",
        sessionId: "/sessions/pi-parent.jsonl",
        pid: process.pid,
      });
      writeStatus("r3", {
        runId: "r3",
        state: "running",
        sessionId: "/sessions/pi-parent.jsonl",
        pid: 99999999,
      });
      writeStatus("r4", {
        runId: "r4",
        state: "running",
        sessionId: "/sessions/someone-else.jsonl",
        pid: process.pid,
      });
      const previousTempRoot = process.env.PI_SUBAGENTS_TEMP_ROOT;
      process.env.PI_SUBAGENTS_TEMP_ROOT = asyncRoot;
      try {
        await start();
        // The scan isn't awaited by session_start, so wait for the held-working event it queues.
        await waitForInvocationCount(2);
        await settle();
        asyncComplete({ runId: "r1", triggerTurn: false });
        await waitForInvocationCount(4);
      } finally {
        if (previousTempRoot === undefined) {
          delete process.env.PI_SUBAGENTS_TEMP_ROOT;
        } else {
          process.env.PI_SUBAGENTS_TEMP_ROOT = previousTempRoot;
        }
      }
      break;
    }

    case "pi:scan_excludes_dead_pids_before_any_settle": {
      const asyncRoot = join(workdir, scenario.replaceAll(":", "-"), "async-root");
      const runsDir = join(asyncRoot, "async-subagent-runs", "r3");
      mkdirSync(runsDir, { recursive: true });
      writeFileSync(
        join(runsDir, "status.json"),
        JSON.stringify({
          runId: "r3",
          state: "running",
          sessionId: "/sessions/pi-parent.jsonl",
          pid: 99999999,
        }),
      );
      const previousTempRoot = process.env.PI_SUBAGENTS_TEMP_ROOT;
      process.env.PI_SUBAGENTS_TEMP_ROOT = asyncRoot;
      try {
        await start();
        // Let the scan finish first: only liveAsyncRun's pid check keeps a dead run from holding.
        await new Promise((resolve) => setTimeout(resolve, 500));
        await settle();
      } finally {
        if (previousTempRoot === undefined) {
          delete process.env.PI_SUBAGENTS_TEMP_ROOT;
        } else {
          process.env.PI_SUBAGENTS_TEMP_ROOT = previousTempRoot;
        }
      }
      break;
    }

    case "pi:completion_during_rebuild_is_not_resurrected": {
      const asyncRoot = join(workdir, scenario.replaceAll(":", "-"), "async-root");
      const runsDir = join(asyncRoot, "async-subagent-runs", "r1");
      mkdirSync(runsDir, { recursive: true });
      writeFileSync(
        join(runsDir, "status.json"),
        JSON.stringify({
          runId: "r1",
          state: "running",
          sessionId: "/sessions/pi-parent.jsonl",
          pid: process.pid,
        }),
      );
      const previousTempRoot = process.env.PI_SUBAGENTS_TEMP_ROOT;
      process.env.PI_SUBAGENTS_TEMP_ROOT = asyncRoot;
      try {
        await start();
        // Races the completion against the still in-flight scan on purpose.
        asyncComplete({ runId: "r1", triggerTurn: false });
        await settle();
        // Let the scan resolve; only a second settle shows whether it resurrected r1.
        await new Promise((resolve) => setTimeout(resolve, 500));
        await settle();
      } finally {
        if (previousTempRoot === undefined) {
          delete process.env.PI_SUBAGENTS_TEMP_ROOT;
        } else {
          process.env.PI_SUBAGENTS_TEMP_ROOT = previousTempRoot;
        }
      }
      break;
    }

    case "pi:shutdown_forgets_async_runs": {
      const asyncRoot = join(workdir, scenario.replaceAll(":", "-"), "async-root");
      const runsDir = join(asyncRoot, "async-subagent-runs", "run-1");
      mkdirSync(runsDir, { recursive: true });
      writeFileSync(
        join(runsDir, "status.json"),
        JSON.stringify({
          runId: "run-1",
          state: "running",
          sessionId: "/sessions/pi-parent.jsonl",
          pid: process.pid,
        }),
      );
      const previousTempRoot = process.env.PI_SUBAGENTS_TEMP_ROOT;
      process.env.PI_SUBAGENTS_TEMP_ROOT = asyncRoot;
      try {
        await start();
        // Shuts down while the on-disk scan from start() is still in flight, on purpose.
        await shutdown("quit");
        // Let the stale scan resolve; only its epoch guard stops a false "working" after shutdown.
        await new Promise((resolve) => setTimeout(resolve, 500));
      } finally {
        if (previousTempRoot === undefined) {
          delete process.env.PI_SUBAGENTS_TEMP_ROOT;
        } else {
          process.env.PI_SUBAGENTS_TEMP_ROOT = previousTempRoot;
        }
      }
      break;
    }

    case "pi:scan_skips_runs_owned_by_another_process": {
      const asyncRoot = join(workdir, scenario.replaceAll(":", "-"), "async-root");
      for (const [runId, completionOwnerId] of [["r1", "other-process"], ["r2", "this-process"]]) {
        const dir = join(asyncRoot, "async-subagent-runs", runId);
        mkdirSync(dir, { recursive: true });
        writeFileSync(
          join(dir, "status.json"),
          JSON.stringify({
            runId,
            state: "running",
            sessionId: "/sessions/pi-parent.jsonl",
            pid: process.pid,
            completionOwnerId,
          }),
        );
      }
      const ownerKey = Symbol.for("pi-subagents.completion-owner-id");
      const previousTempRoot = process.env.PI_SUBAGENTS_TEMP_ROOT;
      process.env.PI_SUBAGENTS_TEMP_ROOT = asyncRoot;
      globalThis[ownerKey] = "this-process";
      try {
        await start();
        await waitForInvocationCount(2);
        await settle();
        asyncComplete({ runId: "r2", triggerTurn: false });
        await lifecycle.get("session_before_compact")({}, ctx);
      } finally {
        delete globalThis[ownerKey];
        if (previousTempRoot === undefined) {
          delete process.env.PI_SUBAGENTS_TEMP_ROOT;
        } else {
          process.env.PI_SUBAGENTS_TEMP_ROOT = previousTempRoot;
        }
      }
      break;
    }

    case "pi:completion_without_a_wake_mid_turn_settles_once":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      asyncComplete({ runId: "run-1", triggerTurn: false });
      await settle();
      break;

    case "pi:one_of_two_runs_completing_keeps_the_hold":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      asyncStarted({ id: "run-2", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      await settle();
      asyncComplete({ runId: "run-1", triggerTurn: false });
      prompt("marker");
      asyncComplete({ runId: "run-2", triggerTurn: false });
      await lifecycle.get("session_before_compact")({}, ctx);
      break;

    case "pi:completing_run_prunes_crashed_sibling_and_settles": {
      const sibling = spawn("sleep", ["60"], { stdio: "ignore" });
      try {
        await start();
        await lifecycle.get("agent_start")({}, ctx);
        asyncStarted({ id: "run-live", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
        asyncStarted({ id: "run-crashed", sessionId: "/sessions/pi-parent.jsonl", pid: sibling.pid });
        await settle();
        const exited = new Promise((resolve) => sibling.once("exit", resolve));
        sibling.kill("SIGKILL");
        await exited;
        asyncComplete({ runId: "run-live", triggerTurn: false });
        await lifecycle.get("session_before_compact")({}, ctx);
      } finally {
        sibling.kill("SIGKILL");
      }
      break;
    }

    case "pi:unknown_completion_keeps_the_hold":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      await settle();
      asyncComplete({ runId: "run-1", triggerTurn: true });
      asyncComplete({ runId: "run-9", triggerTurn: false });
      prompt("marker");
      await lifecycle.get("agent_start")({}, ctx);
      await settle();
      break;

    case "pi:manual_compaction_with_live_runs_holds_working":
      await start();
      await lifecycle.get("agent_start")({}, ctx);
      asyncStarted({ id: "run-1", sessionId: "/sessions/pi-parent.jsonl", pid: process.pid });
      await lifecycle.get("session_compact")({ reason: "manual" }, ctx);
      break;

    case "pi:shutdown_quit":
    case "pi:shutdown_reload":
    case "pi:shutdown_new":
    case "pi:shutdown_resume":
    case "pi:shutdown_fork":
      await start();
      await shutdown(scenario.slice("pi:shutdown_".length));
      break;

    case "pi:shutdown_quit_full_queue":
      await start();
      for (let index = 0; index < 32; index += 1) {
        prompt(`prompt-${index}`);
      }
      await shutdown("quit");
      break;

    case "pi:shutdown_quit_after_stalled_hook:pi-quit-slow":
      await start();
      prompt("stalled");
      await shutdown("quit");
      break;

    case "pi:hanging_binary:hang":
      await start();
      await shutdown("reload");
      break;

    case "pi:queue_bound:slow":
    case "pi:queue_bound":
      await start();
      for (let index = 0; index < 100; index += 1) {
        prompt(`prompt-${index}`);
      }
      await shutdown("reload");
      break;

    default:
      throw new Error(`unknown pi scenario ${scenario}`);
  }

  return { handlerMs, registeredChannels, subscribedChannels: [...events.keys()] };
}

// MARK: - OpenCode

const BACKGROUND_SUFFIX = ":background";
const EXPERIMENTAL_SUFFIX = ":experimental";

const holdTheRoot = [
  { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
  { type: "session.created", properties: { sessionID: "C", info: { id: "C", parentID: "R" } } },
  { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
  { type: "session.status", properties: { sessionID: "C", status: { type: "idle" } } },
];

async function runOpenCode(scenario, adapterPath) {
  const kilo = scenario.startsWith("kilo:");
  const nativeDefaults = scenario.endsWith(":defaults");
  if (nativeDefaults) scenario = scenario.slice(0, -":defaults".length);
  if (kilo) scenario = scenario.replace(/^kilo:/, "opencode:");
  const module = await import(pathToFileURL(adapterPath).href);
  const background = scenario.endsWith(BACKGROUND_SUFFIX);
  const experimental = scenario.endsWith(EXPERIMENTAL_SUFFIX);
  delete process.env.OPENCODE_EXPERIMENTAL_BACKGROUND_SUBAGENTS;
  delete process.env.OPENCODE_EXPERIMENTAL;
  delete process.env.KILO_EXPERIMENTAL_BACKGROUND_SUBAGENTS;
  delete process.env.KILO_EXPERIMENTAL;
  if (!nativeDefaults) {
    if (kilo) process.env.KILO_EXPERIMENTAL_BACKGROUND_SUBAGENTS = background || experimental ? "true" : "false";
    else {
      if (background) process.env.OPENCODE_EXPERIMENTAL_BACKGROUND_SUBAGENTS = "1";
      if (experimental) process.env.OPENCODE_EXPERIMENTAL = "true";
    }
  }
  const plugin = await module.default.server({
    project: {},
    client: {},
    $: {},
    directory: "/work/repo",
    worktree: "/work/repo",
  });
  delete process.env.OPENCODE_EXPERIMENTAL_BACKGROUND_SUBAGENTS;
  delete process.env.OPENCODE_EXPERIMENTAL;
  delete process.env.KILO_EXPERIMENTAL_BACKGROUND_SUBAGENTS;
  delete process.env.KILO_EXPERIMENTAL;

  const suffix = background ? BACKGROUND_SUFFIX : experimental ? EXPERIMENTAL_SUFFIX : "";
  switch (scenario.slice(0, scenario.length - suffix.length)) {
    case "opencode:dispose_full_queue":
    case "opencode:dispose_many_roots":
    case "opencode:dispose_many_roots:deletion-slow":
    case "opencode:dispose_pending:dispose-slow": {
      const roots = scenario.includes("many_roots") ? 40 : 1;
      for (let i = 0; i < roots; i++) {
        await plugin.event({ event: { type: "session.created", properties: { info: { id: `R${i}` } } } });
      }
      const callbacks = Array.from({ length: scenario.includes("full_queue") ? 32 : 1 }, () =>
        plugin.event({ event: { type: "session.status", properties: { sessionID: "R0", status: { type: "busy" } } } }));
      const first = plugin.dispose();
      const concurrent = plugin.dispose();
      callbacks.push(plugin.event({ event: { type: "session.created", properties: { info: { id: "AFTER" } } } }));
      callbacks.push(plugin.event({ event: { type: "server.instance.disposed" } }));
      await Promise.all([first, concurrent, ...callbacks]);
      await plugin.dispose();
      break;
    }
    case "opencode:dispose_callback":
      await plugin.event({ event: { type: "session.created", properties: { info: { id: "R" } } } });
      await plugin.event({ event: { type: "session.created", properties: { info: { id: "C", parentID: "R" } } } });
      await plugin.dispose();
      await plugin.dispose();
      break;
    case "opencode:kilo_status_precedence":
      for (const event of [
        { type: "session.created", properties: { info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "offline" } } },
        { type: "session.compacted", properties: { sessionID: "R" } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "scheduled" } } },
        { type: "session.created", properties: { info: { id: "C", parentID: "R" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "scheduled" } } },
        { type: "permission.asked", properties: { sessionID: "C", id: "ask" } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "scheduled" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "offline" } } },
        { type: "permission.replied", properties: { sessionID: "C", requestID: "ask" } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "future" } } },
      ]) await plugin.event({ event });
      break;
    case "opencode:selection_and_status_are_serialized":
      await Promise.all([
        plugin.event({ event: { type: "tui.session.select", properties: { sessionID: "a" } } }),
        plugin.event({ event: { type: "session.status", properties: { sessionID: "a", status: { type: "busy" } } } }),
        plugin.event({ event: { type: "tui.session.select", properties: { sessionID: "b" } } }),
        plugin.event({ event: { type: "session.deleted", properties: { info: { id: "a" } } } }),
      ]);
      break;

    case "opencode:instance_disposal_removes_known_sessions":
      await plugin.event({
        event: { type: "session.idle", properties: { sessionID: "a" } },
      });
      await plugin.event({
        event: { type: "session.idle", properties: { sessionID: "b" } },
      });
      await plugin.event({
        event: { type: "session.deleted", properties: { sessionID: "a" } },
      });
      await plugin.event({ event: { type: "server.instance.disposed" } });
      break;

    case "opencode:load_posts_created":
    case "opencode:load_posts_created:home-relative":
    case "opencode:hanging_binary:hang":
      break;

    case "opencode:queue_bound:slow":
    case "opencode:queue_bound":
      await Promise.all(
        Array.from({ length: 100 }, (_, index) =>
          plugin.event({
            event: {
              type: "session.idle",
              properties: { sessionID: `oc-${index}` },
            },
          }),
        ),
      );
      break;

    case "opencode:status_becomes_event_suffix":
      await plugin.event({
        event: {
          type: "session.status",
          properties: { sessionID: "oc-1", status: { type: "busy" } },
        },
      });
      break;

    case "opencode:status_without_type_is_dropped":
      await plugin.event({
        event: { type: "session.status", properties: { sessionID: "oc-1" } },
      });
      break;

    case "opencode:untracked_event_is_dropped":
      await plugin.event({
        event: { type: "message.updated", properties: { sessionID: "oc-1" } },
      });
      break;

    case "opencode:malformed_events_are_dropped":
      for (const event of [
        null,
        42,
        "session.status",
        [],
        { type: 42 },
        { type: "session.status", properties: null },
        { type: "session.status", properties: { status: { type: 42 } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:session_id_fallbacks":
      for (const event of [
        { type: "session.created", properties: { sessionID: 42, info: { id: "from-info" } } },
        { type: "session.idle", properties: { info: [] }, session_id: "from-snake" },
        { type: "session.deleted", properties: null, sessionID: "from-camel" },
        { type: "session.idle", properties: { sessionID: 42 } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:child_sessions_report_through_the_root":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "idle" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:child_permission_surfaces_on_the_root":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "permission.asked", properties: { id: "p1", sessionID: "C" } },
        { type: "permission.replied", properties: { sessionID: "C", requestID: "p1" } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:root_permission_reply_resumes_working":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "permission.asked", properties: { id: "p1", sessionID: "R" } },
        { type: "permission.replied", properties: { sessionID: "R", requestID: "p1" } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:grandchildren_resolve_to_the_root":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        {
          type: "session.created",
          properties: { sessionID: "G", info: { id: "G", parentID: "C" } },
        },
        { type: "session.status", properties: { sessionID: "G", status: { type: "busy" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:child_learned_late_loses_its_row":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "X", status: { type: "busy" } } },
        {
          type: "session.created",
          properties: { sessionID: "X", info: { id: "X", parentID: "R" } },
        },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:deleting_a_busy_child_releases_its_root":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.deleted", properties: { sessionID: "C", info: { id: "C" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:disposal_removes_only_roots":
      await plugin.event({
        event: { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
      });
      await plugin.event({
        event: {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
      });
      await plugin.event({ event: { type: "server.instance.disposed" } });
      break;

    case "opencode:child_compaction_keeps_the_root_phase":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.compacted", properties: { sessionID: "C" } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "idle" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:child_learned_late_through_an_update":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "X", status: { type: "busy" } } },
        {
          type: "session.updated",
          properties: { sessionID: "X", info: { id: "X", parentID: "R" } },
        },
        { type: "session.updated", properties: { sessionID: "R", info: { id: "R" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:root_deletion_forgets_its_descendants":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.deleted", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:sessionless_tree_events_are_dropped":
      for (const event of [
        { type: "session.updated", properties: { info: {} } },
        { type: "permission.replied", properties: { requestID: "p1" } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:overlapping_child_events_settle_on_the_tree_phase": {
      const ask = (id) => ({
        event: { type: "permission.asked", properties: { id, sessionID: "C" } },
      });
      const reply = (id) => ({
        event: { type: "permission.replied", properties: { sessionID: "C", requestID: id } },
      });
      await plugin.event({
        event: { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
      });
      await plugin.event({
        event: {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
      });
      await plugin.event({
        event: { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
      });
      // Dispatched together like the host, so each event is handled before any earlier hook runs.
      await Promise.all([ask("p1"), reply("p1")].map((event) => plugin.event(event)));
      await Promise.all([ask("p2"), reply("p2"), ask("p3")].map((event) => plugin.event(event)));
      break;
    }

    case "opencode:background_child_completion_holds_the_root_until_its_wake":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "idle" } } },
        { type: "session.idle", properties: { sessionID: "C" } },
        { type: "session.updated", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:the_roots_own_event_releases_its_hold":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "idle" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        {
          type: "session.created",
          properties: { sessionID: "D", info: { id: "D", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "D", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
        { type: "session.deleted", properties: { sessionID: "D", info: { id: "D" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:foreground_child_completion_under_a_busy_root":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "idle" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:deleting_a_child_keeps_a_held_root_held":
      for (const event of [
        ...holdTheRoot,
        { type: "session.deleted", properties: { sessionID: "C", info: { id: "C" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:child_permission_interrupts_a_hold":
      for (const event of [
        ...holdTheRoot,
        {
          type: "session.created",
          properties: { sessionID: "D", info: { id: "D", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "D", status: { type: "busy" } } },
        { type: "permission.asked", properties: { id: "p1", sessionID: "D" } },
        { type: "permission.replied", properties: { sessionID: "D", requestID: "p1" } },
        { type: "session.status", properties: { sessionID: "D", status: { type: "idle" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:the_roots_own_idle_and_error_release_its_hold":
      for (const event of [
        ...holdTheRoot,
        { type: "session.idle", properties: { sessionID: "R" } },
        {
          type: "session.created",
          properties: { sessionID: "D", info: { id: "D", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "D", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "D", status: { type: "idle" } } },
        { type: "session.error", properties: { sessionID: "R" } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:root_deletion_drops_its_hold":
      for (const event of [
        ...holdTheRoot,
        { type: "session.deleted", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "X", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "X", status: { type: "idle" } } },
        {
          type: "session.updated",
          properties: { sessionID: "X", info: { id: "X", parentID: "R" } },
        },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:late_link_under_a_held_root_keeps_it_working":
      for (const event of [
        ...holdTheRoot,
        { type: "session.status", properties: { sessionID: "X", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "X", status: { type: "idle" } } },
        {
          type: "session.updated",
          properties: { sessionID: "X", info: { id: "X", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "idle" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:phase_dropped_by_the_queue_bound_is_resent":
      await plugin.event({
        event: { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
      });
      await Promise.all([
        ...Array.from({ length: 32 }, (_, index) =>
          plugin.event({
            event: { type: "session.idle", properties: { sessionID: `oc-${index}` } },
          }),
        ),
        plugin.event({
          event: { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        }),
      ]);
      await plugin.event({
        event: {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
      });
      break;

    case "opencode:phase_dropped_by_the_deadline_is_resent:stubborn":
      await Promise.all([
        plugin.event({
          event: { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        }),
        plugin.event({
          event: { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        }),
      ]);
      await plugin.event({
        event: {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
      });
      break;

    case "opencode:late_link_under_a_busy_root_reclaims_the_row_first":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
        { type: "session.status", properties: { sessionID: "X", status: { type: "busy" } } },
        {
          type: "session.updated",
          properties: { sessionID: "X", info: { id: "X", parentID: "R" } },
        },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:child_selection_selects_the_root":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "tui.session.select", properties: { sessionID: "C" } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:root_busy_under_a_pending_child_ask_stays_permission":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "permission.asked", properties: { id: "p1", sessionID: "C" } },
        { type: "session.status", properties: { sessionID: "R", status: { type: "busy" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:each_pending_ask_is_tracked":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "permission.asked", properties: { id: "p1", sessionID: "C" } },
        { type: "permission.asked", properties: { id: "p2", sessionID: "C" } },
        { type: "permission.replied", properties: { sessionID: "C", requestID: "p2" } },
        { type: "tui.session.select", properties: { sessionID: "R" } },
        { type: "permission.replied", properties: { sessionID: "C", requestID: "p1" } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode:child_idle_clears_its_asks":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "permission.asked", properties: { id: "p1", sessionID: "C" } },
        { type: "session.idle", properties: { sessionID: "C" } },
      ]) {
        await plugin.event({ event });
      }
      break;

    case "opencode1:root_compacted_respects_permission_and_phase_tracking":
      for (const event of [
        { type: "session.created", properties: { sessionID: "R", info: { id: "R" } } },
        {
          type: "session.created",
          properties: { sessionID: "C", info: { id: "C", parentID: "R" } },
        },
        { type: "session.status", properties: { sessionID: "C", status: { type: "busy" } } },
        { type: "permission.asked", properties: { id: "p1", sessionID: "C" } },
        { type: "session.compacted", properties: { sessionID: "R" } },
        { type: "permission.replied", properties: { sessionID: "C", requestID: "p1" } },
        { type: "session.status", properties: { sessionID: "C", status: { type: "idle" } } },
        { type: "session.compacted", properties: { sessionID: "R" } },
        { type: "session.updated", properties: { sessionID: "R", info: { id: "R" } } },
      ]) {
        await plugin.event({ event });
      }
      break;

    default:
      throw new Error(`unknown opencode scenario ${scenario}`);
  }

  return { registeredChannels: [], subscribedChannels: [] };
}

const v2Location = { directory: "/work/repo" };
const v2Event = (type, sessionID, fields = {}, location) =>
  ({ type, data: { sessionID, ...fields }, location });
const createdV2 = (sessionID, parentID) =>
  v2Event("session.created", sessionID, { location: v2Location, parentID }, v2Location);
const enqueuedV2 = (sessionID, inboxID, type = "user") =>
  v2Event("session.inbox.enqueued", sessionID, { inboxID, item: { type } }, v2Location);
const deliveredV2 = (sessionID, inboxID, seq) => ({
  ...v2Event("session.inbox.delivered", sessionID, { inboxID }, v2Location),
  durable: { aggregateID: sessionID, seq },
});
const movedV2 = {
  ...v2Event("session.moved", "R", { location: { directory: "/work/other" } }, v2Location),
  durable: { aggregateID: "R", seq: 10 },
};
const createBurst = Array.from({ length: 40 }, (_, i) => createdV2(`burst-${i}`));

const V2_SCENARIOS = {
  "opencode2:turns": [
    createdV2("R"),
    createdV2("C", "R"),
    enqueuedV2("R", "cancelled"),
    v2Event("session.inbox.cancelled", "R", { inboxID: "cancelled" }),
    enqueuedV2("R", "child-result", "synthetic"),
    enqueuedV2("R", "user-1"),
    v2Event("session.execution.started", "R"),
    deliveredV2("R", "cancelled", 6),
    deliveredV2("R", "child-result", 7),
    deliveredV2("other", "user-1", 1),
    deliveredV2("R", "user-1", 8),
    deliveredV2("R", "user-1", 8),
    enqueuedV2("C", "child"),
    v2Event("session.execution.started", "C"),
    deliveredV2("C", "child", 3),
    v2Event("session.execution.succeeded", "C"),
    v2Event("session.execution.succeeded", "R"),
    v2Event("session.execution.started", "R"),
    v2Event("session.execution.succeeded", "R"),
    enqueuedV2("R", "user-2"),
    v2Event("session.execution.started", "R"),
    deliveredV2("R", "user-2", 12),
    v2Event("session.execution.succeeded", "R"),
  ],
  "opencode2:tree": [
    createdV2("R"),
    createdV2("S"),
    createdV2("C", "R"),
    v2Event("session.execution.started", "C"),
    v2Event("session.execution.started", "S"),
    v2Event("permission.asked", "C", { id: "p1" }),
    v2Event("permission.asked", "C", { id: "p2" }),
    v2Event("permission.replied", "C", { requestID: "p2" }),
    v2Event("tui.session.select", "R"),
    v2Event("session.compaction.started", "C"),
    v2Event("permission.replied", "C", { requestID: "p1" }),
    v2Event("session.compaction.started", "R"),
    v2Event("session.execution.succeeded", "C"),
    v2Event("session.compaction.ended", "R"),
    v2Event("session.execution.interrupted", "S"),
    v2Event("session.deleted", "C"),
    v2Event("session.deleted", "R"),
  ],
  "opencode2:resume": [
    v2Event("session.created", "outside", { location: { directory: "/outside" } }),
    v2Event("session.execution.started", "outside"),
    v2Event("session.execution.started", "missing"),
    v2Event("session.execution.started", "C"),
    v2Event("session.execution.succeeded", "C"),
    enqueuedV2("R", "user"),
    v2Event("session.execution.started", "R"),
    v2Event("session.execution.interrupted", "R", {}, { directory: "/outside" }),
    { ...deliveredV2("outside-workspace", "previous-user", 21), location: undefined },
    deliveredV2("R", "previous-synthetic", 22),
    deliveredV2("R", "previous-control", 23),
    deliveredV2("R", "previous-user", 24),
    deliveredV2("R", "previous-user", 24),
    deliveredV2("R", "user", 25),
    v2Event("session.execution.failed", "R"),
  ],
  "opencode2:inbox_pressure": [
    createdV2("R"),
    createdV2("S"),
    enqueuedV2("R", "previous-user"),
    ...Array.from({ length: 257 }, (_, i) => enqueuedV2("S", `queued-${i}`)),
    deliveredV2("R", "previous-user", 4),
    v2Event("session.deleted", "S"),
  ],
  "opencode2:burst": [
    createdV2("R"),
    createdV2("S"),
    enqueuedV2("R", "prompt"),
    v2Event("session.execution.started", "R"),
    ...createBurst,
    deliveredV2("R", "prompt", 4),
    v2Event("session.deleted", "S"),
    ...createBurst.map(event => v2Event("session.deleted", event.data.sessionID)),
    v2Event("session.execution.succeeded", "R"),
  ],
  "opencode2:move_fork": [createdV2("R"), v2Event("session.execution.started", "R"), movedV2],
  "opencode2:resilience_and_fork_parent": [
    createdV2("R"),
    {
      type: "session.execution.started",
      get data() {
        throw new Error("sync event getter boom");
      },
    },
    v2Event("session.execution.started", "sync-throw-get"),
    createdV2("sync-throw-context"),
    deliveredV2("sync-throw-context", "uncached-prompt", 1),
    v2Event("session.forked", "F", { parentID: "R" }),
    enqueuedV2("F", "fork-prompt"),
    v2Event("session.execution.started", "F"),
    deliveredV2("F", "fork-prompt", 2),
    v2Event("session.execution.succeeded", "F"),
    v2Event("session.deleted", "F"),
    v2Event("session.execution.started", "R"),
    v2Event("session.execution.succeeded", "R"),
  ],
};

async function driveOpenCodeV2(plugin, events, location, onPull = () => {}) {
  const { promise: drained, resolve: finish } = Promise.withResolvers();
  const { promise: stopped, resolve: close } = Promise.withResolvers();
  let subscription;
  const cleanup = await plugin.setup({
    location,
    event: {
      async *subscribe(options) {
        subscription = options;
        try {
          for (const event of events) {
            if (options.types.includes(event.type)) {
              onPull();
              yield event;
            }
          }
          finish();
          if (!options.signal.aborted) {
            await new Promise(resolve => options.signal.addEventListener("abort", resolve, { once: true }));
          }
          yield createdV2("AFTER");
        } finally {
          close();
        }
      },
    },
    session: {
      get({ sessionID }) {
        if (sessionID === "sync-throw-get") throw new Error("sync get boom");
        if (sessionID === "missing") return Promise.reject(new Error("session not found"));
        return Promise.resolve({
          id: sessionID,
          location: sessionID === "outside" ? { directory: "/outside" }
            : sessionID === "outside-workspace" ? { ...location, workspaceID: "elsewhere" } : location,
          parentID: sessionID === "C" || sessionID === "F" ? "R" : undefined,
          time: sessionID === "R" && location === movedV2.data.location ? { busy: 20, idle: 5 } : undefined,
        });
      },
      context({ sessionID }) {
        if (sessionID === "sync-throw-context") throw new Error("sync context boom");
        return Promise.resolve(["R", "outside-workspace"].includes(sessionID) ? [
          { id: "previous-user", type: "user" },
          { id: "previous-synthetic", type: "synthetic" },
        ] : []);
      },
    },
  });
  await drained;
  await Promise.all([cleanup(), cleanup(), stopped]);
  return { subscribedChannels: subscription.types };
}

async function runOpenCodeV2(scenario, adapterPath, gate) {
  const { default: plugin } = await import(pathToFileURL(adapterPath).href);
  let pulls = 0;
  let pullsBeforeRelease;
  const releaseCheck = gate === undefined ? undefined : setInterval(() => {
    if (!existsSync(gate + ".ready")) return;
    clearInterval(releaseCheck);
    pullsBeforeRelease = pulls;
    writeFileSync(gate, "");
  }, 10);
  const result = await driveOpenCodeV2(plugin, V2_SCENARIOS[scenario], v2Location, () => { pulls += 1; })
    .finally(() => clearInterval(releaseCheck));
  if (scenario !== "opencode2:move_fork") return { ...result, pullsBeforeRelease };
  const destination = movedV2.data.location;
  return driveOpenCodeV2(plugin, [
    movedV2,
    v2Event("session.forked", "F", { parentID: "R" }),
    v2Event("session.deleted", "F"),
    v2Event("permission.asked", "R", { id: "ask-after-move" }),
    v2Event("permission.replied", "R", { requestID: "ask-after-move" }),
    v2Event("session.execution.succeeded", "R"),
  ], destination);
}

const SCENARIOS = [
  [PI_ADAPTER, "pi:session_switches"],
  [PI_ADAPTER, "pi:start_without_reason"],
  [PI_ADAPTER, "pi:start_without_reason:home-relative"],
  [PI_ADAPTER, "pi:details_from_context"],
  [PI_ADAPTER, "pi:turn_problems"],
  [PI_ADAPTER, "pi:details_with_throwing_getters"],
  [PI_ADAPTER, "pi:details_with_throwing_session_name"],
  [PI_ADAPTER, "pi:held_settle_carries_details"],
  [PI_ADAPTER, "pi:null_context_percent"],
  [PI_ADAPTER, "pi:session_info_changed"],
  [PI_ADAPTER, "pi:model_and_effort_selected"],
  [PI_ADAPTER, "pi:aborted_settle"],
  [PI_ADAPTER, "pi:shutdown_sends_no_details"],
  [PI_ADAPTER, "pi:permission_lifecycle"],
  [PI_ADAPTER, "pi:permission_after_switch"],
  [PI_ADAPTER, "pi:malformed_permission_payloads"],
  [PI_ADAPTER, "pi:silent_and_orphan_decisions"],
  [PI_ADAPTER, "pi:settled_discards_prompts"],
  [PI_ADAPTER, "pi:child_session_silent"],
  [PI_ADAPTER, "pi:async_runs_hold_working_until_the_woken_parent_settles"],
  [PI_ADAPTER, "pi:async_run_completing_without_a_wake_settles"],
  [PI_ADAPTER, "pi:dead_async_runs_do_not_hold_working"],
  [PI_ADAPTER, "pi:invalid_pids_do_not_hold_working"],
  [PI_ADAPTER, "pi:scan_rejects_symlinks_oversized_and_invalid_pids"],
  [PI_ADAPTER, "pi:scan_rejects_symlinked_or_world_writable_root"],
  [PI_ADAPTER, "pi:async_runs_of_other_sessions_are_ignored"],
  [PI_ADAPTER, "pi:async_run_finishing_mid_turn_settles_normally"],
  [PI_ADAPTER, "pi:async_runs_rebuilt_on_start"],
  [PI_ADAPTER, "pi:scan_excludes_dead_pids_before_any_settle"],
  [PI_ADAPTER, "pi:completion_during_rebuild_is_not_resurrected"],
  [PI_ADAPTER, "pi:shutdown_forgets_async_runs"],
  [PI_ADAPTER, "pi:scan_skips_runs_owned_by_another_process"],
  [PI_ADAPTER, "pi:completion_without_a_wake_mid_turn_settles_once"],
  [PI_ADAPTER, "pi:one_of_two_runs_completing_keeps_the_hold"],
  [PI_ADAPTER, "pi:completing_run_prunes_crashed_sibling_and_settles"],
  [PI_ADAPTER, "pi:unknown_completion_keeps_the_hold"],
  [PI_ADAPTER, "pi:manual_compaction_with_live_runs_holds_working"],
  [PI_ADAPTER, "pi:shutdown_quit"],
  [PI_ADAPTER, "pi:idle_retry_recovers:busy-2"],
  [PI_ADAPTER, "pi:idle_retry_exhausts:busy-99"],
  [PI_ADAPTER, "pi:idle_no_retry:receipt-accepted"],
  [PI_ADAPTER, "pi:idle_no_retry:receipt-error"],
  [PI_ADAPTER, "pi:idle_no_retry:receipt-none"],
  [PI_ADAPTER, "pi:idle_no_retry:receipt-garbled"],
  [PI_ADAPTER, "pi:idle_retry_new_turn:busy-99"],
  [PI_ADAPTER, "pi:idle_retry_compaction:busy-99"],
  [PI_ADAPTER, "pi:idle_retry_quit:busy-99"],
  [PI_ADAPTER, "pi:idle_retry_reload:busy-99"],
  [PI_ADAPTER, "pi:idle_retry_switch:busy-99"],
  [PI_ADAPTER, "pi:idle_retry_in_flight:retry-hangs"],
  [PI_ADAPTER, "pi:idle_retry_async_run:busy-1"],
  [PI_ADAPTER, "pi:idle_retry_async_completion:busy-1"],
  [PI_ADAPTER, "pi:idle_retry_details:busy-1"],
  [PI_ADAPTER, "pi:idle_retry_handler:busy-99"],
  [PI_ADAPTER, "pi:idle_retry_async_run_in_flight:retry-hangs"],
  [PI_ADAPTER, "pi:idle_retry_async_run_queued:slow-model-select"],
  [PI_ADAPTER, "pi:idle_behind_blocked_hook:blocked-hook"],
  [PI_ADAPTER, "pi:idle_retry_committed:accepted-slow"],
  [PI_ADAPTER, "pi:idle_queued_async_run:blocked-hook"],
  [PI_ADAPTER, "pi:idle_clean_turn_after_problem:busy-99"],
  [PI_ADAPTER, "pi:idle_async_run_during_first_attempt:first-attempt-slow"],
  [PI_ADAPTER, "pi:idle_queued_hold_new_turn:slow-model-select"],
  [PI_ADAPTER, "pi:idle_hung_failure_record:busy-hangs"],
  [PI_ADAPTER, "pi:idle_blocked_then_name:blocked-hook"],
  [PI_ADAPTER, "pi:idle_hold_keeps_problem:busy-1"],
  [PI_ADAPTER, "pi:switch_after_drain_deadline"],
  [PI_ADAPTER, "pi:idle_blocked_then_reload:blocked-hook"],
  [PI_ADAPTER, "pi:idle_error_keeps_problem:receipt-error"],
  [PI_ADAPTER, "pi:idle_retry_manual_compaction:busy-1"],
  [PI_ADAPTER, "pi:spawn_without_streams"],
  [PI_ADAPTER, "pi:idle_retry_full_queue"],
  [PI_ADAPTER, "pi:idle_slow_failure_record:slow-record"],
  [PI_ADAPTER, "pi:shutdown_quit_full_queue"],
  [PI_ADAPTER, "pi:shutdown_quit_after_stalled_hook:pi-quit-slow"],
  [PI_ADAPTER, "pi:shutdown_reload"],
  [PI_ADAPTER, "pi:shutdown_new"],
  [PI_ADAPTER, "pi:shutdown_resume"],
  [PI_ADAPTER, "pi:shutdown_fork"],
  [PI_ADAPTER, "pi:hanging_binary:hang"],
  [PI_ADAPTER, "pi:queue_bound:slow"],
  [PI_ADAPTER, "pi:queue_bound"],
  [PI_ADAPTER, "pi:transcript_path_lifecycle"],
  [OPENCODE_ADAPTER, "opencode:load_posts_created"],
  [OPENCODE_ADAPTER, "opencode:load_posts_created:home-relative"],
  [OPENCODE_ADAPTER, "opencode:selection_and_status_are_serialized"],
  [OPENCODE_ADAPTER, "opencode:instance_disposal_removes_known_sessions"],
  [OPENCODE_ADAPTER, "opencode:status_becomes_event_suffix"],
  [OPENCODE_ADAPTER, "opencode:status_without_type_is_dropped"],
  [OPENCODE_ADAPTER, "opencode:untracked_event_is_dropped"],
  [OPENCODE_ADAPTER, "opencode:malformed_events_are_dropped"],
  [OPENCODE_ADAPTER, "opencode:session_id_fallbacks"],
  [OPENCODE_ADAPTER, "opencode:child_sessions_report_through_the_root"],
  [OPENCODE_ADAPTER, "opencode:child_sessions_report_through_the_root:background"],
  [OPENCODE_ADAPTER, "opencode:child_permission_surfaces_on_the_root"],
  [OPENCODE_ADAPTER, "opencode:root_permission_reply_resumes_working"],
  [OPENCODE_ADAPTER, "opencode:grandchildren_resolve_to_the_root"],
  [OPENCODE_ADAPTER, "opencode:child_learned_late_loses_its_row"],
  [OPENCODE_ADAPTER, "opencode:deleting_a_busy_child_releases_its_root"],
  [OPENCODE_ADAPTER, "opencode:disposal_removes_only_roots"],
  [OPENCODE_ADAPTER, "opencode:child_compaction_keeps_the_root_phase"],
  [OPENCODE_ADAPTER, "opencode:child_compaction_keeps_the_root_phase:background"],
  [OPENCODE_ADAPTER, "opencode:child_learned_late_through_an_update"],
  [OPENCODE_ADAPTER, "opencode:root_deletion_forgets_its_descendants"],
  [OPENCODE_ADAPTER, "opencode:sessionless_tree_events_are_dropped"],
  [OPENCODE_ADAPTER, "opencode:overlapping_child_events_settle_on_the_tree_phase"],
  [OPENCODE_ADAPTER, "opencode:background_child_completion_holds_the_root_until_its_wake:background"],
  [OPENCODE_ADAPTER, "opencode:background_child_completion_holds_the_root_until_its_wake:experimental"],
  [OPENCODE_ADAPTER, "opencode:foreground_child_completion_under_a_busy_root"],
  [OPENCODE_ADAPTER, "opencode:the_roots_own_event_releases_its_hold:background"],
  [OPENCODE_ADAPTER, "opencode:deleting_a_child_keeps_a_held_root_held:background"],
  [OPENCODE_ADAPTER, "opencode:child_permission_interrupts_a_hold:background"],
  [OPENCODE_ADAPTER, "opencode:the_roots_own_idle_and_error_release_its_hold:background"],
  [OPENCODE_ADAPTER, "opencode:root_deletion_drops_its_hold:background"],
  [OPENCODE_ADAPTER, "opencode:late_link_under_a_held_root_keeps_it_working:background"],
  [OPENCODE_ADAPTER, "opencode:phase_dropped_by_the_queue_bound_is_resent"],
  [OPENCODE_ADAPTER, "opencode:phase_dropped_by_the_deadline_is_resent:stubborn"],
  [OPENCODE_ADAPTER, "opencode:late_link_under_a_busy_root_reclaims_the_row_first"],
  [OPENCODE_ADAPTER, "opencode:child_selection_selects_the_root"],
  [OPENCODE_ADAPTER, "opencode:root_busy_under_a_pending_child_ask_stays_permission"],
  [OPENCODE_ADAPTER, "opencode:each_pending_ask_is_tracked"],
  [OPENCODE_ADAPTER, "opencode:child_idle_clears_its_asks"],
  [OPENCODE_ADAPTER, "opencode:hanging_binary:hang"],
  [OPENCODE_ADAPTER, "opencode:queue_bound:slow"],
  [OPENCODE_ADAPTER, "opencode:queue_bound"],
];

const sharedScenarios = SCENARIOS.filter(([asset]) => asset === OPENCODE_ADAPTER);
SCENARIOS.push([OPENCODE_ADAPTER, "opencode1:root_compacted_respects_permission_and_phase_tracking"]);
SCENARIOS.push(...sharedScenarios.map(([asset, scenario]) => [asset, scenario.replace(/^opencode:/, "kilo:")]));
SCENARIOS.push([OPENCODE_ADAPTER, "kilo:kilo_status_precedence:defaults"]);
SCENARIOS.push([OPENCODE_ADAPTER, "kilo:dispose_callback"]);
for (const scenario of ["dispose_full_queue", "dispose_many_roots", "dispose_pending:dispose-slow", "dispose_many_roots:deletion-slow"]) {
  SCENARIOS.push([OPENCODE_ADAPTER, `kilo:${scenario}`]);
}
SCENARIOS.push([OPENCODE_ADAPTER, "kilo:background_child_completion_holds_the_root_until_its_wake:background:defaults"]);

SCENARIOS.push(...Object.keys(V2_SCENARIOS).map(scenario => [OPENCODE_ADAPTER, scenario]));

const report = {};
for (const [assetPath, scenario] of SCENARIOS) {
  const watchdog = setTimeout(() => {
    process.stderr.write(`harness watchdog fired: ${scenario}\n`);
    process.exit(3);
  }, 60_000);
  const { adapterPath, invocations, pids, home, gate } = stage(assetPath, scenario);
  const started = Date.now();
  const previousHome = process.env.HOME;
  const warnings = [];
  const previousWarn = console.warn;
  console.warn = (message) => warnings.push(message);
  if (home !== undefined) process.env.HOME = home;
  const result = scenario.startsWith("pi:")
    ? await runPi(scenario, adapterPath, invocations)
    : scenario.startsWith("opencode2:")
      ? await runOpenCodeV2(scenario, adapterPath, gate)
      : await runOpenCode(scenario, adapterPath);
  process.env.HOME = previousHome;
  console.warn = previousWarn;
  const runningPids = await waitForPidsToExit(pids());
  report[scenario] = {
    invocations: invocations(),
    runningPids,
    warnings,
    elapsedMs: Date.now() - started,
    ...result,
  };
  clearTimeout(watchdog);
}

// A hung fake binary leaves its pipes open; the recorded results are already complete.
process.stdout.write(JSON.stringify(report), () => process.exit(0));
