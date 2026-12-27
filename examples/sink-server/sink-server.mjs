#!/usr/bin/env node
// Push model: an Electron-main-process-shaped consumer. Start listening, register a
// sink, hydrate from `sessions --json`, then apply live POSTs through the same code
// path — keyed by bindingId so hydration and a racing live event never double up.
// See ../../README.md#integrating.

import { createServer } from "node:http";
import { execFile } from "node:child_process";

const BIN = process.env.HOOKLINESINKER_BIN || "hooklinesinker";
const CONSUMER = process.env.HOOKLINESINKER_CONSUMER || "sink-server-example";
const HOST = process.env.HOOKLINESINKER_HOST || "127.0.0.1";
const rawPort = process.env.PORT?.trim();
const PORT = rawPort === undefined || rawPort === "" ? 4870 : Number(rawPort);
const MAX_BODY_BYTES = 1024 * 1024;

if (!["127.0.0.1", "::1", "localhost"].includes(HOST)) {
  throw new Error("HOOKLINESINKER_HOST must be a loopback host");
}
if (!Number.isInteger(PORT) || PORT < 0 || PORT > 65535) {
  throw new Error("PORT must be an integer between 0 and 65535");
}

const sessions = new Map();

function log(...parts) {
  console.log("[sink]", ...parts);
}

function isRecord(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function applyEvent(record, source) {
  if (!isRecord(record) || record.protocol !== 1) {
    log(source, "skip: unsupported protocol", isRecord(record) ? record.protocol : undefined);
    return;
  }
  const id = record.bindingId;
  if (typeof id !== "string" || id.length === 0) {
    log(source, "skip: missing bindingId");
    return;
  }
  if (!record.running) {
    const existed = sessions.delete(id);
    log(source, "remove", id, "reason=running:false", existed ? "" : "(was not tracked)");
    return;
  }
  const known = sessions.has(id);
  sessions.set(id, record);
  log(
    source,
    known ? "update" : "add",
    id,
    `agent=${record.agent}`,
    `phase=${record.phase}`,
    `session=${isRecord(record.session) ? record.session.id : undefined}`
  );
}

function runCli(args) {
  return new Promise((resolve, reject) => {
    execFile(BIN, args, (err, stdout, stderr) => {
      if (err) {
        reject(new Error(`${args.join(" ")}: ${stderr.trim() || err.message}`));
        return;
      }
      resolve(stdout);
    });
  });
}

async function register(sinkUrl) {
  await runCli(["install", "--consumer", CONSUMER, "--sink", sinkUrl]);
  log("registered consumer", CONSUMER, "sink=" + sinkUrl);
}

async function hydrate() {
  const stdout = await runCli(["sessions", "--json"]);
  const envelope = JSON.parse(stdout);
  if (!isRecord(envelope) || envelope.protocol !== 1) {
    log("hydrate: refusing envelope with protocol", isRecord(envelope) ? envelope.protocol : undefined);
    return;
  }
  for (const problem of envelope.problems || []) {
    log("hydrate: problem", problem.observedAt, problem.message);
  }
  for (const record of envelope.sessions || []) {
    applyEvent(record, "hydrate");
  }
  log("hydrate complete:", (envelope.sessions || []).length, "session(s)");
}

const server = createServer((req, res) => {
  if (req.method !== "POST" || req.url !== "/hook") {
    res.writeHead(404).end();
    return;
  }
  const chunks = [];
  let received = 0;
  let rejected = false;
  req.on("data", (chunk) => {
    if (rejected) return;
    received += chunk.length;
    if (received > MAX_BODY_BYTES) {
      rejected = true;
      chunks.length = 0;
      req.pause();
      res.writeHead(413, { connection: "close" }).end(() => {
        req.destroy();
      });
      return;
    }
    chunks.push(chunk);
  });
  req.on("end", () => {
    if (rejected) return;
    res.writeHead(200, { "content-type": "application/json" }).end('{"ok":true}');
    const body = Buffer.concat(chunks).toString("utf8");
    // Real work happens after the response is already on the wire: the sender's
    // per-phase timeout is 200ms within a 600ms request / 1.0s fan-out budget,
    // and it never retries a slow ack.
    setImmediate(() => {
      let record;
      try {
        record = JSON.parse(body);
      } catch (err) {
        log("post: invalid JSON body:", err.message);
        return;
      }
      if (!isRecord(record)) {
        log("post: ignoring non-object JSON body");
        return;
      }
      log("post", record.bindingId, `event=${record.event}`, `running=${record.running}`);
      applyEvent(record, "post");
    });
  });
  req.on("error", () => {
    try {
      res.destroy();
    } catch {
      // already gone
    }
  });
});

server.listen(PORT, HOST, async () => {
  const { port } = server.address();
  const urlHost = HOST.includes(":") ? `[${HOST}]` : HOST;
  const sinkUrl = `http://${urlHost}:${port}/hook`;
  log("listening on", sinkUrl);
  try {
    // Registering before hydrate avoids missing live updates in flight; production
    // consumers should reconcile live POSTs and snapshots by revision (see
    // docs/consumer-integration.md#ordering-updates).
    await register(sinkUrl);
    await hydrate();
  } catch (err) {
    log("startup failed:", err.message);
    process.exitCode = 1;
    server.close();
    server.closeAllConnections?.();
  }
});
