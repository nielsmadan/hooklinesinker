import { spawn } from "node:child_process";
import { homedir } from "node:os";
import { join } from "node:path";

const HOOKLINESINKER_BIN: string = join(homedir(), "__HOOKLINESINKER_BIN__");

const TRACKED_EVENTS = new Set([
  "session.created",
  "session.updated",
  "session.status",
  "session.deleted",
  "session.compacted",
  "session.error",
  "session.idle",
  "permission.asked",
  "permission.replied",
  "server.instance.disposed",
  "tui.session.select",
]);

const V2_EVENTS = [
  "session.created",
  "session.forked",
  "session.moved",
  "session.deleted",
  "session.execution.started",
  "session.execution.succeeded",
  "session.execution.failed",
  "session.execution.interrupted",
  "session.compaction.started",
  "session.compaction.ended",
  "session.compaction.failed",
  "session.inbox.enqueued",
  "session.inbox.delivered",
  "session.inbox.cancelled",
  "permission.asked",
  "permission.replied",
  "tui.session.select",
];

type SessionRead = (input: { sessionID: string }, options: { signal: AbortSignal }) => Promise<unknown>;

interface V2Context {
  location: { directory: string; workspaceID?: string };
  event: {
    subscribe(options: { types: readonly string[]; signal: AbortSignal }): AsyncIterable<unknown>;
  };
  session: { get: SessionRead; context: SessionRead };
}

interface HostConfig {
  agent: "opencode" | "kilo";
  statuses: Record<string, "idle" | "working">;
  backgroundEnv: string;
  backgroundFallbackEnv: string | null;
  backgroundDefault: boolean;
  compaction: "active" | "complete";
  disposal: "event" | "callback";
}

const HOST_CONFIG: HostConfig = JSON.parse("__HOOKLINESINKER_HOST_CONFIG__");

const HOOK_TIMEOUT_MS = 2000;
const MAX_PENDING_HOOKS = 32;
const MAX_TERMINAL_HOOKS = 8;
const MAX_PENDING_PROMPTS = 256;

interface OpenCodeHookFields {
  cwd: string;
  server_managed?: true;
  phase?: TreePhase;
  move_seq?: number;
}

interface NativeEvent extends Partial<OpenCodeHookFields> {
  session_id?: string;
}

interface HookRequest {
  event: string;
  sessionId?: string;
  metadata?: Pick<OpenCodeHookFields, "phase" | "move_seq">;
}

interface HookOptions extends HookRequest {
  fields: OpenCodeHookFields;
  timeoutMs?: number;
}

type TreePhase = "idle" | "working" | "compacting" | "permission";

interface SessionTree {
  parentOf: Map<string, string>;
  busy: Set<string>;
  compacting: Set<string>;
  pendingAsks: Map<string, Set<string>>;
}

interface PhaseRecord {
  root: string;
  phase: TreePhase;
}

const TRUE_VALUES = new Set(["true", "yes", "on", "1", "y"]);

const PHASE_EVENT: Record<TreePhase, string> = {
  idle: "session.status.idle",
  working: "session.status.busy",
  compacting: "session.compaction.started",
  permission: "permission.asked",
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function textField(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function sequenceOf(durable: unknown, sessionID: string): number | undefined {
  if (!isRecord(durable) || durable.aggregateID !== sessionID) return undefined;
  const { seq } = durable;
  return typeof seq === "number" && Number.isSafeInteger(seq) && seq >= 0 ? seq : undefined;
}

function isExecuting(info: Record<string, unknown>): boolean {
  if (!isRecord(info.time)) return false;
  const { busy, idle } = info.time;
  return typeof busy === "number" && (typeof idle !== "number" || busy > idle);
}

function isHostStatus(value: unknown): value is string {
  return typeof value === "string" && Object.hasOwn(HOST_CONFIG.statuses, value);
}

function rootOf(tree: SessionTree, sessionId: string): string {
  const visited = new Set<string>();
  let current = sessionId;
  while (!visited.has(current)) {
    const parent = tree.parentOf.get(current);
    if (!parent) return current;
    visited.add(current);
    current = parent;
  }
  return current;
}

function treePhase(tree: SessionTree, rootId: string): TreePhase {
  const candidates = new Set<string>([rootId, ...tree.busy, ...tree.compacting, ...tree.pendingAsks.keys()]);
  let working = false;
  for (const id of candidates) {
    if (rootOf(tree, id) !== rootId) continue;
    const asks = tree.pendingAsks.get(id);
    if (asks && asks.size > 0) return "permission";
    if (tree.busy.has(id) || tree.compacting.has(id)) working = true;
  }
  if (tree.compacting.has(rootId)) return "compacting";
  return working ? "working" : "idle";
}

function descendantsOf(tree: SessionTree, root: string): string[] {
  const ids = new Set<string>([...tree.parentOf.keys(), ...tree.busy, ...tree.compacting, ...tree.pendingAsks.keys()]);
  return [...ids].filter((id) => id !== root && rootOf(tree, id) === root);
}

function forgetSession(tree: SessionTree, id: string): void {
  tree.parentOf.delete(id);
  tree.busy.delete(id);
  tree.compacting.delete(id);
  tree.pendingAsks.delete(id);
}

function runHook({
  event,
  sessionId,
  fields,
  timeoutMs = HOOK_TIMEOUT_MS,
}: HookOptions): Promise<void> {
  return new Promise((resolve) => {
    let settled = false;
    let timer: NodeJS.Timeout | undefined;
    let forceTimer: NodeJS.Timeout | undefined;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      clearTimeout(forceTimer);
      resolve();
    };

    try {
      const child = spawn(
        HOOKLINESINKER_BIN,
        ["ingest", "--agent", HOST_CONFIG.agent, "--event", event],
        { detached: process.platform !== "win32", stdio: ["pipe", "ignore", "ignore"] }
      );

      const kill = (signal: NodeJS.Signals) => {
        if (process.platform !== "win32" && child.pid) {
          process.kill(-child.pid, signal);
        } else {
          child.kill(signal);
        }
      };
      timer = setTimeout(() => {
        try {
          kill("SIGTERM");
        } catch {
          finish();
          return;
        }
        forceTimer = setTimeout(() => {
          try {
            kill("SIGKILL");
          } catch {}
          finish();
        }, 100);
        forceTimer.unref?.();
      }, timeoutMs);
      timer.unref?.();

      child.on("error", finish);
      child.on("close", finish);
      child.stdin.on("error", () => {});

      const native: NativeEvent = {};
      if (sessionId) native.session_id = sessionId;
      Object.assign(native, fields);
      child.stdin.end(JSON.stringify(native));
    } catch {
      finish();
    }
  });
}

function createAdapter(fields: OpenCodeHookFields, backgroundSubagents: boolean) {
  const knownSessionIds = new Set<string>();
  const tree: SessionTree = {
    parentOf: new Map(), busy: new Set(), compacting: new Set(), pendingAsks: new Map(),
  };
  const lastSent = new Map<string, TreePhase>();
  const lastQueued = new Map<string, PhaseRecord>();
  const heldRoots = new Set<string>();
  let hookQueue: Promise<void> = Promise.resolve();
  let pendingHooks = 0;
  function queueHook(request: HookRequest, record?: PhaseRecord): Promise<void> {
    if (!fields.server_managed && pendingHooks >= MAX_PENDING_HOOKS) return Promise.resolve();
    const queuedAt = Date.now();
    pendingHooks += 1;
    if (record) lastQueued.set(record.root, record);
    const queued = hookQueue.then(() => {
      const remaining = fields.server_managed ? HOOK_TIMEOUT_MS : HOOK_TIMEOUT_MS - (Date.now() - queuedAt);
      if (remaining <= 0) {
        if (record && lastQueued.get(record.root) === record) {
          const sent = lastSent.get(record.root);
          if (sent) lastQueued.set(record.root, { root: record.root, phase: sent });
          else lastQueued.delete(record.root);
        }
        return Promise.resolve();
      }
      if (record && lastQueued.has(record.root)) lastSent.set(record.root, record.phase);
      return runHook({ ...request, fields: { ...fields, ...request.metadata }, timeoutMs: remaining });
    });
    const settledQueue = queued.then(
      () => {},
      () => {},
    ).finally(() => {
      pendingHooks -= 1;
    });
    hookQueue = settledQueue;
    return settledQueue;
  }

  type Send = (request: HookRequest, record?: PhaseRecord) => void;

  // A finished background child wakes its root with an injected prompt; idle until then is false.
  function sendTreePhase(root: string, send: Send, fromChild: boolean): void {
    const phase = treePhase(tree, root);
    const queued = lastQueued.get(root)?.phase;
    if (
      phase === "idle" &&
      (heldRoots.has(root) || (backgroundSubagents && fromChild && queued === "working"))
    ) {
      heldRoots.add(root);
      return;
    }
    if (queued !== phase) {
      heldRoots.delete(root);
      send({ event: PHASE_EVENT[phase], sessionId: root }, { root, phase });
    }
  }

  function forgetRoot(root: string): void {
    knownSessionIds.delete(root);
    for (const id of descendantsOf(tree, root)) forgetSession(tree, id);
    forgetSession(tree, root);
    lastQueued.delete(root);
    lastSent.delete(root);
    heldRoots.delete(root);
  }

  function endExecution(sessionId: string): void {
    tree.busy.delete(sessionId);
    tree.compacting.delete(sessionId);
    tree.pendingAsks.delete(sessionId);
  }

  function sendStatus(sessionId: string, incomingPhase: TreePhase, event: string, send: Send): void {
    const root = rootOf(tree, sessionId);
    knownSessionIds.add(root);
    if (sessionId !== root) {
      sendTreePhase(root, send, true);
      return;
    }
    heldRoots.delete(root);
    const phase = treePhase(tree, root);
    const hook = incomingPhase !== "permission" && phase !== incomingPhase ? PHASE_EVENT[phase] : event;
    send({ event: hook, sessionId: root }, { root, phase });
  }

  function handleEvent(event: unknown, send: Send): void {
    if (!isRecord(event) || typeof event.type !== "string") return;
    if (!TRACKED_EVENTS.has(event.type)) return;

    const properties = isRecord(event.properties) ? event.properties : undefined;
    const info = isRecord(properties?.info) ? properties.info : undefined;
    const sessionId = textField(properties?.sessionID) ?? textField(info?.id) ??
      textField(event.session_id) ?? textField(event.sessionID);

    if (event.type === "server.instance.disposed") {
      const removal = fields.server_managed ? "session.plugin.unloaded" : "session.deleted";
      for (const id of knownSessionIds) send({ event: removal, sessionId: id });
      knownSessionIds.clear();
      tree.parentOf.clear();
      tree.busy.clear();
      tree.compacting.clear();
      tree.pendingAsks.clear();
      lastQueued.clear();
      lastSent.clear();
      heldRoots.clear();
      return;
    }

    if (!sessionId) {
      if (event.type === "session.updated" || event.type === "permission.replied") return;
      let eventName = event.type;
      if (event.type === "session.status") {
        const status = isRecord(properties?.status) ? properties.status.type : undefined;
        if (!isHostStatus(status)) return;
        eventName = `session.status.${status}`;
      }
      send({ event: eventName });
      return;
    }

    if (event.type === "session.created" || event.type === "session.updated") {
      const parentId = textField(info?.parentID);
      if (parentId) linkParent(sessionId, parentId, send);
    }

    const root = rootOf(tree, sessionId);

    if (event.type === "session.deleted") {
      knownSessionIds.delete(sessionId);
      if (sessionId !== root) {
        forgetSession(tree, sessionId);
        sendTreePhase(root, send, false);
        return;
      }
      forgetRoot(root);
      send({ event: "session.deleted", sessionId: root });
      return;
    }

    knownSessionIds.add(root);

    if (
      sessionId !== root &&
      (event.type === "session.created" || event.type === "session.compacted")
    ) {
      sendTreePhase(root, send, true);
      return;
    }

    if (event.type === "session.created") {
      send({ event: "session.created", sessionId: root }, { root, phase: "idle" });
      return;
    }

    if (event.type === "session.compacted") {
      if (HOST_CONFIG.compaction === "complete") {
        send({ event: "session.compaction.completed", sessionId: root });
        return;
      }
      heldRoots.delete(root);
      if (treePhase(tree, root) === "permission") {
        send({ event: PHASE_EVENT.permission, sessionId: root }, { root, phase: "permission" });
        return;
      }
      send({ event: "session.compacted", sessionId: root }, { root, phase: "compacting" });
      return;
    }

    if (event.type === "tui.session.select") {
      send({ event: event.type, sessionId: root });
      return;
    }

    if (event.type === "session.updated" || event.type === "permission.replied") {
      if (event.type === "permission.replied") {
        const requestId =
          typeof properties?.requestID === "string" ? properties.requestID : undefined;
        if (requestId) {
          const asks = tree.pendingAsks.get(sessionId);
          asks?.delete(requestId);
          if (asks && asks.size === 0) tree.pendingAsks.delete(sessionId);
        }
      }
      sendTreePhase(root, send, sessionId !== root);
      return;
    }

    let nativeEventName: string;
    let incomingPhase: TreePhase;
    if (event.type === "session.status") {
      const status = isRecord(properties?.status) ? properties.status.type : undefined;
      if (!isHostStatus(status)) return;
      const statusPhase = HOST_CONFIG.statuses[status];
      if (statusPhase === undefined) return;
      incomingPhase = statusPhase;
      if (incomingPhase === "idle") tree.busy.delete(sessionId);
      else tree.busy.add(sessionId);
      nativeEventName = `session.status.${status}`;
    } else if (event.type === "session.idle" || event.type === "session.error") {
      incomingPhase = "idle";
      endExecution(sessionId);
      nativeEventName = event.type;
    } else if (event.type === "permission.asked") {
      incomingPhase = "permission";
      const askId = typeof properties?.id === "string" ? properties.id : undefined;
      if (askId) {
        const asks = tree.pendingAsks.get(sessionId) ?? new Set<string>();
        asks.add(askId);
        tree.pendingAsks.set(sessionId, asks);
      }
      nativeEventName = "permission.asked";
    } else {
      return;
    }

    sendStatus(sessionId, incomingPhase, nativeEventName, send);
  }

  function linkParent(sessionId: string, parentId: string, send: Send): void {
    tree.parentOf.set(sessionId, parentId);
    if (!knownSessionIds.delete(sessionId)) return;
    lastQueued.delete(sessionId);
    lastSent.delete(sessionId);
    // The root re-claims the stray's row first, so removing the stray keeps that row.
    const root = rootOf(tree, sessionId);
    const treeStatus = treePhase(tree, root);
    const phase = treeStatus === "idle" && heldRoots.has(root) ? "working" : treeStatus;
    send({ event: PHASE_EVENT[phase], sessionId: root }, { root, phase });
    send({ event: "session.deleted", sessionId });
  }

  let disposal: Promise<void> | undefined;
  const dispose = () => {
    if (disposal) return disposal;
    const removals: HookRequest[] = [];
    handleEvent({ type: "server.instance.disposed" }, (request) => removals.push(request));
    disposal = hookQueue.then(async () => {
      const deadline = Date.now() + HOOK_TIMEOUT_MS;
      let attempted = 0;
      const sendRemovals = async () => {
        while (attempted < removals.length) {
          const remaining = deadline - Date.now();
          if (remaining <= 0) return;
          const request = removals[attempted++];
          if (!request) return;
          // eslint-disable-next-line no-await-in-loop -- Each worker owns one subprocess at a time.
          await runHook({ ...request, fields, timeoutMs: remaining });
        }
      };
      await Promise.all(Array.from({ length: Math.min(MAX_TERMINAL_HOOKS, removals.length) }, sendRemovals));
      if (Date.now() >= deadline) {
        const operation = fields.server_managed ? "withdrawals" : "deletions";
        console.warn(`hooklinesinker: disposal budget expired; ${removals.length - attempted} of ${removals.length} root ${operation} unattempted. Cleanup is best effort; stale records remain until process-liveness cleanup.`);
      }
    });
    return disposal;
  };

  async function dispatch(handle: (send: Send) => void): Promise<void> {
    if (disposal) {
      await disposal;
      return;
    }
    const queued: Promise<void>[] = [];
    handle((request, record) => {
      queued.push(queueHook(request, record));
    });
    await Promise.all(queued);
  }

  return {
    accept: (event: unknown) => dispatch((send) => handleEvent(event, send)),
    dispose,
    knows: (id: string) => knownSessionIds.has(id) || tree.parentOf.has(id),
    isChild: (id: string) => tree.parentOf.has(id),
    learnParents: (links: ReadonlyMap<string, string>) => dispatch((send) => {
      links.forEach((parent, child) => linkParent(child, parent, send));
    }),
    executionStarted: (id: string) => dispatch((send) => {
      tree.busy.add(id);
      sendStatus(id, "working", "session.status.busy", send);
    }),
    executionEnded: (id: string, event: string) => dispatch((send) => {
      endExecution(id);
      sendStatus(id, "idle", event, send);
    }),
    compaction: (id: string, active: boolean) => dispatch((send) => {
      if (active) tree.compacting.add(id);
      else tree.compacting.delete(id);
      const root = rootOf(tree, id);
      knownSessionIds.add(root);
      sendTreePhase(root, send, id !== root);
    }),
    turnDelivered: (id: string) => dispatch((send) => {
      if (tree.parentOf.has(id)) return;
      knownSessionIds.add(id);
      send({ event: "session.inbox.delivered", sessionId: id, metadata: { phase: treePhase(tree, id) } });
    }),
    moveOut: (id: string) => dispatch((send) => {
      const root = rootOf(tree, id);
      if (root === id) forgetRoot(id);
      else {
        forgetSession(tree, id);
        sendTreePhase(root, send, false);
      }
    }),
    moveIn: (id: string, seq: number, executing: boolean) => dispatch((send) => {
      if (executing) tree.busy.add(id);
      else tree.busy.delete(id);
      const root = rootOf(tree, id);
      knownSessionIds.add(root);
      if (root !== id) {
        sendTreePhase(root, send, true);
        return;
      }
      const phase = treePhase(tree, root);
      send({ event: "session.moved", sessionId: root, metadata: { phase, move_seq: seq } }, { root, phase });
    }),
  };
}

async function server({ directory }: { directory: string }) {
  const backgroundValue = process.env[HOST_CONFIG.backgroundEnv] ??
    (HOST_CONFIG.backgroundFallbackEnv ? process.env[HOST_CONFIG.backgroundFallbackEnv] : undefined);
  const background = backgroundValue === undefined
    ? HOST_CONFIG.backgroundDefault
    : TRUE_VALUES.has(backgroundValue);
  const adapter = createAdapter({ cwd: directory }, background);
  // Resuming a session can skip the native session.created event.
  await adapter.accept({ type: "session.created" });
  return {
    ...(HOST_CONFIG.disposal === "callback" ? { dispose: adapter.dispose } : {}),
    event: ({ event }: { event: unknown }) => HOST_CONFIG.disposal === "callback" &&
      isRecord(event) && event.type === "server.instance.disposed"
      ? adapter.dispose()
      : adapter.accept(event),
  };
}

function setup({ location, event: bus, session }: V2Context) {
  const { directory, workspaceID } = location;
  const adapter = createAdapter({ cwd: directory, server_managed: true }, false);
  const controller = new AbortController();
  const { signal } = controller;
  const pendingPrompts = new Map<string, string>();
  const lastDelivery = new Map<string, number>();
  const local = (ref: unknown) => isRecord(ref) && ref.directory === directory && ref.workspaceID === workspaceID;
  const readSignal = () => AbortSignal.any([signal, AbortSignal.timeout(HOOK_TIMEOUT_MS)]);

  async function readSession(id: string, deadline: AbortSignal): Promise<Record<string, unknown> | undefined> {
    let info: unknown;
    try {
      info = await session.get({ sessionID: id }, { signal: deadline });
    } catch {
      return undefined;
    }
    if (deadline.aborted || !isRecord(info) || info.id !== id || !isRecord(info.location)) return undefined;
    // The host scopes the bus by workspace; the public session lookup can omit workspaceID.
    return info.location.directory === directory && (info.location.workspaceID === undefined || local(info.location))
      ? info : undefined;
  }

  async function learnSession(id: string, first?: Record<string, unknown>): Promise<boolean> {
    const links = new Map<string, string>();
    const deadline = readSignal();
    let current = id;
    while (!adapter.knows(current)) {
      if (deadline.aborted || links.has(current)) return false;
      // eslint-disable-next-line no-await-in-loop -- Each session lookup identifies the next ancestor.
      const info = (current === id ? first : undefined) ?? await readSession(current, deadline);
      if (!info) return false;
      const parentId = textField(info.parentID);
      if (!parentId) break;
      links.set(current, parentId);
      current = parentId;
    }
    await adapter.learnParents(links);
    return !signal.aborted;
  }

  function forgetPrompts(sessionID: string): void {
    pendingPrompts.forEach((id, inboxID) => { if (id === sessionID) pendingPrompts.delete(inboxID); });
    lastDelivery.delete(sessionID);
  }

  async function deliveredUser(sessionID: string, inboxID: string): Promise<boolean> {
    if (pendingPrompts.get(inboxID) === sessionID) {
      pendingPrompts.delete(inboxID);
      return true;
    }
    let messages: unknown;
    try {
      messages = await session.context({ sessionID }, { signal: readSignal() });
    } catch {
      return false;
    }
    return Array.isArray(messages) && messages.some((message: unknown) =>
      isRecord(message) && message.id === inboxID && message.type === "user"
    );
  }

  function send(type: string, properties: Record<string, unknown>): Promise<void> {
    return adapter.accept({ type, properties });
  }

  async function receive(event: unknown): Promise<void> {
    if (!isRecord(event) || typeof event.type !== "string" || !isRecord(event.data)) return;
    const { type, data } = event;
    const sessionID = textField(data.sessionID);
    if (!V2_EVENTS.includes(type) || !sessionID) return;

    if (type === "session.moved") {
      const seq = sequenceOf(event.durable, sessionID);
      if (seq === undefined || !isRecord(data.location) || !textField(data.location.directory)) return;
      if (local(data.location)) {
        const info = await readSession(sessionID, readSignal());
        if (info && await learnSession(sessionID, info)) await adapter.moveIn(sessionID, seq, isExecuting(info));
      } else if (adapter.knows(sessionID)) {
        forgetPrompts(sessionID);
        await adapter.moveOut(sessionID);
      }
      return;
    }
    if (event.location !== undefined && !local(event.location)) return;

    if (type === "session.created" || type === "session.forked") {
      const parentId = type === "session.created" ? textField(data.parentID) : undefined;
      if (type === "session.created" && !local(data.location)) return;
      if (type === "session.forked" && (!await readSession(sessionID, readSignal()) || signal.aborted)) return;
      if (parentId && !await learnSession(parentId)) return;
      await send("session.created", { sessionID, info: { parentID: parentId } });
      return;
    }
    if (type === "session.deleted") {
      forgetPrompts(sessionID);
      if (adapter.knows(sessionID)) await send(type, { sessionID });
      return;
    }
    if (type === "session.inbox.cancelled") {
      const inboxID = textField(data.inboxID);
      if (inboxID && pendingPrompts.get(inboxID) === sessionID) pendingPrompts.delete(inboxID);
      return;
    }
    if (type === "session.inbox.enqueued") {
      const inboxID = textField(data.inboxID);
      if (!inboxID || !isRecord(data.item) || data.item.type !== "user" ||
        !await learnSession(sessionID) || adapter.isChild(sessionID)) return;
      if (!pendingPrompts.has(inboxID) && pendingPrompts.size >= MAX_PENDING_PROMPTS) {
        const oldest = pendingPrompts.keys().next();
        if (!oldest.done) pendingPrompts.delete(oldest.value);
      }
      pendingPrompts.set(inboxID, sessionID);
      return;
    }
    if (!await learnSession(sessionID)) return;

    switch (type) {
      case "session.inbox.delivered": {
        const inboxID = textField(data.inboxID);
        const seq = sequenceOf(event.durable, sessionID);
        if (!inboxID || seq === undefined || seq <= (lastDelivery.get(sessionID) ?? -1) || adapter.isChild(sessionID)) return;
        if (!await deliveredUser(sessionID, inboxID) || signal.aborted) return;
        lastDelivery.set(sessionID, seq);
        await adapter.turnDelivered(sessionID);
        return;
      }
      case "session.execution.started":
        await adapter.executionStarted(sessionID);
        return;
      case "session.execution.succeeded":
        await adapter.executionEnded(sessionID, "session.idle");
        return;
      case "session.execution.failed":
        await adapter.executionEnded(sessionID, "session.error");
        return;
      case "session.execution.interrupted":
        await adapter.executionEnded(sessionID, type);
        return;
      case "session.compaction.started":
        await adapter.compaction(sessionID, true);
        return;
      case "session.compaction.ended":
      case "session.compaction.failed":
        await adapter.compaction(sessionID, false);
        return;
      case "permission.asked": {
        const id = textField(data.id);
        if (id) await send(type, { sessionID, id });
        break;
      }
      case "permission.replied": {
        const requestID = textField(data.requestID);
        if (requestID) await send(type, { sessionID, requestID });
        break;
      }
      case "tui.session.select":
        await send(type, { sessionID });
        return;
    }
  }

  const subscription = (async () => {
    for await (const event of bus.subscribe({ types: V2_EVENTS, signal })) {
      if (signal.aborted) break;
      try {
        await receive(event);
      } catch {
        if (!signal.aborted) console.warn("hooklinesinker: failed to handle OpenCode event");
      }
    }
  })().catch(() => {
    if (!signal.aborted) console.warn("hooklinesinker: OpenCode event subscription failed");
  });

  return async () => {
    controller.abort();
    await subscription;
    pendingPrompts.clear();
    lastDelivery.clear();
    await adapter.dispose();
  };
}

export default { id: "hooklinesinker", server, setup };
