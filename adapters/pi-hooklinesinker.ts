import { spawn } from "node:child_process";
import { readdir, readFile } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { join, resolve as resolvePath } from "node:path";

const HOOKLINESINKER_BIN: string = join(homedir(), "__HOOKLINESINKER_BIN__");

const HOOK_TIMEOUT_MS = 2000;
// Reports working without starting a turn, so a held session keeps its tool, problem and turn count.
const HELD_WORKING_EVENT = "session_compact_working";
const MAX_PENDING_HOOKS = 32;
const IDLE_RETRY_DELAYS_MS = [500, 2000, 8000];
const MAX_RECEIPT_CHARS = 256;
const MAX_ASYNC_RUN_ENTRIES = 256;
const MAX_STATUS_FILE_BYTES = 64 * 1024;
const RATE_LIMIT_ERRORS = [
  /^\s*429\b|\b(?:HTTP|error)\s+429\b/i,
  /\b(?:too many requests|resource_exhausted|insufficient[-_ ]quota|chatgpt usage limit)\b/i,
  /\b(?:rate[-_ ]limit(?:ed|[-_ ](?:exceeded|error|reached))|usage[-_ ]limit[-_ ]reached)\b/i,
  /\bquota (?:limit reached|exhausted|exceeded)\b/i,
];

type TurnProblem = "error" | "rate_limit";

interface PiHookFields {
  reason?: string;
  model?: string;
  effort?: string;
  context_percent?: number | null;
  session_title?: string | null;
  problem?: TurnProblem | "interrupted";
}

interface NativeEvent extends PiHookFields {
  session_id?: string;
  transcript_path?: string;
}

interface HookRequest {
  event: string;
  sessionId?: string;
  transcriptPath?: string;
  fields?: PiHookFields;
}

// `retry` means the ledger is known not to hold the event; every doubtful case is `done`.
type HookOutcome = "retry" | "failed" | "done";

interface IdleAttempt {
  number: number;
  cancelled: AbortSignal;
}

interface QueuedHook extends HookRequest {
  idleAttempt?: IdleAttempt;
}

interface HookOptions extends QueuedHook {
  timeoutMs?: number;
}

interface PendingWrite {
  request: HookRequest;
  abort: AbortController;
  // Set once no Pi handler waits for this write, so later activity may stop it.
  background: boolean;
  // Until its helper is launched, a hold can still take its place.
  started: boolean;
  timer?: NodeJS.Timeout;
}

interface PiContext {
  hasUI?: boolean;
  model?: { id?: string };
  thinkingLevel?: string;
  getContextUsage?: () => { percent: number | null } | undefined;
  sessionManager?: {
    getSessionId?: () => string | undefined;
    getSessionFile?: () => string | undefined;
  };
}

interface PiEvents {
  session_start: { reason?: "startup" | "reload" | "new" | "resume" | "fork" };
  agent_start: unknown;
  agent_before_settle: { outcome?: string; context?: { llmMessages?: unknown } };
  agent_settled: { aborted?: boolean };
  session_before_compact: unknown;
  session_compact: { reason?: "manual" | "threshold" | "overflow" };
  session_info_changed: { name?: string };
  model_select: { model?: { id?: string } };
  thinking_level_select: { level?: string };
  session_shutdown: { reason?: "quit" | "reload" | "new" | "resume" | "fork" };
}

interface PiHost {
  on<Event extends keyof PiEvents>(
    event: Event,
    handler: (event: PiEvents[Event], ctx: PiContext) => Promise<void>,
  ): void;
  getSessionName?: () => string | undefined;
  events: {
    on(channel: string, handler: (event: unknown) => void): () => void;
  };
}

type Session =
  | { ui: false }
  | {
      ui: true;
      id: string | undefined;
      runOwner: string | undefined;
      transcriptPath: string | undefined;
    };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function finalTurnProblem(event: PiEvents["agent_before_settle"]): TurnProblem | undefined {
  if (event?.outcome !== "error") return undefined;
  const messages = event.context?.llmMessages;
  if (Array.isArray(messages)) {
    for (let index = messages.length - 1; index >= 0; index -= 1) {
      const message: unknown = messages[index];
      if (!isRecord(message)) continue;
      if (message.role === "user") break;
      if (message.role !== "assistant") continue;
      const error = message.stopReason === "error" && typeof message.errorMessage === "string"
        ? message.errorMessage
        : "";
      return RATE_LIMIT_ERRORS.some((pattern) => pattern.test(error)) ? "rate_limit" : "error";
    }
  }
  return "error";
}

function sessionIdFromContext(ctx: PiContext): string | undefined {
  try {
    return ctx?.sessionManager?.getSessionId?.() ?? undefined;
  } catch {
    return undefined;
  }
}

function transcriptPathFromContext(ctx: PiContext): string | undefined {
  try {
    const path = ctx?.sessionManager?.getSessionFile?.();
    return typeof path === "string" && path.length > 0 ? path : undefined;
  } catch {
    return undefined;
  }
}

// Mirrors pi-subagents' resolveCurrentSessionId (src/shared/session-identity.js).
function runOwnerFromContext(ctx: PiContext): string | undefined {
  try {
    return ctx?.sessionManager?.getSessionFile?.() ?? ctx?.sessionManager?.getSessionId?.() ?? undefined;
  } catch {
    return undefined;
  }
}

function attempt<T>(read: () => T): T | undefined {
  try {
    return read();
  } catch {
    return undefined;
  }
}

function contextPercent(ctx: PiContext): number | null | undefined {
  const percent = attempt(() => ctx.getContextUsage?.())?.percent;
  if (percent === null) return null;
  return typeof percent === "number" && Number.isFinite(percent) ? Math.round(percent) : undefined;
}

function contextFields(ctx: PiContext, sessionName: string | undefined): PiHookFields {
  const model = attempt(() => ctx.model?.id);
  const effort = attempt(() => ctx.thinkingLevel);
  const percent = contextPercent(ctx);
  return {
    ...(typeof model === "string" ? { model } : {}),
    ...(typeof effort === "string" ? { effort } : {}),
    ...(percent !== undefined ? { context_percent: percent } : {}),
    ...(typeof sessionName === "string" ? { session_title: sessionName } : {}),
  };
}

function isErrnoException(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

function isValidPid(pid: unknown): pid is number {
  return typeof pid === "number" && Number.isSafeInteger(pid) && pid > 0;
}

function pidAlive(pid: number): boolean {
  if (!isValidPid(pid)) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return isErrnoException(error) && error.code === "EPERM";
  }
}

// Mirrors pi-subagents' temp-root layout (src/shared/types.js).
function asyncRunsLocations(): { root: string; dir: string } | undefined {
  const configured = process.env.PI_SUBAGENTS_TEMP_ROOT?.trim();
  if (configured) {
    const root = resolvePath(configured);
    return { root, dir: join(root, "async-subagent-runs") };
  }
  if (typeof process.getuid === "function") {
    const root = join(tmpdir(), `pi-subagents-uid-${process.getuid()}`);
    return { root, dir: join(root, "async-subagent-runs") };
  }
  return undefined;
}

// Mirrors pi-subagents' currentCompletionOwnerId (src/shared/completion-owner.js).
function completionOwnerId(): unknown {
  return Reflect.get(globalThis, Symbol.for("pi-subagents.completion-owner-id"));
}

async function isOwnedDirectory(path: string, expectedUid: number | undefined): Promise<boolean> {
  try {
    const { lstat } = await import("node:fs/promises");
    const st = await lstat(path);
    if (!st.isDirectory()) return false;
    if (expectedUid !== undefined && st.uid !== expectedUid) return false;
    if (process.platform !== "win32" && (st.mode & 0o002) !== 0) return false;
    return true;
  } catch {
    return false;
  }
}

async function readBoundedStatusFile(
  statusPath: string,
  expectedUid: number | undefined,
): Promise<string | undefined> {
  const [{ constants: fsConstants }, { lstat, open }] = await Promise.all([
    import("node:fs"),
    import("node:fs/promises"),
  ]);
  const preStat = await lstat(statusPath);
  if (!preStat.isFile() || preStat.size > MAX_STATUS_FILE_BYTES) return undefined;
  if (expectedUid !== undefined && preStat.uid !== expectedUid) return undefined;
  const noFollow = typeof fsConstants.O_NOFOLLOW === "number" ? fsConstants.O_NOFOLLOW : 0;
  const handle = await open(statusPath, fsConstants.O_RDONLY | noFollow);
  try {
    const st = await handle.stat();
    if (!st.isFile() || st.size > MAX_STATUS_FILE_BYTES) return undefined;
    if (expectedUid !== undefined && st.uid !== expectedUid) return undefined;
    const raw = await readFile(handle);
    if (raw.byteLength > MAX_STATUS_FILE_BYTES) return undefined;
    return raw.toString("utf8");
  } finally {
    await handle.close();
  }
}

async function liveAsyncRun(
  dir: string,
  entryName: string,
  runOwner: string,
  expectedUid: number | undefined,
): Promise<[string, number] | undefined> {
  try {
    const entryDir = join(dir, entryName);
    if (!(await isOwnedDirectory(entryDir, expectedUid))) return undefined;
    const raw = await readBoundedStatusFile(join(entryDir, "status.json"), expectedUid);
    if (raw === undefined) return undefined;
    const status: unknown = JSON.parse(raw);
    if (!isRecord(status)) return undefined;
    if (status.state !== "queued" && status.state !== "running") return undefined;
    if (status.sessionId !== runOwner) return undefined;
    // Only the pi process that owns a run is told when it completes.
    if ("completionOwnerId" in status && status.completionOwnerId !== completionOwnerId()) {
      return undefined;
    }
    if (!isValidPid(status.pid) || !pidAlive(status.pid)) return undefined;
    const id = typeof status.runId === "string" ? status.runId : entryName;
    return [id, status.pid];
  } catch {
    return undefined;
  }
}

async function liveAsyncRuns(runOwner: string): Promise<Map<string, number>> {
  const locations = asyncRunsLocations();
  if (!locations) return new Map();
  const expectedUid = typeof process.getuid === "function" ? process.getuid() : undefined;
  if (
    !(await isOwnedDirectory(locations.root, expectedUid)) ||
    !(await isOwnedDirectory(locations.dir, expectedUid))
  ) {
    return new Map();
  }
  try {
    const entries = await readdir(locations.dir, { withFileTypes: true });
    const found = await Promise.all(
      entries
        .filter((entry) => entry.isDirectory())
        .slice(0, MAX_ASYNC_RUN_ENTRIES)
        .map((entry) => liveAsyncRun(locations.dir, entry.name, runOwner, expectedUid)),
    );
    return new Map(found.filter((entry): entry is [string, number] => entry !== undefined));
  } catch {
    return new Map();
  }
}

function hookEnv(idleAttempt: IdleAttempt | undefined): NodeJS.ProcessEnv {
  return idleAttempt === undefined
    ? process.env
    : {
        ...process.env,
        HOOKLINESINKER_INGEST_ATTEMPT: `${idleAttempt.number}/${IDLE_RETRY_DELAYS_MS.length + 1}`,
      };
}

function receiptOutcome(receipt: string): HookOutcome {
  const parsed: unknown = attempt(() => JSON.parse(receipt));
  if (!isRecord(parsed)) return "done";
  if (parsed.ledger === "busy") return "retry";
  return parsed.ledger === "error" ? "failed" : "done";
}

function runHook({
  event,
  sessionId,
  transcriptPath,
  fields,
  idleAttempt,
  timeoutMs = HOOK_TIMEOUT_MS,
}: HookOptions): Promise<HookOutcome> {
  return new Promise((resolve) => {
    let settled = false;
    let timer: NodeJS.Timeout | undefined;
    let forceTimer: NodeJS.Timeout | undefined;
    let receipt = "";
    let onAbort: (() => void) | undefined;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      clearTimeout(forceTimer);
      if (onAbort) idleAttempt?.cancelled.removeEventListener("abort", onAbort);
      resolve(receiptOutcome(receipt));
    };

    try {
      const child = spawn(
        HOOKLINESINKER_BIN,
        ["ingest", "--agent", "pi", "--event", event],
        { detached: process.platform !== "win32", stdio: ["pipe", "pipe", "ignore"], env: hookEnv(idleAttempt) }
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

      onAbort = () => {
        // A receipt means the helper is past the lock and may be announcing removed sessions.
        if (receipt) return;
        try {
          kill("SIGKILL");
        } catch {}
        finish();
      };
      idleAttempt?.cancelled.addEventListener("abort", onAbort, { once: true });

      child.on("error", finish);
      child.on("close", finish);
      // A failed spawn can leave no streams, so these stay below the error listener.
      child.stdout.on("data", (chunk: Buffer) => {
        receipt = (receipt + chunk.toString("utf8")).slice(0, MAX_RECEIPT_CHARS);
        // Only the failure record is left to write, and killing the helper would lose it.
        if (settled || receiptOutcome(receipt) !== "retry") return;
        finish();
        const recordTimer = setTimeout(() => {
          try {
            kill("SIGKILL");
          } catch {}
        }, HOOK_TIMEOUT_MS);
        recordTimer.unref?.();
        child.on("close", () => clearTimeout(recordTimer));
      });
      child.stdout.on("error", () => {});
      child.stdin.on("error", () => {});

      const native: NativeEvent = {};
      if (sessionId) native.session_id = sessionId;
      if (transcriptPath) native.transcript_path = transcriptPath;
      Object.assign(native, fields);
      child.stdin.end(JSON.stringify(native));
    } catch {
      finish();
    }
  });
}

function withinHookBudget(hook: Promise<unknown>): Promise<void> {
  return new Promise((resolve) => {
    const release = setTimeout(resolve, HOOK_TIMEOUT_MS);
    void hook.finally(() => {
      clearTimeout(release);
      resolve();
    });
  });
}

function permissionRequestId(event: unknown): string | undefined {
  return isRecord(event) && typeof event.requestId === "string" ? event.requestId : undefined;
}

function isPromptDecision(event: unknown): boolean {
  if (!isRecord(event) || typeof event.resolution !== "string") return false;
  return [
    "user_approved",
    "user_approved_for_session",
    "user_denied",
    "confirmation_unavailable",
  ].includes(event.resolution);
}

export default function (pi: PiHost) {
  let session: Session = { ui: false };
  const pendingPermissionRequestIds = new Set<string>();
  let hookQueue: Promise<void> = Promise.resolve();
  let pendingHooks = 0;

  const liveRuns = new Map<string, number>();
  let heldWorking = false;
  let midTurn = false;
  let pendingTurnProblem: TurnProblem | undefined;
  let epoch = 0;
  let completedDuringScan: Set<string> | undefined;
  let pendingWrite: PendingWrite | undefined;
  let unwrittenProblem: PiHookFields["problem"];
  let lastWriteEndedAt = 0;
  // Set while a session shuts down, so the whole queue drains within one hook budget.
  let drainDeadline = Infinity;

  function pruneDeadRuns(): void {
    for (const [id, pid] of liveRuns) {
      if (!pidAlive(pid)) liveRuns.delete(id);
    }
  }

  async function scanAsyncRuns(
    runOwner: string,
    scanEpoch: number,
    completed: Set<string>,
  ): Promise<void> {
    const scanned = await liveAsyncRuns(runOwner);
    if (completedDuringScan === completed) completedDuringScan = undefined;
    if (epoch !== scanEpoch) return;
    for (const [id, pid] of scanned) {
      if (!completed.has(id)) liveRuns.set(id, pid);
    }
    if (liveRuns.size > 0 && !midTurn) {
      heldWorking = true;
      await queueHook({
        event: HELD_WORKING_EVENT,
        sessionId: session.ui ? session.id : undefined,
        transcriptPath: session.ui ? session.transcriptPath : undefined,
      });
    }
  }

  async function settleOrHold({
    event,
    sessionId,
    transcriptPath,
    fields: reported,
  }: HookRequest): Promise<void> {
    const fields = withUnwrittenProblem(reported);
    pruneDeadRuns();
    if (liveRuns.size > 0) {
      heldWorking = true;
      midTurn = true;
      await queueHook({ event: HELD_WORKING_EVENT, sessionId, transcriptPath, fields });
      return;
    }
    heldWorking = false;
    midTurn = false;
    await writeIdle({ event, sessionId, transcriptPath, fields });
  }

  // Kept until an idle write lands, so whichever status follows still reports it.
  function withUnwrittenProblem(fields: PiHookFields | undefined): PiHookFields | undefined {
    unwrittenProblem = fields?.problem ?? unwrittenProblem;
    return unwrittenProblem ? { ...fields, problem: unwrittenProblem } : fields;
  }

  function supersedePendingWrite(): void {
    if (!pendingWrite) return;
    clearTimeout(pendingWrite.timer);
    if (pendingWrite.background) pendingWrite.abort.abort();
    pendingWrite = undefined;
  }

  // Returns within the usual hook budget even when the write is still queued behind others.
  function writeIdle(request: HookRequest): Promise<void> {
    supersedePendingWrite();
    const write: PendingWrite = {
      request: { ...request, fields: withUnwrittenProblem(request.fields) },
      abort: new AbortController(),
      background: false,
      started: false,
    };
    pendingWrite = write;
    return new Promise((resolve) => {
      const release = setTimeout(() => {
        write.background = true;
        resolve();
      }, HOOK_TIMEOUT_MS);
      void tryIdleWrite(write, 1).finally(() => {
        clearTimeout(release);
        resolve();
      });
    });
  }

  async function tryIdleWrite(write: PendingWrite, number: number): Promise<void> {
    const outcome = await enqueueHook({
      ...write.request,
      idleAttempt: { number, cancelled: write.abort.signal },
    }, write);
    if (pendingWrite !== write) return;
    if (outcome === "done") unwrittenProblem = undefined;
    const delay = outcome === "retry" ? IDLE_RETRY_DELAYS_MS[number - 1] : undefined;
    if (delay === undefined) {
      pendingWrite = undefined;
      return;
    }
    write.background = true;
    write.timer = setTimeout(() => void tryIdleWrite(write, number + 1), delay);
    write.timer.unref?.();
  }

  function holdInsteadOf(write: PendingWrite): void {
    if (!write.started) write.abort.abort();
    supersedePendingWrite();
    heldWorking = true;
    midTurn = true;
    const hold: PendingWrite = {
      request: { ...write.request, event: HELD_WORKING_EVENT },
      abort: new AbortController(),
      background: true,
      started: false,
    };
    pendingWrite = hold;
    void enqueueHook(hold.request, hold).finally(() => {
      if (pendingWrite === hold) pendingWrite = undefined;
    });
  }

  function detailsFrom(ctx: PiContext): PiHookFields {
    return contextFields(ctx, attempt(() => pi.getSessionName?.()));
  }

  async function annotate(event: string, ctx: PiContext, fields: PiHookFields | undefined): Promise<void> {
    if (pendingWrite) {
      const { request } = pendingWrite;
      pendingWrite.request = { ...request, fields: { ...request.fields, ...fields } };
    }
    await withinHookBudget(enqueueHook({ event, ...rememberSession(ctx), fields }));
  }

  function drainShutdownHook(request: HookRequest): Promise<void> {
    const queued = hookQueue.then(() => runHook({ ...request, timeoutMs: HOOK_TIMEOUT_MS }));
    const settled = queued.then(
      () => {},
      () => {},
    );
    hookQueue = settled;
    return settled;
  }

  // For events that report a status, which make a pending idle write obsolete.
  async function queueHook(request: HookRequest): Promise<void> {
    supersedePendingWrite();
    await withinHookBudget(enqueueHook(request));
  }

  // A pending write gets its whole budget once it starts, or the helper is killed before it can
  // report a busy ledger. Hooks queued behind it are not charged for that time.
  function enqueueHook(request: QueuedHook, write?: PendingWrite): Promise<HookOutcome> {
    if (pendingHooks >= MAX_PENDING_HOOKS) return Promise.resolve("retry");
    const queuedAt = Date.now();
    pendingHooks += 1;
    const queued = hookQueue.then((): Promise<HookOutcome> | HookOutcome => {
      const waited = write ? 0 : Date.now() - Math.max(queuedAt, lastWriteEndedAt);
      const remaining = Math.min(HOOK_TIMEOUT_MS - waited, drainDeadline - Date.now());
      if (remaining <= 0 || write?.abort.signal.aborted) return "retry";
      if (!write) return runHook({ ...request, timeoutMs: remaining });
      write.started = true;
      return runHook({ ...request, timeoutMs: remaining }).finally(() => {
        lastWriteEndedAt = Date.now();
      });
    });
    const settledQueue = queued.catch((): HookOutcome => "done").finally(() => {
      pendingHooks -= 1;
    });
    hookQueue = settledQueue.then(() => {});
    return settledQueue;
  }

  function rememberSession(ctx: PiContext): {
    sessionId: string | undefined;
    transcriptPath: string | undefined;
  } {
    if (!session.ui) return { sessionId: undefined, transcriptPath: undefined };
    const nextId = sessionIdFromContext(ctx);
    const sameSession = nextId === undefined || nextId === session.id;
    const id = nextId ?? session.id;
    const runOwner = runOwnerFromContext(ctx) ?? session.runOwner;
    const transcriptPath =
      transcriptPathFromContext(ctx) ?? (sameSession ? session.transcriptPath : undefined);
    session = { ui: true, id, runOwner, transcriptPath };
    return { sessionId: id, transcriptPath };
  }

  function queuePermissionResolvedIfNonePending(
    sessionId: string | undefined,
    transcriptPath: string | undefined,
  ) {
    if (pendingPermissionRequestIds.size === 0) {
      void queueHook({ event: "permission_resolved", sessionId, transcriptPath });
    }
  }

  pi.events.on("permissions:ui_prompt", (event) => {
    if (!session.ui) return;
    const requestId = permissionRequestId(event);
    if (!requestId) return;
    pendingPermissionRequestIds.add(requestId);
    void queueHook({
      event: "permission_prompt",
      sessionId: session.id,
      transcriptPath: session.transcriptPath,
    });
  });
  pi.events.on("permissions:decision", (event) => {
    if (!session.ui || !isPromptDecision(event)) return;
    const requestId = permissionRequestId(event);
    if (!requestId || !pendingPermissionRequestIds.has(requestId)) return;
    pendingPermissionRequestIds.delete(requestId);
    queuePermissionResolvedIfNonePending(session.id, session.transcriptPath);
  });
  pi.events.on("subagent:async-started", (payload) => {
    if (!session.ui) return;
    if (!isRecord(payload)) return;
    if (typeof payload.sessionId !== "string" || payload.sessionId !== session.runOwner) return;
    if (typeof payload.id !== "string" || !isValidPid(payload.pid)) return;
    liveRuns.set(payload.id, payload.pid);
    if (pendingWrite && !heldWorking) holdInsteadOf(pendingWrite);
  });
  pi.events.on("subagent:async-complete", (payload) => {
    if (!session.ui) return;
    if (!isRecord(payload)) return;
    const runId =
      typeof payload.runId === "string"
        ? payload.runId
        : typeof payload.id === "string"
          ? payload.id
          : undefined;
    if (!runId) return;
    completedDuringScan?.add(runId);
    const wasLive = liveRuns.delete(runId);
    pruneDeadRuns();
    if (wasLive && liveRuns.size === 0 && heldWorking && payload.triggerTurn === false) {
      heldWorking = false;
      midTurn = false;
      void writeIdle({
        event: "agent_settled",
        sessionId: session.id,
        transcriptPath: session.transcriptPath,
      });
    }
  });

  pi.on("session_start", async (event, ctx) => {
    supersedePendingWrite();
    drainDeadline = Infinity;
    unwrittenProblem = undefined;
    pendingPermissionRequestIds.clear();
    pendingTurnProblem = undefined;
    if (ctx?.hasUI === false) {
      session = { ui: false };
      return;
    }
    const id = sessionIdFromContext(ctx);
    const runOwner = runOwnerFromContext(ctx);
    const transcriptPath = transcriptPathFromContext(ctx);
    session = { ui: true, id, runOwner, transcriptPath };
    liveRuns.clear();
    heldWorking = false;
    midTurn = false;
    epoch += 1;
    const scanEpoch = epoch;
    const completed = new Set<string>();
    if (runOwner !== undefined) completedDuringScan = completed;
    const reason = typeof event?.reason === "string" ? event.reason : undefined;
    await queueHook({
      event: "session_start",
      sessionId: id,
      transcriptPath,
      fields: {
        ...(reason === "new" || reason === "fork" ? { session_title: null } : {}),
        ...detailsFrom(ctx),
        ...(reason ? { reason } : {}),
      },
    });
    if (runOwner !== undefined) {
      void scanAsyncRuns(runOwner, scanEpoch, completed);
    }
  });

  pi.on("agent_start", async (_event, ctx) => {
    if (!session.ui) return;
    heldWorking = false;
    midTurn = true;
    pendingTurnProblem = undefined;
    unwrittenProblem = undefined;
    await queueHook({
      event: "agent_start",
      ...rememberSession(ctx),
      fields: detailsFrom(ctx),
    });
  });
  pi.on("agent_before_settle", async (event) => {
    if (!session.ui) return;
    pendingTurnProblem = finalTurnProblem(event);
  });
  // agent_settled fires after automatic retries and compaction complete.
  pi.on("agent_settled", async (event, ctx) => {
    if (!session.ui) return;
    pendingPermissionRequestIds.clear();
    const problem = event?.aborted === true ? "interrupted" : pendingTurnProblem;
    pendingTurnProblem = undefined;
    await settleOrHold({
      event: "agent_settled",
      ...rememberSession(ctx),
      fields: {
        ...detailsFrom(ctx),
        ...(problem ? { problem } : {}),
      },
    });
  });

  // Automatic compaction resumes the current turn; manual compaction leaves it idle.
  pi.on("session_before_compact", async (_event, ctx) => {
    if (!session.ui) return;
    await queueHook({
      event: "session_before_compact",
      ...rememberSession(ctx),
      fields: detailsFrom(ctx),
    });
  });
  pi.on("session_compact", async (event, ctx) => {
    if (!session.ui) return;
    const identity = rememberSession(ctx);
    const fields = detailsFrom(ctx);
    if (event?.reason === "manual") {
      await settleOrHold({ event: "session_compact_idle", ...identity, fields });
      return;
    }
    await queueHook({ event: "session_compact_working", ...identity, fields });
  });

  pi.on("session_info_changed", async (event, ctx) => {
    if (!session.ui) return;
    const name = event?.name;
    await annotate("session_info_changed", ctx, { session_title: typeof name === "string" ? name : null });
  });
  pi.on("model_select", async (event, ctx) => {
    if (!session.ui) return;
    const model = event?.model?.id;
    await annotate("model_select", ctx, typeof model === "string" ? { model } : undefined);
  });
  pi.on("thinking_level_select", async (event, ctx) => {
    if (!session.ui) return;
    const effort = event?.level;
    await annotate("thinking_level_select", ctx, typeof effort === "string" ? { effort } : undefined);
  });

  // Session switches are reconciled by the next session_start.
  pi.on("session_shutdown", async (event, ctx) => {
    supersedePendingWrite();
    drainDeadline = Date.now() + HOOK_TIMEOUT_MS;
    unwrittenProblem = undefined;
    const wasUI = session.ui;
    const { sessionId } = rememberSession(ctx);
    pendingPermissionRequestIds.clear();
    pendingTurnProblem = undefined;
    liveRuns.clear();
    heldWorking = false;
    midTurn = false;
    completedDuringScan = undefined;
    epoch += 1;
    session = { ui: false };
    if (wasUI && event?.reason === "quit") {
      await drainShutdownHook({ event: "session_shutdown", sessionId });
    } else {
      await hookQueue;
    }
  });
}
