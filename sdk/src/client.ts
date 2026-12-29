/**
 * `HarnessClient` — a thin, transport-aware JSON-RPC client over the §24
 * WebSocket protocol.
 *
 * It is deliberately environment-agnostic: the WebSocket implementation is
 * injected, so the same code runs in Node (`ws`), the browser and a Tauri
 * webview, and the test-suite drives an in-memory fake. The client correlates
 * replies by id, routes server-initiated notifications (`session/event`,
 * `session/delta`) to subscribers, and maps JSON-RPC errors onto a typed
 * {@link RpcError} rejection.
 */
import type {
  AttributionHistoryResult,
  AttributionLookupResult,
  AuditListResult,
  AuditVerifyResult,
  CheckpointClearResult,
  CheckpointReleaseResult,
  CheckpointSetResult,
  DeltaEvent,
  GateKind,
  GateLevel,
  GateListResult,
  GateRunResult,
  GateStatusResult,
  InboundFrame,
  IntentCreateResult,
  IntentListResult,
  IntentSource,
  IntentUpdateResult,
  IntentView,
  ReleaseNext,
  ReplayDiffResult,
  ReplayPromoteResult,
  ReplayStartResult,
  ReplayStatusResult,
  RpcError,
  SessionEvent,
  SessionMeta,
  SkillListResult,
  SkillView,
  TaskListResult,
  TaskStateSetResult,
  TaskStatus,
  TaskView,
  ToolCallResult,
  ToolDescriptor,
  UpdateApplyData,
  UpdateCheckData,
  UpdateRollbackData,
} from "./types.js";

/** The minimal socket surface the client relies on (matches `ws` and browsers). */
export interface SocketLike {
  send(data: string): void;
  close(code?: number, reason?: string): void;
  readyState: number;
  onopen: ((ev?: unknown) => void) | null;
  onmessage: ((ev: { data: string | ArrayBuffer | Uint8Array }) => void) | null;
  onclose: ((ev?: unknown) => void) | null;
  onerror: ((ev?: unknown) => void) | null;
}

export type SocketFactory = (url: string) => SocketLike;

export interface HarnessClientOptions {
  /** Produces the underlying socket. Required in Node; defaults to global WebSocket. */
  socketFactory?: SocketFactory;
  /** Per-request timeout in ms. `0` disables it. Defaults to 30s. */
  requestTimeoutMs?: number;
  /** Re-open the socket after an unexpected close, with exponential backoff. */
  autoReconnect?: boolean;
  /** Max reconnect attempts before giving up (default 5). */
  maxReconnectAttempts?: number;
}

/** A listener for a named server notification stream. */
type NotificationHandler = (params: unknown) => void;

interface Pending {
  resolve: (value: unknown) => void;
  reject: (reason: RpcError) => void;
  timer?: ReturnType<typeof setTimeout>;
}

function defaultSocketFactory(url: string): SocketLike {
  const WS = (globalThis as { WebSocket?: new (u: string) => SocketLike }).WebSocket;
  if (!WS) {
    throw new Error(
      "no global WebSocket; pass options.socketFactory (e.g. from the `ws` package)",
    );
  }
  return new WS(url);
}

function toText(data: string | ArrayBuffer | Uint8Array): string {
  if (typeof data === "string") return data;
  if (data instanceof Uint8Array) return new TextDecoder().decode(data);
  return new TextDecoder().decode(new Uint8Array(data));
}

export class HarnessClient {
  readonly url: string;
  private readonly opts: Required<Pick<HarnessClientOptions, "requestTimeoutMs">> &
    HarnessClientOptions;
  private socket: SocketLike | null = null;
  private nextId = 1;
  private pending = new Map<number, Pending>();
  private handlers = new Map<string, Set<NotificationHandler>>();
  private closedByUser = false;
  private reconnectAttempts = 0;

  constructor(url: string, options: HarnessClientOptions = {}) {
    this.url = url;
    this.opts = { requestTimeoutMs: 30_000, ...options };
  }

  /** Open the socket and resolve once it is ready to send frames. */
  connect(): Promise<void> {
    this.closedByUser = false;
    return this.open();
  }

  private open(): Promise<void> {
    const factory = this.opts.socketFactory ?? defaultSocketFactory;
    return new Promise<void>((resolve, reject) => {
      let settled = false;
      const socket = factory(this.url);
      socket.onopen = () => {
        settled = true;
        this.reconnectAttempts = 0;
        resolve();
      };
      socket.onmessage = (ev) => this.onMessage(toText(ev.data));
      socket.onerror = (e) => {
        if (!settled) {
          settled = true;
          reject(new Error("websocket open failed"));
        }
        this.emit("error", e);
      };
      socket.onclose = () => {
        this.socket = null;
        const err: RpcError = { code: -32000, message: "connection closed" };
        for (const p of this.pending.values()) {
          if (p.timer) clearTimeout(p.timer);
          p.reject(err);
        }
        this.pending.clear();
        this.emit("close", undefined);
        if (!this.closedByUser && this.opts.autoReconnect) this.scheduleReconnect();
      };
      this.socket = socket;
    });
  }

  private scheduleReconnect(): void {
    const max = this.opts.maxReconnectAttempts ?? 5;
    if (this.reconnectAttempts >= max) {
      this.emit("reconnect-failed", undefined);
      return;
    }
    const attempt = this.reconnectAttempts++;
    const delay = Math.min(1000 * 2 ** attempt, 15_000);
    this.emit("reconnecting", { attempt, delay });
    setTimeout(() => {
      if (this.closedByUser) return;
      this.open().catch(() => {
        /* onclose/onerror drive further retries */
      });
    }, delay);
  }

  /**
   * Perform the `auth` handshake. Works for both the M3 shared-token path and
   * the M5 JWT in-frame path (the server replies `{auth:"ok", scope}` once the
   * bearer verifies). Rejects with the server's error frame otherwise.
   */
  async authenticate(token: string): Promise<{ auth: string; scope?: string }> {
    const result = await this.request<Record<string, unknown>>("auth", { token });
    const scope = typeof result["scope"] === "string" ? (result["scope"] as string) : undefined;
    return { auth: String(result["auth"] ?? ""), scope };
  }

  /** Send a JSON-RPC request and await the correlated reply. */
  request<T = unknown>(method: string, params: unknown = {}): Promise<T> {
    if (!this.socket) return Promise.reject({ code: -32000, message: "not connected" } as RpcError);
    const id = this.nextId++;
    const frame = { jsonrpc: "2.0" as const, id, method, params };
    const payload = JSON.stringify(frame);
    return new Promise<T>((resolve, reject) => {
      const entry: Pending = {
        resolve: (v) => resolve(v as T),
        reject: (e) => reject(e),
      };
      const timeout = this.opts.requestTimeoutMs;
      if (timeout && timeout > 0) {
        entry.timer = setTimeout(() => {
          this.pending.delete(id);
          reject({ code: -32000, message: `request timed out: ${method}` } as RpcError);
        }, timeout);
      }
      this.pending.set(id, entry);
      try {
        this.socket!.send(payload);
      } catch (e) {
        if (entry.timer) clearTimeout(entry.timer);
        this.pending.delete(id);
        reject({ code: -32000, message: String(e) } as RpcError);
      }
    });
  }

  /** Fire-and-forget JSON-RPC notification (no id, no reply). */
  notify(method: string, params: unknown = {}): void {
    if (!this.socket) throw new Error("not connected");
    this.socket.send(JSON.stringify({ jsonrpc: "2.0", method, params }));
  }

  private onMessage(text: string): void {
    let frame: InboundFrame;
    try {
      frame = JSON.parse(text) as InboundFrame;
    } catch {
      this.emit("parse-error", text);
      return;
    }
    if (frame.id !== undefined && frame.id !== null) {
      const id = typeof frame.id === "number" ? frame.id : Number(frame.id);
      const entry = this.pending.get(id);
      if (!entry) return;
      this.pending.delete(id);
      if (entry.timer) clearTimeout(entry.timer);
      if (frame.error) entry.reject(frame.error);
      else entry.resolve(frame.result);
      return;
    }
    if (frame.method) {
      this.emit(frame.method, frame.params);
    }
  }

  /** Subscribe to a server notification by method name. Returns an unsubscribe fn. */
  on(method: string, handler: NotificationHandler): () => void {
    let set = this.handlers.get(method);
    if (!set) {
      set = new Set();
      this.handlers.set(method, set);
    }
    set.add(handler);
    return () => this.off(method, handler);
  }

  off(method: string, handler: NotificationHandler): void {
    this.handlers.get(method)?.delete(handler);
  }

  private emit(method: string, params: unknown): void {
    const set = this.handlers.get(method);
    if (set) for (const h of set) h(params);
  }

  close(): void {
    this.closedByUser = true;
    this.socket?.close();
    this.socket = null;
  }

  get isConnected(): boolean {
    return this.socket !== null && this.socket.readyState === 1;
  }

  // --- Typed §24 method surface (mirrors handlers/mod.rs) ------------------

  sessionStart(params: { session_id?: string } = {}): Promise<{ session_id: string }> {
    return this.request("session/start", params);
  }
  sessionGet(sessionId: string): Promise<{ session: SessionMeta }> {
    return this.request("session/get", { session_id: sessionId });
  }
  sessionList(): Promise<{ sessions: SessionMeta[] }> {
    return this.request("session/list", {});
  }
  /**
   * `session/send(session_id, text[, branch])`. `branch` is §34's way of continuing a
   * what-if: the server resolves it to that branch's handle, and an un-promoted branch
   * refuses with 1010 (`Codes.ReplayReadonly`) on this reply rather than in the stream.
   */
  sessionSend(
    sessionId: string,
    text: string,
    opts?: { branch?: string },
  ): Promise<{ session_id: string; branch: string; streaming: boolean }> {
    const { branch } = opts ?? {};
    return this.request("session/send", {
      session_id: sessionId,
      text,
      ...(branch ? { branch } : {}),
    });
  }
  sessionCancel(sessionId: string): Promise<{ cancelled: boolean }> {
    return this.request("session/cancel", { session_id: sessionId });
  }
  sessionExport(sessionId: string): Promise<Record<string, unknown>> {
    return this.request("session/export", { session_id: sessionId });
  }
  eventSubscribe(sessionId: string): Promise<{ session_id: string; subscribed: boolean }> {
    return this.request("event/subscribe", { session_id: sessionId });
  }
  toolsList(): Promise<{ tools: ToolDescriptor[] }> {
    return this.request("tools/list", {});
  }
  toolsCall(name: string, args: Record<string, unknown> = {}): Promise<ToolCallResult> {
    return this.request("tools/call", { name, arguments: args });
  }
  approvalRespond(verdict: "allow" | "deny", approvalId?: string): Promise<{ resolved?: string }> {
    return this.request("approval/respond", {
      verdict,
      ...(approvalId ? { approval_id: approvalId } : {}),
    });
  }
  healthPing(): Promise<Record<string, unknown>> {
    return this.request("health/ping", {});
  }
  configGet(): Promise<Record<string, unknown>> {
    return this.request("config/get", {});
  }
  /**
   * `checkpoint/set(session_id, at_event_id[, actor])` — park the turn right after
   * `at_event_id` has been persisted (§22.1). The anchor must already exist in this
   * session's log; an unresolvable id is `-32602` (no dedicated code).
   */
  checkpointSet(
    sessionId: string,
    atEventId: string,
    actor?: string,
  ): Promise<CheckpointSetResult> {
    return this.request("checkpoint/set", {
      session_id: sessionId,
      at_event_id: atEventId,
      ...(actor ? { actor } : {}),
    });
  }
  /**
   * `checkpoint/clear(checkpoint_id)` — drop the anchor without resuming the run:
   * the server wakes a parked turn through the conservative `Abandon` branch.
   */
  checkpointClear(checkpointId: string): Promise<CheckpointClearResult> {
    return this.request("checkpoint/clear", { checkpoint_id: checkpointId });
  }
  /**
   * `checkpoint/release(checkpoint_id, next[, text])` — answer a parked turn. While
   * the gate is unanswered, `session/send` rejects with code 1011
   * (`Codes.CheckpointWaiting`), so the correct reaction is to call this, not retry.
   * `insert` additionally queues `text` as one `user/message@1`.
   */
  checkpointRelease(
    checkpointId: string,
    next: ReleaseNext,
    text?: string,
  ): Promise<CheckpointReleaseResult> {
    return this.request("checkpoint/release", {
      checkpoint_id: checkpointId,
      next,
      ...(text !== undefined ? { text } : {}),
    });
  }

  /**
   * `attribution/lookup(session_id, file, line)` — who changed this line (§32). The
   * chain is newest first and follows `supersedes` back, so the last entry is the change
   * that first put these lines here. A line nobody owns rejects with 1012
   * (`Codes.AttributionMiss`); an *empty* chain instead means the server has the index
   * disabled, which the caller should not render as "the user edited this".
   *
   * `file` is workspace-relative, the same spelling `file/change@1` carries.
   */
  attributionLookup(
    sessionId: string,
    file: string,
    line: number,
  ): Promise<AttributionLookupResult> {
    return this.request("attribution/lookup", {
      session_id: sessionId,
      file,
      line,
    });
  }
  /**
   * `attribution/history(session_id[, taskId|eventId][, limit])` — the changes that
   * match, newest first. With neither filter it is the session's whole change history;
   * passing both ANDs them, as on the server. The backend defaults `limit` to 50 and
   * clamps it to 500 (§24.1).
   */
  attributionHistory(
    sessionId: string,
    filter?: { taskId?: string; eventId?: string; limit?: number },
  ): Promise<AttributionHistoryResult> {
    const { taskId, eventId, limit } = filter ?? {};
    return this.request("attribution/history", {
      session_id: sessionId,
      ...(taskId ? { task_id: taskId } : {}),
      ...(eventId ? { event_id: eventId } : {}),
      ...(limit !== undefined ? { limit } : {}),
    });
  }

  /**
   * `gate/run(session_id, task_id, level[, kinds][, requires])` — execute one gate level
   * for one task on the server's runner (§33). One `gate/result@1` lands per command.
   *
   * `requires` re-registers the task's DAG bars: dependency edges are deliberately not
   * rows, so a session reopened after a restart has its verdicts back from the table and
   * not its edges. A caller that owns the graph passes it again here and gets the 1009
   * answer for free. Omit `kinds` to run every command the level advertises — an empty
   * array is refused rather than read as "run nothing".
   *
   * An unadvertised `level` rejects with `-32602` (a config/caller mistake); a task whose
   * upstream bar is unmet reports it in `blocked`, whose `reason` is byte-identical to the
   * 1009 sentence `task/state/set` would carry.
   */
  gateRun(
    sessionId: string,
    taskId: string,
    level: GateLevel,
    opts?: { kinds?: GateKind[]; requires?: string[] },
  ): Promise<GateRunResult> {
    const { kinds, requires } = opts ?? {};
    return this.request("gate/run", {
      session_id: sessionId,
      task_id: taskId,
      level,
      ...(kinds ? { kinds } : {}),
      ...(requires ? { requires } : {}),
    });
  }
  /**
   * `gate/status(session_id, verification_id)` — one run by id, whether this process
   * executed it or a previous one did (§15.2). An unknown id rejects with 1009
   * (`Codes.TaskGateUnmet`, the code §24.2 folds `TASK_NOT_FOUND` into).
   */
  gateStatus(sessionId: string, verificationId: string): Promise<GateStatusResult> {
    return this.request("gate/status", {
      session_id: sessionId,
      verification_id: verificationId,
    });
  }
  /**
   * `gate/list(session_id[, task_id][, level][, limit])` — the runs, newest first, plus
   * the bars a task is waiting on: what a task panel's gate strip reads. The backend
   * defaults `limit` to 50 and clamps it to 500 (§24.1).
   */
  gateList(
    sessionId: string,
    filter?: { taskId?: string; level?: GateLevel; limit?: number },
  ): Promise<GateListResult> {
    const { taskId, level, limit } = filter ?? {};
    return this.request("gate/list", {
      session_id: sessionId,
      ...(taskId ? { task_id: taskId } : {}),
      ...(level ? { level } : {}),
      ...(limit !== undefined ? { limit } : {}),
    });
  }

  /**
   * §34 `replay/start(session_id, from_event_id, new_instruction[, model])` — fork the
   * session's history at one of its events and continue it differently on a fresh
   * `branch_N`. The call runs the continuation to completion and answers with the record
   * plus the 双轨迹对照; the branch stays invisible to the trunk until {@link replayPromote}.
   *
   * `model` is the only knob: the continuation runs through the same loop and tool pipeline
   * that serves the trunk, so the diff measures the instruction rather than a second runtime.
   */
  replayStart(
    sessionId: string,
    fromEventId: string,
    newInstruction: string,
    opts?: { model?: string },
  ): Promise<ReplayStartResult> {
    const { model } = opts ?? {};
    return this.request("replay/start", {
      session_id: sessionId,
      from_event_id: fromEventId,
      new_instruction: newInstruction,
      ...(model ? { model } : {}),
    });
  }
  /**
   * §34 `replay/status(session_id, replay_id)` — the record plus `writable` and
   * `trunk_sees_branch`, so a panel can grey an input out and say why before a send is
   * refused. An unknown id rejects with -32602 (it is a bad address, not an adjudication).
   */
  replayStatus(sessionId: string, replayId: string): Promise<ReplayStatusResult> {
    return this.request("replay/status", { session_id: sessionId, replay_id: replayId });
  }
  /**
   * §34 `replay/diff(session_id, branch | replay_id)` — the two trajectories after the fork,
   * positional from the fork point, with the differing indexes and the token delta. Stable:
   * the same session answers the same diff however the branch is named (§19 重放确定性).
   */
  replayDiff(
    sessionId: string,
    target: { branch?: string; replayId?: string },
  ): Promise<ReplayDiffResult> {
    const { branch, replayId } = target;
    return this.request("replay/diff", {
      session_id: sessionId,
      ...(branch ? { branch } : {}),
      ...(replayId ? { replay_id: replayId } : {}),
    });
  }
  /**
   * §34 `replay(promote)` — append `session/branch_promoted@1` on the trunk, which is the
   * only thing that makes the branch part of the trunk's derived history and the only thing
   * that lifts 1010. The branch's own rows are never rewritten (§34 「新提交」), so it stays
   * addressable and diffable afterwards; promoting twice is -32602.
   */
  replayPromote(sessionId: string, replayId: string): Promise<ReplayPromoteResult> {
    return this.request("replay/promote", { session_id: sessionId, replay_id: replayId });
  }

  /**
   * §14.1 `intent/create(session_id, statement[, source])` — agree to a v1 intent. The
   * durable record is the `intent/version@1` the orchestrator appends, so a replay rebuilds
   * the chain; `source` defaults to `user_edit` when omitted.
   */
  intentCreate(
    sessionId: string,
    statement: string,
    opts?: { source?: IntentSource },
  ): Promise<IntentCreateResult> {
    const { source } = opts ?? {};
    return this.request("intent/create", {
      session_id: sessionId,
      statement,
      ...(source ? { source } : {}),
    });
  }
  /**
   * §14.1 `intent/get(session_id, intent_id)` — the whole revision chain plus its head, so a
   * panel renders the statement and its lineage in one call. An unknown id is invalid-params.
   */
  intentGet(sessionId: string, intentId: string): Promise<IntentView> {
    return this.request("intent/get", { session_id: sessionId, intent_id: intentId });
  }
  /** §14.1 `intent/list(session_id)` — every intent this session has agreed to. */
  intentList(sessionId: string): Promise<IntentListResult> {
    return this.request("intent/list", { session_id: sessionId });
  }
  /**
   * §14.1 `intent/update(session_id, intent_id, statement, intentVersion[, source])` — append a
   * superseding version under optimistic concurrency. The caller names the `intentVersion` it
   * read; if it is behind the head the revise would silently fork the chain, so the server
   * rejects with 1008 (`Codes.IntentVersionStale`) rather than fork.
   */
  intentUpdate(
    sessionId: string,
    intentId: string,
    statement: string,
    intentVersion: number,
    opts?: { source?: IntentSource },
  ): Promise<IntentUpdateResult> {
    const { source } = opts ?? {};
    return this.request("intent/update", {
      session_id: sessionId,
      intent_id: intentId,
      statement,
      intent_version: intentVersion,
      ...(source ? { source } : {}),
    });
  }

  /**
   * §14.2 `task/list(session_id[, limit])` — the session's tasks, title-then-id so polls are
   * stable. There is deliberately no `task/create`: a task is born from the loop or a
   * sub-agent hand-off, not from a panel call (§24.1).
   */
  taskList(sessionId: string, opts?: { limit?: number }): Promise<TaskListResult> {
    const { limit } = opts ?? {};
    return this.request("task/list", {
      session_id: sessionId,
      ...(limit !== undefined ? { limit } : {}),
    });
  }
  /** §14.2 `task/get(session_id, task_id)` — one task, or invalid-params if this session never had it. */
  taskGet(sessionId: string, taskId: string): Promise<TaskView> {
    return this.request("task/get", { session_id: sessionId, task_id: taskId });
  }
  /**
   * §14.2 `task/state/set(session_id, task_id, to[, reason][, actor])` — move a task between
   * lifecycle states. Moving *into* `running` runs §33's gate first, so a task whose upstream
   * bar is not green is refused with 1009 (`Codes.TaskGateUnmet`) and stays `pending`.
   */
  taskStateSet(
    sessionId: string,
    taskId: string,
    to: TaskStatus,
    opts?: { reason?: string; actor?: string },
  ): Promise<TaskStateSetResult> {
    const { reason, actor } = opts ?? {};
    return this.request("task/state/set", {
      session_id: sessionId,
      task_id: taskId,
      to,
      ...(reason ? { reason } : {}),
      ...(actor ? { actor } : {}),
    });
  }

  /**
   * §11 / §24.1 `update/check([current_version])` — fetch the channel's signed manifests,
   * verify, park valid ones as pending, and report the newest candidate this connection's
   * scope is allowed to see (§27 rollout gate). With `[update].enabled` off it fetches
   * nothing and returns `enabled: false` (zero-outbound). `current_version` defaults to the
   * server build.
   */
  updateCheck(currentVersion?: string): Promise<{ enabled: boolean } & UpdateCheckData> {
    return this.request("update/check", {
      ...(currentVersion ? { current_version: currentVersion } : {}),
    });
  }
  /**
   * §11 `update/apply([target])` — drain the verified pending queue onto `target` (default:
   * the server's own executable), backing the previous binary up to `<target>.old`. Refused
   * with 1013 (`Codes.UpdateUnavailable`) while `[update].enabled` is off.
   */
  updateApply(target?: string): Promise<{
    target: string;
    duration_ms: number;
    applied: UpdateApplyData[];
  }> {
    return this.request("update/apply", { ...(target ? { target } : {}) });
  }
  /**
   * §11 A4 `update/rollback([target])` — restore the `.old` backup a prior apply left
   * behind so the previous binary runs on next launch. A rollback is itself reversible;
   * with no backup it is refused with 1013.
   */
  updateRollback(target?: string): Promise<{ target: string; rollback: UpdateRollbackData }> {
    return this.request("update/rollback", { ...(target ? { target } : {}) });
  }
  /**
   * §11 `update/status` — every manifest this build has parked, newest first. A pure read
   * of the durable queue; fetches nothing.
   */
  updateStatus(): Promise<{
    manifests: Array<{
      manifest_id: string;
      target: string;
      version: string;
      channel: string;
      status: "pending" | "applied" | "aborted";
      created_at: number;
    }>;
  }> {
    return this.request("update/status", {});
  }

  /**
   * §11 / §24.1 `skill/list` — every skill loaded in the server's live registry that is
   * reachable from this connection's scope, as summaries (no body). A pure read: the
   * filesystem set is re-scanned at start and plugin skills are seeded from the durable
   * store, so this reflects what the running loop can actually inject.
   */
  skillList(): Promise<SkillListResult> {
    return this.request("skill/list", {});
  }
  /**
   * §11 `skill/get(skill_id)` — one skill in full (body + frontmatter). An unknown id, or
   * one not reachable from the caller's scope, rejects with 1014 (`Codes.SkillNotFound`),
   * deliberately distinct from a missing tool (1005).
   */
  skillGet(skillId: string): Promise<SkillView> {
    return this.request("skill/get", { skill_id: skillId });
  }
  /**
   * §11 `skill/toggle(skill_id[, enabled])` — flip (or set) a skill's `enabled` flag; with
   * `enabled` omitted it toggles. It changes only the live flag (and, for a plugin skill,
   * the persisted column), never the skill's file. Enabling a skill whose non-empty
   * `allowed_tools` name no loaded tool is refused with 1015 (`Codes.SkillDenied`).
   */
  skillToggle(
    skillId: string,
    enabled?: boolean,
  ): Promise<{ skill_id: string; enabled: boolean }> {
    return this.request("skill/toggle", {
      skill_id: skillId,
      ...(enabled !== undefined ? { enabled } : {}),
    });
  }
  /**
   * §11 B4 `skill/install(plugin_id)` — promote the skills a plugin shipped (recorded in
   * the durable store by A2's plugin hot-replace) into the live registry. It references a
   * plugin only; there is no separate download channel. Idempotent (a re-install refreshes).
   * A plugin shipping no skills reachable from this scope rejects with 1014.
   */
  skillInstall(pluginId: string): Promise<{ plugin_id: string; installed: number }> {
    return this.request("skill/install", { plugin_id: pluginId });
  }
  /**
   * §11 B4 `skill/uninstall(plugin_id)` — the reverse of {@link skillInstall}: withdraw the
   * plugin's skills from the live registry and delete their durable rows. Filesystem skills
   * are untouched, since they never carry a plugin id.
   */
  skillUninstall(pluginId: string): Promise<{ plugin_id: string; removed: number }> {
    return this.request("skill/uninstall", { plugin_id: pluginId });
  }

  /**
   * §18 / §24.1 `audit/list([scope][, kind][, limit])` — one scope's tamper-evident audit
   * chain, newest first, as the operator reads it over the wire (M7 C1). `scope` defaults
   * to this connection's own; naming another is allowed only under §27 (its own, or a
   * descendant when `[auth].scope_tree` is on) — otherwise 1003 (`Codes.ScopeDenied`), which
   * is itself audited. `limit` is clamped to 1..=1000. When the backend keeps no durable
   * audit table (a memory store) the answer is `available: false` with an empty page rather
   * than a fabricated chain.
   */
  auditList(opts?: {
    scope?: string;
    kind?: string;
    limit?: number;
  }): Promise<AuditListResult> {
    const { scope, kind, limit } = opts ?? {};
    return this.request("audit/list", {
      ...(scope ? { scope } : {}),
      ...(kind ? { kind } : {}),
      ...(limit !== undefined ? { limit } : {}),
    });
  }
  /**
   * §18 `audit/verify([scope])` — re-hash one scope's whole chain and report the first row
   * that did not verify (`ok`, `rows`, `broken_at`, `reason`). The same fields an operator
   * reads from the file with a cold `sqlite3`, so the wire answer and an offline inspection
   * agree. Scope visibility follows §27 exactly as {@link auditList}; `available: false`
   * when there is no audit table.
   */
  auditVerify(scope?: string): Promise<AuditVerifyResult> {
    return this.request("audit/verify", { ...(scope ? { scope } : {}) });
  }

  /** Typed helper: subscribe to the `session/event` stream. */
  onEvent(handler: (event: SessionEvent) => void): () => void {
    return this.on("session/event", (params) => handler(params as SessionEvent));
  }

  /** Typed helper: subscribe to streamed assistant deltas. */
  onDelta(handler: (delta: DeltaEvent) => void): () => void {
    return this.on("session/delta", (params) => handler(params as DeltaEvent));
  }
}
