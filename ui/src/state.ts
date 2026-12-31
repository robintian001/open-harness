/**
 * Application state for the open-harness SPA.
 *
 * All connection/session/event/approval transitions live in this pure reducer so
 * the interesting logic is unit-testable without a socket or a backend. The
 * `sdkAdapter` is the only place that talks to `@open-harness/sdk`; it just
 * dispatches these actions as frames arrive.
 */
import type {
  AttributionChange,
  BranchDiff,
  CheckpointTransition,
  GateBar,
  GateKind,
  GateLevel,
  GateVerdict,
  IntentView,
  LineRange,
  ReleaseNextEcho,
  ReplayRecord,
  ReplayStatusResult,
  SessionEvent,
  SessionMeta,
  SkillSummary,
  SkillView,
  TaskView,
  ToolDescriptor,
  VerificationRun,
} from "@open-harness/sdk";

export type ConnectionStatus = "idle" | "connecting" | "connected" | "error";

export interface PendingApproval {
  approvalId: string;
  sessionId: string;
  tool?: string;
  reason?: string;
  policy?: string;
  /** Unix ms after which the pending confirmation resolves to a denial (§13). */
  deadline?: number;
  resolved?: "allow" | "deny";
}

/** The gate the server is parked on (§22.1): send is refused with 1011 until released. */
export interface WaitingCheckpoint {
  checkpointId: string;
  atEventId?: string;
}

/** One `checkpoint/hit@1` row, kept so the trace can show the whole gate history. */
export interface CheckpointHitRecord {
  checkpointId: string;
  atEventId: string;
  transition: CheckpointTransition;
  next?: ReleaseNextEcho;
  actor?: string;
  seq: number;
}

export interface CheckpointState {
  waiting: WaitingCheckpoint | null;
  history: CheckpointHitRecord[];
}

/**
 * One landed `file/change@1`, read off the stream (§32).
 *
 * This half of attribution needs no round trip: the event is already in the trace, and
 * it is what makes "ask who changed this line" an option at all. The server-side chain
 * (`lookup` below) is the part that has to be queried, because a line written before a
 * restart is only in `change_blocks` (§15.2 step 3).
 */
export interface FileChangeRecord {
  changeId: string;
  file: string;
  oldRange: LineRange;
  newRange: LineRange;
  eventId?: string;
  seq: number;
  taskId?: string;
  intentVersion?: number;
  supersedes?: string;
}

/**
 * One `gate/result@1` read off the stream (§33): the verdict a verification run closed
 * with. Like the change record it needs no round trip — the event is already in the trace
 * — so a panel can light up while the user is still watching the run.
 */
export interface GateResultRecord {
  verificationId: string;
  taskId?: string;
  level: GateLevel;
  kind: GateKind;
  verdict: GateVerdict;
  failureCount: number;
  regressionOf?: string;
  durationMs: number;
  seq: number;
}

/**
 * The `gate/list` answer for one task, kept so the strip outlives the call (§33).
 *
 * `blocked.reason` is core's 1009 sentence verbatim: the panel quotes it rather than
 * writing its own, so a strip that says "waiting on X" and a start that refuses with 1009
 * cannot disagree (§19's adjudication contract).
 */
export interface GateSnapshot {
  taskId: string;
  runs: VerificationRun[];
  advertised: GateLevel[];
  enabled: boolean;
  bars: GateBar[];
  blocked: GateBar | null;
}

export interface GateState {
  /** Verdicts this client watched land, oldest first. */
  results: GateResultRecord[];
  /** The last `gate/list` reading, or null when nothing has been asked for. */
  snapshot: GateSnapshot | null;
  /** The task whose strip is open, which the stream alone cannot name. */
  taskId?: string;
}

/**
 * One `session/branch_promoted@1` read off the stream (§34).
 *
 * Promotion is the only event that changes what the trunk can see, so the panel learns it
 * from the trace rather than from its own `replay/promote` call: another client may have
 * promoted the branch, and a view that kept greying the composer out would be lying about
 * a session state the server has already moved on from.
 */
export interface BranchPromotedRecord {
  replayId: string;
  branch: string;
  forkSeq: number;
  throughSeq: number;
  branchEvents: number;
  seq: number;
}

/**
 * The §34 what-if slice: the branch this client started, the two trajectories side by side,
 * and whether the trunk has absorbed the branch yet.
 *
 * `readonlyReason` is the 1010 sentence quoted verbatim from a refused `session/send`, and
 * `trunkSeesBranch` comes only from `session/branch_promoted@1` or from a `replay/status`
 * reading — the record's own `status` cannot prove the trunk derives the branch's steps.
 */
export interface ReplayState {
  record: ReplayRecord | null;
  diff: BranchDiff | null;
  trunkSeesBranch: boolean;
  readonlyReason?: string | null;
  /** Branches this client watched get promoted, oldest first. */
  promotions: BranchPromotedRecord[];
}

/** The answer to one `attribution/lookup`, kept so it outlives the click (§19). */
export interface AttributionAnswer {
  file: string;
  line: number;
  chain: AttributionChange[];
  /** Set when the server answered 1012: "this line is not ours", not "nothing found". */
  miss?: number;
}

export interface AttributionState {
  /** Every change this client has seen land, oldest first. */
  changes: FileChangeRecord[];
  answer: AttributionAnswer | null;
  /** The trace row the user jumped to; the stream highlights it (§19). */
  focusSeq: number | null;
}

/**
 * The §14.1 intent slice, read back over `intent/*` RPC (§24.1).
 *
 * `conflict` quotes the server's 1008 sentence verbatim: a stale-base revision is an
 * optimistic-concurrency answer about the chain, not a transport failure, so it belongs to
 * the panel the way a 1011 belongs to the checkpoint gate rather than to the error banner.
 */
export interface IntentState {
  list: IntentView[];
  active: IntentView | null;
  conflict?: string | null;
}

/** The §14.2 task slice, read back over `task/*` RPC. There is no task/create over the wire. */
export interface TaskState {
  list: TaskView[];
}

/**
 * One `skill/invoked@1` read off the stream (§11, M7 C2): the loop matched a tool call to an
 * enabled skill by name and recorded the invocation. Like a gate verdict it needs no round
 * trip — the event is already in the trace — so the Skills panel can light up as skills run.
 * `args_hash` (not the raw args) and `tool_call_ids` are what the payload carries (§11 B3).
 */
export interface SkillInvocationRecord {
  skillId: string;
  argsHash: string;
  turnId: string;
  toolCallIds: string[];
  seq: number;
}

/**
 * The §11 skills slice, read back over `skill/*` RPC (M7 C2). Skills live on the connection's
 * scope, not on a session, so this slice is populated whether or not a session is open. The
 * live registry is seeded at start (filesystem scan + durable plugin skills), so `list` is
 * what the running loop can actually inject; `active` holds the full body of the one skill
 * opened via `skill/get`; `invoked` is the stream-derived run history.
 */
export interface SkillsState {
  list: SkillSummary[];
  active: SkillView | null;
  invoked: SkillInvocationRecord[];
}

export interface AppState {
  status: ConnectionStatus;
  error?: string;
  token?: string;
  subject: string;
  baseUrl: string;
  wsUrl: string;
  sessions: SessionMeta[];
  activeSessionId?: string;
  events: SessionEvent[];
  /** Accumulated assistant deltas keyed by session id (§5.4 streaming). */
  deltas: Record<string, string>;
  tools: ToolDescriptor[];
  approvals: PendingApproval[];
  /** Checkpoint gate slice, driven by `checkpoint/hit@1` and by a 1011 reply. */
  checkpoint: CheckpointState;
  /** §32 attribution slice: what landed, who owns a line, which row is jumped to. */
  attribution: AttributionState;
  /** §33 gate slice: watched verdicts plus the last server reading of a task's bars. */
  gate: GateState;
  /** §34 replay slice: the open what-if branch, its diff and its promotion state. */
  replay: ReplayState;
  /** §14.1 intent chain (create/update/list/get) surfaced in the UI. */
  intent: IntentState;
  /** §14.2 task read projection (list/get/state-set). */
  task: TaskState;
  /** §11 skills slice: the live registry, the opened body, and watched invocations (M7 C2). */
  skills: SkillsState;
}

export const MAX_EVENTS = 500;
export const MAX_CHECKPOINT_HITS = 50;
export const MAX_CHANGES = 200;
export const MAX_GATE_RESULTS = 200;
export const MAX_PROMOTIONS = 50;
export const MAX_SKILL_INVOKED = 100;

/**
 * The server base the login screen defaults to.
 *
 * In a browser this is the page's own origin, so `/auth` and `/ws` reach the backend
 * through the Vite dev proxy (same-origin, no CORS). The axum server deliberately ships no
 * CORS layer, so pointing the browser straight at `http://127.0.0.1:8765` would make
 * `fetchToken` fail with a bare "Failed to fetch" while the WebSocket still connected —
 * the exact inconsistency that made the panel feel broken. Falls back to the direct
 * backend for non-browser (SSR/test) contexts where there is no proxy in front.
 */
export function defaultBaseUrl(): string {
  if (typeof window !== "undefined" && window.location) {
    const origin = window.location.origin;
    if (origin && origin !== "null") return origin;
  }
  return "http://127.0.0.1:8765";
}

export const initialState: AppState = {
  status: "idle",
  subject: "web-user",
  baseUrl: defaultBaseUrl(),
  wsUrl: toWsUrl(defaultBaseUrl()),
  sessions: [],
  events: [],
  deltas: {},
  tools: [],
  approvals: [],
  checkpoint: { waiting: null, history: [] },
  attribution: { changes: [], answer: null, focusSeq: null },
  gate: { results: [], snapshot: null },
  replay: { record: null, diff: null, trunkSeesBranch: false, readonlyReason: null, promotions: [] },
  intent: { list: [], active: null, conflict: null },
  task: { list: [] },
  skills: { list: [], active: null, invoked: [] },
};

export type Action =
  | { type: "login/set"; subject: string; baseUrl: string }
  | { type: "login/token"; token: string }
  | { type: "connect/start" }
  | { type: "connect/ok" }
  | { type: "connect/error"; message: string }
  | { type: "sessions/set"; sessions: SessionMeta[] }
  | { type: "session/started"; sessionId: string }
  | { type: "session/select"; sessionId?: string }
  | { type: "event/append"; event: SessionEvent }
  | { type: "delta/append"; sessionId: string; delta: string }
  | { type: "tools/set"; tools: ToolDescriptor[] }
  | { type: "approval/resolve"; approvalId: string; verdict: "allow" | "deny" }
  | { type: "checkpoint/wait"; checkpointId: string; atEventId?: string }
  | { type: "checkpoint/answered"; checkpointId: string }
  | { type: "attribution/answer"; answer: AttributionAnswer }
  | { type: "attribution/focus"; seq: number | null }
  | { type: "attribution/clear" }
  | { type: "gate/snapshot"; snapshot: GateSnapshot }
  | { type: "gate/clear" }
  | { type: "replay/start"; record: ReplayRecord; diff: BranchDiff | null }
  | { type: "replay/status"; status: ReplayStatusResult }
  | { type: "replay/diff"; diff: BranchDiff }
  | { type: "replay/promoted"; record: ReplayRecord }
  | { type: "replay/readonly"; reason: string }
  | { type: "replay/clear" }
  | { type: "intent/set-list"; intents: IntentView[] }
  | { type: "intent/set-active"; view: IntentView | null }
  | { type: "intent/conflict"; reason: string }
  | { type: "intent/clear" }
  | { type: "task/set-list"; tasks: TaskView[] }
  | { type: "skill/set-list"; skills: SkillSummary[] }
  | { type: "skill/set-active"; view: SkillView | null }
  | { type: "skill/toggle"; skillId: string; enabled: boolean }
  | { type: "skill/clear" }
  | { type: "error"; message: string }
  | { type: "logout" };

/** Turn a `approval/request@1` session event into a pending approval, if it is one. */
function approvalFromEvent(event: SessionEvent): PendingApproval | null {
  if (event.kind !== "approval/request@1") return null;
  const data = (event.data ?? {}) as Record<string, unknown>;
  const pick = (key: string): unknown => data[key] ?? event[key];
  const approvalId = String(pick("approval_id") ?? event.seq);
  const tool = pick("tool") ?? pick("name");
  const reason = pick("reason");
  const policy = pick("policy");
  const deadline = pick("deadline");
  return {
    approvalId,
    sessionId: event.session_id,
    tool: typeof tool === "string" ? tool : undefined,
    reason: typeof reason === "string" ? reason : undefined,
    policy: typeof policy === "string" ? policy : undefined,
    deadline: typeof deadline === "number" ? deadline : undefined,
  };
}

/**
 * Turn a `checkpoint/hit@1` event into a trace record, if it is one (§22.1).
 *
 * The payload union is adjacently tagged (`#[serde(tag = "kind", content = "data")]`)
 * and flattened onto the envelope, so the fields arrive under `data`; the top level
 * is read as a fallback for hand-built frames. Mirrors {@link approvalFromEvent}.
 */
export function checkpointFromEvent(event: SessionEvent): CheckpointHitRecord | null {
  if (event.kind !== "checkpoint/hit@1") return null;
  const data = (event.data ?? {}) as Record<string, unknown>;
  const pick = (key: string): unknown => data[key] ?? event[key];
  const checkpointId = pick("checkpoint_id");
  const transition = pick("transition");
  if (typeof checkpointId !== "string") return null;
  if (transition !== "hit" && transition !== "released" && transition !== "cleared") return null;
  const at = pick("at_event_id");
  const next = pick("next");
  const actor = pick("actor");
  return {
    checkpointId: normalizeCheckpointId(checkpointId)!,
    atEventId: typeof at === "string" ? at : "",
    transition,
    next: next === "advance" || next === "hold" ? next : undefined,
    actor: typeof actor === "string" ? actor : undefined,
    seq: event.seq,
  };
}

/** Read one field from a payload that may sit under `data` or on the envelope. */
function pickField(event: SessionEvent, key: string): unknown {
  const data = (event.data ?? {}) as Record<string, unknown>;
  return data[key] ?? event[key];
}

function rangeOf(value: unknown, fallback: LineRange): LineRange {
  const r = value as { start?: unknown; end?: unknown } | undefined;
  const start = typeof r?.start === "number" ? r.start : NaN;
  const end = typeof r?.end === "number" ? r.end : NaN;
  return Number.isInteger(start) && Number.isInteger(end) ? { start, end } : fallback;
}

/**
 * Turn a `file/change@1` event into an attribution record, if it is one (§32).
 *
 * Unlike a checkpoint id, no normalisation is needed here: the server writes change ids
 * through `Serialize` (bare uuid) on both the event and the `attribution/*` replies, so
 * the two sides are byte-identical and can be compared directly (§19).
 */
export function changeFromEvent(event: SessionEvent): FileChangeRecord | null {
  if (event.kind !== "file/change@1") return null;
  const changeId = pickField(event, "change_id");
  const file = pickField(event, "file");
  if (typeof changeId !== "string" || typeof file !== "string") return null;
  const task = pickField(event, "task_id") ?? event.task_id;
  const intent = pickField(event, "intent_version");
  const supersedes = pickField(event, "supersedes");
  return {
    changeId,
    file,
    oldRange: rangeOf(pickField(event, "old_range"), { start: 1, end: 0 }),
    newRange: rangeOf(pickField(event, "new_range"), { start: 1, end: 0 }),
    eventId: typeof event.event_id === "string" ? event.event_id : undefined,
    seq: event.seq,
    taskId: typeof task === "string" ? task : undefined,
    intentVersion: typeof intent === "number" ? intent : undefined,
    supersedes: typeof supersedes === "string" ? supersedes : undefined,
  };
}

/**
 * Turn a `gate/result@1` event into a strip record, if it is one (§33).
 *
 * A row whose verdict is unreadable is dropped rather than guessed at: a strip that
 * rendered an unknown payload as grey would be claiming "nothing ran" where the server
 * said something this client does not understand yet.
 */
export function gateResultFromEvent(event: SessionEvent): GateResultRecord | null {
  if (event.kind !== "gate/result@1") return null;
  const level = pickField(event, "level");
  const kind = pickField(event, "kind");
  const verdict = pickField(event, "verdict");
  const verificationId = pickField(event, "verification_id");
  if (typeof verificationId !== "string") return null;
  if (!isGateLevel(level) || !isGateKind(kind) || !isGateVerdict(verdict)) return null;
  const failures = pickField(event, "failures");
  const task = pickField(event, "task_id") ?? event.task_id;
  const regression = pickField(event, "regression_of");
  const duration = pickField(event, "duration_ms");
  return {
    verificationId,
    taskId: typeof task === "string" ? task : undefined,
    level,
    kind,
    verdict,
    failureCount: Array.isArray(failures) ? failures.length : 0,
    regressionOf: typeof regression === "string" ? regression : undefined,
    durationMs: typeof duration === "number" ? duration : 0,
    seq: event.seq,
  };
}

function isGateLevel(v: unknown): v is GateLevel {
  return v === "l0" || v === "l1" || v === "l2" || v === "l3";
}

function isGateKind(v: unknown): v is GateKind {
  return (
    v === "syntax" ||
    v === "unit" ||
    v === "integration" ||
    v === "lint" ||
    v === "security" ||
    v === "manual"
  );
}

function isGateVerdict(v: unknown): v is GateVerdict {
  return v === "passed" || v === "failed" || v === "skipped";
}

/**
 * Turn a `session/branch_promoted@1` event into a promotion record, if it is one (§34).
 *
 * `replay_id` and `branch` are the whole correlation: the ids on the wire are the bare
 * `Serialize` spelling on both the event and the `replay/*` replies, so a promotion can be
 * matched against the open record without the prefix normalisation a checkpoint id needs.
 * A row missing either is dropped rather than guessed at, since attributing a promotion to
 * the wrong branch would unlock a composer the server still refuses.
 */
export function branchPromotedFromEvent(event: SessionEvent): BranchPromotedRecord | null {
  if (event.kind !== "session/branch_promoted@1") return null;
  const data = (event.data ?? {}) as Record<string, unknown>;
  const replayId = data["replay_id"] ?? event["replay_id"];
  // `branch` is read from the payload only: the promotion is written *by the trunk*, so the
  // envelope's own `branch` is `main` and using it as a fallback would relabel the branch.
  const branch = data["branch"];
  if (typeof replayId !== "string" || typeof branch !== "string") return null;
  const num = (key: string): number => {
    const v = data[key] ?? event[key];
    return typeof v === "number" ? v : 0;
  };
  return {
    replayId,
    branch,
    forkSeq: num("fork_seq"),
    throughSeq: num("through_seq"),
    branchEvents: num("branch_events"),
    seq: event.seq,
  };
}

/**
 * Turn a `skill/invoked@1` event into a run record, if it is one (§11, M7 C2).
 *
 * The loop appends this only when a tool call matched an enabled skill by name, so a row is
 * proof the skill actually drove a turn. `skill_id` is the whole correlation; a row missing it
 * is dropped rather than guessed at, since attributing an invocation to the wrong skill would
 * light up a switch the user never flipped. Mirrors {@link gateResultFromEvent}.
 */
export function skillInvokedFromEvent(event: SessionEvent): SkillInvocationRecord | null {
  if (event.kind !== "skill/invoked@1") return null;
  const skillId = pickField(event, "skill_id");
  if (typeof skillId !== "string") return null;
  const argsHash = pickField(event, "args_hash");
  const turnId = pickField(event, "turn_id");
  const toolCallIds = pickField(event, "tool_call_ids");
  return {
    skillId,
    argsHash: typeof argsHash === "string" ? argsHash : "",
    turnId: typeof turnId === "string" ? turnId : "",
    toolCallIds: Array.isArray(toolCallIds)
      ? toolCallIds.filter((x): x is string => typeof x === "string")
      : [],
    seq: event.seq,
  };
}

/**
 * Does the open branch still refuse writes? §34 makes promotion the only release, and the
 * server's `replay/status` answer is quoted through `trunkSeesBranch` when it has one.
 */
export function replayIsReadonly(state: AppState): boolean {
  const { record, trunkSeesBranch } = state.replay;
  if (!record) return false;
  return record.status !== "promoted" && !trunkSeesBranch;
}

export function reducer(state: AppState, action: Action): AppState {
  switch (action.type) {
    case "login/set":
      return {
        ...state,
        subject: action.subject,
        baseUrl: action.baseUrl,
        wsUrl: toWsUrl(action.baseUrl),
        error: undefined,
      };
    case "login/token":
      return { ...state, token: action.token };
    case "connect/start":
      return { ...state, status: "connecting", error: undefined };
    case "connect/ok":
      return { ...state, status: "connected", error: undefined };
    case "connect/error":
      return { ...state, status: "error", error: action.message };
    case "sessions/set":
      return { ...state, sessions: action.sessions };
    case "session/started":
      return {
        ...state,
        activeSessionId: action.sessionId,
        sessions: state.sessions.some((s) => s.session_id === action.sessionId)
          ? state.sessions
          : [...state.sessions, { session_id: action.sessionId }],
      };
    case "session/select":
      return { ...state, activeSessionId: action.sessionId };
    case "event/append": {
      const events = [...state.events, action.event];
      const trimmed = events.length > MAX_EVENTS ? events.slice(events.length - MAX_EVENTS) : events;
      const approval = approvalFromEvent(action.event);
      let approvals = state.approvals;
      if (approval) {
        approvals = state.approvals.some((a) => a.approvalId === approval.approvalId)
          ? state.approvals
          : [...state.approvals, approval];
      }
      // The hit event is the state truth: `hit` arms the gate, `released`/`cleared`
      // take it down even when the answer came from another client (§22.1).
      const hit = checkpointFromEvent(action.event);
      let checkpoint = state.checkpoint;
      if (hit) {
        const history = [...state.checkpoint.history, hit].slice(-MAX_CHECKPOINT_HITS);
        const waiting =
          hit.transition === "hit"
            ? { checkpointId: hit.checkpointId, atEventId: hit.atEventId || undefined }
            : state.checkpoint.waiting?.checkpointId === hit.checkpointId
              ? null
              : state.checkpoint.waiting;
        checkpoint = { waiting, history };
      }
      // §32: a landed change is also part of the state, not just of the trace, so the
      // tool-result panel can offer "who changed this line" without re-reading events.
      const change = changeFromEvent(action.event);
      let attribution = state.attribution;
      if (change) {
        const changes = [...state.attribution.changes, change].slice(-MAX_CHANGES);
        attribution = { ...state.attribution, changes };
      }
      // §33: a verdict is worth showing before the next `gate/list`, and the task it names
      // becomes the strip's subject if the user had not chosen one.
      const result = gateResultFromEvent(action.event);
      let gate = state.gate;
      if (result) {
        const results = [...state.gate.results, result].slice(-MAX_GATE_RESULTS);
        gate = { ...state.gate, results, taskId: state.gate.taskId ?? result.taskId };
      }
      // §34: promotion is the one stream event that changes what the branch may do, so it is
      // read here rather than trusted to the client that asked for it. An unrelated promotion
      // only joins the timeline; it cannot unlock this branch.
      const promoted = branchPromotedFromEvent(action.event);
      let replay = state.replay;
      if (promoted) {
        const promotions = [...state.replay.promotions, promoted].slice(-MAX_PROMOTIONS);
        const mine =
          state.replay.record !== null &&
          (state.replay.record.replay_id === promoted.replayId ||
            state.replay.record.branch === promoted.branch);
        replay = {
          ...state.replay,
          promotions,
          trunkSeesBranch: state.replay.trunkSeesBranch || mine,
          record: mine && state.replay.record ? { ...state.replay.record, status: "promoted" } : state.replay.record,
          readonlyReason: mine ? null : state.replay.readonlyReason,
        };
      }
      // §11 C2: a landed invocation is stream truth about what the loop ran, kept like a
      // gate verdict so the Skills panel lights up without a round trip.
      const invocation = skillInvokedFromEvent(action.event);
      let skills = state.skills;
      if (invocation) {
        const invoked = [...state.skills.invoked, invocation].slice(-MAX_SKILL_INVOKED);
        skills = { ...state.skills, invoked };
      }
      // The committed `assistant/message@1` carries the full text the deltas streamed
      // out, so once it lands the live tail for that session is spent: clear it so the
      // next turn streams into a fresh bubble instead of re-rendering committed text.
      // Match by normalized id: a delta bucket may be keyed with or without the `ses_`
      // prefix relative to the event envelope, and the two must still line up.
      let deltas = state.deltas;
      if (action.event.kind === "assistant/message@1") {
        const target = normalizeSessionId(action.event.session_id);
        if (target != null) {
          for (const key of Object.keys(deltas)) {
            if (normalizeSessionId(key) === target && deltas[key]) {
              deltas = { ...deltas, [key]: "" };
            }
          }
        }
      }
      return { ...state, events: trimmed, approvals, checkpoint, attribution, gate, replay, skills, deltas };
    }
    case "delta/append":
      return {
        ...state,
        deltas: {
          ...state.deltas,
          [action.sessionId]: (state.deltas[action.sessionId] ?? "") + action.delta,
        },
      };
    case "tools/set":
      return { ...state, tools: action.tools };
    case "approval/resolve":
      return {
        ...state,
        approvals: state.approvals.map((a) =>
          a.approvalId === action.approvalId ? { ...a, resolved: action.verdict } : a,
        ),
      };
    case "checkpoint/wait": {
      const checkpointId = normalizeCheckpointId(action.checkpointId)!;
      return {
        ...state,
        // A 1011 is not an error to show as failure; it is the gate asking a question.
        error: undefined,
        checkpoint: {
          ...state.checkpoint,
          waiting: { checkpointId, atEventId: action.atEventId },
        },
      };
    }
    case "checkpoint/answered":
      return {
        ...state,
        checkpoint: {
          ...state.checkpoint,
          waiting:
            state.checkpoint.waiting?.checkpointId === normalizeCheckpointId(action.checkpointId)
              ? null
              : state.checkpoint.waiting,
        },
      };
    case "attribution/answer":
      return {
        ...state,
        // Like 1011, a 1012 is an answer and not a failure: the line is simply not ours.
        error: undefined,
        attribution: { ...state.attribution, answer: action.answer },
      };
    case "attribution/focus":
      return { ...state, attribution: { ...state.attribution, focusSeq: action.seq } };
    case "attribution/clear":
      return {
        ...state,
        attribution: { ...state.attribution, answer: null, focusSeq: null },
      };
    case "gate/snapshot":
      // Deliberately does not clear `state.error`: a strip read is not an answer to a
      // failed run. `runGate` only swallows the codes that are verdicts about the task
      // (1009), so anything still on the banner happened to *this* client.
      return {
        ...state,
        gate: { ...state.gate, snapshot: action.snapshot, taskId: action.snapshot.taskId },
      };
    case "gate/clear":
      return { ...state, gate: { ...state.gate, snapshot: null } };
    case "replay/start":
      return {
        ...state,
        // Like 1011 and 1012, a 1010 on the way here is an answer about the session, not a
        // transport failure, so the banner is cleared and the panel says it instead.
        error: undefined,
        replay: {
          ...state.replay,
          record: action.record,
          diff: action.diff,
          trunkSeesBranch: action.record.status === "promoted",
          readonlyReason: null,
        },
      };
    case "replay/status":
      return {
        ...state,
        replay: {
          ...state.replay,
          record: action.status,
          trunkSeesBranch: action.status.trunk_sees_branch,
          readonlyReason: action.status.readonly_reason ?? null,
        },
      };
    case "replay/diff":
      return { ...state, replay: { ...state.replay, diff: action.diff } };
    case "replay/promoted":
      return {
        ...state,
        replay: {
          ...state.replay,
          record: action.record,
          trunkSeesBranch: true,
          readonlyReason: null,
        },
      };
    case "replay/readonly":
      return {
        ...state,
        error: undefined,
        replay: { ...state.replay, readonlyReason: action.reason },
      };
    case "replay/clear":
      return {
        ...state,
        replay: { ...initialState.replay, promotions: state.replay.promotions },
      };
    case "intent/set-list":
      return { ...state, intent: { ...state.intent, list: action.intents } };
    case "intent/set-active":
      return { ...state, intent: { ...state.intent, active: action.view, conflict: null } };
    case "intent/conflict":
      // Like 1011/1012/1010, a 1008 is an answer about the chain, not a failure to banner.
      return { ...state, error: undefined, intent: { ...state.intent, conflict: action.reason } };
    case "intent/clear":
      return { ...state, intent: { ...state.intent, active: null, conflict: null } };
    case "task/set-list":
      return { ...state, task: { ...state.task, list: action.tasks } };
    case "skill/set-list":
      return { ...state, skills: { ...state.skills, list: action.skills } };
    case "skill/set-active":
      return { ...state, skills: { ...state.skills, active: action.view } };
    case "skill/toggle":
      // Move the switch on the reply's verdict, so a toggle the server accepted (and one it
      // refused 1015, after which useHarness re-lists) never leaves the panel disagreeing.
      return {
        ...state,
        skills: {
          ...state.skills,
          list: state.skills.list.map((s) =>
            s.id === action.skillId ? { ...s, enabled: action.enabled } : s,
          ),
          active:
            state.skills.active && state.skills.active.id === action.skillId
              ? { ...state.skills.active, enabled: action.enabled }
              : state.skills.active,
        },
      };
    case "skill/clear":
      return { ...state, skills: { ...state.skills, active: null } };
    case "error":
      return { ...state, error: action.message };
    case "logout":
      return {
        ...initialState,
        subject: state.subject,
        baseUrl: state.baseUrl,
        wsUrl: state.wsUrl,
      };
    default:
      return state;
  }
}

/** Derive a WebSocket URL from an HTTP base URL (http→ws, https→wss). */
export function toWsUrl(baseUrl: string): string {
  const trimmed = baseUrl.replace(/\/+$/, "");
  return trimmed.replace(/^http/, "ws") + "/ws";
}

/**
 * Normalise a session id to its bare-UUID form for correlation.
 *
 * The runtime returns session ids from the request/response surface (`session/*`,
 * `event/subscribe`, the `session/delta` notification) in their Display form
 * (`ses_<uuid>`), but embeds the *bare* `<uuid>` inside serialized event frames
 * (§14 id newtypes derive `Serialize` on the inner `Uuid`). A naive equality
 * check therefore drops every event. `FromStr` already accepts both forms, so we
 * canonicalise on the client by stripping the known `ses_` prefix.
 */
export function normalizeSessionId(id: string | undefined): string | undefined {
  if (id == null) return id;
  return id.startsWith("ses_") ? id.slice("ses_".length) : id;
}

/**
 * Canonicalise a checkpoint id the same way (§14 ids).
 *
 * Needed because the two sources of the gate disagree on form: `checkpoint/hit@1`
 * carries the bare uuid (inner-`Uuid` serde), while a 1011 message quotes the
 * `Display` form (`ckpt_<uuid>`). The server's `FromStr` accepts both, so only the
 * client-side comparison has to be normalised.
 */
export function normalizeCheckpointId(id: string | undefined): string | undefined {
  if (id == null) return id;
  return id.startsWith("ckpt_") ? id.slice("ckpt_".length) : id;
}

/** Selector: events for the currently selected session (all when none chosen). */
export function activeEvents(state: AppState): SessionEvent[] {
  if (!state.activeSessionId) return state.events;
  const active = normalizeSessionId(state.activeSessionId);
  return state.events.filter((e) => normalizeSessionId(e.session_id) === active);
}

/** Selector: approvals not yet decided. */
export function openApprovals(state: AppState): PendingApproval[] {
  return state.approvals.filter((a) => !a.resolved);
}

/**
 * Is a turn currently in flight, and what is the loop doing right now?
 *
 * The conversation only grows a bubble once assistant *text* arrives, so during
 * the gap where the agent is thinking or a tool is running (a `tool/call@1` with
 * no matching `tool/result@1`) a long turn looks frozen — the user cannot tell a
 * busy agent from a dead one. This reads the raw trace to surface liveness:
 * `active` is true between `turn/start@1` and `turn/end@1`, and `label` names the
 * newest visible activity. It adds no event kind — it is derived from the stream.
 */
export interface TurnActivity {
  active: boolean;
  label: string;
}

export function turnActivity(state: AppState): TurnActivity {
  const events = activeEvents(state);
  let active = false;
  let label = "思考中";
  for (const e of events) {
    switch (e.kind) {
      case "turn/start@1":
        active = true;
        label = "思考中";
        break;
      case "step/start@1":
        if (active) label = "规划下一步";
        break;
      case "tool/call@1": {
        if (active) {
          const name = pickField(e, "tool_name");
          label = `调用 ${typeof name === "string" ? name : "工具"}…`;
        }
        break;
      }
      case "tool/result@1":
        if (active) label = "处理工具结果";
        break;
      case "approval/request@1":
        if (active) label = "等待你的审批";
        break;
      case "turn/end@1":
        active = false;
        break;
      default:
        break;
    }
  }
  return { active, label };
}

/** Selector: the gate a parked turn is waiting on, if any. */
export function waitingCheckpoint(state: AppState): WaitingCheckpoint | null {
  return state.checkpoint.waiting;
}

/** Selector: the changes this client has seen land, newest first (for the panel). */
export function recentChanges(state: AppState): FileChangeRecord[] {
  return [...state.attribution.changes].reverse();
}

/** Selector: the row the trace should highlight after a jump, if any. */
export function attributionFocus(state: AppState): number | null {
  return state.attribution.focusSeq;
}

/** Selector: watched gate verdicts, newest first (for the strip and the timeline). */
export function recentGateResults(state: AppState): GateResultRecord[] {
  return [...state.gate.results].reverse();
}

/** Selector: promotions this client has seen, newest first (for the replay timeline). */
export function recentPromotions(state: AppState): BranchPromotedRecord[] {
  return [...state.replay.promotions].reverse();
}

/** Selector: positions after the fork where the two trajectories part, for the highlight. */
export function divergedPositions(state: AppState): number[] {
  return state.replay.diff?.diverged_at ?? [];
}

/**
 * Selector: the newest watched verdict per level, which is what a strip chip shows.
 *
 * `skipped` is kept as its own reading rather than folded into "no row": §33 advertises a
 * level with no command configured, and a strip that greyed that out would read as
 * "nothing ran yet" exactly where the server said "there is nothing to run".
 */
export function gateStrip(
  state: AppState,
  taskId?: string,
): Partial<Record<GateLevel, GateResultRecord>> {
  const out: Partial<Record<GateLevel, GateResultRecord>> = {};
  for (const r of state.gate.results) {
    if (taskId && r.taskId !== taskId) continue;
    if (!out[r.level] || out[r.level]!.seq < r.seq) out[r.level] = r;
  }
  return out;
}
