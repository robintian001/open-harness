/**
 * Application state for the open-harness SPA.
 *
 * All connection/session/event/approval transitions live in this pure reducer so
 * the interesting logic is unit-testable without a socket or a backend. The
 * `sdkAdapter` is the only place that talks to `@open-harness/sdk`; it just
 * dispatches these actions as frames arrive.
 */
import type { SessionEvent, SessionMeta, ToolDescriptor } from "@open-harness/sdk";

export type ConnectionStatus = "idle" | "connecting" | "connected" | "error";

export interface PendingApproval {
  approvalId: string;
  sessionId: string;
  tool?: string;
  resolved?: "allow" | "deny";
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
}

export const MAX_EVENTS = 500;

export const initialState: AppState = {
  status: "idle",
  subject: "web-user",
  baseUrl: "http://127.0.0.1:8765",
  wsUrl: "ws://127.0.0.1:8765/ws",
  sessions: [],
  events: [],
  deltas: {},
  tools: [],
  approvals: [],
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
  | { type: "error"; message: string }
  | { type: "logout" };

/** Turn a `approval/request@1` session event into a pending approval, if it is one. */
function approvalFromEvent(event: SessionEvent): PendingApproval | null {
  if (event.kind !== "approval/request@1") return null;
  const data = (event.data ?? {}) as Record<string, unknown>;
  const approvalId = String(data["approval_id"] ?? event["approval_id"] ?? event.seq);
  const tool = data["tool"] ?? data["name"];
  return {
    approvalId,
    sessionId: event.session_id,
    tool: typeof tool === "string" ? tool : undefined,
  };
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
      return { ...state, events: trimmed, approvals };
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
    case "error":
      return { ...state, error: action.message };
    case "logout":
      return { ...initialState, subject: state.subject, baseUrl: state.baseUrl, wsUrl: state.wsUrl };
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
