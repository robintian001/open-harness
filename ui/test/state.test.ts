import { describe, expect, it } from "vitest";
import {
  activeEvents,
  initialState,
  MAX_EVENTS,
  normalizeSessionId,
  openApprovals,
  reducer,
  toWsUrl,
  type AppState,
} from "../src/state";
import type { SessionEvent } from "@open-harness/sdk";

function ev(partial: Partial<SessionEvent>): SessionEvent {
  return {
    seq: 1,
    ts: 0,
    session_id: "s1",
    scope: "local/default",
    branch: "main",
    kind: "turn/start@1",
    ...partial,
  } as SessionEvent;
}

describe("reducer", () => {
  it("derives the ws url from the http base on login/set", () => {
    const next = reducer(initialState, { type: "login/set", subject: "acme", baseUrl: "https://h:8765/" });
    expect(next.subject).toBe("acme");
    expect(next.wsUrl).toBe("wss://h:8765/ws");
  });

  it("tracks the connect lifecycle", () => {
    let s = reducer(initialState, { type: "connect/start" });
    expect(s.status).toBe("connecting");
    s = reducer(s, { type: "connect/ok" });
    expect(s.status).toBe("connected");
    s = reducer(s, { type: "connect/error", message: "boom" });
    expect(s.status).toBe("error");
    expect(s.error).toBe("boom");
  });

  it("session/started selects the session and appends it to the list once", () => {
    let s = reducer(initialState, { type: "session/started", sessionId: "abc" });
    s = reducer(s, { type: "session/started", sessionId: "abc" });
    expect(s.activeSessionId).toBe("abc");
    expect(s.sessions.filter((x) => x.session_id === "abc")).toHaveLength(1);
  });

  it("accumulates deltas per session", () => {
    let s = reducer(initialState, { type: "delta/append", sessionId: "s1", delta: "he" });
    s = reducer(s, { type: "delta/append", sessionId: "s1", delta: "llo" });
    s = reducer(s, { type: "delta/append", sessionId: "s2", delta: "x" });
    expect(s.deltas["s1"]).toBe("hello");
    expect(s.deltas["s2"]).toBe("x");
  });

  it("harvests an approval from an approval/request event", () => {
    const s = reducer(initialState, {
      type: "event/append",
      event: ev({ kind: "approval/request@1", data: { approval_id: "ap1", tool: "bash" } }),
    });
    expect(openApprovals(s)).toEqual([{ approvalId: "ap1", sessionId: "s1", tool: "bash" }]);
  });

  it("marks an approval resolved and drops it from the open list", () => {
    let s = reducer(initialState, {
      type: "event/append",
      event: ev({ kind: "approval/request@1", data: { approval_id: "ap1" } }),
    });
    s = reducer(s, { type: "approval/resolve", approvalId: "ap1", verdict: "deny" });
    expect(openApprovals(s)).toHaveLength(0);
    expect(s.approvals[0]?.resolved).toBe("deny");
  });

  it("caps the event buffer at MAX_EVENTS", () => {
    let s: AppState = initialState;
    for (let i = 0; i < MAX_EVENTS + 10; i++) {
      s = reducer(s, { type: "event/append", event: ev({ seq: i }) });
    }
    expect(s.events).toHaveLength(MAX_EVENTS);
    expect(s.events[0]?.seq).toBe(10);
  });

  it("filters events to the active session", () => {
    let s = reducer(initialState, { type: "session/select", sessionId: "s1" });
    s = reducer(s, { type: "event/append", event: ev({ session_id: "s1", seq: 1 }) });
    s = reducer(s, { type: "event/append", event: ev({ session_id: "s2", seq: 2 }) });
    expect(activeEvents(s).map((e) => e.session_id)).toEqual(["s1"]);
  });

  it("correlates a prefixed active session id with bare-uuid event frames", () => {
    // session/start returns `ses_<uuid>` (Display); serialized events carry the
    // bare `<uuid>` (§14). The selector must still match them (§5.4 correlation).
    const bare = "45a7e681-8f3e-43ee-ac6d-d403ae862337";
    let s = reducer(initialState, { type: "session/started", sessionId: `ses_${bare}` });
    s = reducer(s, { type: "event/append", event: ev({ session_id: bare, seq: 1 }) });
    s = reducer(s, { type: "event/append", event: ev({ session_id: "other", seq: 2 }) });
    expect(activeEvents(s).map((e) => e.seq)).toEqual([1]);
    expect(normalizeSessionId(`ses_${bare}`)).toBe(bare);
    expect(normalizeSessionId(bare)).toBe(bare);
    expect(normalizeSessionId(undefined)).toBeUndefined();
  });

  it("logout clears token and selections but keeps endpoints", () => {
    let s = reducer(initialState, { type: "login/token", token: "t" });
    s = reducer(s, { type: "connect/ok" });
    s = reducer(s, { type: "session/started", sessionId: "abc" });
    s = reducer(s, { type: "logout" });
    expect(s.token).toBeUndefined();
    expect(s.status).toBe("idle");
    expect(s.sessions).toHaveLength(0);
    expect(s.baseUrl).toBe(initialState.baseUrl);
  });
});

describe("toWsUrl", () => {
  it("maps http→ws and https→wss, stripping a trailing slash", () => {
    expect(toWsUrl("http://x:1/")).toBe("ws://x:1/ws");
    expect(toWsUrl("https://y")).toBe("wss://y/ws");
  });
});
