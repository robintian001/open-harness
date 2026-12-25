import { describe, expect, it } from "vitest";
import {
  activeEvents,
  attributionFocus,
  changeFromEvent,
  checkpointFromEvent,
  initialState,
  MAX_EVENTS,
  normalizeCheckpointId,
  normalizeSessionId,
  openApprovals,
  recentChanges,
  reducer,
  toWsUrl,
  waitingCheckpoint,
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

describe("checkpoint slice (§22.1, M6 PR-A)", () => {
  const CP = "3f6a1d2c-0000-4000-8000-000000000001";
  const ANCHOR = "3f6a1d2c-0000-4000-8000-000000000002";

  // The wire form nests the payload under `data` (§17.3 adjacent tagging).
  const hitEvent = (transition: string, checkpointId = CP) =>
    ev({
      seq: 7,
      kind: "checkpoint/hit@1",
      data: {
        checkpoint_id: checkpointId,
        at_event_id: ANCHOR,
        transition,
        actor: "actor-local",
        ...(transition === "hit" ? {} : { next: transition === "released" ? "advance" : "hold" }),
      },
    });

  it("a 1011 reply arms the waiting gate, normalising the ckpt_ prefix", () => {
    let s = reducer(initialState, { type: "error", message: "stale" });
    s = reducer(s, { type: "checkpoint/wait", checkpointId: `ckpt_${CP}` });
    expect(waitingCheckpoint(s)).toEqual({ checkpointId: CP, atEventId: undefined });
    // 1011 is a question, not a failure — it must not leave an error banner up.
    expect(s.error).toBeUndefined();
  });

  it("a hit notification feeds the timeline and arms the same gate", () => {
    const s = reducer(initialState, { type: "event/append", event: hitEvent("hit") });
    expect(s.checkpoint.history).toHaveLength(1);
    expect(s.checkpoint.history[0]).toMatchObject({
      checkpointId: CP,
      atEventId: ANCHOR,
      transition: "hit",
      seq: 7,
    });
    expect(waitingCheckpoint(s)).toEqual({ checkpointId: CP, atEventId: ANCHOR });
  });

  it("reads a top-level hand-built frame too, and ignores other kinds", () => {
    const flat = ev({
      seq: 8,
      kind: "checkpoint/hit@1",
      checkpoint_id: `ckpt_${CP}`,
      at_event_id: ANCHOR,
      transition: "cleared",
    });
    expect(checkpointFromEvent(flat)).toMatchObject({ checkpointId: CP, transition: "cleared" });
    expect(checkpointFromEvent(ev({ kind: "turn/end@1" }))).toBeNull();
    // An unknown transition is not a state truth we act on.
    expect(
      checkpointFromEvent(ev({ kind: "checkpoint/hit@1", checkpoint_id: CP, transition: "exploded" })),
    ).toBeNull();
  });

  it("released/cleared transitions take the gate down, and only theirs", () => {
    let s = reducer(initialState, { type: "event/append", event: hitEvent("hit") });
    const other = reducer(s, { type: "event/append", event: hitEvent("released", `ckpt_${ANCHOR}`) });
    // A different checkpoint being answered leaves this gate standing.
    expect(waitingCheckpoint(other)?.checkpointId).toBe(CP);
    const answered = reducer(s, { type: "event/append", event: hitEvent("released") });
    expect(waitingCheckpoint(answered)).toBeNull();
    expect(answered.checkpoint.history.map((h) => h.transition)).toEqual(["hit", "released"]);
  });

  it("checkpoint/answered clears waiting, and logout resets the slice", () => {
    let s = reducer(initialState, { type: "checkpoint/wait", checkpointId: CP });
    // A release that answers a 1011-only gate: id arrives in the prefixed form.
    s = reducer(s, { type: "checkpoint/answered", checkpointId: `ckpt_${CP}` });
    expect(waitingCheckpoint(s)).toBeNull();
    let t = reducer(initialState, { type: "event/append", event: hitEvent("hit") });
    t = reducer(t, { type: "logout" });
    expect(t.checkpoint).toEqual({ waiting: null, history: [] });
  });

  it("caps the hit timeline", () => {
    let s: AppState = initialState;
    for (let i = 0; i < 60; i += 1) {
      s = reducer(s, { type: "event/append", event: hitEvent("hit") });
    }
    expect(s.checkpoint.history.length).toBeLessThanOrEqual(50);
    expect(normalizeCheckpointId(`ckpt_${CP}`)).toBe(CP);
  });
});

describe("attribution (§32, M6 PR-D)", () => {
  const CHG = "6f6a1d0c-0000-4000-8000-000000000001";

  function changeEvent(over: Record<string, unknown> = {}) {
    return ev({
      kind: "file/change@1",
      seq: 7,
      event_id: "evt-7",
      data: {
        change_id: CHG,
        file: "src/app.rs",
        old_range: { start: 1, end: 0 },
        new_range: { start: 1, end: 4 },
        ...over,
      },
    });
  }

  it("reads a file/change@1 payload off data, and off the envelope as a fallback", () => {
    const fromData = changeFromEvent(changeEvent());
    expect(fromData).toMatchObject({
      changeId: CHG,
      file: "src/app.rs",
      seq: 7,
      eventId: "evt-7",
      newRange: { start: 1, end: 4 },
    });
    // An empty old range is a value, not a missing field: a creation had nothing there.
    expect(fromData!.oldRange).toEqual({ start: 1, end: 0 });

    const flat = ev({ kind: "file/change@1", seq: 3, change_id: CHG, file: "a.txt" });
    expect(changeFromEvent(flat)).toMatchObject({ changeId: CHG, file: "a.txt", seq: 3 });
    expect(changeFromEvent(ev({ kind: "tool/result@1" }))).toBeNull();
    // A change row with no id cannot be joined back to the index, so it is not a record.
    expect(changeFromEvent(ev({ kind: "file/change@1", file: "a.txt" }))).toBeNull();
  });

  it("accumulates landed changes from the stream and lists them newest first", () => {
    let s = reducer(initialState, { type: "event/append", event: changeEvent() });
    s = reducer(s, { type: "event/append", event: changeEvent({ change_id: "second" }) });
    s = reducer(s, { type: "event/append", event: ev({ kind: "turn/end@1" }) });
    expect(s.attribution.changes.map((c) => c.changeId)).toEqual([CHG, "second"]);
    expect(recentChanges(s).map((c) => c.changeId)).toEqual(["second", CHG]);
    // A non-change event leaves the slice alone rather than clearing it.
    expect(attributionFocus(s)).toBeNull();
  });

  it("caps the change list like the other timelines", () => {
    let s: AppState = initialState;
    for (let i = 0; i < 220; i += 1) {
      s = reducer(s, { type: "event/append", event: changeEvent({ change_id: `c${i}` }) });
    }
    expect(s.attribution.changes.length).toBeLessThanOrEqual(200);
    expect(recentChanges(s)[0]!.changeId).toBe("c219");
  });

  it("keeps an answer, a jump and a dismissal as separate states", () => {
    let s = reducer(initialState, { type: "error", message: "boom" });
    s = reducer(s, { type: "event/append", event: changeEvent() });
    s = reducer(s, {
      type: "attribution/answer",
      answer: { file: "a.rs", line: 12, chain: [{ change_id: CHG, file: "a.rs", old_range: { start: 1, end: 1 }, new_range: { start: 1, end: 2 }, event_id: "e", event_seq: 7 }] },
    });
    // An answer is an answer: it is not a failure to keep showing.
    expect(s.error).toBeUndefined();
    expect(s.attribution.answer?.chain).toHaveLength(1);
    s = reducer(s, { type: "attribution/focus", seq: 7 });
    expect(attributionFocus(s)).toBe(7);
    s = reducer(s, { type: "attribution/clear" });
    expect(s.attribution.answer).toBeNull();
    expect(attributionFocus(s)).toBeNull();
    // The changes that landed are history; dismissing the answer does not erase them.
    expect(s.attribution.changes.map((c) => c.changeId)).toEqual([CHG]);
  });

  it("records a 1012 as an answer with no chain", () => {
    const s = reducer(initialState, {
      type: "attribution/answer",
      answer: { file: "a.rs", line: 999, chain: [], miss: 1012 },
    });
    expect(s.attribution.answer).toMatchObject({ miss: 1012, chain: [] });
    expect(s.error).toBeUndefined();
  });
});
