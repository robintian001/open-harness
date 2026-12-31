import { describe, expect, it } from "vitest";
import {
  activeEvents,
  attributionFocus,
  branchPromotedFromEvent,
  changeFromEvent,
  checkpointFromEvent,
  defaultBaseUrl,
  divergedPositions,
  gateResultFromEvent,
  gateStrip,
  initialState,
  MAX_EVENTS,
  normalizeCheckpointId,
  normalizeSessionId,
  openApprovals,
  recentChanges,
  recentGateResults,
  recentPromotions,
  reducer,
  replayIsReadonly,
  skillInvokedFromEvent,
  toWsUrl,
  turnActivity,
  waitingCheckpoint,
  MAX_SKILL_INVOKED,
  type AppState,
} from "../src/state";
import type { IntentView, ReplayRecord, SessionEvent, SkillSummary, SkillView, TaskView } from "@open-harness/sdk";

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

  it("spends the live delta tail once the assistant message commits (§5.4)", () => {
    let s = reducer(initialState, { type: "delta/append", sessionId: "s1", delta: "partial" });
    s = reducer(s, { type: "delta/append", sessionId: "s2", delta: "keep" });
    // The committed assistant/message@1 carries the full text; the streaming tail is spent.
    s = reducer(s, { type: "event/append", event: ev({ kind: "assistant/message@1", session_id: "s1" }) });
    expect(s.deltas["s1"]).toBe("");
    // An unrelated session's live buffer is untouched.
    expect(s.deltas["s2"]).toBe("keep");
  });

  it("clears the delta bucket even when the event id carries the ses_ prefix", () => {
    // The delta stream keys by bare uuid; the event envelope uses `ses_...` (or the
    // reverse). normalizeSessionId must reconcile them or the tail never resets.
    let s = reducer(initialState, { type: "delta/append", sessionId: "abc", delta: "streamed" });
    s = reducer(s, {
      type: "event/append",
      event: ev({ kind: "assistant/message@1", session_id: "ses_abc" }),
    });
    expect(s.deltas["abc"]).toBe("");
  });

  it("harvests an approval from an approval/request event", () => {
    const s = reducer(initialState, {
      type: "event/append",
      event: ev({ kind: "approval/request@1", data: { approval_id: "ap1", tool: "bash" } }),
    });
    expect(openApprovals(s)).toEqual([{ approvalId: "ap1", sessionId: "s1", tool: "bash" }]);
  });

  it("carries the reason, policy and deadline the request envelope holds", () => {
    const s = reducer(initialState, {
      type: "event/append",
      event: ev({
        kind: "approval/request@1",
        data: {
          approval_id: "ap2",
          reason: "tool 'fs.write' requires confirmation",
          policy: "require_confirm",
          deadline: 12345,
        },
      }),
    });
    expect(openApprovals(s)[0]).toMatchObject({
      approvalId: "ap2",
      reason: "tool 'fs.write' requires confirmation",
      policy: "require_confirm",
      deadline: 12345,
    });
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

describe("gate slice (§33, M6 PR-E)", () => {
  const TASK = "9a9b1d0c-0000-4000-8000-0000000000aa";

  function gateEvent(over: Record<string, unknown> = {}) {
    return ev({
      kind: "gate/result@1",
      seq: 11,
      event_id: "evt-11",
      data: {
        verification_id: `ver_${TASK}`,
        task_id: TASK,
        level: "l1",
        kind: "unit",
        verdict: "failed",
        failures: [{ test: "a::b", message: "assertion failed" }],
        duration_ms: 4210,
        ...over,
      },
    });
  }

  it("reads a gate/result@1 payload and drops a row it cannot name", () => {
    const got = gateResultFromEvent(gateEvent());
    expect(got).toMatchObject({
      verificationId: `ver_${TASK}`,
      taskId: TASK,
      level: "l1",
      kind: "unit",
      verdict: "failed",
      failureCount: 1,
      durationMs: 4210,
      seq: 11,
    });
    // A verdict outside the three §33 publishes is not a reading, so the strip stays grey
    // rather than inventing one.
    expect(gateResultFromEvent(gateEvent({ verdict: "unknown" }))).toBeNull();
    expect(gateResultFromEvent(gateEvent({ level: "l9" }))).toBeNull();
    expect(gateResultFromEvent(gateEvent({ verification_id: undefined }))).toBeNull();
    expect(gateResultFromEvent(ev({ kind: "turn/end@1" }))).toBeNull();
  });

  it("accumulates watched verdicts and adopts the task they name", () => {
    let s = reducer(initialState, { type: "event/append", event: gateEvent() });
    s = reducer(s, {
      type: "event/append",
      event: gateEvent({ seq: 12, verification_id: "ver_second", level: "l0", verdict: "passed", failures: [] }),
    });
    expect(s.gate.taskId).toBe(TASK);
    expect(s.gate.results.map((r) => r.level)).toEqual(["l1", "l0"]);
    expect(recentGateResults(s).map((r) => r.verificationId)).toEqual(["ver_second", `ver_${TASK}`]);
    // Newest per level, which is what a chip has to show.
    expect(gateStrip(s, TASK).l1?.verificationId).toBe(`ver_${TASK}`);
    expect(gateStrip(s, "other-task")).toEqual({});
  });

  it("caps the watched verdicts like the other timelines", () => {
    let s: AppState = initialState;
    for (let i = 0; i < 220; i += 1) {
      s = reducer(s, { type: "event/append", event: gateEvent({ verification_id: `ver_${i}` }) });
    }
    expect(s.gate.results.length).toBeLessThanOrEqual(200);
    expect(recentGateResults(s)[0]!.verificationId).toBe("ver_219");
  });

  it("gate/snapshot quotes the bar's sentence and outlives a dismissal", () => {
    let s = reducer(initialState, { type: "error", message: "boom" });
    s = reducer(s, { type: "event/append", event: gateEvent() });
    s = reducer(s, {
      type: "gate/snapshot",
      snapshot: {
        taskId: TASK,
        runs: [],
        advertised: ["l0", "l1", "l2"],
        enabled: true,
        bars: [],
        blocked: {
          task_id: TASK,
          requires: "upstream",
          gate: "l1",
          summary: `task ${TASK} needs task upstream to pass gate l1`,
          reason: `task_${TASK} is blocked: its newest run is failed`,
        },
      },
    });
    // A strip read is not an answer to a failed run, so it leaves an unrelated banner up;
    // `runGate` never sets one for a 1009 in the first place (§19).
    expect(s.error).toBe("boom");
    expect(s.gate.snapshot?.blocked?.reason).toContain("is blocked:");
    s = reducer(s, { type: "gate/clear" });
    expect(s.gate.snapshot).toBeNull();
    // The verdicts that landed are history; dismissing the strip does not erase them.
    expect(s.gate.results).toHaveLength(1);
  });

  it("logout resets the gate slice with the rest", () => {
    let s = reducer(initialState, { type: "event/append", event: gateEvent() });
    s = reducer(s, {
      type: "gate/snapshot",
      snapshot: { taskId: TASK, runs: [], advertised: [], enabled: false, bars: [], blocked: null },
    });
    s = reducer(s, { type: "logout" });
    expect(s.gate).toEqual({ results: [], snapshot: null });
  });
});

describe("replay slice (§34, M6 PR-F)", () => {
  const RPL = "b7e1c3d4-0000-4000-8000-0000000000b7";

  function record(over: Partial<ReplayRecord> = {}): ReplayRecord {
    return {
      replay_id: RPL,
      session_id: "s1",
      scope: "local/default",
      branch: "branch_1",
      from_event_id: "evt-7",
      from_seq: 7,
      new_instruction: "换个写法",
      status: "completed",
      events: ["evt-8", "evt-9"],
      snapshots: [7, 9],
      created_at: 1,
      readonly: true,
      ...over,
    } as ReplayRecord;
  }

  const diff = {
    branch: "branch_1",
    from_seq: 7,
    trunk: [{ seq: 8, kind: "assistant/message@1", summary: "sha:aaa", tokens: 12 }],
    replay: [{ seq: 8, kind: "tool/call@1", summary: "sha:bbb", tokens: 30 }],
    diverged_at: [0],
    trunk_tokens: 12,
    replay_tokens: 30,
    promoted: false,
  };

  function promotedEvent(over: Record<string, unknown> = {}) {
    return ev({
      kind: "session/branch_promoted@1",
      seq: 21,
      event_id: "evt-21",
      data: {
        replay_id: RPL,
        branch: "branch_1",
        from_event_id: "evt-7",
        fork_seq: 7,
        through_seq: 9,
        branch_events: 2,
        ...over,
      },
    });
  }

  it("reads a session/branch_promoted@1 payload and drops a row that names no branch", () => {
    const got = branchPromotedFromEvent(promotedEvent());
    expect(got).toMatchObject({
      replayId: RPL,
      branch: "branch_1",
      forkSeq: 7,
      throughSeq: 9,
      branchEvents: 2,
      seq: 21,
    });
    // Either id missing and the row cannot be attributed, so it is not a promotion record.
    expect(branchPromotedFromEvent(promotedEvent({ replay_id: undefined }))).toBeNull();
    expect(branchPromotedFromEvent(promotedEvent({ branch: undefined }))).toBeNull();
    expect(branchPromotedFromEvent(ev({ kind: "turn/end@1" }))).toBeNull();
  });

  it("replay/start puts the branch up read-only and the diff says where it parts", () => {
    let s = reducer(initialState, { type: "error", message: "boom" });
    s = reducer(s, { type: "replay/start", record: record(), diff });
    // A branch is an answer about the session, not a failure, so the banner goes (§24.2).
    expect(s.error).toBeUndefined();
    expect(s.replay.record?.branch).toBe("branch_1");
    expect(replayIsReadonly(s)).toBe(true);
    expect(divergedPositions(s)).toEqual([0]);
    expect(s.replay.trunkSeesBranch).toBe(false);
    // A promoted record on arrival is already in the trunk's visible set.
    s = reducer(s, { type: "replay/start", record: record({ status: "promoted" }), diff });
    expect(replayIsReadonly(s)).toBe(false);
    expect(s.replay.trunkSeesBranch).toBe(true);
  });

  it("a promotion event on the stream unlocks the branch it names", () => {
    let s = reducer(initialState, { type: "replay/start", record: record(), diff });
    s = reducer(s, { type: "event/append", event: promotedEvent() });
    expect(s.replay.trunkSeesBranch).toBe(true);
    expect(replayIsReadonly(s)).toBe(false);
    expect(s.replay.record?.status).toBe("promoted");
    expect(recentPromotions(s)[0]).toMatchObject({ branch: "branch_1", branchEvents: 2 });
  });

  it("an unrelated promotion cannot unlock this branch", () => {
    let s = reducer(initialState, { type: "replay/start", record: record(), diff });
    s = reducer(s, {
      type: "event/append",
      event: promotedEvent({ replay_id: "other", branch: "branch_9" }),
    });
    expect(s.replay.promotions).toHaveLength(1);
    expect(replayIsReadonly(s)).toBe(true);
    expect(s.replay.record?.status).toBe("completed");
  });

  it("replay/status quotes the server's writable reading", () => {
    let s = reducer(initialState, {
      type: "replay/status",
      status: {
        ...record({ status: "running", readonly: true }),
        trunk_sees_branch: false,
        writable: false,
        readonly_reason: "replay branch is read-only: branch_1",
      },
    });
    expect(s.replay.readonlyReason).toContain("read-only");
    expect(replayIsReadonly(s)).toBe(true);
    s = reducer(s, {
      type: "replay/status",
      status: {
        ...record({ status: "promoted", readonly: false }),
        trunk_sees_branch: true,
        writable: true,
        readonly_reason: null,
      },
    });
    expect(s.replay.readonlyReason).toBeNull();
    expect(replayIsReadonly(s)).toBe(false);
  });

  it("replay/readonly keeps a 1010 out of the error banner", () => {
    let s = reducer(initialState, { type: "replay/start", record: record(), diff });
    s = reducer(s, { type: "error", message: "boom" });
    s = reducer(s, { type: "replay/readonly", reason: "replay branch is read-only: branch_1" });
    // Same rule as 1011 and 1012: an adjudication is the panel's business (§19).
    expect(s.error).toBeUndefined();
    expect(s.replay.readonlyReason).toContain("branch_1");
    s = reducer(s, { type: "replay/promoted", record: record({ status: "promoted", readonly: false }) });
    expect(s.replay.readonlyReason).toBeNull();
    expect(replayIsReadonly(s)).toBe(false);
  });

  it("replay/clear drops the open branch but keeps the promotion history", () => {
    let s = reducer(initialState, { type: "replay/start", record: record(), diff });
    s = reducer(s, { type: "event/append", event: promotedEvent() });
    s = reducer(s, { type: "replay/clear" });
    expect(s.replay.record).toBeNull();
    expect(s.replay.diff).toBeNull();
    expect(s.replay.trunkSeesBranch).toBe(false);
    expect(s.replay.promotions).toHaveLength(1);
  });

  it("caps the promotion timeline like the other ones", () => {
    let s: AppState = initialState;
    for (let i = 0; i < 60; i += 1) {
      s = reducer(s, { type: "event/append", event: promotedEvent({ replay_id: `rpl-${i}` }) });
    }
    expect(s.replay.promotions.length).toBeLessThanOrEqual(50);
    expect(recentPromotions(s)[0]?.replayId).toBe("rpl-59");
  });

  it("logout resets the replay slice with the rest", () => {
    let s = reducer(initialState, { type: "replay/start", record: record(), diff });
    s = reducer(s, { type: "replay/readonly", reason: "nope" });
    s = reducer(s, { type: "logout" });
    expect(s.replay).toEqual({
      record: null,
      diff: null,
      trunkSeesBranch: false,
      readonlyReason: null,
      promotions: [],
    });
  });
});

describe("§14.1 intent / §14.2 task slice", () => {
  const intent: IntentView = {
    intent_id: "int_1",
    head: 2,
    revisions: [
      { version: 1, statement: "first", supersedes: null, source: "user_edit" },
      { version: 2, statement: "second", supersedes: 1, source: "user_edit" },
    ],
  };
  const task: TaskView = {
    task_id: "tsk_1",
    title: "do it",
    status: "pending",
    assignee: null,
    session_id: "s1",
    intent_id: "int_1",
  };

  it("stores the intent list on intent/set-list", () => {
    const s = reducer(initialState, { type: "intent/set-list", intents: [intent] });
    expect(s.intent.list).toEqual([intent]);
    expect(s.intent.active).toBeNull();
  });

  it("sets the active chain and clears a prior conflict on intent/set-active", () => {
    const conflicted = reducer(initialState, {
      type: "intent/conflict",
      reason: "base is stale",
    });
    expect(conflicted.intent.conflict).toBe("base is stale");
    const s = reducer(conflicted, { type: "intent/set-active", view: intent });
    expect(s.intent.active).toEqual(intent);
    expect(s.intent.conflict).toBeNull();
  });

  it("treats a 1008 conflict as an answer, not a banner error", () => {
    const withError = reducer(initialState, { type: "error", message: "earlier failure" });
    expect(withError.error).toBe("earlier failure");
    const s = reducer(withError, { type: "intent/conflict", reason: "revision base is stale (1008)" });
    expect(s.error).toBeUndefined();
    expect(s.intent.conflict).toBe("revision base is stale (1008)");
  });

  it("stores the task list on task/set-list", () => {
    const s = reducer(initialState, { type: "task/set-list", tasks: [task] });
    expect(s.task.list).toEqual([task]);
  });

  it("resets intent and task slices on logout", () => {
    const populated = reducer(
      reducer(initialState, { type: "intent/set-list", intents: [intent] }),
      { type: "task/set-list", tasks: [task] },
    );
    const s = reducer(populated, { type: "logout" });
    expect(s.intent).toEqual({ list: [], active: null, conflict: null });
    expect(s.task).toEqual({ list: [] });
  });
});

describe("skills slice (§11, M7 C2)", () => {
  const summary: SkillSummary = {
    id: "skill_11111111-1111-4111-8111-111111111111",
    name: "writer",
    description: "writes prose",
    enabled: true,
    scope: "local/default",
    source: { kind: "filesystem" },
  };
  const view: SkillView = {
    ...summary,
    body: "# writer body",
    frontmatter: { name: "writer", allowed_tools: [] },
  };
  const invokeEvent = (over: Record<string, unknown> = {}, seq = 7) =>
    ev({
      kind: "skill/invoked@1",
      seq,
      data: {
        skill_id: summary.id,
        args_hash: "a".repeat(64),
        turn_id: "turn_1",
        tool_call_ids: ["tc_1"],
        ...over,
      },
    });

  it("stores summaries on skill/set-list", () => {
    const s = reducer(initialState, { type: "skill/set-list", skills: [summary] });
    expect(s.skills.list).toEqual([summary]);
  });

  it("stores the opened body on skill/set-active", () => {
    const s = reducer(initialState, { type: "skill/set-active", view });
    expect(s.skills.active).toEqual(view);
  });

  it("moves the switch on both list and active on skill/toggle", () => {
    let s = reducer(initialState, { type: "skill/set-list", skills: [summary] });
    s = reducer(s, { type: "skill/set-active", view });
    s = reducer(s, { type: "skill/toggle", skillId: summary.id, enabled: false });
    expect(s.skills.list[0]!.enabled).toBe(false);
    expect(s.skills.active!.enabled).toBe(false);
  });

  it("leaves other skills untouched on skill/toggle", () => {
    const other = { ...summary, id: "skill_other", enabled: true };
    let s = reducer(initialState, { type: "skill/set-list", skills: [summary, other] });
    s = reducer(s, { type: "skill/toggle", skillId: summary.id, enabled: false });
    expect(s.skills.list.find((x) => x.id === other.id)!.enabled).toBe(true);
  });

  it("drops the active body on skill/clear but keeps the list", () => {
    let s = reducer(initialState, { type: "skill/set-active", view });
    s = reducer(s, { type: "skill/set-list", skills: [summary] });
    s = reducer(s, { type: "skill/clear" });
    expect(s.skills.active).toBeNull();
    expect(s.skills.list).toEqual([summary]);
  });

  it("records a landed skill/invoked@1 from the stream without a round trip", () => {
    const s = reducer(initialState, { type: "event/append", event: invokeEvent() });
    expect(s.skills.invoked).toHaveLength(1);
    expect(s.skills.invoked[0]).toMatchObject({
      skillId: summary.id,
      argsHash: "a".repeat(64),
      turnId: "turn_1",
      toolCallIds: ["tc_1"],
      seq: 7,
    });
  });

  it("ignores non-invocation events for the invoked strip", () => {
    const s = reducer(initialState, { type: "event/append", event: ev({ kind: "turn/start@1" }) });
    expect(s.skills.invoked).toHaveLength(0);
  });

  it("drops an invocation missing skill_id rather than guessing", () => {
    expect(skillInvokedFromEvent(invokeEvent({ skill_id: undefined }))).toBeNull();
    const s = reducer(initialState, {
      type: "event/append",
      event: invokeEvent({ skill_id: undefined }),
    });
    expect(s.skills.invoked).toHaveLength(0);
  });

  it("caps the invoked history at MAX_SKILL_INVOKED, keeping the newest", () => {
    let s: AppState = initialState;
    for (let i = 0; i < MAX_SKILL_INVOKED + 5; i += 1) {
      s = reducer(s, { type: "event/append", event: invokeEvent({}, i) });
    }
    expect(s.skills.invoked).toHaveLength(MAX_SKILL_INVOKED);
    expect(s.skills.invoked[s.skills.invoked.length - 1]!.seq).toBe(MAX_SKILL_INVOKED + 4);
  });

  it("resets the skills slice on logout", () => {
    let s = reducer(initialState, { type: "skill/set-list", skills: [summary] });
    s = reducer(s, { type: "event/append", event: invokeEvent() });
    s = reducer(s, { type: "logout" });
    expect(s.skills).toEqual({ list: [], active: null, invoked: [] });
  });
});

describe("defaultBaseUrl", () => {
  it("resolves to the page origin in a browser (so /auth and /ws stay same-origin)", () => {
    // jsdom exposes a window; the point is the login default must not be the raw
    // backend port, which has no CORS layer and would fail fetchToken.
    expect(defaultBaseUrl()).toBe(window.location.origin);
    expect(defaultBaseUrl()).not.toBe("http://127.0.0.1:8765");
  });

  it("seeds initialState.baseUrl and its derived ws url from the same origin", () => {
    expect(initialState.baseUrl).toBe(defaultBaseUrl());
    expect(initialState.wsUrl).toBe(toWsUrl(defaultBaseUrl()));
  });
});

describe("turnActivity", () => {
  const fold = (...events: SessionEvent[]): AppState =>
    events.reduce((s, e) => reducer(s, { type: "event/append", event: e }), initialState);

  it("is idle when no turn has started", () => {
    expect(turnActivity(initialState).active).toBe(false);
  });

  it("is active between turn/start and turn/end", () => {
    expect(turnActivity(fold(ev({ kind: "turn/start@1" })))).toEqual({
      active: true,
      label: "思考中",
    });
    const done = fold(ev({ kind: "turn/start@1" }), ev({ kind: "turn/end@1" }));
    expect(turnActivity(done).active).toBe(false);
  });

  it("names the running tool between call and result", () => {
    const s = fold(
      ev({ kind: "turn/start@1" }),
      ev({ kind: "tool/call@1", data: { tool_name: "fs.write" } }),
    );
    expect(turnActivity(s)).toEqual({ active: true, label: "调用 fs.write…" });
  });

  it("flags a turn parked on an approval request", () => {
    const s = fold(
      ev({ kind: "turn/start@1" }),
      ev({ kind: "approval/request@1", data: { approval_id: "a1" } }),
    );
    expect(turnActivity(s).label).toBe("等待你的审批");
  });
});
