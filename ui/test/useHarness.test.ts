/**
 * `useHarness` checkpoint and gate behaviour (§22.1 / §33).
 *
 * The SDK is mocked wholesale — the point is the wiring: a 1011 reply must become
 * the waiting gate rather than an error banner, and answering it must clear it. The
 * §33 half is the same shape: a 1009 is the DAG's answer about a task, not a failure.
 */
import { beforeEach, describe, expect, it, vi } from "vitest";
import { act, renderHook } from "@testing-library/react";
import { useHarness } from "../src/useHarness";

const CP = "3f6a1d2c-0000-4000-8000-000000000001";
const sessionSend = vi.fn();
const sessionStart = vi.fn();
const checkpointRelease = vi.fn();
const checkpointClear = vi.fn();
const gateRun = vi.fn();
const gateList = vi.fn();
const replayStart = vi.fn();
const replayStatus = vi.fn();
const replayDiff = vi.fn();
const replayPromote = vi.fn();
const intentCreate = vi.fn();
const intentList = vi.fn();
const intentGet = vi.fn();
const intentUpdate = vi.fn();
const taskList = vi.fn();
const taskStateSet = vi.fn();
const skillList = vi.fn();
const skillGet = vi.fn();
const skillToggle = vi.fn();
const skillInstall = vi.fn();
const skillUninstall = vi.fn();

vi.mock("@open-harness/sdk", async () => {
  const actual = await vi.importActual<typeof import("@open-harness/sdk")>("@open-harness/sdk");
  class FakeClient {
    connect = vi.fn(async () => {});
    authenticate = vi.fn(async () => {});
    sessionList = vi.fn(async () => ({ sessions: [] }));
    toolsList = vi.fn(async () => ({ tools: [] }));
    eventSubscribe = vi.fn(async () => ({ session_id: "s1", subscribed: true }));
    onEvent = vi.fn(() => () => {});
    onDelta = vi.fn(() => () => {});
    close = vi.fn();
    sessionStart = sessionStart;
    sessionSend = sessionSend;
    checkpointRelease = checkpointRelease;
    checkpointClear = checkpointClear;
    gateRun = gateRun;
    gateList = gateList;
    replayStart = replayStart;
    replayStatus = replayStatus;
    replayDiff = replayDiff;
    replayPromote = replayPromote;
    intentCreate = intentCreate;
    intentList = intentList;
    intentGet = intentGet;
    intentUpdate = intentUpdate;
    taskList = taskList;
    taskStateSet = taskStateSet;
    skillList = skillList;
    skillGet = skillGet;
    skillToggle = skillToggle;
    skillInstall = skillInstall;
    skillUninstall = skillUninstall;
  }
  return { ...actual, HarnessClient: FakeClient };
});

// `vi.mock` is hoisted above the import, so the module under test already sees FakeClient.

beforeEach(() => {
  sessionSend.mockReset();
  sessionStart.mockReset();
  checkpointRelease.mockReset();
  checkpointClear.mockReset();
  gateRun.mockReset();
  gateList.mockReset();
  replayStart.mockReset();
  replayStatus.mockReset();
  replayDiff.mockReset();
  replayPromote.mockReset();
  intentCreate.mockReset();
  intentList.mockReset();
  intentGet.mockReset();
  intentUpdate.mockReset();
  taskList.mockReset();
  taskStateSet.mockReset();
  skillList.mockReset();
  skillGet.mockReset();
  skillToggle.mockReset();
  skillInstall.mockReset();
  skillUninstall.mockReset();
  sessionStart.mockResolvedValue({ session_id: "s1" });
});

/** Connect and open a session: `startSession` is a no-op without a live client. */
async function withSession(result: { current: ReturnType<typeof useHarness> }) {
  await act(async () => {
    await result.current.connect();
  });
  await act(async () => {
    await result.current.startSession();
  });
  expect(result.current.state.activeSessionId).toBe("s1");
}

describe("useHarness checkpoint gate", () => {
  it("turns a 1011 send failure into the waiting gate, not an error", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    // The server's message body is the checkpoint id in its Display form.
    sessionSend.mockRejectedValueOnce({ code: 1011, message: `ckpt_${CP}` });

    await act(async () => {
      await result.current.sendText("while parked");
    });

    expect(result.current.state.error).toBeUndefined();
    expect(result.current.state.checkpoint.waiting).toEqual({ checkpointId: CP, atEventId: undefined });
  });

  it("keeps reporting a genuine failure as an error", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    sessionSend.mockRejectedValueOnce({ code: 1007, message: "session busy" });

    await act(async () => {
      await result.current.sendText("too soon");
    });

    expect(result.current.state.checkpoint.waiting).toBeNull();
    expect(result.current.state.error).toContain("session busy");
  });

  it("releaseCheckpoint answers the gate and clears the waiting state", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    sessionSend.mockRejectedValueOnce({ code: 1011, message: `ckpt_${CP}` });
    await act(async () => {
      await result.current.sendText("while parked");
    });
    checkpointRelease.mockResolvedValueOnce({
      checkpoint_id: `ckpt_${CP}`,
      released: true,
      status: "released",
      next: "advance",
    });

    await act(async () => {
      await result.current.releaseCheckpoint(`ckpt_${CP}`, "insert", "try the second plan");
    });

    expect(checkpointRelease).toHaveBeenCalledWith(`ckpt_${CP}`, "insert", "try the second plan");
    expect(result.current.state.checkpoint.waiting).toBeNull();
    expect(result.current.state.error).toBeUndefined();
  });

  it("clearCheckpoint drops the gate through the conservative branch", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    checkpointClear.mockResolvedValueOnce({ checkpoint_id: `ckpt_${CP}`, cleared: true, status: "cleared" });

    await act(async () => {
      await result.current.clearCheckpoint(`ckpt_${CP}`);
    });

    expect(checkpointClear).toHaveBeenCalledWith(`ckpt_${CP}`);
    // Clearing an unrelated id must not silently open a parked gate elsewhere.
    expect(result.current.state.checkpoint.waiting).toBeNull();
  });
});

describe("useHarness gate strip (§33, M6 PR-E)", () => {
  const TASK = "9a9b1d0c-0000-4000-8000-0000000000aa";

  function listReply(over: Record<string, unknown> = {}) {
    return {
      session_id: "s1",
      count: 1,
      runs: [],
      advertised: ["l0", "l1", "l2"],
      enabled: true,
      bars: [],
      blocked: null,
      ...over,
    };
  }

  it("checkGate reads the strip for the active session", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    gateList.mockResolvedValueOnce(listReply());

    await act(async () => {
      await result.current.checkGate(TASK);
    });

    expect(gateList).toHaveBeenCalledWith("s1", { taskId: TASK });
    expect(result.current.state.gate.snapshot).toMatchObject({ taskId: TASK, advertised: ["l0", "l1", "l2"] });
  });

  it("turns a 1009 gate run into the bar, not an error banner", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    const reason = `task_${TASK} is blocked: it has no run at that level`;
    gateRun.mockRejectedValueOnce({ code: 1009, message: reason });
    gateList.mockResolvedValueOnce(
      listReply({
        blocked: { task_id: TASK, requires: "upstream", gate: "l1", summary: "needs it", reason },
      }),
    );

    await act(async () => {
      await result.current.runGate(TASK, "l1");
    });

    // The refusal's sentence is re-read off `gate/list`, which quotes core's
    // `GateLedger::block_reason` — so the strip and the 1009 cannot disagree (§19).
    expect(result.current.state.error).toBeUndefined();
    expect(result.current.state.gate.snapshot?.blocked?.reason).toBe(reason);
    expect(gateList).toHaveBeenCalledWith("s1", { taskId: TASK });
  });

  it("keeps -32602 a real error: asking for an unadvertised level is a caller mistake", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    gateRun.mockRejectedValueOnce({ code: -32602, message: "gate level l3 is not in [gate].levels" });
    gateList.mockResolvedValueOnce(listReply());

    await act(async () => {
      await result.current.runGate(TASK, "l3");
    });

    expect(result.current.state.error).toContain("not in [gate].levels");
  });

  it("reports a failed strip read as an error, and clears only the reading", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    gateList.mockRejectedValueOnce({ code: 1003, message: "scope denied" });
    await act(async () => {
      await result.current.checkGate(TASK);
    });
    expect(result.current.state.error).toContain("scope denied");
    expect(result.current.state.gate.snapshot).toBeNull();

    gateList.mockResolvedValueOnce(listReply());
    await act(async () => {
      await result.current.checkGate(TASK);
    });
    await act(async () => {
      result.current.clearGate();
    });
    expect(result.current.state.gate.snapshot).toBeNull();
  });
});

describe("useHarness replay branch (§34, M6 PR-F)", () => {
  const RPL = "b7e1c3d4-0000-4000-8000-0000000000b7";

  function record(over: Record<string, unknown> = {}) {
    return {
      replay_id: RPL,
      session_id: "s1",
      scope: "local/default",
      branch: "branch_1",
      from_event_id: "evt-7",
      from_seq: 7,
      new_instruction: "换个写法",
      status: "completed",
      events: ["evt-8"],
      snapshots: [7],
      created_at: 1,
      readonly: true,
      ...over,
    };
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

  it("startReplay keeps the branch and the diff the reply carried", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    replayStart.mockResolvedValueOnce({
      session_id: "s1",
      replay_id: RPL,
      branch: "branch_1",
      record: record(),
      diff,
    });

    await act(async () => {
      await result.current.startReplay("evt-7", "换个写法");
    });

    // The branch label is the engine's, so the call names only the fork point (§34).
    expect(replayStart).toHaveBeenCalledWith("s1", "evt-7", "换个写法");
    expect(result.current.state.replay.record).toMatchObject({ replay_id: RPL, branch: "branch_1" });
    expect(result.current.state.replay.diff).toMatchObject({ diverged_at: [0] });
  });

  it("a 1010 on a branch send lands on the panel, not the error banner", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    replayStart.mockResolvedValueOnce({
      session_id: "s1",
      replay_id: RPL,
      branch: "branch_1",
      record: record(),
      diff,
    });
    await act(async () => {
      await result.current.startReplay("evt-7", "换个写法");
    });
    sessionSend.mockRejectedValueOnce({ code: 1010, message: "replay branch is read-only: branch_1" });

    await act(async () => {
      await result.current.sendText("more", "branch_1");
    });

    // Only promotion changes this, so the panel quotes the sentence instead of failing.
    expect(sessionSend).toHaveBeenCalledWith("s1", "more", { branch: "branch_1" });
    expect(result.current.state.error).toBeUndefined();
    expect(result.current.state.replay.readonlyReason).toBe("replay branch is read-only: branch_1");

    // A trunk send is untouched by that rule: no branch, no options on the wire.
    sessionSend.mockResolvedValueOnce({ session_id: "s1", branch: "main", streaming: true });
    await act(async () => {
      await result.current.sendText("hello");
    });
    expect(sessionSend).toHaveBeenLastCalledWith("s1", "hello", undefined);
  });

  it("checkReplay quotes the server's writable reading", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    replayStatus.mockResolvedValueOnce({
      ...record(),
      trunk_sees_branch: false,
      writable: false,
      readonly_reason: "replay branch is read-only: branch_1",
    });

    await act(async () => {
      await result.current.checkReplay(RPL);
    });

    expect(replayStatus).toHaveBeenCalledWith("s1", RPL);
    expect(result.current.state.replay.readonlyReason).toContain("read-only");
    expect(result.current.state.replay.trunkSeesBranch).toBe(false);

    replayStatus.mockResolvedValueOnce({
      ...record({ status: "promoted", readonly: false }),
      trunk_sees_branch: true,
      writable: true,
      readonly_reason: null,
    });
    await act(async () => {
      await result.current.checkReplay();
    });
    // Omitted id falls back to the branch already open, which is what the panel shows.
    expect(replayStatus).toHaveBeenLastCalledWith("s1", RPL);
    expect(result.current.state.replay.trunkSeesBranch).toBe(true);
    expect(result.current.state.replay.readonlyReason).toBeNull();
  });

  it("promoteReplay unlocks the branch and re-reads the pair", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    replayStart.mockResolvedValueOnce({
      session_id: "s1",
      replay_id: RPL,
      branch: "branch_1",
      record: record(),
      diff,
    });
    await act(async () => {
      await result.current.startReplay("evt-7", "换个写法");
    });
    replayPromote.mockResolvedValueOnce({
      ...record({ status: "promoted", readonly: false }),
      writable: true,
      trunk_events: 12,
    });
    replayDiff.mockResolvedValueOnce({ session_id: "s1", diff: { ...diff, promoted: true } });

    await act(async () => {
      await result.current.promoteReplay();
    });

    expect(replayPromote).toHaveBeenCalledWith("s1", RPL);
    expect(result.current.state.replay.trunkSeesBranch).toBe(true);
    // Promotion moves the trunk's derived history, so the comparison has to be re-read (§15.2).
    expect(replayDiff).toHaveBeenCalledWith("s1", { replayId: RPL });
    expect(result.current.state.replay.diff).toMatchObject({ promoted: true });
    expect(result.current.state.replay.readonlyReason).toBeNull();
  });

  it("reports a rejected replay call as an error and clears only the open branch", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    replayStart.mockRejectedValueOnce({ code: -32602, message: "no such event" });
    await act(async () => {
      await result.current.startReplay("evt-missing", "whatever");
    });
    expect(result.current.state.error).toContain("no such event");
    expect(result.current.state.replay.record).toBeNull();

    replayStart.mockResolvedValueOnce({
      session_id: "s1",
      replay_id: RPL,
      branch: "branch_1",
      record: record(),
      diff,
    });
    await act(async () => {
      await result.current.startReplay("evt-7", "换个写法");
    });
    await act(async () => {
      result.current.clearReplay();
    });
    expect(result.current.state.replay.record).toBeNull();
    expect(result.current.state.replay.diff).toBeNull();
  });
});

describe("useHarness §14.1 intent / §14.2 task", () => {
  const v1 = { version: 1, statement: "first", supersedes: null, source: "user_edit" };
  const viewHead1 = { intent_id: "int_1", head: 1, revisions: [v1] };

  it("createIntent writes v1, opens the chain and refreshes the list", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    intentCreate.mockResolvedValueOnce({ intent_id: "int_1", version: 1 });
    intentGet.mockResolvedValueOnce(viewHead1);
    intentList.mockResolvedValueOnce({ intents: [viewHead1] });

    await act(async () => {
      await result.current.createIntent("first");
    });

    expect(intentCreate).toHaveBeenCalledWith("s1", "first", undefined);
    expect(result.current.state.intent.active).toEqual(viewHead1);
    expect(result.current.state.intent.list).toEqual([viewHead1]);
    expect(result.current.state.error).toBeUndefined();
  });

  it("a 1008 on update is a rebase hint and re-reads the real head, not an error", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    const head2 = { intent_id: "int_1", head: 2, revisions: [v1, { version: 2, statement: "second", supersedes: 1, source: "user_edit" }] };
    intentGet.mockResolvedValue(head2);
    // Optimistic update against a stale base: the chain refuses with 1008.
    intentUpdate.mockRejectedValueOnce({ code: 1008, message: "revision base is stale" });

    await act(async () => {
      await result.current.updateIntent("int_1", "third", 1);
    });

    expect(result.current.state.error).toBeUndefined();
    expect(result.current.state.intent.conflict).toContain("revision base is stale");
    // The head was re-read so the user sees the true base to rebase onto.
    expect(intentGet).toHaveBeenCalledWith("s1", "int_1");
    expect(result.current.state.intent.active).toEqual(head2);
  });

  it("a genuine update failure still surfaces as an error banner", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    intentUpdate.mockRejectedValueOnce({ code: 1001, message: "session not found" });

    await act(async () => {
      await result.current.updateIntent("int_1", "third", 1);
    });

    expect(result.current.state.intent.conflict).toBeNull();
    expect(result.current.state.error).toContain("session not found");
  });

  it("listTasks stores the projection read back over task/list", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    const tasks = [{ task_id: "tsk_1", title: "do it", status: "pending", assignee: null, session_id: "s1", intent_id: null }];
    taskList.mockResolvedValueOnce({ tasks });

    await act(async () => {
      await result.current.listTasks();
    });

    expect(result.current.state.task.list).toEqual(tasks);
  });

  it("a 1009 on setTaskState leaves the task pending and re-reads the list", async () => {
    const { result } = renderHook(() => useHarness());
    await withSession(result);
    const pending = [{ task_id: "tsk_1", title: "do it", status: "pending", assignee: null, session_id: "s1", intent_id: null }];
    taskStateSet.mockRejectedValueOnce({ code: 1009, message: "gate not met" });
    taskList.mockResolvedValue({ tasks: pending });

    await act(async () => {
      await result.current.setTaskState("tsk_1", "running");
    });

    // 1009 is the DAG's answer, not a transport failure, so no banner — and the list
    // is re-read to show the unchanged status.
    expect(result.current.state.error).toBeUndefined();
    expect(taskList).toHaveBeenCalledWith("s1");
    expect(result.current.state.task.list).toEqual(pending);
  });
});

describe("useHarness skills (§11, M7 C2)", () => {
  const SK = "skill_11111111-1111-4111-8111-111111111111";
  const summary = {
    id: SK,
    name: "writer",
    description: "writes prose",
    enabled: true,
    scope: "local/default",
    source: { kind: "filesystem" },
  };

  async function connected() {
    const { result } = renderHook(() => useHarness());
    await act(async () => {
      await result.current.connect();
    });
    return result;
  }

  it("lists skills without needing an open session (scope-level, not session-level)", async () => {
    const result = await connected();
    skillList.mockResolvedValueOnce({ skills: [summary] });
    await act(async () => {
      await result.current.listSkills();
    });
    expect(result.current.state.activeSessionId).toBeUndefined();
    expect(result.current.state.skills.list).toEqual([summary]);
  });

  it("applies the toggle verdict from the reply", async () => {
    const result = await connected();
    skillList.mockResolvedValueOnce({ skills: [summary] });
    await act(async () => {
      await result.current.listSkills();
    });
    expect(result.current.state.skills.list[0]!.enabled).toBe(true);
    skillToggle.mockResolvedValueOnce({ skill_id: SK, enabled: false });
    await act(async () => {
      await result.current.toggleSkill(SK, false);
    });
    expect(result.current.state.skills.list[0]!.enabled).toBe(false);
  });

  it("re-lists on a 1015 instead of leaving a stuck switch", async () => {
    const result = await connected();
    const disabled = { ...summary, enabled: false };
    skillList.mockResolvedValue({ skills: [disabled] });
    // seed the list as enabled, then the enable attempt is refused 1015.
    await act(async () => {
      await result.current.listSkills();
    });
    skillList.mockResolvedValueOnce({ skills: [{ ...summary, enabled: true }] });
    await act(async () => {
      await result.current.listSkills();
    });
    expect(result.current.state.skills.list[0]!.enabled).toBe(true);
    skillToggle.mockRejectedValueOnce({ code: 1015, message: "skill denied" });
    await act(async () => {
      await result.current.toggleSkill(SK, true);
    });
    // No banner; the truth is re-read, showing it stayed disabled.
    expect(result.current.state.error).toBeUndefined();
    expect(result.current.state.skills.list[0]!.enabled).toBe(false);
  });

  it("re-lists after install and clears the body after uninstall", async () => {
    const result = await connected();
    skillInstall.mockResolvedValueOnce({ plugin_id: "plug_a", installed: 2 });
    skillList.mockResolvedValueOnce({ skills: [summary] });
    await act(async () => {
      await result.current.installSkills("plug_a");
    });
    expect(skillList).toHaveBeenCalled();
    expect(result.current.state.skills.list).toEqual([summary]);

    skillUninstall.mockResolvedValueOnce({ plugin_id: "plug_a", removed: 2 });
    skillList.mockResolvedValueOnce({ skills: [] });
    await act(async () => {
      await result.current.uninstallSkills("plug_a");
    });
    expect(result.current.state.skills.active).toBeNull();
    expect(result.current.state.skills.list).toEqual([]);
  });
});
