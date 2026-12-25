/**
 * `useHarness` checkpoint behaviour (§22.1, M6 PR-A).
 *
 * The SDK is mocked wholesale — the point is the wiring: a 1011 reply must become
 * the waiting gate rather than an error banner, and answering it must clear it.
 */
import { beforeEach, describe, expect, it, vi } from "vitest";
import { act, renderHook } from "@testing-library/react";
import { useHarness } from "../src/useHarness";

const CP = "3f6a1d2c-0000-4000-8000-000000000001";
const sessionSend = vi.fn();
const sessionStart = vi.fn();
const checkpointRelease = vi.fn();
const checkpointClear = vi.fn();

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
  }
  return { ...actual, HarnessClient: FakeClient };
});

// `vi.mock` is hoisted above the import, so the module under test already sees FakeClient.

beforeEach(() => {
  sessionSend.mockReset();
  sessionStart.mockReset();
  checkpointRelease.mockReset();
  checkpointClear.mockReset();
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
