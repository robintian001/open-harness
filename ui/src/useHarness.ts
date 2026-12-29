/**
 * `useHarness` — the bridge between the SPA and `@open-harness/sdk`.
 *
 * Owns a {@link HarnessClient} and a {@link fetchToken} login flow, translating
 * protocol callbacks into reducer actions. This is the only module that imports
 * the SDK, which keeps every other component a pure function of {@link AppState}
 * (and lets tests mock the SDK wholesale).
 */
import { useCallback, useEffect, useMemo, useReducer, useRef } from "react";
import { Codes, HarnessClient, fetchToken } from "@open-harness/sdk";
import type { GateLevel, IntentSource, ReleaseNext, ReplayDiffResult, RpcError, TaskStatus } from "@open-harness/sdk";

import {
  activeEvents,
  initialState,
  openApprovals,
  reducer,
  type AppState,
  type AttributionAnswer,
  type GateSnapshot,
} from "./state";

export interface HarnessApi {
  state: AppState;
  login: (subject: string, baseUrl: string) => Promise<void>;
  connect: () => Promise<void>;
  disconnect: () => void;
  refresh: () => Promise<void>;
  startSession: () => Promise<void>;
  selectSession: (id?: string) => void;
  sendText: (text: string, branch?: string) => Promise<void>;
  respondApproval: (approvalId: string, verdict: "allow" | "deny") => Promise<void>;
  releaseCheckpoint: (checkpointId: string, next: ReleaseNext, text?: string) => Promise<void>;
  clearCheckpoint: (checkpointId: string) => Promise<void>;
  /** §32: ask which change owns `file:line`, and jump the trace to it. */
  askWhoChanged: (file: string, line: number) => Promise<void>;
  focusEvent: (seq: number | null) => void;
  clearAttribution: () => void;
  /** §33: read one task's gate strip (`gate/list`). */
  checkGate: (taskId: string) => Promise<void>;
  /** §33: run one level for one task (`gate/run`); a 1009 lands as the bar, not an error. */
  runGate: (taskId: string, level: GateLevel) => Promise<void>;
  clearGate: () => void;
  /** §34: fork a what-if from one event and re-run the rest of the turn on a branch. */
  startReplay: (fromEventId: string, instruction: string) => Promise<void>;
  /** §34: re-read the open branch, or a named one (`replay/status`). */
  checkReplay: (replayId?: string) => Promise<void>;
  /** §34: re-read the two trajectories (`replay/diff`). */
  diffReplay: (target?: { branch?: string; replayId?: string }) => Promise<void>;
  /** §34: make the branch part of the trunk's visible set (`replay/promote`). */
  promoteReplay: (replayId?: string) => Promise<void>;
  clearReplay: () => void;
  /** §14.1: agree a new intent (v1) in the active session (`intent/create`). */
  createIntent: (statement: string, source?: IntentSource) => Promise<void>;
  /** §14.1: read the session's intent chains (`intent/list`). */
  listIntents: () => Promise<void>;
  /** §14.1: open one intent's full revision chain (`intent/get`). */
  selectIntent: (intentId: string) => Promise<void>;
  /** §14.1: supersede with a new version; a stale base surfaces as a 1008, not a banner. */
  updateIntent: (
    intentId: string,
    statement: string,
    baseVersion: number,
    source?: IntentSource,
  ) => Promise<void>;
  /** §14.2: read the session's tasks (`task/list`). */
  listTasks: () => Promise<void>;
  /** §14.2: move a task; a 1009 gate refusal leaves it pending and re-reads the list. */
  setTaskState: (taskId: string, to: TaskStatus, reason?: string) => Promise<void>;
  /** §11 (M7 C2): read the live skill registry for this connection's scope (`skill/list`). */
  listSkills: () => Promise<void>;
  /** §11 (M7 C2): open one skill's full body (`skill/get`); an unknown id is a 1014 error. */
  selectSkill: (skillId: string) => Promise<void>;
  /** §11 (M7 C2): flip a skill's enabled flag (`skill/toggle`); a 1015 re-lists the truth. */
  toggleSkill: (skillId: string, enabled: boolean) => Promise<void>;
  /** §11 B4 (M7 C2): promote a plugin's durable skills into the live registry (`skill/install`). */
  installSkills: (pluginId: string) => Promise<void>;
  /** §11 B4 (M7 C2): withdraw a plugin's skills from the registry and durable rows (`skill/uninstall`). */
  uninstallSkills: (pluginId: string) => Promise<void>;
}

/**
 * A JSON-RPC rejection is a bare {@link RpcError} object, not an `Error` subclass
 * (the SDK rejects with `frame.error`), so read `code` defensively.
 */
function rpcCodeOf(e: unknown): number | undefined {
  const code = (e as RpcError | null | undefined)?.code;
  return typeof code === "number" ? code : undefined;
}

/**
 * Human text for a rejection: a JSON-RPC error is a plain object, so `String(e)`
 * alone would print `[object Object]` where the server already said what went wrong.
 */
function rpcMessageOf(e: unknown): string {
  const err = e as RpcError | null | undefined;
  if (err && typeof err.code === "number" && typeof err.message === "string") {
    return `${err.message} (code ${err.code})`;
  }
  return String(e);
}

export function useHarness(): HarnessApi {
  const [state, dispatch] = useReducer(reducer, initialState);
  const clientRef = useRef<HarnessClient | null>(null);
  // Refs so async callbacks read fresh values without re-binding the socket.
  const tokenRef = useRef<string | undefined>(undefined);
  const activeRef = useRef<string | undefined>(undefined);
  activeRef.current = state.activeSessionId;

  const login = useCallback(async (subject: string, baseUrl: string) => {
    dispatch({ type: "login/set", subject, baseUrl });
    try {
      const resp = await fetchToken(baseUrl, { subject });
      tokenRef.current = resp.access_token;
      dispatch({ type: "login/token", token: resp.access_token });
    } catch (e) {
      tokenRef.current = undefined;
      dispatch({ type: "error", message: `login failed: ${String(e)}` });
    }
  }, []);

  const bindNotifications = useCallback((client: HarnessClient) => {
    client.onEvent((event) => dispatch({ type: "event/append", event }));
    client.onDelta((d) => dispatch({ type: "delta/append", sessionId: d.session_id, delta: d.delta }));
  }, []);

  const connect = useCallback(async () => {
    dispatch({ type: "connect/start" });
    // Rebuilt per connect so the URL/token changes take effect; old one is closed.
    clientRef.current?.close();
    const client = new HarnessClient(wsUrlRef.current);
    bindNotifications(client);
    clientRef.current = client;
    try {
      await client.connect();
      if (tokenRef.current) {
        await client.authenticate(tokenRef.current);
      }
      dispatch({ type: "connect/ok" });
      await refreshWith(client);
    } catch (e) {
      dispatch({ type: "connect/error", message: String(e) });
    }
  }, [bindNotifications]);

  // A ws URL that tracks the reducer's baseUrl without re-creating the client.
  const wsUrlRef = useRef(state.wsUrl);
  wsUrlRef.current = state.wsUrl;

  const refreshWith = useCallback(async (client: HarnessClient) => {
    const [sessions, tools] = await Promise.all([client.sessionList(), client.toolsList()]);
    dispatch({ type: "sessions/set", sessions: sessions.sessions ?? [] });
    dispatch({ type: "tools/set", tools: tools.tools ?? [] });
    // Mirror the active session's event stream going forward (§5.4).
    if (activeRef.current) await client.eventSubscribe(activeRef.current);
  }, []);

  const refresh = useCallback(async () => {
    const client = clientRef.current;
    if (!client) return;
    await refreshWith(client);
  }, [refreshWith]);

  const startSession = useCallback(async () => {
    const client = clientRef.current;
    if (!client) return;
    const { session_id } = await client.sessionStart();
    dispatch({ type: "session/started", sessionId: session_id });
    await client.eventSubscribe(session_id);
  }, []);

  const selectSession = useCallback((id?: string) => {
    dispatch({ type: "session/select", sessionId: id });
    const client = clientRef.current;
    if (client && id) void client.eventSubscribe(id);
  }, []);

  const sendText = useCallback(async (text: string, branch?: string) => {
    const client = clientRef.current;
    const id = activeRef.current;
    if (!client || !id) return;
    try {
      await client.sessionSend(id, text, branch ? { branch } : undefined);
    } catch (e) {
      // §34: a 1010 is the branch answering "you may not write here yet", and only
      // promotion changes it, so it belongs to the replay panel rather than the banner —
      // exactly as 1011 belongs to the checkpoint panel.
      if (rpcCodeOf(e) === Codes.ReplayReadonly) {
        const reason = String((e as RpcError | undefined)?.message ?? "replay branch is read-only");
        dispatch({ type: "replay/readonly", reason });
        return;
      }
      // 1011 is a question, not a failure: the turn is parked on a checkpoint, so the
      // right move is the release panel — retrying `session/send` would never help
      // (§19 checkpoint contract). The server puts the checkpoint id in the message.
      if (rpcCodeOf(e) === Codes.CheckpointWaiting) {
        const raw = String((e as RpcError | undefined)?.message ?? "").trim();
        const checkpointId = /^ckpt_[0-9a-fA-F-]{36}$/.test(raw) ? raw : latestOpenCheckpoint();
        if (checkpointId) {
          dispatch({ type: "checkpoint/wait", checkpointId });
          return;
        }
        dispatch({
          type: "error",
          message: "session is parked on a checkpoint, but the reply carried no id",
        });
        return;
      }
      dispatch({ type: "error", message: rpcMessageOf(e) });
    }
  }, []);

  // Fallback when a 1011 message has no usable id: the newest hit that was never
  // answered. Read through a ref so the callback does not re-bind per event.
  const checkpointRef = useRef(state.checkpoint);
  checkpointRef.current = state.checkpoint;
  const latestOpenCheckpoint = useCallback((): string | undefined => {
    const { history, waiting } = checkpointRef.current;
    if (waiting) return waiting.checkpointId;
    for (let i = history.length - 1; i >= 0; i -= 1) {
      if (history[i]!.transition === "hit") return history[i]!.checkpointId;
    }
    return undefined;
  }, []);

  const releaseCheckpoint = useCallback(
    async (checkpointId: string, next: ReleaseNext, text?: string) => {
      const client = clientRef.current;
      if (!client) return;
      try {
        await client.checkpointRelease(checkpointId, next, text);
        // The `checkpoint/hit@1(released)` event also clears it, but a release that
        // answers a 1011-only gate (no event seen yet) would otherwise stick.
        dispatch({ type: "checkpoint/answered", checkpointId });
      } catch (e) {
        dispatch({ type: "error", message: `checkpoint release failed: ${rpcMessageOf(e)}` });
      }
    },
    [],
  );

  const clearCheckpoint = useCallback(async (checkpointId: string) => {
    const client = clientRef.current;
    if (!client) return;
    try {
      await client.checkpointClear(checkpointId);
      dispatch({ type: "checkpoint/answered", checkpointId });
    } catch (e) {
      dispatch({ type: "error", message: `checkpoint clear failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  const respondApproval = useCallback(async (approvalId: string, verdict: "allow" | "deny") => {
    const client = clientRef.current;
    if (!client) return;
    await client.approvalRespond(verdict, approvalId);
    dispatch({ type: "approval/resolve", approvalId, verdict });
  }, []);

  /**
   * §32 / §19: "who changed this line". 1012 is an answer, not a failure — it says the
   * line is not ours — so it goes to the panel like a hit goes to the gate, while any
   * other code (1003, 1001, -32601) is a real error and stays one.
   */
  const askWhoChanged = useCallback(async (file: string, line: number) => {
    const client = clientRef.current;
    const id = activeRef.current;
    if (!client || !id) return;
    try {
      const got = await client.attributionLookup(id, file, line);
      const answer: AttributionAnswer = { file, line, chain: got.chain ?? [] };
      dispatch({ type: "attribution/answer", answer });
      // The jump is the point of the whole call: the reply's `event_seq` addresses the
      // trace row, so the user lands on the run that wrote the line (§19).
      const seq = got.chain[0]?.event_seq;
      dispatch({ type: "attribution/focus", seq: typeof seq === "number" ? seq : null });
    } catch (e) {
      if (rpcCodeOf(e) === Codes.AttributionMiss) {
        dispatch({ type: "attribution/answer", answer: { file, line, chain: [], miss: 1012 } });
        return;
      }
      dispatch({ type: "error", message: `attribution lookup failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  const focusEvent = useCallback((seq: number | null) => {
    dispatch({ type: "attribution/focus", seq });
  }, []);

  /**
   * §33: the strip for one task. The reading is kept even when `blocked` is set — the
   * panel's job is to say which bar holds the task, and only the caller can decide not to
   * start. A failure to read at all is a real error and stays one.
   */
  const checkGateWith = useCallback(async (client: HarnessClient, taskId: string) => {
    const id = activeRef.current;
    if (!id) return;
    try {
      const got = await client.gateList(id, { taskId });
      const snapshot: GateSnapshot = {
        taskId,
        runs: got.runs ?? [],
        advertised: got.advertised ?? [],
        enabled: got.enabled,
        bars: got.bars ?? [],
        blocked: got.blocked ?? null,
      };
      dispatch({ type: "gate/snapshot", snapshot });
    } catch (e) {
      dispatch({ type: "error", message: `gate status failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  const checkGate = useCallback(
    async (taskId: string) => {
      const client = clientRef.current;
      if (!client) return;
      await checkGateWith(client, taskId);
    },
    [checkGateWith],
  );

  /**
   * §33 / §19: run one level. A 1009 reply is the DAG's answer and not a transport
   * failure, so the panel re-reads the strip — whose `blocked.reason` is the very sentence
   * the refusal carried (both come from `GateLedger::block_reason`), which is the point of
   * showing it. `-32602` (a level `[gate].levels` does not advertise) is a caller mistake
   * and stays an error.
   */
  const runGate = useCallback(
    async (taskId: string, level: GateLevel) => {
      const client = clientRef.current;
      const id = activeRef.current;
      if (!client || !id) return;
      try {
        await client.gateRun(id, taskId, level);
      } catch (e) {
        if (rpcCodeOf(e) !== Codes.TaskGateUnmet) {
          dispatch({ type: "error", message: `gate run failed: ${rpcMessageOf(e)}` });
        }
      }
      // Either way the strip has to be re-read: a pass moves the bar, and the blocked case
      // above needs the sentence to render.
      await checkGateWith(client, taskId);
    },
    [checkGateWith],
  );

  const clearGate = useCallback(() => {
    dispatch({ type: "gate/clear" });
  }, []);

  const clearAttribution = useCallback(() => {
    dispatch({ type: "attribution/clear" });
  }, []);

  /**
   * §34: fork from `fromEventId` and continue with a different instruction. The reply
   * already carries the diff, so the panel can draw both trajectories without a second
   * round trip; the branch it wrote is the record's own `branch`, not a caller guess.
   */
  const startReplay = useCallback(async (fromEventId: string, instruction: string) => {
    const client = clientRef.current;
    const id = activeRef.current;
    if (!client || !id) return;
    try {
      const got = await client.replayStart(id, fromEventId, instruction);
      dispatch({ type: "replay/start", record: got.record, diff: got.diff ?? null });
    } catch (e) {
      dispatch({ type: "error", message: `replay start failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  /** The open branch, read through a ref so the replay callbacks do not re-bind per event. */
  const replayRef = useRef(state.replay);
  replayRef.current = state.replay;
  const openReplayId = useCallback(
    (replayId?: string) => replayId ?? replayRef.current.record?.replay_id,
    [],
  );

  /**
   * §34: re-read one branch. The server answers `writable`/`readonly_reason` alongside the
   * record precisely because the record alone cannot say whether the trunk has absorbed the
   * branch, so the panel quotes them instead of deriving its own verdict.
   */
  const checkReplay = useCallback(async (replayId?: string) => {
    const client = clientRef.current;
    const id = activeRef.current;
    const target = openReplayId(replayId);
    if (!client || !id || !target) return;
    try {
      const got = await client.replayStatus(id, target);
      dispatch({ type: "replay/status", status: got });
    } catch (e) {
      dispatch({ type: "error", message: `replay status failed: ${rpcMessageOf(e)}` });
    }
  }, [openReplayId]);

  const diffReplay = useCallback(
    async (target?: { branch?: string; replayId?: string }) => {
      const client = clientRef.current;
      const id = activeRef.current;
      if (!client || !id) return;
      const record = replayRef.current.record;
      // Either spelling names the same branch (§34); a promoted one is addressed by replay id,
      // since its `branch_…` label is then just history.
      const named =
        target ?? (record ? { replayId: record.replay_id } : undefined);
      if (!named) return;
      try {
        const got: ReplayDiffResult = await client.replayDiff(id, named);
        dispatch({ type: "replay/diff", diff: got.diff });
      } catch (e) {
        dispatch({ type: "error", message: `replay diff failed: ${rpcMessageOf(e)}` });
      }
    },
    [],
  );

  /**
   * §34 / §15.2: promotion is the only way a branch enters the trunk's visible set, so this
   * is the one replay action after which the derived reads change. The reply's record is
   * `promoted`, which is what unlocks the branch composer as well as the archive.
   */
  const promoteReplay = useCallback(
    async (replayId?: string) => {
      const client = clientRef.current;
      const id = activeRef.current;
      const target = openReplayId(replayId);
      if (!client || !id || !target) return;
      try {
        const got = await client.replayPromote(id, target);
        dispatch({ type: "replay/promoted", record: got });
        await diffReplay({ replayId: target });
      } catch (e) {
        dispatch({ type: "error", message: `replay promote failed: ${rpcMessageOf(e)}` });
      }
    },
    [diffReplay, openReplayId],
  );

  const clearReplay = useCallback(() => {
    dispatch({ type: "replay/clear" });
  }, []);

  /**
   * §14.1: read every intent chain the active session has agreed to.
   */
  const listIntents = useCallback(async () => {
    const client = clientRef.current;
    const id = activeRef.current;
    if (!client || !id) return;
    try {
      const got = await client.intentList(id);
      dispatch({ type: "intent/set-list", intents: got.intents ?? [] });
    } catch (e) {
      dispatch({ type: "error", message: `intent list failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  const selectIntent = useCallback(async (intentId: string) => {
    const client = clientRef.current;
    const id = activeRef.current;
    if (!client || !id) return;
    try {
      const view = await client.intentGet(id, intentId);
      dispatch({ type: "intent/set-active", view });
    } catch (e) {
      dispatch({ type: "error", message: `intent get failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  const createIntent = useCallback(
    async (statement: string, source?: IntentSource) => {
      const client = clientRef.current;
      const id = activeRef.current;
      if (!client || !id) return;
      try {
        const got = await client.intentCreate(id, statement, source ? { source } : undefined);
        const view = await client.intentGet(id, got.intent_id);
        dispatch({ type: "intent/set-active", view });
        await listIntents();
      } catch (e) {
        dispatch({ type: "error", message: `intent create failed: ${rpcMessageOf(e)}` });
      }
    },
    [listIntents],
  );

  /**
   * §14.1 / §24.1: append a superseding version under optimistic concurrency. A 1008 is the
   * chain answering "your base is behind the head", not a transport failure — it goes to the
   * panel as a rebase hint and the chain is re-read so the user sees the real head, exactly
   * as a 1011 goes to the checkpoint gate rather than the error banner (§19).
   */
  const updateIntent = useCallback(
    async (
      intentId: string,
      statement: string,
      baseVersion: number,
      source?: IntentSource,
    ) => {
      const client = clientRef.current;
      const id = activeRef.current;
      if (!client || !id) return;
      try {
        await client.intentUpdate(id, intentId, statement, baseVersion, source ? { source } : undefined);
        const view = await client.intentGet(id, intentId);
        dispatch({ type: "intent/set-active", view });
        await listIntents();
      } catch (e) {
        if (rpcCodeOf(e) === Codes.IntentVersionStale) {
          const reason = String(
            (e as RpcError | undefined)?.message ?? "revision base is stale (1008)",
          );
          // Re-read first so the chain shows the real head, then post the hint: dispatching
          // the conflict after `set-active` keeps it visible (set-active clears it), so the
          // user sees "your base was behind v{head}" against the head they must rebase onto.
          await selectIntent(intentId);
          dispatch({ type: "intent/conflict", reason });
          return;
        }
        dispatch({ type: "error", message: `intent update failed: ${rpcMessageOf(e)}` });
      }
    },
    [listIntents, selectIntent],
  );

  const listTasks = useCallback(async () => {
    const client = clientRef.current;
    const id = activeRef.current;
    if (!client || !id) return;
    try {
      const got = await client.taskList(id);
      dispatch({ type: "task/set-list", tasks: got.tasks ?? [] });
    } catch (e) {
      dispatch({ type: "error", message: `task list failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  /**
   * §14.2 / §33: move a task. Moving into `running` runs the gate first, so a 1009 is the
   * DAG's answer (the task stays pending) and belongs to the panel — the list re-read shows
   * the unchanged status rather than flashing a failure.
   */
  const setTaskState = useCallback(
    async (taskId: string, to: TaskStatus, reason?: string) => {
      const client = clientRef.current;
      const id = activeRef.current;
      if (!client || !id) return;
      try {
        await client.taskStateSet(id, taskId, to, reason ? { reason } : undefined);
      } catch (e) {
        if (rpcCodeOf(e) !== Codes.TaskGateUnmet) {
          dispatch({ type: "error", message: `task state set failed: ${rpcMessageOf(e)}` });
        }
      }
      await listTasks();
    },
    [listTasks],
  );

  /**
   * §11 (M7 C2): read the live skill registry. Skills hang off the connection's scope, not a
   * session, so no active session is required — the panel lists them the moment it is opened.
   */
  const listSkills = useCallback(async () => {
    const client = clientRef.current;
    if (!client) return;
    try {
      const got = await client.skillList();
      dispatch({ type: "skill/set-list", skills: got.skills ?? [] });
    } catch (e) {
      dispatch({ type: "error", message: `skill list failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  const selectSkill = useCallback(async (skillId: string) => {
    const client = clientRef.current;
    if (!client) return;
    try {
      const view = await client.skillGet(skillId);
      dispatch({ type: "skill/set-active", view });
    } catch (e) {
      dispatch({ type: "error", message: `skill get failed: ${rpcMessageOf(e)}` });
    }
  }, []);

  /**
   * §11 (M7 C2): move one skill's switch. The optimistic `skill/toggle` is applied only on the
   * reply's verdict. A 1015 is the registry refusing to enable a skill whose `allowed_tools`
   * name no loaded tool — the panel's disagreement is worse than a banner here, so it re-lists
   * to show the truth instead of leaving a switch stuck where the server said it cannot go.
   */
  const toggleSkill = useCallback(
    async (skillId: string, enabled: boolean) => {
      const client = clientRef.current;
      if (!client) return;
      try {
        const got = await client.skillToggle(skillId, enabled);
        dispatch({ type: "skill/toggle", skillId, enabled: got.enabled });
      } catch (e) {
        if (rpcCodeOf(e) === Codes.SkillDenied) {
          await listSkills();
          return;
        }
        dispatch({ type: "error", message: `skill toggle failed: ${rpcMessageOf(e)}` });
      }
    },
    [listSkills],
  );

  /** §11 B4 (M7 C2): promote a plugin's durable skills, then re-read so the new rows show. */
  const installSkills = useCallback(
    async (pluginId: string) => {
      const client = clientRef.current;
      if (!client) return;
      try {
        await client.skillInstall(pluginId);
        await listSkills();
      } catch (e) {
        dispatch({ type: "error", message: `skill install failed: ${rpcMessageOf(e)}` });
      }
    },
    [listSkills],
  );

  /** §11 B4 (M7 C2): withdraw a plugin's skills, then re-read; the active body is dropped. */
  const uninstallSkills = useCallback(
    async (pluginId: string) => {
      const client = clientRef.current;
      if (!client) return;
      try {
        await client.skillUninstall(pluginId);
        dispatch({ type: "skill/clear" });
        await listSkills();
      } catch (e) {
        dispatch({ type: "error", message: `skill uninstall failed: ${rpcMessageOf(e)}` });
      }
    },
    [listSkills],
  );

  const disconnect = useCallback(() => {
    clientRef.current?.close();
    clientRef.current = null;
    dispatch({ type: "logout" });
  }, []);

  // Close the socket if the component unmounts.
  useEffect(() => () => clientRef.current?.close(), []);

  return useMemo(
    () => ({
      state,
      login,
      connect,
      disconnect,
      refresh,
      startSession,
      selectSession,
      sendText,
      respondApproval,
      releaseCheckpoint,
      clearCheckpoint,
      askWhoChanged,
      focusEvent,
      clearAttribution,
      checkGate,
      runGate,
      clearGate,
      startReplay,
      checkReplay,
      diffReplay,
      promoteReplay,
      clearReplay,
      createIntent,
      listIntents,
      selectIntent,
      updateIntent,
      listTasks,
      setTaskState,
      listSkills,
      selectSkill,
      toggleSkill,
      installSkills,
      uninstallSkills,
    }),
    [
      state,
      login,
      connect,
      disconnect,
      refresh,
      startSession,
      selectSession,
      sendText,
      respondApproval,
      releaseCheckpoint,
      clearCheckpoint,
      askWhoChanged,
      focusEvent,
      clearAttribution,
      checkGate,
      runGate,
      clearGate,
      startReplay,
      checkReplay,
      diffReplay,
      promoteReplay,
      clearReplay,
      createIntent,
      listIntents,
      selectIntent,
      updateIntent,
      listTasks,
      setTaskState,
      listSkills,
      selectSkill,
      toggleSkill,
      installSkills,
      uninstallSkills,
    ],
  );
}

export { activeEvents, openApprovals };
