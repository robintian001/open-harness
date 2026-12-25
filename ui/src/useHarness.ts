/**
 * `useHarness` — the bridge between the SPA and `@open-harness/sdk`.
 *
 * Owns a {@link HarnessClient} and a {@link fetchToken} login flow, translating
 * protocol callbacks into reducer actions. This is the only module that imports
 * the SDK, which keeps every other component a pure function of {@link AppState}
 * (and lets tests mock the SDK wholesale).
 */
import { useCallback, useEffect, useMemo, useReducer, useRef } from "react";
import { HarnessClient, fetchToken } from "@open-harness/sdk";

import {
  activeEvents,
  initialState,
  openApprovals,
  reducer,
  type AppState,
} from "./state";

export interface HarnessApi {
  state: AppState;
  login: (subject: string, baseUrl: string) => Promise<void>;
  connect: () => Promise<void>;
  disconnect: () => void;
  refresh: () => Promise<void>;
  startSession: () => Promise<void>;
  selectSession: (id?: string) => void;
  sendText: (text: string) => Promise<void>;
  respondApproval: (approvalId: string, verdict: "allow" | "deny") => Promise<void>;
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

  const sendText = useCallback(async (text: string) => {
    const client = clientRef.current;
    const id = activeRef.current;
    if (!client || !id) return;
    await client.sessionSend(id, text);
  }, []);

  const respondApproval = useCallback(async (approvalId: string, verdict: "allow" | "deny") => {
    const client = clientRef.current;
    if (!client) return;
    await client.approvalRespond(verdict, approvalId);
    dispatch({ type: "approval/resolve", approvalId, verdict });
  }, []);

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
    }),
    [state, login, connect, disconnect, refresh, startSession, selectSession, sendText, respondApproval],
  );
}

export { activeEvents, openApprovals };
