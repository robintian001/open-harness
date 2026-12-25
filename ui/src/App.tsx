import { useState } from "react";
import { useHarness } from "./useHarness";
import { activeEvents, openApprovals } from "./state";
import {
  ApprovalPanel,
  EventStreamPanel,
  LoginPanel,
  SessionListPanel,
  ToolsPanel,
} from "./components";

export default function App() {
  const { state, login, connect, disconnect, startSession, selectSession, sendText, respondApproval } =
    useHarness();
  const [draft, setDraft] = useState("");

  const onSend = async () => {
    const text = draft.trim();
    if (!text) return;
    await sendText(text);
    setDraft("");
  };

  const canSend = state.status === "connected" && Boolean(state.activeSessionId) && draft.trim().length > 0;

  return (
    <main className="app">
      <header>
        <h1>open-harness</h1>
        <span className={`status status-${state.status}`}>{state.status}</span>
        {state.status === "connected" && (
          <button className="ghost" onClick={disconnect}>
            Disconnect
          </button>
        )}
      </header>

      <div className="grid">
        <LoginPanel
          subject={state.subject}
          baseUrl={state.baseUrl}
          status={state.status}
          error={state.error}
          hasToken={Boolean(state.token)}
          onLogin={(s, u) => void login(s, u)}
          onConnect={() => void connect()}
        />
        <SessionListPanel
          sessions={state.sessions}
          activeSessionId={state.activeSessionId}
          onSelect={(id) => selectSession(id)}
          onStart={() => void startSession()}
        />
        <EventStreamPanel
          events={activeEvents(state)}
          draft={state.activeSessionId ? state.deltas[state.activeSessionId] ?? "" : ""}
          onDraftChange={setDraft}
          onSend={() => void onSend()}
          canSend={canSend}
        />
        <ToolsPanel tools={state.tools} />
        <ApprovalPanel approvals={openApprovals(state)} onRespond={(id, v) => void respondApproval(id, v)} />
      </div>
    </main>
  );
}
