import { useState } from "react";
import { useHarness } from "./useHarness";
import { activeEvents, attributionFocus, openApprovals, recentChanges, recentGateResults, recentPromotions, replayIsReadonly, waitingCheckpoint } from "./state";
import {
  ApprovalPanel,
  AttributionPanel,
  CheckpointPanel,
  EventStreamPanel,
  GatePanel,
  LoginPanel,
  ReplayPanel,
  SessionListPanel,
  ToolsPanel,
} from "./components";

export default function App() {
  const {
    state,
    login,
    connect,
    disconnect,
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
  } = useHarness();
  const [draft, setDraft] = useState("");
  // The trace row a replay was asked for, kept here so the two panels can share it without
  // either one owning the selection (§34).
  const [replaySeed, setReplaySeed] = useState<string | null>(null);

  const onSend = async () => {
    const text = draft.trim();
    if (!text) return;
    await sendText(text);
    setDraft("");
  };

  // While a gate is unanswered, sending can only return 1011, so the composer waits
  // for the release panel instead (§22.1).
  const canSend =
    state.status === "connected" &&
    Boolean(state.activeSessionId) &&
    draft.trim().length > 0 &&
    !waitingCheckpoint(state);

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
          focusSeq={attributionFocus(state)}
          onAsk={(file, line) => void askWhoChanged(file, line)}
          onReplayFrom={(eventId) => setReplaySeed(eventId)}
        />
        <ToolsPanel tools={state.tools} />
        <ApprovalPanel approvals={openApprovals(state)} onRespond={(id, v) => void respondApproval(id, v)} />
        <CheckpointPanel
          waiting={waitingCheckpoint(state)}
          history={state.checkpoint.history}
          onRelease={(id, next, text) => void releaseCheckpoint(id, next, text)}
          onClear={(id) => void clearCheckpoint(id)}
        />
        <AttributionPanel
          answer={state.attribution.answer}
          changes={recentChanges(state)}
          onFocus={(seq) => focusEvent(seq)}
          onClear={() => clearAttribution()}
        />
        <GatePanel
          snapshot={state.gate.snapshot}
          results={recentGateResults(state)}
          onCheck={(taskId) => void checkGate(taskId)}
          onRun={(taskId, level) => void runGate(taskId, level)}
          onClear={() => clearGate()}
        />
        <ReplayPanel
          record={state.replay.record}
          diff={state.replay.diff}
          promotions={recentPromotions(state)}
          readonly={replayIsReadonly(state)}
          readonlyReason={state.replay.readonlyReason}
          seed={replaySeed}
          onReplay={(fromEventId, instruction) => {
            void startReplay(fromEventId, instruction);
            setReplaySeed(null);
          }}
          onDiff={() => {
            // A running branch is still growing, so a re-diff re-reads the status too
            // rather than showing a stale trajectory pair (§34).
            void diffReplay();
            void checkReplay();
          }}
          onPromote={() => void promoteReplay()}
          onContinue={(text) => {
            const branch = state.replay.record?.branch;
            if (branch) void sendText(text, branch);
          }}
          onClear={() => {
            clearReplay();
            setReplaySeed(null);
          }}
        />
      </div>
    </main>
  );
}
