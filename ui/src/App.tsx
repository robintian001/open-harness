import { useEffect, useRef, useState, type ReactNode } from "react";
import { useHarness } from "./useHarness";
import {
  activeEvents,
  attributionFocus,
  openApprovals,
  recentChanges,
  recentGateResults,
  recentPromotions,
  replayIsReadonly,
  turnActivity,
  waitingCheckpoint,
} from "./state";
import {
  ApprovalPanel,
  AttributionPanel,
  buildConversation,
  CheckpointPanel,
  ConversationPanel,
  EventStreamPanel,
  GatePanel,
  IntentTaskPanel,
  LoginPanel,
  OnboardingStrip,
  ReplayPanel,
  SessionListPanel,
  SkillsPanel,
  Tabs,
  ToolsPanel,
  type TabDef,
} from "./components";

const LS_TITLES = "harness.ui.session-titles";
const LS_HIDDEN = "harness.ui.session-hidden";

/** Read a JSON value from localStorage, tolerating absence, SSR, or bad payloads. */
function loadLocal<T>(key: string, fallback: T): T {
  try {
    if (typeof localStorage === "undefined") return fallback;
    const raw = localStorage.getItem(key);
    return raw ? (JSON.parse(raw) as T) : fallback;
  } catch {
    return fallback;
  }
}

function saveLocal(key: string, value: unknown): void {
  try {
    if (typeof localStorage === "undefined") return;
    localStorage.setItem(key, JSON.stringify(value));
  } catch {
    /* quota or private-mode failure — local titles are best-effort */
  }
}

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
  } = useHarness();
  const [draft, setDraft] = useState("");
  // The trace row a replay was asked for, kept here so the two panels can share it without
  // either one owning the selection (§34).
  const [replaySeed, setReplaySeed] = useState<string | null>(null);
  // Which Inspector tab is open. Panels stay resident across switches, so the chosen
  // view persists; the default is the timeline the old layout led with.
  const [tab, setTab] = useState("timeline");

  // Session titles and hides are local-only affordances: the §24 wire has no
  // session rename/delete method (adding one would break the 31-count sync
  // invariant), so these live in the browser and never pretend to touch the server.
  const [sessionTitles, setSessionTitles] = useState<Record<string, string>>(() =>
    loadLocal<Record<string, string>>(LS_TITLES, {}),
  );
  const [hiddenSessions, setHiddenSessions] = useState<string[]>(() =>
    loadLocal<string[]>(LS_HIDDEN, []),
  );
  const renameSession = (id: string, title: string) =>
    setSessionTitles((prev) => {
      const next = { ...prev };
      if (title) next[id] = title;
      else delete next[id];
      saveLocal(LS_TITLES, next);
      return next;
    });
  const hideSession = (id: string) =>
    setHiddenSessions((prev) => {
      const next = Array.from(new Set([...prev, id]));
      saveLocal(LS_HIDDEN, next);
      return next;
    });
  const unhideAll = () => {
    saveLocal(LS_HIDDEN, []);
    setHiddenSessions([]);
  };
  const visibleSessions = state.sessions.filter((s) => !hiddenSessions.includes(s.session_id));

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

  const events = activeEvents(state);
  const convItems = buildConversation(events);
  const changes = recentChanges(state);
  const approvals = openApprovals(state);
  const gateResults = recentGateResults(state);
  const hasSession = Boolean(state.activeSessionId);
  const liveDelta = state.activeSessionId ? state.deltas[state.activeSessionId] ?? "" : "";

  // #4 liveness: is a turn in flight, and how long has it been running? A 1s tick
  // drives a heartbeat so a busy-but-quiet agent (thinking, or a tool with no text
  // output yet) never reads as hung — the specific pain of not knowing "is it alive".
  const activity = turnActivity(state);
  const [elapsedSec, setElapsedSec] = useState(0);
  useEffect(() => {
    if (!activity.active) {
      setElapsedSec(0);
      return;
    }
    const started = Date.now();
    setElapsedSec(0);
    const id = setInterval(
      () => setElapsedSec(Math.floor((Date.now() - started) / 1000)),
      1000,
    );
    return () => clearInterval(id);
  }, [activity.active]);

  // #2: when a fresh confirmation arrives, move the Inspector to Approvals so the
  // pending card is never missed behind whatever tab was open. Fires only when the
  // undecided count rises, never when the user resolves one.
  const openCount = approvals.length;
  const prevOpen = useRef(0);
  useEffect(() => {
    if (openCount > prevOpen.current) setTab("approvals");
    prevOpen.current = openCount;
  }, [openCount]);

  // Retry re-sends the last user turn (pure client action: the wire has no session
  // "regenerate" RPC, so we replay the input through the existing send path).
  const lastUserText = [...convItems].reverse().find((it) => it.role === "user")?.text ?? "";
  const onRetry = async () => {
    if (!lastUserText) return;
    await sendText(lastUserText);
  };
  const canRetry =
    state.status === "connected" && hasSession && lastUserText.length > 0 && !waitingCheckpoint(state);

  // Every Inspector tab is shown, with an empty-state sentence naming why it is empty and
  // how to fill it — a vanished panel reads as "is this feature even built?".
  const tabs: TabDef[] = [
    {
      id: "timeline",
      label: "Timeline",
      badge: events.length,
      content: events.length ? (
        <EventStreamPanel
          events={events}
          draft={liveDelta}
          onDraftChange={setDraft}
          onSend={() => void onSend()}
          canSend={canSend}
          focusSeq={attributionFocus(state)}
          onAsk={(file, line) => {
            void askWhoChanged(file, line);
            setTab("attribution");
          }}
          onReplayFrom={(eventId) => {
            setReplaySeed(eventId);
            setTab("replay");
          }}
        />
      ) : (
        <TabEmpty>发一条消息后，这里逐条列出 turn/step/工具/事件原始流。</TabEmpty>
      ),
    },
    {
      id: "intent",
      label: "Intent / Task",
      badge: state.intent.list.length,
      content: (
        <IntentTaskPanel
          hasSession={hasSession}
          intents={state.intent.list}
          active={state.intent.active}
          conflict={state.intent.conflict}
          tasks={state.task.list}
          onCreate={(s) => void createIntent(s)}
          onList={() => void listIntents()}
          onSelect={(id) => void selectIntent(id)}
          onUpdate={(id, s, base) => void updateIntent(id, s, base)}
          onListTasks={() => void listTasks()}
          onSetTask={(id, to) => void setTaskState(id, to)}
        />
      ),
    },
    {
      id: "attribution",
      label: "Attribution",
      badge: changes.length,
      content:
        state.attribution.answer || changes.length > 0 ? (
          <AttributionPanel
            answer={state.attribution.answer}
            changes={changes}
            onFocus={(seq) => {
              focusEvent(seq);
              // The focused row lives in the Timeline tab; switching makes the jump land
              // where the highlight actually renders (they no longer share one page).
              setTab("timeline");
            }}
            onClear={() => clearAttribution()}
          />
        ) : (
          <TabEmpty>
            还没有落盘改动。起 server 时加{" "}
            <code>
              --set llm.mock_write=true --set security.approval=auto_allow
            </code>{" "}
            再发一条消息（mock 会写 attributed.md），或在对话里点工具卡的 who changed。
          </TabEmpty>
        ),
    },
    {
      id: "tools",
      label: "Tools",
      badge: state.tools.length,
      content:
        state.tools.length > 0 ? (
          <ToolsPanel tools={state.tools} />
        ) : (
          <TabEmpty>连接后自动读取本会话可用工具。</TabEmpty>
        ),
    },
    {
      id: "skills",
      label: "Skills",
      badge: state.skills.list.length,
      content: (
        <SkillsPanel
          list={state.skills.list}
          active={state.skills.active}
          invoked={state.skills.invoked}
          onList={() => void listSkills()}
          onSelect={(id) => void selectSkill(id)}
          onToggle={(id, enabled) => void toggleSkill(id, enabled)}
          onInstall={(pluginId) => void installSkills(pluginId)}
          onUninstall={(pluginId) => void uninstallSkills(pluginId)}
        />
      ),
    },
    {
      id: "gate",
      label: "Gate",
      badge: gateResults.length,
      content:
        state.gate.snapshot || gateResults.length > 0 ? (
          <GatePanel
            snapshot={state.gate.snapshot}
            results={gateResults}
            onCheck={(taskId) => void checkGate(taskId)}
            onRun={(taskId, level) => void runGate(taskId, level)}
            onClear={() => clearGate()}
          />
        ) : (
          <TabEmpty>
            门禁挂在 task 上，而 task 由 loop/子代理产生；单条对话不产 task，故此处的门禁通常为空。
          </TabEmpty>
        ),
    },
    {
      id: "replay",
      label: "Replay",
      content:
        state.replay.record || state.replay.diff || replaySeed ? (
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
        ) : (
          <TabEmpty>在 Timeline 里点某条事件的 replay from here，开一条 what-if 分支。</TabEmpty>
        ),
    },
    {
      id: "approvals",
      label: "Approvals",
      badge: approvals.length,
      content: (
        <ApprovalPanel
          // Full recent list (open first-class, resolved keep their verdict badge);
          // the badge above still counts only undecided requests.
          approvals={state.approvals.slice(-8)}
          onRespond={(id, v) => void respondApproval(id, v)}
        />
      ),
    },
    {
      id: "checkpoint",
      label: "Checkpoint",
      badge: waitingCheckpoint(state) ? 1 : 0,
      content: waitingCheckpoint(state) || state.checkpoint.history.length > 0 ? (
        <CheckpointPanel
          waiting={waitingCheckpoint(state)}
          history={state.checkpoint.history}
          onRelease={(id, next, text) => void releaseCheckpoint(id, next, text)}
          onClear={(id) => void clearCheckpoint(id)}
        />
      ) : (
        <TabEmpty>当 turn 停在检查点（发送返回 1011）时，这里给出放行/插入/停止选项。</TabEmpty>
      ),
    },
  ];

  return (
    <main className="app chat">
      <header>
        <h1>open-harness</h1>
        <span className={`status status-${state.status}`}>{state.status}</span>
        {state.status === "connected" && (
          <button className="ghost" onClick={disconnect}>
            Disconnect
          </button>
        )}
      </header>

      <OnboardingStrip
        hasToken={Boolean(state.token)}
        connected={state.status === "connected"}
        hasSession={hasSession}
      />

      {state.error && <div className="banner-error">{state.error}</div>}

      <div className="shell">
        <aside className="rail">
          <LoginPanel
            subject={state.subject}
            baseUrl={state.baseUrl}
            status={state.status}
            hasToken={Boolean(state.token)}
            onLogin={(s, u) => void login(s, u)}
            onConnect={() => void connect()}
          />
          <SessionListPanel
            sessions={visibleSessions}
            activeSessionId={state.activeSessionId}
            onSelect={(id) => selectSession(id)}
            onStart={() => void startSession()}
            titles={sessionTitles}
            onRename={renameSession}
            onHide={hideSession}
          />
          {hiddenSessions.length > 0 && (
            <p className="sessions-hidden" data-testid="sessions-hidden">
              已本地隐藏 {hiddenSessions.length} 个
              <button className="link" onClick={unhideAll}>
                全部显示
              </button>
            </p>
          )}
        </aside>

        <ConversationPanel
          items={convItems}
          liveDelta={liveDelta}
          draft={draft}
          onDraftChange={setDraft}
          onSend={() => void onSend()}
          canSend={canSend}
          hasSession={hasSession}
          waitingCheckpoint={Boolean(waitingCheckpoint(state))}
          onAsk={(file, line) => {
            void askWhoChanged(file, line);
            setTab("attribution");
          }}
          onRetry={() => void onRetry()}
          canRetry={canRetry}
          activity={activity}
          elapsedSec={elapsedSec}
        />

        <aside className="inspector-col">
          <Tabs tabs={tabs} active={tab} onSelect={setTab} />
        </aside>
      </div>
    </main>
  );
}

/** An empty-state sentence that names the trigger, so a panel never reads as missing. */
function TabEmpty(props: { children: ReactNode }) {
  return (
    <section className="panel tab-empty" data-testid="tab-empty">
      <p className="muted">{props.children}</p>
    </section>
  );
}
