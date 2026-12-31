/**
 * Presentational panels. Each is a pure function of props derived from
 * {@link AppState}, so they render under tests with no socket. Naming stays
 * product-neutral (execution / trace / approval) rather than product-branded.
 */
import { useEffect, useRef, useState, type ReactNode } from "react";
import type {
  BranchDiff,
  BranchStep,
  GateLevel,
  IntentView,
  ReleaseNext,
  ReplayRecord,
  SessionEvent,
  SessionMeta,
  SkillSummary,
  SkillView,
  TaskStatus,
  TaskView,
  ToolDescriptor,
  VerificationRun,
} from "@open-harness/sdk";
import { rangeIsEmpty, runIsOpen } from "@open-harness/sdk";
import {
  changeFromEvent,
  checkpointFromEvent,
  gateResultFromEvent,
  type AttributionAnswer,
  type BranchPromotedRecord,
  type CheckpointHitRecord,
  type ConnectionStatus,
  type FileChangeRecord,
  type GateResultRecord,
  type GateSnapshot,
  type PendingApproval,
  type SkillInvocationRecord,
  type WaitingCheckpoint,
} from "./state";

// ---------------------------------------------------------------------------
// Chat-first product surface: conversation rendering, inspector tabs, the
// §14.1/§14.2 intent-task panel, and an onboarding strip. All still pure
// functions of props derived from AppState, so they render under tests.
// ---------------------------------------------------------------------------

/** Pull the plain text out of a wire `Content` (`{type:"text",text}`) or a bare string. */
function contentText(content: unknown): string {
  if (typeof content === "string") return content;
  if (content && typeof content === "object") {
    const c = content as { text?: unknown };
    if (typeof c.text === "string") return c.text;
  }
  return "";
}

/** Read one payload field, which may sit under `data` or on the envelope (§17). */
function eventField(e: SessionEvent, key: string): unknown {
  const data = (e.data ?? {}) as Record<string, unknown>;
  return data[key] ?? (e as unknown as Record<string, unknown>)[key];
}

// ---------------------------------------------------------------------------
// A tiny, dependency-free Markdown renderer for assistant bubbles. It builds
// React elements from parsed tokens (never raw HTML / dangerouslySetInnerHTML),
// so untrusted model output cannot inject markup; links are restricted to
// http/https/mailto so `javascript:` URLs are dropped. Supports the subset the
// models actually emit: fenced code, inline code, bold/italic, links, ATX
// headings, and ordered/unordered lists.
// ---------------------------------------------------------------------------

const MD_INLINE =
  /(`[^`]+`)|(\*\*[^*]+\*\*)|(\*[^*\n]+\*)|(\[([^\]]+)\]\(([^)\s]+)\))/g;

/** Inline pass: code, bold, italic, links. Returns keyed nodes; plain text stays raw. */
function parseInline(text: string, keyBase: string): ReactNode[] {
  const nodes: ReactNode[] = [];
  const re = new RegExp(MD_INLINE.source, "g");
  let last = 0;
  let k = 0;
  let m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) {
    if (m.index > last) nodes.push(text.slice(last, m.index));
    const tok = m[0];
    if (tok.startsWith("`")) {
      nodes.push(
        <code key={`${keyBase}-c${k++}`} className="md-inline-code">
          {tok.slice(1, -1)}
        </code>,
      );
    } else if (tok.startsWith("**")) {
      nodes.push(<strong key={`${keyBase}-b${k++}`}>{parseInline(tok.slice(2, -2), `${keyBase}-b${k}`)}</strong>);
    } else if (tok.startsWith("[")) {
      // Group 4 is the whole `[label](url)` token; the label and url are groups 5 and 6.
      const label = m[5] ?? "";
      const url = m[6] ?? "";
      if (/^(https?:|mailto:)/i.test(url)) {
        nodes.push(
          <a key={`${keyBase}-l${k++}`} href={url} target="_blank" rel="noopener noreferrer">
            {parseInline(label, `${keyBase}-l${k}`)}
          </a>,
        );
      } else {
        nodes.push(...parseInline(label, `${keyBase}-ln${k++}`));
      }
    } else {
      nodes.push(<em key={`${keyBase}-i${k++}`}>{parseInline(tok.slice(1, -1), `${keyBase}-i${k}`)}</em>);
    }
    last = re.lastIndex;
  }
  if (last < text.length) nodes.push(text.slice(last));
  return nodes;
}

/** Block pass: fenced code, headings, lists, paragraphs. */
export function renderMarkdown(text: string): ReactNode[] {
  const lines = text.replace(/\r\n?/g, "\n").split("\n");
  const out: ReactNode[] = [];
  let i = 0;
  let key = 0;
  while (i < lines.length) {
    const line = lines[i];
    if (/^\s*```/.test(line)) {
      const buf: string[] = [];
      i += 1;
      while (i < lines.length && !/^\s*```/.test(lines[i])) {
        buf.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1; // consume a closing fence when present
      out.push(
        <pre key={`mk${key++}`} className="md-code">
          <code>{buf.join("\n")}</code>
        </pre>,
      );
      continue;
    }
    const heading = line.match(/^(#{1,6})\s+(.*)$/);
    if (heading) {
      const level = heading[1].length;
      const content = parseInline(heading[2], `mh${key}`);
      if (level <= 1) out.push(<h3 key={`mh${key++}`} className="md-heading">{content}</h3>);
      else if (level === 2) out.push(<h4 key={`mh${key++}`} className="md-heading">{content}</h4>);
      else out.push(<h5 key={`mh${key++}`} className="md-heading">{content}</h5>);
      i += 1;
      continue;
    }
    if (/^\s*[-*]\s+/.test(line)) {
      const items: ReactNode[] = [];
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {
        items.push(<li key={items.length}>{parseInline(lines[i].replace(/^\s*[-*]\s+/, ""), `mu${key}-${items.length}`)}</li>);
        i += 1;
      }
      out.push(<ul key={`mu${key++}`} className="md-list">{items}</ul>);
      continue;
    }
    if (/^\s*\d+\.\s+/.test(line)) {
      const items: ReactNode[] = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(<li key={items.length}>{parseInline(lines[i].replace(/^\s*\d+\.\s+/, ""), `mo${key}-${items.length}`)}</li>);
        i += 1;
      }
      out.push(<ol key={`mo${key++}`} className="md-list">{items}</ol>);
      continue;
    }
    if (line.trim() === "") {
      i += 1;
      continue;
    }
    const para: string[] = [line];
    i += 1;
    while (
      i < lines.length &&
      lines[i].trim() !== "" &&
      !/^\s*```/.test(lines[i]) &&
      !/^(#{1,6})\s+/.test(lines[i]) &&
      !/^\s*[-*]\s+/.test(lines[i]) &&
      !/^\s*\d+\.\s+/.test(lines[i])
    ) {
      para.push(lines[i]);
      i += 1;
    }
    out.push(<p key={`mp${key++}`} className="md-p">{parseInline(para.join("\n"), `mp${key}`)}</p>);
  }
  return out;
}

/** Markdown body for a single assistant message. */
export function Markdown({ text }: { text: string }) {
  return <>{renderMarkdown(text)}</>;
}

interface ToolView {
  name: string;
  args: string;
  status?: string;
  output?: string;
  durationMs?: number;
}

interface ConvItem {
  key: string;
  seq: number;
  role: "user" | "assistant" | "tool";
  text?: string;
  tool?: ToolView;
  change?: { file: string; line: number };
}

/**
 * Fold the raw event stream into a readable conversation: user/assistant turns as
 * bubbles, tool calls as cards (merged with their result), and file writes as an
 * attribution affordance. Turn/step/request noise stays in the Timeline tab.
 */
export function buildConversation(events: SessionEvent[]): ConvItem[] {
  const items: ConvItem[] = [];
  const toolIndex = new Map<string, number>();
  for (const e of events) {
    if (e.kind === "user/message@1") {
      const text = contentText(eventField(e, "content"));
      if (text) items.push({ key: `u-${e.seq}`, seq: e.seq, role: "user", text });
    } else if (e.kind === "assistant/message@1") {
      const text = contentText(eventField(e, "content"));
      if (text) items.push({ key: `a-${e.seq}`, seq: e.seq, role: "assistant", text });
    } else if (e.kind === "tool/call@1") {
      const id = String(eventField(e, "tool_call_id") ?? e.seq);
      const raw = eventField(e, "arguments");
      let args = "";
      try {
        args = typeof raw === "string" ? raw : JSON.stringify(raw ?? {});
      } catch {
        args = String(raw ?? "");
      }
      toolIndex.set(id, items.length);
      items.push({
        key: `t-${id}`,
        seq: e.seq,
        role: "tool",
        tool: { name: String(eventField(e, "tool_name") ?? "tool"), args },
      });
    } else if (e.kind === "tool/result@1") {
      const id = String(eventField(e, "tool_call_id") ?? "");
      const idx = toolIndex.get(id);
      if (idx !== undefined && items[idx]?.tool) {
        const status = eventField(e, "status");
        const output = contentText(eventField(e, "output"));
        const duration = eventField(e, "duration_ms");
        items[idx].tool = {
          ...items[idx].tool!,
          status: typeof status === "string" ? status : undefined,
          output: output || undefined,
          durationMs: typeof duration === "number" ? duration : undefined,
        };
      }
    } else {
      const change = changeFromEvent(e);
      if (change) {
        items.push({
          key: `c-${change.seq}`,
          seq: change.seq,
          role: "assistant",
          change: { file: change.file, line: change.newRange.start },
        });
      }
    }
  }
  return items;
}

function toolTone(status?: string): "passed" | "failed" | "open" {
  if (status === "success" || status === "ok" || status === "done") return "passed";
  if (status === "error" || status === "failed" || status === "denied") return "failed";
  return "open";
}

function ToolCard(props: { tool: ToolView }) {
  const [open, setOpen] = useState(false);
  const t = props.tool;
  const tone = toolTone(t.status);
  return (
    <div className={`tool-card tool-${tone}`} data-testid="tool-card">
      <button className="tool-head" onClick={() => setOpen((v) => !v)}>
        <span className="muted">tool</span> <code>{t.name}</code>
        {t.status && <span className={`tool-status tool-${tone}`}>{t.status}</span>}
        {t.durationMs !== undefined && <span className="muted">{t.durationMs}ms</span>}
        <span className="tool-toggle">{open ? "\u25be" : "\u25b8"}</span>
      </button>
      {open && (
        <div className="tool-body">
          {t.args && (
            <>
              <span className="muted">args</span>
              <pre>{t.args}</pre>
            </>
          )}
          {t.output && (
            <>
              <span className="muted">output</span>
              <pre>{t.output.slice(0, 2000)}</pre>
            </>
          )}
        </div>
      )}
    </div>
  );
}

/**
 * A per-message clipboard affordance. Pure client action (no RPC); in jsdom or an
 * insecure context `navigator.clipboard` may be absent, so it flips the label
 * optimistically and swallows the write failure rather than throwing.
 */
function CopyButton({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);
  if (!text) return null;
  return (
    <button
      className="link copy-btn"
      data-testid="copy-msg"
      onClick={() => {
        try {
          void navigator.clipboard?.writeText(text);
        } catch {
          /* clipboard unavailable (jsdom / insecure context) — still flip the label */
        }
        setCopied(true);
        setTimeout(() => setCopied(false), 1500);
      }}
    >
      {copied ? "已复制" : "复制"}
    </button>
  );
}

/**
 * The center column: the conversation. Renders the user's own message text (the old
 * trace hid it), assistant replies as Markdown, tool cards, and file writes with a
 * "who changed" affordance that drives §32 attribution.
 */
export function ConversationPanel(props: {
  items: ConvItem[];
  liveDelta: string;
  draft: string;
  onDraftChange: (v: string) => void;
  onSend: () => void;
  canSend: boolean;
  hasSession: boolean;
  waitingCheckpoint: boolean;
  onAsk: (file: string, line: number) => void;
  /** Re-send the last user turn (pure client action, no new RPC). */
  onRetry?: () => void;
  canRetry?: boolean;
  /** Liveness for an in-flight turn: whether it is active and what the loop is doing. */
  activity?: { active: boolean; label: string };
  /** Whole seconds the current turn has been in flight (ticks while active). */
  elapsedSec?: number;
}) {
  const empty = props.items.length === 0 && !props.liveDelta && !props.activity?.active;
  const scrollRef = useRef<HTMLDivElement>(null);
  const [pinned, setPinned] = useState(true);
  // Follow new output to the bottom unless the user scrolled up to read history (§5.4).
  useEffect(() => {
    const el = scrollRef.current;
    if (el && pinned) el.scrollTop = el.scrollHeight;
  }, [props.items.length, props.liveDelta, pinned, props.activity?.active]);
  const onScroll = () => {
    const el = scrollRef.current;
    if (!el) return;
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    setPinned(atBottom);
  };
  const scrollToBottom = () => {
    const el = scrollRef.current;
    if (el) {
      el.scrollTop = el.scrollHeight;
      setPinned(true);
    }
  };
  return (
    <section className="panel conversation" aria-label="conversation">
      <h2>Conversation</h2>
      <div className="conv-scroll" ref={scrollRef} onScroll={onScroll}>
        {empty && (
          <p className="muted" data-testid="conv-empty">
            {props.hasSession
              ? "还没有消息 — 在下方输入并发送，agent 的回复与工具调用会出现在这里。"
              : "先在左侧 New session 建一个会话，然后在这里发消息。"}
          </p>
        )}
        {props.items.map((it) => {
          if (it.role === "tool" && it.tool) return <ToolCard key={it.key} tool={it.tool} />;
          if (it.change) {
            return (
              <div key={it.key} className="conv-change" data-testid="conv-change">
                <code>
                  {it.change.file}:{it.change.line}
                </code>{" "}
                <span className="muted">改动已记录</span>{" "}
                <button
                  className="link"
                  data-testid="who-changed"
                  onClick={() => props.onAsk(it.change!.file, it.change!.line)}
                >
                  who changed
                </button>
              </div>
            );
          }
          return (
            <div key={it.key} className={`bubble ${it.role}`} data-testid={`bubble-${it.role}`}>
              <div className="bubble-head">
                <span className="bubble-role">{it.role === "user" ? "你" : "agent"}</span>
                <CopyButton text={it.text ?? ""} />
              </div>
              <div className="bubble-text">
                {it.role === "assistant" ? <Markdown text={it.text ?? ""} /> : it.text}
              </div>
            </div>
          );
        })}
        {props.liveDelta && (
          <div className="bubble assistant live" data-testid="bubble-live">
            <span className="bubble-role">agent</span>
            <div className="bubble-text">
              <Markdown text={props.liveDelta} />
              <span className="typing-caret" aria-hidden="true" />
            </div>
          </div>
        )}
        {props.activity?.active && (
          <div className="conv-working" data-testid="conv-working">
            <span className="working-dot" aria-hidden="true" />
            <span className="working-label">{props.activity.label}</span>
            {typeof props.elapsedSec === "number" && (
              <span className="working-elapsed" data-testid="working-elapsed">
                {props.elapsedSec}s
              </span>
            )}
          </div>
        )}
      </div>
      {props.waitingCheckpoint && (
        <p className="conv-waiting" data-testid="conv-waiting">
          turn 停在检查点上，发送会返回 1011 — 请在右侧 Inspector 的 Checkpoint 标签放行。
        </p>
      )}
      {!pinned && (
        <button className="jump-bottom" data-testid="jump-bottom" onClick={scrollToBottom}>
          ↓ 回到底部
        </button>
      )}
      <div className="row composer">
        <textarea
          value={props.draft}
          onChange={(e) => props.onDraftChange(e.target.value)}
          placeholder={props.hasSession ? "给 agent 发消息…（Enter 发送，Shift+Enter 换行）" : "先新建会话"}
          aria-label="compose"
          rows={2}
          onKeyDown={(e) => {
            // Enter sends; Shift+Enter makes a newline; Cmd/Ctrl+Enter also sends.
            if (e.key === "Enter" && (e.metaKey || e.ctrlKey || !e.shiftKey)) {
              e.preventDefault();
              if (props.canSend) props.onSend();
            }
          }}
        />
        {props.onRetry && (
          <button onClick={props.onRetry} disabled={!props.canRetry} title="重发上一条消息">
            重试
          </button>
        )}
        <button onClick={props.onSend} disabled={!props.canSend}>
          Send
        </button>
      </div>
    </section>
  );
}

export interface TabDef {
  id: string;
  label: string;
  badge?: number;
  content: ReactNode;
}

/** The right column: a tab strip that keeps every panel resident (no vanishing panels). */
export function Tabs(props: { tabs: TabDef[]; active: string; onSelect: (id: string) => void }) {
  const current = props.tabs.find((t) => t.id === props.active) ?? props.tabs[0];
  return (
    <div className="inspector">
      <div className="inspector-tabs" role="tablist">
        {props.tabs.map((t) => (
          <button
            key={t.id}
            role="tab"
            aria-selected={t.id === current?.id}
            className={`inspector-tab${t.id === current?.id ? " active" : ""}`}
            onClick={() => props.onSelect(t.id)}
          >
            {t.label}
            {t.badge ? <span className="tab-badge">{t.badge}</span> : null}
          </button>
        ))}
      </div>
      <div className="inspector-body">{current?.content}</div>
    </div>
  );
}

/**
 * §14.1 / §14.2 orchestration surface. Intent chains are fully editable over the
 * wire (create/list/get/update); tasks are read + `state/set` only, since there is
 * deliberately no `task/create` over RPC (§24.1). A 1008 stale-base refusal renders
 * as a rebase hint, not a red banner.
 */
export function IntentTaskPanel(props: {
  hasSession: boolean;
  intents: IntentView[];
  active: IntentView | null;
  conflict?: string | null;
  tasks: TaskView[];
  onCreate: (statement: string) => void;
  onList: () => void;
  onSelect: (intentId: string) => void;
  onUpdate: (intentId: string, statement: string, base: number) => void;
  onListTasks: () => void;
  onSetTask: (taskId: string, to: TaskStatus) => void;
}) {
  const [newStmt, setNewStmt] = useState("");
  const [reviseStmt, setReviseStmt] = useState("");
  const head = props.active?.head ?? null;
  const canRevise = Boolean(head !== null && reviseStmt.trim());
  if (!props.hasSession) {
    return (
      <section className="panel intent-task" aria-label="intent-task">
        <h2>Intent / Task</h2>
        <p className="muted">先选一个会话。</p>
      </section>
    );
  }
  return (
    <section className="panel intent-task" aria-label="intent-task">
      <h2>Intent / Task</h2>
      <div className="row">
        <button onClick={props.onList}>Refresh intents</button>
        <button className="ghost" onClick={props.onListTasks}>
          Refresh tasks
        </button>
      </div>
      {props.conflict && (
        <p className="intent-conflict" data-testid="intent-conflict">
          <code>{props.conflict}</code>
        </p>
      )}
      <ul className="intent-list">
        {props.intents.map((iv) => (
          <li key={iv.intent_id}>
            <button
              className={props.active?.intent_id === iv.intent_id ? "active" : ""}
              onClick={() => props.onSelect(iv.intent_id)}
            >
              {shortId(iv.intent_id)} · head v{iv.head ?? "—"} · {iv.revisions.length} rev
            </button>
          </li>
        ))}
        {props.intents.length === 0 && <li className="muted">no intents yet</li>}
      </ul>
      {props.active && (
        <ol className="intent-chain" data-testid="intent-chain">
          {props.active.revisions.map((r) => (
            <li key={r.version}>
              <code>v{r.version}</code>{" "}
              <span>{r.statement}</span>{" "}
              <span className="muted">
                {r.source}
                {r.supersedes !== null ? ` \u2190 v${r.supersedes}` : ""}
              </span>
            </li>
          ))}
        </ol>
      )}
      <div className="row">
        <input
          value={newStmt}
          onChange={(e) => setNewStmt(e.target.value)}
          placeholder="新意图（intent/create）"
          aria-label="new-intent"
        />
        <button
          onClick={() => {
            const s = newStmt.trim();
            if (!s) return;
            props.onCreate(s);
            setNewStmt("");
          }}
        >
          Create
        </button>
      </div>
      {props.active && head !== null && (
        <div className="row">
          <input
            value={reviseStmt}
            onChange={(e) => setReviseStmt(e.target.value)}
            placeholder={`修订 v${head} → 新版本`}
            aria-label="revise-intent"
          />
          <button
            disabled={!canRevise}
            onClick={() => {
              const s = reviseStmt.trim();
              if (!s || head === null) return;
              props.onUpdate(props.active!.intent_id, s, head);
              setReviseStmt("");
            }}
          >
            Revise
          </button>
          <button
            className="ghost"
            onClick={() => props.onUpdate(props.active!.intent_id, reviseStmt.trim() || "（旧基试验）", Math.max(1, head - 1))}
            data-testid="stale-revise"
            title="故意用落后基触发 1008"
          >
            试 1008
          </button>
        </div>
      )}
      <h3>Tasks</h3>
      <ul className="task-list">
        {props.tasks.map((t) => (
          <li key={t.task_id}>
            <code>{shortId(t.task_id)}</code> {t.title}{" "}
            <span className={`task-status task-${t.status}`}>{t.status}</span>{" "}
            <button onClick={() => props.onSetTask(t.task_id, "running")}>→ running</button>
            <button className="ghost" onClick={() => props.onSetTask(t.task_id, "done")}>
              → done
            </button>
          </li>
        ))}
        {props.tasks.length === 0 && (
          <li className="muted">no tasks（task 由 loop/子代理产生，RPC 无 task/create）</li>
        )}
      </ul>
    </section>
  );
}

/** A one-line "what do I do first" strip, shown until the user reaches a session. */
export function OnboardingStrip(props: {
  hasToken: boolean;
  connected: boolean;
  hasSession: boolean;
}) {
  if (props.connected && props.hasSession) return null;
  const steps: { label: string; done: boolean }[] = [
    { label: "填 Server URL（默认本机，走代理）", done: true },
    { label: "Fetch token", done: props.hasToken },
    { label: "Connect", done: props.connected },
    { label: "New session", done: props.hasSession },
    { label: "发消息 / 看事件", done: false },
  ];
  return (
    <div className="onboarding" role="note" data-testid="onboarding">
      {steps.map((s, i) => (
        <span key={i} className={`ob-step${s.done ? " done" : ""}`}>
          <span className="ob-num">{i + 1}</span> {s.label}
        </span>
      ))}
    </div>
  );
}

export function LoginPanel(props: {
  subject: string;
  baseUrl: string;
  status: ConnectionStatus;
  error?: string;
  hasToken: boolean;
  onLogin: (subject: string, baseUrl: string) => void;
  onConnect: () => void;
}) {
  const [subject, setSubject] = useState(props.subject);
  const [baseUrl, setBaseUrl] = useState(props.baseUrl);
  const busy = props.status === "connecting";
  return (
    <section className="panel login" aria-label="login">
      <h2>Sign in</h2>
      <label>
        Subject / tenant
        <input value={subject} onChange={(e) => setSubject(e.target.value)} />
      </label>
      <label>
        Server URL
        <input value={baseUrl} onChange={(e) => setBaseUrl(e.target.value)} />
      </label>
      <div className="row">
        <button onClick={() => props.onLogin(subject, baseUrl)}>Fetch token</button>
        <button onClick={props.onConnect} disabled={busy}>
          {busy ? "Connecting…" : "Connect"}
        </button>
      </div>
      <p data-testid="login-status">
        {props.hasToken ? "Token acquired" : "No token yet"} · {props.status}
      </p>
      {props.error && <p className="error">{props.error}</p>}
    </section>
  );
}

export function SessionListPanel(props: {
  sessions: SessionMeta[];
  activeSessionId?: string;
  onSelect: (id: string) => void;
  onStart: () => void;
  /** Local display titles (the wire has no session rename, so these stay client-side). */
  titles?: Record<string, string>;
  onRename?: (id: string, title: string) => void;
  onHide?: (id: string) => void;
}) {
  const [editing, setEditing] = useState<string | null>(null);
  const [editValue, setEditValue] = useState("");
  const commit = (id: string) => {
    props.onRename?.(id, editValue.trim());
    setEditing(null);
  };
  return (
    <section className="panel sessions" aria-label="sessions">
      <h2>Sessions</h2>
      <button onClick={props.onStart}>New session</button>
      <ul>
        {props.sessions.map((s) => {
          const title = props.titles?.[s.session_id];
          const shown = title || shortSessionId(s.session_id);
          if (editing === s.session_id) {
            return (
              <li key={s.session_id} className="session-edit">
                <input
                  autoFocus
                  value={editValue}
                  aria-label="rename session"
                  onChange={(e) => setEditValue(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") commit(s.session_id);
                    if (e.key === "Escape") setEditing(null);
                  }}
                  onBlur={() => commit(s.session_id)}
                />
              </li>
            );
          }
          return (
            <li key={s.session_id} className="session-row">
              <button
                className={`session-pick${s.session_id === props.activeSessionId ? " active" : ""}`}
                onClick={() => props.onSelect(s.session_id)}
                title={s.session_id}
                data-testid="session-pick"
              >
                {shown}
              </button>
              {props.onRename && (
                <button
                  className="link session-act"
                  aria-label="rename session"
                  onClick={() => {
                    setEditing(s.session_id);
                    setEditValue(title ?? "");
                  }}
                >
                  ✎
                </button>
              )}
              {props.onHide && (
                <button
                  className="link session-act"
                  aria-label="hide session"
                  title="本地隐藏（服务端仍保留）"
                  onClick={() => props.onHide?.(s.session_id)}
                >
                  ×
                </button>
              )}
            </li>
          );
        })}
        {props.sessions.length === 0 && <li className="muted">none</li>}
      </ul>
    </section>
  );
}

/** Trim the `ses_` prefix and show just enough of the id to tell sessions apart. */
function shortSessionId(id: string): string {
  const bare = id.replace(/^ses_/, "");
  return bare.slice(0, 8) || id;
}

export function EventStreamPanel(props: {
  events: SessionEvent[];
  draft: string;
  onDraftChange: (v: string) => void;
  onSend: () => void;
  canSend: boolean;
  /** The trace row a completed attribution jump pointed at (§19). */
  focusSeq?: number | null;
  /** Ask the server who owns the first line this change wrote (§32). */
  onAsk?: (file: string, line: number) => void;
  /** §34: fork a what-if from this event. */
  onReplayFrom?: (eventId: string) => void;
}) {
  return (
    <section className="panel events" aria-label="event-stream">
      <h2>Execution trace</h2>
      <ol className="event-list">
        {props.events.map((e, i) => {
          const change = changeFromEvent(e);
          return (
            <li
              key={`${e.seq}-${i}`}
              className={props.focusSeq === e.seq ? "focus" : undefined}
              data-testid={`event-${e.seq}`}
            >
              <code>{String(e.kind)}</code>{" "}
              {(() => {
                const hit = checkpointFromEvent(e);
                return hit ? <span className={`ckpt-badge ckpt-${hit.transition}`}>{hit.transition}</span> : null;
              })()}{" "}
              {(() => {
                const gate = gateResultFromEvent(e);
                return gate ? (
                  <span className={`gate-badge gate-${gate.verdict}`}>
                    {gate.level} {gate.verdict}
                  </span>
                ) : null;
              })()}{" "}
              <span className="muted">{describeEvent(e)}</span>
              {change && props.onAsk && (
                <button
                  className="link"
                  data-testid="who-changed"
                  onClick={() => props.onAsk!(change.file, change.newRange.start)}
                >
                  who changed {change.file}:{change.newRange.start}
                </button>
              )}
              {props.onReplayFrom && typeof e.event_id === "string" && (
                <button
                  className="link"
                  data-testid={`replay-from-${e.seq}`}
                  onClick={() => props.onReplayFrom!(e.event_id as string)}
                >
                  replay from here
                </button>
              )}
            </li>
          );
        })}
        {props.events.length === 0 && <li className="muted">no events yet</li>}
      </ol>
      {props.draft && (
        <pre data-testid="assistant-delta" className="delta">
          {props.draft}
        </pre>
      )}
      <div className="row">
        <input
          value={props.draft}
          onChange={(e) => props.onDraftChange(e.target.value)}
          placeholder="message"
          aria-label="compose"
        />
        <button onClick={props.onSend} disabled={!props.canSend}>
          Send
        </button>
      </div>
    </section>
  );
}

export function ToolsPanel(props: { tools: ToolDescriptor[] }) {
  return (
    <section className="panel tools" aria-label="tools">
      <h2>Tools</h2>
      <ul>
        {props.tools.map((t) => (
          <li key={t.name}>
            <strong>{t.name}</strong> — {t.description}
          </li>
        ))}
        {props.tools.length === 0 && <li className="muted">none advertised</li>}
      </ul>
    </section>
  );
}

export function ApprovalPanel(props: {
  approvals: PendingApproval[];
  onRespond: (approvalId: string, verdict: "allow" | "deny") => void;
}) {
  const open = props.approvals.filter((a) => !a.resolved);
  const [now, setNow] = useState(() => Date.now());
  // Tick once a second only while something is pending, so the deadline countdown
  // stays honest without spinning a timer on an idle panel.
  useEffect(() => {
    if (open.length === 0) return;
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, [open.length]);
  return (
    <section className="panel approvals" aria-label="approvals">
      <h2>Approvals</h2>
      {props.approvals.length === 0 ? (
        <p className="muted" data-testid="approval-empty">
          没有待审批项。当 agent 调用需要确认的工具（如 fs.write / bash）、且 server 未开{" "}
          <code>--set security.approval=auto_allow</code> 时，会在这里弹出等待你放行。
        </p>
      ) : (
        <ul className="approval-list">
          {props.approvals.map((a) => {
            const secs =
              a.deadline != null && !a.resolved
                ? Math.max(0, Math.round((a.deadline - now) / 1000))
                : null;
            const tone = a.resolved === "allow" ? "passed" : a.resolved === "deny" ? "failed" : "open";
            return (
              <li
                key={a.approvalId}
                className={`approval-card approval-${tone}`}
                data-testid="approval-card"
              >
                <div className="approval-main">
                  <div className="approval-top">
                    <code className="approval-tool">{a.tool ?? a.approvalId}</code>
                    {a.policy && <span className="approval-policy">{a.policy}</span>}
                  </div>
                  {a.reason && <p className="approval-reason">{a.reason}</p>}
                  {secs !== null && (
                    <span
                      className={`approval-countdown${secs <= 10 ? " urgent" : ""}`}
                      data-testid="approval-countdown"
                    >
                      剩 {secs}s 后自动拒绝
                    </span>
                  )}
                </div>
                {a.resolved ? (
                  <span className={`approval-verdict approval-${tone}`} data-testid="approval-verdict">
                    {a.resolved}
                  </span>
                ) : (
                  <span className="row approval-actions">
                    <button
                      className="btn-allow"
                      onClick={() => props.onRespond(a.approvalId, "allow")}
                    >
                      Allow
                    </button>
                    <button
                      className="btn-deny"
                      onClick={() => props.onRespond(a.approvalId, "deny")}
                    >
                      Deny
                    </button>
                  </span>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}

/** A short human label for an event's data payload, for the trace list. */
function describeEvent(e: SessionEvent): string {
  const data = (e.data ?? {}) as Record<string, unknown>;
  const text = data["text"] ?? data["content"] ?? data["reason"] ?? "";
  if (typeof text === "string" && text.length > 0) return text.slice(0, 120);
  // A checkpoint row carries no text (§17.3 payload), so name the anchor it guards
  // instead of leaving the trace line blank.
  const hit = checkpointFromEvent(e);
  if (hit) return `checkpoint ${shortId(hit.checkpointId)} @ ${shortId(hit.atEventId)}`;
  // §33: a gate row has no text either; the run it closes and how much it cost do.
  const gate = gateResultFromEvent(e);
  if (gate) {
    const suffix = gate.failureCount > 0 ? `, ${gate.failureCount} failure${gate.failureCount === 1 ? "" : "s"}` : "";
    return `verification ${shortId(gate.verificationId)} in ${gate.durationMs}ms${suffix}`;
  }
  return "";
}

function shortId(id: string | undefined): string {
  if (!id) return "—";
  const bare = id.replace(/^(ckpt|ses|chg|tsk|ver|rpl|skill|plug)_/, "");
  return bare.length > 8 ? bare.slice(0, 8) : bare;
}

/** §32: `1–4`, or `＋3` for the empty insertion marker, which has no lines of its own. */
function rangeLabel(r: FileChangeRecord["newRange"]): string {
  return rangeIsEmpty(r) ? `＋${r.start}` : `${r.start}–${r.end}`;
}

/**
 * The §22.1 gate panel: while a turn is parked, `session/send` is refused with 1011,
 * so this is the only way forward — continue, insert one instruction, or stop.
 * Rendered only when there is a gate waiting, so it never sits idle in the layout.
 */
export function CheckpointPanel(props: {
  waiting: WaitingCheckpoint | null;
  history: CheckpointHitRecord[];
  onRelease: (checkpointId: string, next: ReleaseNext, text?: string) => void;
  onClear: (checkpointId: string) => void;
}) {
  const [insertText, setInsertText] = useState("");
  const { waiting } = props;
  if (!waiting) return null;
  const id = waiting.checkpointId;
  return (
    <section className="panel checkpoint" aria-label="checkpoint">
      <h2>Awaiting release</h2>
      <p className="muted" data-testid="checkpoint-target">
        Checkpoint {shortId(id)}
        {waiting.atEventId ? ` after event ${shortId(waiting.atEventId)}` : ""} — further sends
        return 1011 until you answer.
      </p>
      <div className="row">
        <button onClick={() => props.onRelease(id, "continue")}>Continue</button>
        <button onClick={() => props.onRelease(id, "stop")}>Stop</button>
        <button className="ghost" onClick={() => props.onClear(id)}>
          Clear gate
        </button>
      </div>
      <div className="row">
        <label htmlFor="ckpt-insert">Insert an instruction</label>
        <input
          id="ckpt-insert"
          value={insertText}
          onChange={(e) => setInsertText(e.target.value)}
          placeholder="extra instruction for this turn"
        />
        <button
          onClick={() => {
            const text = insertText.trim();
            if (!text) return;
            props.onRelease(id, "insert", text);
            setInsertText("");
          }}
        >
          Insert &amp; continue
        </button>
      </div>
      {props.history.length > 0 && (
        <ul className="ckpt-history">
          {props.history.slice(-5).map((h) => (
            <li key={`${h.seq}-${h.checkpointId}-${h.transition}`}>
              <code>{h.transition}</code>{" "}
              <span className="muted">
                {shortId(h.checkpointId)}
                {h.next ? ` → ${h.next}` : ""}
                {h.actor ? ` by ${shortId(h.actor)}` : ""}
              </span>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

/**
 * §11 (M7 C2): the skills surface. The live registry is what the running loop can actually
 * inject, so the list is authoritative (§24.1 `skill/list`), the switch adjudicates a skill's
 * own authority (`skill/toggle`, a 1015 re-lists the truth), and the body preview is `skill/get`.
 * Install/uninstall drive the A2 seam — a plugin's skills are recorded durably, then promoted or
 * withdrawn here. The invoked strip is stream truth (`skill/invoked@1`): a row proves the loop ran
 * that skill, so it lights up without a round trip. Skills hang off the connection's scope, not a
 * session, so this panel works with no session open.
 */
export function SkillsPanel(props: {
  list: SkillSummary[];
  active: SkillView | null;
  invoked: SkillInvocationRecord[];
  onList: () => void;
  onSelect: (skillId: string) => void;
  onToggle: (skillId: string, enabled: boolean) => void;
  onInstall: (pluginId: string) => void;
  onUninstall: (pluginId: string) => void;
}) {
  const [pluginRef, setPluginRef] = useState("");
  const ref = pluginRef.trim();
  const recent = props.invoked.slice(-8).reverse();
  return (
    <section className="panel skills" aria-label="skills">
      <div className="row skills-head">
        <h2>Skills</h2>
        <button className="ghost" onClick={props.onList} data-testid="skills-refresh">
          Refresh
        </button>
      </div>
      <div className="row skills-install">
        <input
          value={pluginRef}
          onChange={(e) => setPluginRef(e.target.value)}
          placeholder="plugin id to install/uninstall"
          aria-label="skill-plugin-ref"
        />
        <button
          disabled={!ref}
          onClick={() => {
            if (!ref) return;
            props.onInstall(ref);
          }}
          data-testid="skill-install"
        >
          Install
        </button>
        <button
          className="ghost"
          disabled={!ref}
          onClick={() => {
            if (!ref) return;
            props.onUninstall(ref);
          }}
          data-testid="skill-uninstall"
        >
          Uninstall
        </button>
      </div>
      {props.list.length === 0 ? (
        <p className="muted" data-testid="skills-empty">
          未发现技能。文件系统技能需落在已配置的 skills 根目录；插件技能需先经{" "}
          <code>skill/install</code> 从持久队列提升到实时注册表。
        </p>
      ) : (
        <ul className="skill-list">
          {props.list.map((s) => (
            <li key={s.id} className="skill-row" data-testid="skill-row">
              <button
                className="skill-name"
                onClick={() => props.onSelect(s.id)}
                data-testid="skill-select"
              >
                <strong>{s.name}</strong>
                <span className={`skill-source skill-source-${s.source.kind}`}>
                  {s.source.kind}
                </span>
              </button>
              {s.description && <p className="muted skill-desc">{s.description}</p>}
              <label className="skill-toggle">
                <input
                  type="checkbox"
                  checked={s.enabled}
                  onChange={(e) => props.onToggle(s.id, e.target.checked)}
                  data-testid="skill-toggle"
                />
                {s.enabled ? "启用" : "停用"}
              </label>
            </li>
          ))}
        </ul>
      )}
      {props.active && (
        <div className="skill-detail" data-testid="skill-detail">
          <h3>{props.active.name}</h3>
          <p className="muted">
            {shortId(props.active.id)}
            {props.active.frontmatter.version ? ` · v${props.active.frontmatter.version}` : ""}
            {props.active.frontmatter.allowed_tools && props.active.frontmatter.allowed_tools.length > 0
              ? ` · tools: ${props.active.frontmatter.allowed_tools.join(", ")}`
              : ""}
          </p>
          <pre className="skill-body">{props.active.body}</pre>
        </div>
      )}
      {recent.length > 0 && (
        <div className="skill-invoked" data-testid="skill-invoked">
          <h3>最近调用</h3>
          <ul>
            {recent.map((r) => (
              <li key={`${r.seq}-${r.skillId}`}>
                <code>{shortId(r.skillId)}</code>{" "}
                <span className="muted">
                  {r.argsHash ? `args ${shortId(r.argsHash)}` : "args —"}
                  {r.turnId ? ` · turn ${shortId(r.turnId)}` : ""}
                </span>
              </li>
            ))}
          </ul>
        </div>
      )}
    </section>
  );
}

/**
 * The §32 answer panel: "who changed this line", and the jump that answer makes
 * possible. It appears once something has landed or been asked, and never sits empty in
 * the layout — the trace's own `file/change@1` rows are where the question is asked from.
 *
 * The three states §24.2 distinguishes all render differently, and collapsing them is the
 * bug this panel exists to avoid: an owner (`chain`), an unowned line (1012) and a server
 * that never looked (no answer at all) are three different sentences to the user.
 */
export function AttributionPanel(props: {
  answer: AttributionAnswer | null;
  changes: FileChangeRecord[];
  onFocus: (seq: number | null) => void;
  onClear: () => void;
}) {
  const { answer } = props;
  if (!answer && props.changes.length === 0) return null;
  return (
    <section className="panel attribution" aria-label="attribution">
      <h2>Attribution</h2>
      {answer && (
        <>
          <p className="muted" data-testid="attribution-target">
            <code>
              {answer.file}:{answer.line}
            </code>
            {answer.miss === 1012
              ? " — no change in this session owns that line (1012)"
              : ` — ${answer.chain.length} change${answer.chain.length === 1 ? "" : "s"}`}
          </p>
          {answer.chain.length > 0 && (
            <ul data-testid="attribution-chain">
              {answer.chain.map((c, i) => (
                <li key={`${c.change_id}-${i}`}>
                  <code>{shortId(c.change_id)}</code>{" "}
                  <span className="muted">
                    {rangeLabel(c.new_range)}
                    {c.task_id ? ` · task ${shortId(c.task_id)}` : ""}
                    {c.intent_version !== null && c.intent_version !== undefined
                      ? ` · intent v${c.intent_version}`
                      : ""}
                    {c.supersedes ? ` ← ${shortId(c.supersedes)}` : ""}
                  </span>{" "}
                  {typeof c.event_seq === "number" && (
                    <button
                      className="link"
                      data-testid="jump-to-event"
                      onClick={() => props.onFocus(c.event_seq ?? null)}
                    >
                      jump to seq {c.event_seq}
                    </button>
                  )}
                </li>
              ))}
            </ul>
          )}
          <button className="ghost" onClick={props.onClear}>
            Dismiss
          </button>
        </>
      )}
      {!answer && props.changes.length > 0 && (
        <p className="muted" data-testid="attribution-pending">
          {props.changes.length} change{props.changes.length === 1 ? "" : "s"} landed — ask a
          line in the trace.
        </p>
      )}
    </section>
  );
}

/** One chip's reading. `open` is amber, `none` is the absence §33 insists on naming. */
interface GateChip {
  tone: "passed" | "failed" | "skipped" | "open" | "none";
  label: string;
}

/**
 * The newest reading for one level: the server's row first (it knows about runs this
 * client never watched, §15.2), the stream's verdict as a stop-gap until the next read.
 */
function chipFor(
  level: GateLevel,
  runs: VerificationRun[],
  watched: GateResultRecord | undefined,
): GateChip {
  const run = runs.find((r) => r.level === level);
  if (run) {
    if (runIsOpen(run)) return { tone: "open", label: `${level} ${run.status}` };
    const tone = run.verdict ?? (run.status === "skipped" ? "skipped" : "failed");
    return { tone, label: `${level} ${tone}` };
  }
  if (watched) return { tone: watched.verdict, label: `${level} ${watched.verdict}` };
  return { tone: "none", label: `${level} —` };
}

/**
 * The §33 task panel's gate strip: one chip per advertised level, the bar that holds the
 * task, and a button per level. It renders only once there is a task to speak about.
 *
 * The blocked sentence is quoted, never rewritten: `blocked.reason` is the same string a
 * 1009 refusal carries (`GateLedger::block_reason`), and a panel that paraphrased it would
 * break the one guarantee §19's adjudication contract asks of the UI — that the strip and
 * the refusal cannot say two different things.
 */
export function GatePanel(props: {
  snapshot: GateSnapshot | null;
  /** Watched `gate/result@1` verdicts, newest first (fills the gap before a re-read). */
  results: GateResultRecord[];
  onCheck: (taskId: string) => void;
  onRun: (taskId: string, level: GateLevel) => void;
  onClear: () => void;
}) {
  const subject = props.snapshot?.taskId ?? props.results.find((r) => r.taskId)?.taskId;
  const [draft, setDraft] = useState("");
  if (!subject) return null;
  const snapshot = props.snapshot;
  const advertised = snapshot?.advertised ?? [];
  // A level this client saw a verdict for is worth a chip even when the deployment stopped
  // advertising it — otherwise a green L2 silently disappears from a strip the user read.
  const seen = new Set<GateLevel>([
    ...advertised,
    ...props.results.map((r) => r.level),
    ...(snapshot?.runs.map((r) => r.level) ?? []),
  ]);
  const levels = (["l0", "l1", "l2", "l3"] as GateLevel[]).filter((l) => seen.has(l));
  const newestWatched = (level: GateLevel): GateResultRecord | undefined =>
    props.results.find((r) => r.level === level && (!r.taskId || r.taskId === subject));
  const failing = (snapshot?.runs ?? []).find((r) => r.status === "failed");
  return (
    <section className="panel gate" aria-label="gate">
      <h2>Gate</h2>
      <p className="muted" data-testid="gate-target">
        Task {shortId(subject)}
        {snapshot && !snapshot.enabled ? " — gates disabled in this deployment" : ""}
      </p>
      <div className="gate-strip" data-testid="gate-strip">
        {levels.map((level) => {
          const chip = chipFor(level, snapshot?.runs ?? [], newestWatched(level));
          return (
            <span
              key={level}
              className={`gate-chip gate-${chip.tone}`}
              data-testid={`gate-chip-${level}`}
            >
              {chip.label}
            </span>
          );
        })}
        {levels.length === 0 && (
          <span className="muted" data-testid="gate-no-levels">
            no level advertised
          </span>
        )}
      </div>
      {snapshot?.blocked && (
        <p className="gate-blocked" data-testid="gate-blocked">
          <code>{snapshot.blocked.reason ?? snapshot.blocked.summary}</code>
        </p>
      )}
      {snapshot && snapshot.bars.length > 0 && (
        <ul className="gate-bars">
          {snapshot.bars.map((b, i) => (
            <li key={`${b.task_id}-${b.requires}-${b.gate}-${i}`}>
              <span className={snapshot.blocked ? "muted" : "gate-clear"}>{b.summary}</span>
            </li>
          ))}
        </ul>
      )}
      {failing && (
        <p className="muted" data-testid="gate-failures">
          {failing.command_line} — {failing.failures.length} failure
          {failing.failures.length === 1 ? "" : "s"}
          {failing.duration_ms ? ` · ${failing.duration_ms}ms` : ""}
        </p>
      )}
      <div className="row">
        {(snapshot?.advertised ?? []).map((level) => (
          <button key={level} onClick={() => props.onRun(subject, level)}>
            Run {level}
          </button>
        ))}
        <button className="ghost" onClick={() => props.onCheck(subject)}>
          Re-check
        </button>
        <button className="ghost" onClick={props.onClear}>
          Dismiss
        </button>
      </div>
      <div className="row">
        <label htmlFor="gate-task">Another task</label>
        <input
          id="gate-task"
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
          placeholder="task id"
        />
        <button
          onClick={() => {
            const id = draft.trim();
            if (!id) return;
            props.onCheck(id);
            setDraft("");
          }}
        >
          Check
        </button>
      </div>
    </section>
  );
}

/** One row of the §34 comparison; `null` is a trajectory that ended earlier, not a gap. */
function StepRow(props: { position: number; diverged: boolean; trunk?: BranchStep; replay?: BranchStep }) {
  const cell = (step: BranchStep | undefined) =>
    step ? (
      <>
        <code>{step.kind}</code>{" "}
        <span className="muted">
          seq {step.seq} · {shortId(step.summary)}
          {step.tokens ? ` · ${step.tokens}tok` : ""}
        </span>
      </>
    ) : (
      <span className="muted">—</span>
    );
  return (
    <li
      className={props.diverged ? "replay-diverged" : undefined}
      data-testid={`replay-row-${props.position}`}
      data-diverged={props.diverged ? "true" : undefined}
    >
      <span className="replay-pos">{props.position + 1}</span>
      <span className="replay-cell">{cell(props.trunk)}</span>
      <span className="replay-cell">{cell(props.replay)}</span>
    </li>
  );
}

/**
 * The §34 branch comparison: the trunk's steps and the replay's, side by side from the fork,
 * with the positions that part highlighted and the token delta that makes "was the detour
 * worth it" a readable number rather than a guess.
 *
 * Nothing is re-derived here. `diverged_at` and both trajectories come from `replay/diff`, so
 * the view and the server cannot disagree about which step changed — the same rule the gate
 * strip follows when it quotes `blocked.reason` instead of writing its own sentence (§19).
 */
export function ReplayPanel(props: {
  record: ReplayRecord | null;
  diff: BranchDiff | null;
  /** Branches this client watched get promoted, newest first (§34). */
  promotions: BranchPromotedRecord[];
  /** Whether writes to the open branch are refused, per the server's own reading. */
  readonly: boolean;
  /** The 1010 sentence, quoted rather than rewritten. */
  readonlyReason?: string | null;
  /** A trace row the user picked as the fork point. */
  seed?: string | null;
  onReplay: (fromEventId: string, instruction: string) => void;
  onDiff: () => void;
  onPromote: () => void;
  onContinue: (text: string) => void;
  onClear: () => void;
}) {
  const { record, diff } = props;
  const [from, setFrom] = useState(props.seed ?? "");
  const [instruction, setInstruction] = useState("");
  const [followUp, setFollowUp] = useState("");
  useEffect(() => {
    if (props.seed) setFrom(props.seed);
  }, [props.seed]);
  // Like the other slices, the panel earns its layout space: a chosen fork point or a branch
  // that already exists is what makes a comparison worth showing.
  if (!record && !props.seed) return null;
  const rows = Math.max(diff?.trunk.length ?? 0, diff?.replay.length ?? 0);
  const diverged = new Set(diff?.diverged_at ?? []);
  const delta = (diff?.replay_tokens ?? 0) - (diff?.trunk_tokens ?? 0);
  const promotable = record?.status === "completed";
  const forkable = from.trim().length > 0 && instruction.trim().length > 0;
  return (
    <section className="panel replay" aria-label="replay">
      <h2>What-if branch</h2>
      {record && (
        <p className="muted" data-testid="replay-target">
          {record.branch} from seq {record.from_seq} · {record.status}
          {record.readonly ? " · read-only" : " · writable"} · {record.snapshots.length} snapshot
          {record.snapshots.length === 1 ? "" : "s"}
        </p>
      )}
      {record && record.error && (
        <p className="replay-error" data-testid="replay-error">
          <code>{record.error}</code>
        </p>
      )}
      {diff && (
        <>
          <p className="muted" data-testid="replay-summary">
            {diverged.size === 0
              ? "no step differs yet"
              : `${diverged.size} step${diverged.size === 1 ? "" : "s"} ${diverged.size === 1 ? "differs" : "differ"}, first at #${Math.min(...diverged) + 1}`}
            {` · fork after seq ${diff.from_seq}`}
          </p>
          <ol className="replay-cols" data-testid="replay-cols">
            <li className="replay-head">
              <span className="replay-pos">#</span>
              <span className="replay-cell">trunk</span>
              <span className="replay-cell">{diff.branch}</span>
            </li>
            {Array.from({ length: rows }, (_, i) => (
              <StepRow
                key={i}
                position={i}
                diverged={diverged.has(i)}
                trunk={diff.trunk[i]}
                replay={diff.replay[i]}
              />
            ))}
          </ol>
          <p
            className={delta > 0 ? "replay-cost replay-cost-up" : "replay-cost"}
            data-testid="replay-cost"
          >
            {diff.trunk_tokens} → {diff.replay_tokens} tokens ({delta >= 0 ? `+${delta}` : delta})
          </p>
        </>
      )}
      {props.readonly && (
        <p className="replay-readonly" data-testid="replay-readonly">
          <code>{props.readonlyReason ?? "replay branch is read-only until it is promoted (1010)"}</code>
        </p>
      )}
      {props.promotions.length > 0 && (
        <ul className="replay-promotions">
          {props.promotions.slice(0, 5).map((p) => (
            <li key={`${p.seq}-${p.replayId}`} data-testid={`replay-promotion-${p.seq}`}>
              <code>{p.branch}</code>{" "}
              <span className="muted">
                promoted {p.branchEvents} event{p.branchEvents === 1 ? "" : "s"} · seq {p.forkSeq}–
                {p.throughSeq}
              </span>
            </li>
          ))}
        </ul>
      )}
      <div className="row">
        <label htmlFor="replay-from">Fork from event</label>
        <input
          id="replay-from"
          value={from}
          onChange={(e) => setFrom(e.target.value)}
          placeholder="event id from the trace"
        />
      </div>
      <div className="row">
        <label htmlFor="replay-instruction">Instead</label>
        <input
          id="replay-instruction"
          value={instruction}
          onChange={(e) => setInstruction(e.target.value)}
          placeholder="a different instruction"
        />
        <button
          disabled={!forkable}
          onClick={() => {
            const text = instruction.trim();
            const anchor = from.trim();
            if (!anchor || !text) return;
            props.onReplay(anchor, text);
            setInstruction("");
          }}
        >
          Replay
        </button>
      </div>
      {record && (
        <div className="row">
          <button disabled={!promotable} onClick={props.onPromote}>
            Promote
          </button>
          <button className="ghost" onClick={props.onDiff}>
            Re-diff
          </button>
          <button className="ghost" onClick={props.onClear}>
            Dismiss
          </button>
        </div>
      )}
      {record && (
        <div className="row">
          <label htmlFor="replay-continue">Continue on {record.branch}</label>
          <input
            id="replay-continue"
            value={followUp}
            onChange={(e) => setFollowUp(e.target.value)}
            placeholder="only a promoted branch takes a turn"
          />
          <button
            disabled={followUp.trim().length === 0}
            onClick={() => {
              const text = followUp.trim();
              if (!text) return;
              props.onContinue(text);
              setFollowUp("");
            }}
          >
            Send
          </button>
        </div>
      )}
    </section>
  );
}
