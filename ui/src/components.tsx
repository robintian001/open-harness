/**
 * Presentational panels. Each is a pure function of props derived from
 * {@link AppState}, so they render under tests with no socket. Naming stays
 * product-neutral (execution / trace / approval) rather than product-branded.
 */
import { useState } from "react";
import type { ReleaseNext, SessionEvent, SessionMeta, ToolDescriptor } from "@open-harness/sdk";
import { rangeIsEmpty } from "@open-harness/sdk";
import {
  changeFromEvent,
  checkpointFromEvent,
  type AttributionAnswer,
  type CheckpointHitRecord,
  type ConnectionStatus,
  type FileChangeRecord,
  type PendingApproval,
  type WaitingCheckpoint,
} from "./state";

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
}) {
  return (
    <section className="panel sessions" aria-label="sessions">
      <h2>Sessions</h2>
      <button onClick={props.onStart}>New session</button>
      <ul>
        {props.sessions.map((s) => (
          <li key={s.session_id}>
            <button
              className={s.session_id === props.activeSessionId ? "active" : ""}
              onClick={() => props.onSelect(s.session_id)}
            >
              {s.session_id}
            </button>
          </li>
        ))}
        {props.sessions.length === 0 && <li className="muted">none</li>}
      </ul>
    </section>
  );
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
  return (
    <section className="panel approvals" aria-label="approvals">
      <h2>Approvals</h2>
      <ul>
        {props.approvals.map((a) => (
          <li key={a.approvalId}>
            <span>{a.tool ?? a.approvalId}</span>
            {a.resolved ? (
              <em> {a.resolved}</em>
            ) : (
              <span className="row">
                <button onClick={() => props.onRespond(a.approvalId, "allow")}>Allow</button>
                <button onClick={() => props.onRespond(a.approvalId, "deny")}>Deny</button>
              </span>
            )}
          </li>
        ))}
        {props.approvals.length === 0 && <li className="muted">nothing pending</li>}
      </ul>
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
  return "";
}

function shortId(id: string | undefined): string {
  if (!id) return "—";
  const bare = id.replace(/^(ckpt|ses|chg|tsk)_/, "");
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
