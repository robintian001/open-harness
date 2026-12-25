/**
 * Presentational panels. Each is a pure function of props derived from
 * {@link AppState}, so they render under tests with no socket. Naming stays
 * product-neutral (execution / trace / approval) rather than product-branded.
 */
import { useState } from "react";
import type { SessionEvent, SessionMeta, ToolDescriptor } from "@open-harness/sdk";
import type { ConnectionStatus, PendingApproval } from "./state";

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
}) {
  return (
    <section className="panel events" aria-label="event-stream">
      <h2>Execution trace</h2>
      <ol className="event-list">
        {props.events.map((e, i) => (
          <li key={`${e.seq}-${i}`}>
            <code>{String(e.kind)}</code>{" "}
            <span className="muted">{describeEvent(e)}</span>
          </li>
        ))}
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
  return typeof text === "string" ? text.slice(0, 120) : "";
}
