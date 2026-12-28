/**
 * Presentational panels. Each is a pure function of props derived from
 * {@link AppState}, so they render under tests with no socket. Naming stays
 * product-neutral (execution / trace / approval) rather than product-branded.
 */
import { useEffect, useState } from "react";
import type {
  BranchDiff,
  BranchStep,
  GateLevel,
  ReleaseNext,
  ReplayRecord,
  SessionEvent,
  SessionMeta,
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
  const bare = id.replace(/^(ckpt|ses|chg|tsk|ver|rpl)_/, "");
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
