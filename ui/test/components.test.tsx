import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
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
  renderMarkdown,
} from "../src/components";
import type { BranchDiff, IntentView, ReplayRecord, SessionEvent, SessionMeta, SkillSummary, SkillView, TaskView } from "@open-harness/sdk";

describe("LoginPanel", () => {
  it("sends the typed subject and url when fetching a token", () => {
    const onLogin = vi.fn();
    render(
      <LoginPanel
        subject="web-user"
        baseUrl="http://127.0.0.1:8765"
        status="idle"
        hasToken={false}
        onLogin={onLogin}
        onConnect={vi.fn()}
      />,
    );
    fireEvent.change(screen.getByLabelText(/subject/i), { target: { value: "acme" } });
    fireEvent.change(screen.getByLabelText(/server url/i), { target: { value: "http://h:1" } });
    fireEvent.click(screen.getByRole("button", { name: /fetch token/i }));
    expect(onLogin).toHaveBeenCalledWith("acme", "http://h:1");
  });

  it("shows whether a token has been acquired", () => {
    render(
      <LoginPanel
        subject="u"
        baseUrl="http://h"
        status="connected"
        hasToken={true}
        onLogin={vi.fn()}
        onConnect={vi.fn()}
      />,
    );
    expect(screen.getByTestId("login-status")).toHaveTextContent("Token acquired");
  });
});

describe("EventStreamPanel", () => {
  const events: SessionEvent[] = [
    { seq: 1, ts: 0, session_id: "s1", scope: "local/default", branch: "main", kind: "tool/result@1", data: { content: "done" } } as SessionEvent,
  ];
  it("renders event kinds and the streaming draft", () => {
    render(
      <EventStreamPanel
        events={events}
        draft="partial answer"
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend={true}
      />,
    );
    expect(screen.getByText("tool/result@1")).toBeInTheDocument();
    expect(screen.getByTestId("assistant-delta")).toHaveTextContent("partial answer");
  });

  it("disables send when not permitted and fires onSend otherwise", () => {
    const onSend = vi.fn();
    const { rerender } = render(
      <EventStreamPanel events={[]} draft="" onDraftChange={vi.fn()} onSend={onSend} canSend={false} />,
    );
    fireEvent.click(screen.getByRole("button", { name: /send/i }));
    expect(onSend).not.toHaveBeenCalled();
    rerender(
      <EventStreamPanel events={[]} draft="hi" onDraftChange={vi.fn()} onSend={onSend} canSend={true} />,
    );
    fireEvent.click(screen.getByRole("button", { name: /send/i }));
    expect(onSend).toHaveBeenCalled();
  });
});

describe("ToolsPanel", () => {
  it("lists advertised tools", () => {
    render(<ToolsPanel tools={[{ name: "fs.read", description: "read a file", parameters: {} }]} />);
    expect(screen.getByText("fs.read")).toBeInTheDocument();
    expect(screen.getByText(/read a file/)).toBeInTheDocument();
  });
});

describe("ApprovalPanel", () => {
  it("invokes respond with the chosen verdict", () => {
    const onRespond = vi.fn();
    render(
      <ApprovalPanel approvals={[{ approvalId: "ap1", sessionId: "s1", tool: "bash" }]} onRespond={onRespond} />,
    );
    fireEvent.click(screen.getByRole("button", { name: /allow/i }));
    expect(onRespond).toHaveBeenCalledWith("ap1", "allow");
    fireEvent.click(screen.getByRole("button", { name: /deny/i }));
    expect(onRespond).toHaveBeenCalledWith("ap1", "deny");
  });

  it("shows a resolved approval without action buttons", () => {
    render(
      <ApprovalPanel
        approvals={[{ approvalId: "ap2", sessionId: "s1", tool: "bash", resolved: "allow" }]}
        onRespond={vi.fn()}
      />,
    );
    expect(screen.queryByRole("button", { name: /allow/i })).not.toBeInTheDocument();
    expect(screen.getByText("allow")).toBeInTheDocument();
  });
});

describe("CheckpointPanel (§22.1, M6 PR-A)", () => {
  const CP = "3f6a1d2c-0000-4000-8000-000000000001";
  const waiting = { checkpointId: CP, atEventId: "aaaabbbb-0000-4000-8000-000000000003" };

  it("renders nothing when no gate is waiting", () => {
    render(<CheckpointPanel waiting={null} history={[]} onRelease={vi.fn()} onClear={vi.fn()} />);
    expect(screen.queryByLabelText(/checkpoint/i)).not.toBeInTheDocument();
  });

  it("offers continue / insert / stop against the waiting checkpoint", () => {
    const onRelease = vi.fn();
    const onClear = vi.fn();
    render(<CheckpointPanel waiting={waiting} history={[]} onRelease={onRelease} onClear={onClear} />);
    fireEvent.click(screen.getByRole("button", { name: /^continue$/i }));
    expect(onRelease).toHaveBeenCalledWith(CP, "continue");
    fireEvent.click(screen.getByRole("button", { name: /^stop$/i }));
    expect(onRelease).toHaveBeenCalledWith(CP, "stop");
    // Insert needs the text; an empty box must not fire.
    fireEvent.click(screen.getByRole("button", { name: /insert & continue/i }));
    expect(onRelease).not.toHaveBeenCalledWith(CP, "insert", "");
    fireEvent.change(screen.getByLabelText(/insert an instruction/i), {
      target: { value: "use the second plan" },
    });
    fireEvent.click(screen.getByRole("button", { name: /insert & continue/i }));
    expect(onRelease).toHaveBeenCalledWith(CP, "insert", "use the second plan");
    fireEvent.click(screen.getByRole("button", { name: /clear gate/i }));
    expect(onClear).toHaveBeenCalledWith(CP);
    expect(screen.getByTestId("checkpoint-target")).toHaveTextContent("1011");
  });

  it("lists recent hits with their next directive", () => {
    render(
      <CheckpointPanel
        waiting={waiting}
        history={[
          { checkpointId: CP, atEventId: "x", transition: "hit", seq: 1 },
          { checkpointId: CP, atEventId: "x", transition: "released", next: "advance", seq: 2 },
        ]}
        onRelease={vi.fn()}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByText("hit")).toBeInTheDocument();
    expect(screen.getByText("released")).toBeInTheDocument();
    expect(screen.getByText(/advance/)).toBeInTheDocument();
  });
});

describe("EventStreamPanel checkpoint badge", () => {
  it("badges a checkpoint/hit event with its transition", () => {
    render(
      <EventStreamPanel
        events={
          [
            {
              seq: 4,
              ts: 0,
              session_id: "s1",
              scope: "local/default",
              branch: "main",
              kind: "checkpoint/hit@1",
              data: {
                checkpoint_id: "3f6a1d2c-0000-4000-8000-000000000001",
                at_event_id: "aaaabbbb-0000-4000-8000-000000000003",
                transition: "hit",
                actor: "actor-local",
              },
            },
          ] as never[]
        }
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend={true}
      />,
    );
    expect(screen.getByText("checkpoint/hit@1")).toBeInTheDocument();
    expect(screen.getByText("hit")).toBeInTheDocument();
    expect(screen.getByText(/checkpoint 3f6a1d2c @ aaaabbbb/)).toBeInTheDocument();
  });
});

describe("AttributionPanel and the who-changed jump (§32)", () => {
  const change = {
    seq: 7,
    ts: 0,
    session_id: "s1",
    scope: "local/default",
    branch: "main",
    kind: "file/change@1",
    event_id: "evt-7",
    data: {
      change_id: "6f6a1d0c-0000-4000-8000-000000000001",
      file: "src/app.rs",
      old_range: { start: 1, end: 0 },
      new_range: { start: 1, end: 4 },
    },
  } as unknown as SessionEvent;

  it("offers the question on a change row and asks about the first line it wrote", () => {
    const onAsk = vi.fn();
    render(
      <EventStreamPanel
        events={[change]}
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend
        onAsk={onAsk}
      />,
    );
    const btn = screen.getByTestId("who-changed");
    expect(btn).toHaveTextContent("who changed src/app.rs:1");
    fireEvent.click(btn);
    expect(onAsk).toHaveBeenCalledWith("src/app.rs", 1);
  });

  it("does not offer it on a row that is not a change", () => {
    render(
      <EventStreamPanel
        events={[{ ...change, kind: "tool/result@1" } as unknown as SessionEvent]}
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend
        onAsk={vi.fn()}
      />,
    );
    expect(screen.queryByTestId("who-changed")).toBeNull();
  });

  it("marks the row a jump landed on", () => {
    render(
      <EventStreamPanel
        events={[change]}
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend
        focusSeq={7}
      />,
    );
    expect(screen.getByTestId("event-7").className).toContain("focus");
  });

  it("shows the chain and jumps to the event it names", () => {
    const onFocus = vi.fn();
    render(
      <AttributionPanel
        answer={{
          file: "src/app.rs",
          line: 2,
          chain: [
            {
              change_id: "6f6a1d0c-0000-4000-8000-000000000001",
              file: "src/app.rs",
              old_range: { start: 1, end: 1 },
              new_range: { start: 1, end: 4 },
              event_id: "evt-7",
              event_seq: 7,
              intent_version: 3,
              supersedes: "6f6a1d0c-0000-4000-8000-000000000002",
            },
          ],
        }}
        changes={[]}
        onFocus={onFocus}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByTestId("attribution-target")).toHaveTextContent("src/app.rs:2");
    const row = screen.getByTestId("attribution-chain");
    // The chain row states the range, the intent version and the predecessor: that is the
    // whole §32 answer, and `1–4` is a span rather than the insertion marker.
    expect(row).toHaveTextContent("1–4");
    expect(row).toHaveTextContent("intent v3");
    fireEvent.click(screen.getByTestId("jump-to-event"));
    expect(onFocus).toHaveBeenCalledWith(7);
  });

  it("says 1012 as an answer, and stays away until there is something to say", () => {
    const { rerender } = render(
      <AttributionPanel
        answer={{ file: "a.rs", line: 999, chain: [], miss: 1012 }}
        changes={[]}
        onFocus={vi.fn()}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByTestId("attribution-target")).toHaveTextContent("no change in this session owns that line (1012)");
    expect(screen.queryByTestId("attribution-chain")).toBeNull();
    rerender(<AttributionPanel answer={null} changes={[]} onFocus={vi.fn()} onClear={vi.fn()} />);
    expect(screen.queryByRole("heading", { name: /attribution/i })).toBeNull();
    // Landed changes with no lookup yet: the panel exists, and says what to do next.
    rerender(
      <AttributionPanel
        answer={null}
        changes={[
          {
            changeId: "c1",
            file: "a.rs",
            oldRange: { start: 1, end: 0 },
            newRange: { start: 1, end: 2 },
            seq: 3,
          },
        ]}
        onFocus={vi.fn()}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByTestId("attribution-pending")).toHaveTextContent("1 change landed");
  });
});

describe("GatePanel: the §33 task strip (M6 PR-E)", () => {
  const TASK = "9a9b1d0c-0000-4000-8000-0000000000aa";
  const UPSTREAM = "9a9b1d0c-0000-4000-8000-0000000000bb";

  /** One `verification_runs` row, spelled the way `gate/*` serialises it. */
  function run(over: Record<string, unknown> = {}) {
    return {
      verification_id: "ver-1",
      session_id: "s1",
      scope: "local/default",
      task_id: TASK,
      trace_event_id: "evt-9",
      level: "l1",
      kind: "unit",
      command: { argv: ["cargo", "test", "--workspace"], timeout_secs: 900 },
      command_line: "cargo test --workspace",
      status: "failed",
      verdict: "failed",
      failures: [{ test: "a::b", message: "assertion failed" }],
      duration_ms: 4210,
      branch: "main",
      ...over,
    };
  }

  function snapshot(over: Record<string, unknown> = {}) {
    return {
      taskId: TASK,
      runs: [run()],
      advertised: ["l0", "l1", "l2"],
      enabled: true,
      bars: [
        {
          task_id: TASK,
          requires: UPSTREAM,
          gate: "l1",
          summary: `task ${TASK} needs task ${UPSTREAM} to pass gate l1`,
          reason: null,
        },
      ],
      blocked: {
        task_id: TASK,
        requires: UPSTREAM,
        gate: "l1",
        summary: `task ${TASK} needs task ${UPSTREAM} to pass gate l1`,
        // Core's 1009 sentence, quoted rather than rewritten (§19).
        reason: `task_${TASK} is blocked: its newest run is failed`,
      },
      ...over,
    };
  }

  it("strips one chip per level and quotes the bar's own sentence", () => {
    const onRun = vi.fn();
    const onCheck = vi.fn();
    render(
      <GatePanel snapshot={snapshot() as never} results={[]} onCheck={onCheck} onRun={onRun} onClear={vi.fn()} />,
    );
    expect(screen.getByTestId("gate-target")).toHaveTextContent(TASK.slice(0, 8));
    // L1 is the server's row; L0 has no row at all, and the strip says so instead of
    // greying it into "nothing happened here yet".
    expect(screen.getByTestId("gate-chip-l1").className).toContain("gate-failed");
    expect(screen.getByTestId("gate-chip-l0").className).toContain("gate-none");
    expect(screen.getByTestId("gate-blocked")).toHaveTextContent("is blocked: its newest run is failed");
    // The failing command and how many tests it lost, straight off the row (§33 喂回).
    expect(screen.getByTestId("gate-failures")).toHaveTextContent("cargo test --workspace");
    expect(screen.getByTestId("gate-failures")).toHaveTextContent("1 failure");
    fireEvent.click(screen.getByRole("button", { name: /run l2/i }));
    expect(onRun).toHaveBeenCalledWith(TASK, "l2");
    fireEvent.click(screen.getByRole("button", { name: /re-check/i }));
    expect(onCheck).toHaveBeenCalledWith(TASK);
  });

  it("fills a chip from a watched verdict the server reading has not caught up with", () => {
    render(
      <GatePanel
        snapshot={snapshot({ runs: [] }) as never}
        results={[
          {
            verificationId: "ver-2",
            taskId: TASK,
            level: "l0",
            kind: "lint",
            verdict: "passed",
            failureCount: 0,
            durationMs: 12,
            seq: 12,
          },
        ]}
        onCheck={vi.fn()}
        onRun={vi.fn()}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByTestId("gate-chip-l0")).toHaveTextContent("l0 passed");
    expect(screen.getByTestId("gate-chip-l1").className).toContain("gate-none");
  });

  it("names an open run amber instead of reading it as a verdict", () => {
    render(
      <GatePanel
        snapshot={snapshot({
          runs: [run({ status: "running", verdict: null, failures: [] })],
          blocked: null,
        }) as never}
        results={[]}
        onCheck={vi.fn()}
        onRun={vi.fn()}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByTestId("gate-chip-l1").className).toContain("gate-open");
    expect(screen.getByTestId("gate-chip-l1")).toHaveTextContent("l1 running");
    expect(screen.queryByTestId("gate-blocked")).toBeNull();
    // Cleared bars are still listed — the DAG said something, and so did the run.
    expect(screen.getByRole("listitem")).toHaveTextContent("needs task");
  });

  it("says a disabled deployment is disabled instead of showing an empty strip", () => {
    render(
      <GatePanel
        snapshot={snapshot({ advertised: [], enabled: false, runs: [], bars: [], blocked: null }) as never}
        results={[]}
        onCheck={vi.fn()}
        onRun={vi.fn()}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByTestId("gate-target")).toHaveTextContent("gates disabled in this deployment");
    expect(screen.getByTestId("gate-no-levels")).toHaveTextContent("no level advertised");
    expect(screen.queryByRole("button", { name: /run l/i })).toBeNull();
  });

  it("is absent until there is a task to speak about, and a stream row can name one", () => {
    const { rerender } = render(
      <GatePanel snapshot={null} results={[]} onCheck={vi.fn()} onRun={vi.fn()} onClear={vi.fn()} />,
    );
    expect(screen.queryByRole("heading", { name: /gate/i })).toBeNull();
    // No `gate/list` yet, but a verdict just landed: the strip opens on the task it names.
    rerender(
      <GatePanel
        snapshot={null}
        results={[
          {
            verificationId: "ver-3",
            taskId: TASK,
            level: "l1",
            kind: "unit",
            verdict: "skipped",
            failureCount: 0,
            durationMs: 0,
            seq: 13,
          },
        ]}
        onCheck={vi.fn()}
        onRun={vi.fn()}
        onClear={vi.fn()}
      />,
    );
    expect(screen.getByTestId("gate-chip-l1")).toHaveTextContent("l1 skipped");
  });

  it("badges a gate/result@1 row in the trace", () => {
    render(
      <EventStreamPanel
        events={[
          {
            seq: 11,
            ts: 0,
            session_id: "s1",
            scope: "local/default",
            branch: "main",
            kind: "gate/result@1",
            event_id: "evt-11",
            data: {
              verification_id: `ver_${TASK}`,
              task_id: TASK,
              level: "l1",
              kind: "unit",
              verdict: "failed",
              failures: [{ test: "a::b", message: "nope" }],
              duration_ms: 4210,
            },
          } as unknown as SessionEvent,
        ]}
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend
      />,
    );
    expect(screen.getByText("gate/result@1")).toBeInTheDocument();
    expect(screen.getByText("l1 failed").className).toContain("gate-badge");
    expect(screen.getByTestId("event-11")).toHaveTextContent(`verification ${TASK.slice(0, 8)} in 4210ms, 1 failure`);
  });
});

describe("ReplayPanel: the §34 branch comparison (M6 PR-F)", () => {
  const RPL = "b7e1c3d4-0000-4000-8000-0000000000b7";

  function record(over: Partial<ReplayRecord> = {}): ReplayRecord {
    return {
      replay_id: RPL,
      session_id: "s1",
      scope: "local/default",
      branch: "branch_1",
      from_event_id: "evt-7",
      from_seq: 7,
      new_instruction: "换个写法",
      status: "completed",
      events: ["evt-8", "evt-9"],
      snapshots: [7, 9],
      created_at: 1,
      readonly: true,
      ...over,
    };
  }

  const diff = {
    branch: "branch_1",
    from_seq: 7,
    trunk: [
      { seq: 8, kind: "assistant/message@1", summary: "sha:aaaaaaaabbbb", tokens: 12 },
      { seq: 9, kind: "turn/end@1", summary: "sha:ccccccccdddd", tokens: 3 },
    ],
    replay: [{ seq: 8, kind: "tool/call@1", summary: "sha:eeeeeeeeffff", tokens: 30 }],
    diverged_at: [0],
    trunk_tokens: 15,
    replay_tokens: 30,
    promoted: false,
  };

  const props = (
    over: Partial<Parameters<typeof ReplayPanel>[0]> = {},
  ): Parameters<typeof ReplayPanel>[0] => ({
    record: record(),
    diff: diff as BranchDiff,
    promotions: [],
    readonly: true,
    readonlyReason: null,
    onReplay: vi.fn(),
    onDiff: vi.fn(),
    onPromote: vi.fn(),
    onContinue: vi.fn(),
    onClear: vi.fn(),
    ...over,
  });

  it("shows both trajectories, the divergence and the token delta", () => {
    render(<ReplayPanel {...props()} />);
    expect(screen.getByTestId("replay-target")).toHaveTextContent("branch_1 from seq 7");
    expect(screen.getByTestId("replay-target")).toHaveTextContent("2 snapshots");
    expect(screen.getByTestId("replay-summary")).toHaveTextContent("1 step differs, first at #1");
    // The step that parts is the one the reader is asked to look at.
    expect(screen.getByTestId("replay-row-0").dataset.diverged).toBe("true");
    expect(screen.getByTestId("replay-row-1").dataset.diverged).toBeUndefined();
    // The replay column ran out of steps first, and that is a shorter branch, not a hole.
    expect(screen.getByTestId("replay-row-1")).toHaveTextContent("—");
    expect(screen.getByTestId("replay-cost")).toHaveTextContent("15 → 30 tokens (+15)");
  });

  it("says nothing differs instead of inventing a divergence", () => {
    render(
      <ReplayPanel
        {...props({
          diff: { ...diff, diverged_at: [], trunk: diff.replay, replay_tokens: 30, trunk_tokens: 30 },
        })}
      />,
    );
    expect(screen.getByTestId("replay-summary")).toHaveTextContent("no step differs yet");
    expect(screen.getByTestId("replay-cost")).toHaveTextContent("30 → 30 tokens (+0)");
  });

  it("quotes the 1010 sentence the server sent rather than writing its own", () => {
    render(<ReplayPanel {...props({ readonlyReason: "replay branch is read-only: branch_1" })} />);
    expect(screen.getByTestId("replay-readonly")).toHaveTextContent(
      "replay branch is read-only: branch_1",
    );
  });

  it("only offers promotion for a completed branch, and continues on the named branch", () => {
    const onPromote = vi.fn();
    const onContinue = vi.fn();
    render(
      <ReplayPanel {...props({ record: record({ status: "running" }), onPromote, onContinue })} />,
    );
    expect(screen.getByRole("button", { name: /promote/i })).toBeDisabled();
    // A running branch has nothing to promote yet (§34), so the button says so by being inert.
    fireEvent.click(screen.getByRole("button", { name: /re-diff/i }));
    expect(onPromote).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText(/continue on branch_1/i), { target: { value: "再试" } });
    fireEvent.click(screen.getByRole("button", { name: /^send$/i }));
    expect(onContinue).toHaveBeenCalledWith("再试");
  });

  it("takes a fork point and an instruction, and asks for exactly that pair", () => {
    const onReplay = vi.fn();
    render(<ReplayPanel {...props({ record: null, diff: null, seed: "evt-7", onReplay })} />);
    // A chosen trace row is enough to open the panel: this is where a what-if starts.
    expect(screen.getByLabelText(/fork from event/i)).toHaveValue("evt-7");
    expect(screen.getByRole("button", { name: /replay/i })).toBeDisabled();
    fireEvent.change(screen.getByLabelText(/^instead$/i), { target: { value: "换个写法" } });
    fireEvent.click(screen.getByRole("button", { name: /replay/i }));
    expect(onReplay).toHaveBeenCalledWith("evt-7", "换个写法");
  });

  it("lists the branches this client watched get promoted", () => {
    render(
      <ReplayPanel
        {...props({
          promotions: [
            { replayId: RPL, branch: "branch_1", forkSeq: 7, throughSeq: 9, branchEvents: 2, seq: 21 },
          ],
        })}
      />,
    );
    // The row is the whole point: which branch, how many of its events the trunk now derives.
    expect(screen.getByTestId("replay-promotion-21")).toHaveTextContent("branch_1");
    expect(screen.getByTestId("replay-promotion-21")).toHaveTextContent("promoted 2 events · seq 7–9");
  });

  it("stays out of the layout until a branch exists or one is asked for", () => {
    const { container } = render(<ReplayPanel {...props({ record: null, diff: null })} />);
    expect(container.querySelector('[aria-label="replay"]')).toBeNull();
  });

  it("offers the fork entry on a trace row that has an event id", () => {
    const onReplayFrom = vi.fn();
    render(
      <EventStreamPanel
        events={[
          { seq: 7, ts: 0, session_id: "s1", scope: "local/default", branch: "main", kind: "user/message@1", event_id: "evt-7" },
          { seq: 8, ts: 0, session_id: "s1", scope: "local/default", branch: "main", kind: "turn/end@1" },
        ] as unknown as SessionEvent[]}
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend
        onReplayFrom={onReplayFrom}
      />,
    );
    fireEvent.click(screen.getByTestId("replay-from-7"));
    expect(onReplayFrom).toHaveBeenCalledWith("evt-7");
    // A row with no id on the wire cannot be a fork point, so it gets no button.
    expect(screen.queryByTestId("replay-from-8")).toBeNull();
  });
});

describe("buildConversation", () => {
  it("surfaces the user's own text and merges a tool call with its result", () => {
    const events = [
      { seq: 1, ts: 0, session_id: "s1", scope: "local/default", branch: "main", kind: "user/message@1", data: { content: { type: "text", text: "写个笔记" } } },
      { seq: 2, ts: 0, session_id: "s1", scope: "local/default", branch: "main", kind: "tool/call@1", data: { tool_call_id: "tc1", tool_name: "fs.write", arguments: { path: "notes.md" } } },
      { seq: 3, ts: 0, session_id: "s1", scope: "local/default", branch: "main", kind: "tool/result@1", data: { tool_call_id: "tc1", status: "success", output: { type: "text", text: "wrote 2 lines" }, duration_ms: 5 } },
      { seq: 4, ts: 0, session_id: "s1", scope: "local/default", branch: "main", kind: "assistant/message@1", data: { content: { type: "text", text: "已经写好" } } },
    ] as unknown as SessionEvent[];
    const items = buildConversation(events);
    expect(items.map((i) => i.role)).toEqual(["user", "tool", "assistant"]);
    expect(items[0].text).toBe("写个笔记");
    // The call and its result fold into one card carrying both name and status.
    expect(items[1].tool).toMatchObject({ name: "fs.write", status: "success", output: "wrote 2 lines" });
    expect(items[2].text).toBe("已经写好");
  });
});

describe("ConversationPanel", () => {
  it("renders user/assistant bubbles and a tool card", () => {
    render(
      <ConversationPanel
        items={[
          { key: "u1", seq: 1, role: "user", text: "写个笔记" },
          { key: "t1", seq: 2, role: "tool", tool: { name: "fs.write", args: '{"path":"notes.md"}', status: "success" } },
          { key: "a1", seq: 3, role: "assistant", text: "已经写好" },
        ]}
        liveDelta=""
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend={false}
        hasSession
        waitingCheckpoint={false}
        onAsk={vi.fn()}
      />,
    );
    expect(screen.getByTestId("bubble-user")).toHaveTextContent("写个笔记");
    expect(screen.getByTestId("bubble-assistant")).toHaveTextContent("已经写好");
    expect(screen.getByTestId("tool-card")).toHaveTextContent("fs.write");
  });

  it("shows the streaming delta as a trailing live bubble", () => {
    render(
      <ConversationPanel
        items={[]}
        liveDelta="正在生成…"
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend={false}
        hasSession
        waitingCheckpoint={false}
        onAsk={vi.fn()}
      />,
    );
    expect(screen.getByTestId("bubble-live")).toHaveTextContent("正在生成…");
  });

  it("offers who-changed on a recorded write and fires onAsk", () => {
    const onAsk = vi.fn();
    render(
      <ConversationPanel
        items={[{ key: "c1", seq: 2, role: "assistant", change: { file: "notes.md", line: 1 } }]}
        liveDelta=""
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend={false}
        hasSession
        waitingCheckpoint={false}
        onAsk={onAsk}
      />,
    );
    fireEvent.click(screen.getByTestId("who-changed"));
    expect(onAsk).toHaveBeenCalledWith("notes.md", 1);
  });

  it("explains how to start when there is no session yet", () => {
    render(
      <ConversationPanel
        items={[]}
        liveDelta=""
        draft=""
        onDraftChange={vi.fn()}
        onSend={vi.fn()}
        canSend={false}
        hasSession={false}
        waitingCheckpoint={false}
        onAsk={vi.fn()}
      />,
    );
    expect(screen.getByTestId("conv-empty")).toHaveTextContent(/New session/);
  });
});

describe("Tabs", () => {
  it("shows only the active tab and switches on click", () => {
    render(
      <Tabs
        tabs={[
          { id: "a", label: "Alpha", content: <p>panel-a</p> },
          { id: "b", label: "Beta", badge: 3, content: <p>panel-b</p> },
        ]}
        active="a"
        onSelect={vi.fn()}
      />,
    );
    expect(screen.getByText("panel-a")).toBeInTheDocument();
    expect(screen.queryByText("panel-b")).not.toBeInTheDocument();
    expect(screen.getByRole("tab", { name: /beta/i })).toHaveTextContent("3");
  });

  it("fires onSelect with the clicked tab id", () => {
    const onSelect = vi.fn();
    render(
      <Tabs
        tabs={[
          { id: "a", label: "Alpha", content: <p>panel-a</p> },
          { id: "b", label: "Beta", content: <p>panel-b</p> },
        ]}
        active="a"
        onSelect={onSelect}
      />,
    );
    fireEvent.click(screen.getByRole("tab", { name: /beta/i }));
    expect(onSelect).toHaveBeenCalledWith("b");
  });
});

describe("IntentTaskPanel (§14.1 / §14.2)", () => {
  const active: IntentView = {
    intent_id: "int_1",
    head: 2,
    revisions: [
      { version: 1, statement: "first", supersedes: null, source: "user_edit" },
      { version: 2, statement: "second", supersedes: 1, source: "user_edit" },
    ],
  };
  const base = {
    hasSession: true,
    intents: [active],
    active,
    conflict: null,
    tasks: [] as TaskView[],
    onCreate: vi.fn(),
    onList: vi.fn(),
    onSelect: vi.fn(),
    onUpdate: vi.fn(),
    onListTasks: vi.fn(),
    onSetTask: vi.fn(),
  };

  it("asks for a session before anything is editable", () => {
    render(<IntentTaskPanel {...base} hasSession={false} />);
    expect(screen.getByText(/先选一个会话/)).toBeInTheDocument();
  });

  it("renders the full revision chain of the active intent", () => {
    render(<IntentTaskPanel {...base} />);
    const chain = screen.getByTestId("intent-chain");
    expect(chain).toHaveTextContent("first");
    expect(chain).toHaveTextContent("second");
  });

  it("revise posts a version on top of the head", () => {
    const onUpdate = vi.fn();
    render(<IntentTaskPanel {...base} onUpdate={onUpdate} />);
    fireEvent.change(screen.getByLabelText(/revise-intent/i), { target: { value: "third" } });
    fireEvent.click(screen.getByRole("button", { name: /^revise$/i }));
    expect(onUpdate).toHaveBeenCalledWith("int_1", "third", 2);
  });

  it("the 1008 probe deliberately posts a stale base", () => {
    const onUpdate = vi.fn();
    render(<IntentTaskPanel {...base} onUpdate={onUpdate} />);
    fireEvent.click(screen.getByTestId("stale-revise"));
    expect(onUpdate).toHaveBeenCalledWith("int_1", expect.any(String), 1);
  });

  it("renders a conflict as a rebase hint, not a red banner", () => {
    render(<IntentTaskPanel {...base} conflict="revision base is stale (1008)" />);
    expect(screen.getByTestId("intent-conflict")).toHaveTextContent("1008");
  });

  it("lists tasks and offers only state transitions (no task/create)", () => {
    const onSetTask = vi.fn();
    const tasks: TaskView[] = [
      { task_id: "tsk_1", title: "do it", status: "pending", assignee: null, session_id: "s1", intent_id: null },
    ];
    render(<IntentTaskPanel {...base} tasks={tasks} onSetTask={onSetTask} />);
    expect(screen.getByText("do it")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /→ done/i }));
    expect(onSetTask).toHaveBeenCalledWith("tsk_1", "done");
  });
});

describe("OnboardingStrip", () => {
  it("shows the ladder until the user reaches a session", () => {
    render(<OnboardingStrip hasToken={false} connected={false} hasSession={false} />);
    expect(screen.getByTestId("onboarding")).toHaveTextContent(/Fetch token/);
    expect(screen.getByTestId("onboarding")).toHaveTextContent(/New session/);
  });

  it("hides itself once the user is in a live session", () => {
    render(<OnboardingStrip hasToken connected hasSession />);
    expect(screen.queryByTestId("onboarding")).toBeNull();
  });
});

describe("renderMarkdown (assistant bubbles)", () => {
  it("renders bold, inline code and fenced code blocks", () => {
    const { container } = render(<div>{renderMarkdown("**hi** `x`\n```\ncode line\n```")}</div>);
    expect(container.querySelector("strong")?.textContent).toBe("hi");
    expect(container.querySelector(".md-inline-code")?.textContent).toBe("x");
    expect(container.querySelector("pre.md-code code")?.textContent).toBe("code line");
  });

  it("renders unordered and ordered lists", () => {
    const ul = render(<div>{renderMarkdown("- a\n- b")}</div>);
    expect(ul.container.querySelectorAll("ul.md-list li")).toHaveLength(2);
    const ol = render(<div>{renderMarkdown("1. x\n2. y")}</div>);
    expect(ol.container.querySelectorAll("ol.md-list li")).toHaveLength(2);
  });

  it("escapes raw HTML and drops javascript: links so model output cannot inject markup", () => {
    const { container } = render(
      <div>{renderMarkdown('<img src=x onerror=alert(1)> [click](javascript:alert(1))')}</div>,
    );
    expect(container.querySelector("img")).toBeNull();
    expect(container.querySelector("a[href]")).toBeNull();
    // The raw markup survives only as escaped literal text, never as a live node.
    expect(container.textContent).toContain("<img");
  });

  it("keeps safe http links as anchors with rel protection", () => {
    const { container } = render(<div>{renderMarkdown("[docs](https://example.com/a)")}</div>);
    const a = container.querySelector("a");
    expect(a?.getAttribute("href")).toBe("https://example.com/a");
    expect(a?.getAttribute("rel")).toContain("noopener");
  });

  // Regression: the heading branch once forgot to advance the line cursor, so any
  // `#` line spun forever and froze the tab mid-stream.
  it("renders ATX headings and terminates", () => {
    const { container } = render(<div>{renderMarkdown("# Title\n## Sub\ntext\n### Deep")}</div>);
    const heads = container.querySelectorAll("h3.md-heading, h4.md-heading, h5.md-heading");
    expect(heads).toHaveLength(3);
    expect(heads[0]?.textContent).toBe("Title");
    expect(heads[1]?.tagName).toBe("H4");
    expect(heads[2]?.tagName).toBe("H5");
    expect(container.querySelector("p.md-p")?.textContent).toBe("text");
  });
});

describe("ConversationPanel (markdown, copy, retry)", () => {
  const base = {
    liveDelta: "",
    draft: "",
    onDraftChange: vi.fn(),
    onSend: vi.fn(),
    canSend: false,
    hasSession: true,
    waitingCheckpoint: false,
    onAsk: vi.fn(),
  };

  it("renders assistant text as markdown and user text verbatim", () => {
    render(
      <ConversationPanel
        {...base}
        items={[
          { key: "u1", seq: 1, role: "user", text: "raw **not md**" },
          { key: "a1", seq: 2, role: "assistant", text: "**bold** reply" },
        ]}
      />,
    );
    expect(screen.getByTestId("bubble-user").querySelector("strong")).toBeNull();
    expect(screen.getByTestId("bubble-assistant").querySelector("strong")?.textContent).toBe("bold");
  });

  it("copies a message to the clipboard", () => {
    const writeText = vi.fn();
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    render(<ConversationPanel {...base} items={[{ key: "a1", seq: 1, role: "assistant", text: "copy me" }]} />);
    fireEvent.click(screen.getAllByTestId("copy-msg")[0]);
    expect(writeText).toHaveBeenCalledWith("copy me");
  });

  it("offers a retry button that fires onRetry", () => {
    const onRetry = vi.fn();
    render(
      <ConversationPanel
        {...base}
        items={[{ key: "u1", seq: 1, role: "user", text: "again" }]}
        onRetry={onRetry}
        canRetry
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: /\u91cd\u8bd5/i }));
    expect(onRetry).toHaveBeenCalled();
  });
});

describe("SessionListPanel (local title / hide)", () => {
  const sessions = [{ session_id: "ses_abcdef123456" } as unknown as SessionMeta];

  it("shows a short id by default", () => {
    render(<SessionListPanel sessions={sessions} onSelect={vi.fn()} onStart={vi.fn()} />);
    expect(screen.getByTestId("session-pick").textContent).toBe("abcdef12");
  });

  it("shows the local title when one is set", () => {
    render(
      <SessionListPanel
        sessions={sessions}
        onSelect={vi.fn()}
        onStart={vi.fn()}
        titles={{ ses_abcdef123456: "My Chat" }}
      />,
    );
    expect(screen.getByTestId("session-pick").textContent).toBe("My Chat");
  });

  it("renames inline and fires onHide", () => {
    const onRename = vi.fn();
    const onHide = vi.fn();
    render(
      <SessionListPanel
        sessions={sessions}
        onSelect={vi.fn()}
        onStart={vi.fn()}
        onRename={onRename}
        onHide={onHide}
      />,
    );
    fireEvent.click(screen.getByLabelText("rename session"));
    fireEvent.change(screen.getByLabelText("rename session"), { target: { value: "  Renamed  " } });
    fireEvent.keyDown(screen.getByLabelText("rename session"), { key: "Enter" });
    expect(onRename).toHaveBeenCalledWith("ses_abcdef123456", "Renamed");
    fireEvent.click(screen.getByLabelText("hide session"));
    expect(onHide).toHaveBeenCalledWith("ses_abcdef123456");
  });
});

describe("ApprovalPanel (rich card)", () => {
  it("shows tool, reason, policy and a live countdown", () => {
    const deadline = Date.now() + 5000;
    render(
      <ApprovalPanel
        approvals={[
          {
            approvalId: "ap",
            sessionId: "s1",
            tool: "fs.write",
            reason: "tool 'fs.write' requires confirmation",
            policy: "require_confirm",
            deadline,
          },
        ]}
        onRespond={vi.fn()}
      />,
    );
    const card = screen.getByTestId("approval-card");
    expect(card).toHaveTextContent("fs.write");
    expect(card).toHaveTextContent("requires confirmation");
    expect(card).toHaveTextContent("require_confirm");
    expect(screen.getByTestId("approval-countdown").textContent).toMatch(/\u5269 \ds/);
  });

  it("explains the empty state and how to trigger it", () => {
    render(<ApprovalPanel approvals={[]} onRespond={vi.fn()} />);
    expect(screen.getByTestId("approval-empty")).toHaveTextContent("auto_allow");
  });
});

describe("SkillsPanel (§11, M7 C2)", () => {
  const writer: SkillSummary = {
    id: "skill_11111111-1111-4111-8111-111111111111",
    name: "writer",
    description: "writes prose",
    enabled: true,
    scope: "local/default",
    source: { kind: "filesystem" },
  };
  const ghost: SkillSummary = {
    ...writer,
    id: "skill_22222222-2222-4222-8222-222222222222",
    name: "ghost",
    enabled: false,
    source: { kind: "plugin", plugin_id: "plug_aaaa" },
  };
  const view: SkillView = {
    ...writer,
    body: "# writer body",
    frontmatter: { name: "writer", allowed_tools: ["fs.read"] },
  };

  it("explains the empty registry and offers a refresh", () => {
    render(
      <SkillsPanel
        list={[]}
        active={null}
        invoked={[]}
        onList={vi.fn()}
        onSelect={vi.fn()}
        onToggle={vi.fn()}
        onInstall={vi.fn()}
        onUninstall={vi.fn()}
      />,
    );
    expect(screen.getByTestId("skills-empty")).toHaveTextContent("skill/install");
    fireEvent.click(screen.getByTestId("skills-refresh"));
  });

  it("lists each skill with its source badge and enabled switch", () => {
    render(
      <SkillsPanel
        list={[writer, ghost]}
        active={null}
        invoked={[]}
        onList={vi.fn()}
        onSelect={vi.fn()}
        onToggle={vi.fn()}
        onInstall={vi.fn()}
        onUninstall={vi.fn()}
      />,
    );
    const rows = screen.getAllByTestId("skill-row");
    expect(rows).toHaveLength(2);
    expect(screen.getByText("writer")).toBeInTheDocument();
    expect(screen.getByText("filesystem")).toBeInTheDocument();
    expect(screen.getByText("plugin")).toBeInTheDocument();
  });

  it("routes toggle, select and install/uninstall to their handlers", () => {
    const onToggle = vi.fn();
    const onSelect = vi.fn();
    const onInstall = vi.fn();
    const onUninstall = vi.fn();
    render(
      <SkillsPanel
        list={[writer]}
        active={null}
        invoked={[]}
        onList={vi.fn()}
        onSelect={onSelect}
        onToggle={onToggle}
        onInstall={onInstall}
        onUninstall={onUninstall}
      />,
    );
    fireEvent.click(screen.getByTestId("skill-toggle"));
    expect(onToggle).toHaveBeenCalledWith(writer.id, false);
    fireEvent.click(screen.getByTestId("skill-select"));
    expect(onSelect).toHaveBeenCalledWith(writer.id);
    // Install/uninstall are gated on a typed plugin ref; empty must not fire.
    fireEvent.click(screen.getByTestId("skill-install"));
    expect(onInstall).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText(/skill-plugin-ref/i), {
      target: { value: "plug_aaaa" },
    });
    fireEvent.click(screen.getByTestId("skill-install"));
    expect(onInstall).toHaveBeenCalledWith("plug_aaaa");
    fireEvent.click(screen.getByTestId("skill-uninstall"));
    expect(onUninstall).toHaveBeenCalledWith("plug_aaaa");
  });

  it("previews the active body and its allowed tools", () => {
    render(
      <SkillsPanel
        list={[writer]}
        active={view}
        invoked={[]}
        onList={vi.fn()}
        onSelect={vi.fn()}
        onToggle={vi.fn()}
        onInstall={vi.fn()}
        onUninstall={vi.fn()}
      />,
    );
    expect(screen.getByTestId("skill-detail")).toBeInTheDocument();
    expect(screen.getByText("# writer body")).toBeInTheDocument();
    expect(screen.getByText(/tools: fs.read/)).toBeInTheDocument();
  });

  it("renders the stream-derived invoked strip newest first", () => {
    render(
      <SkillsPanel
        list={[writer]}
        active={null}
        invoked={[
          { skillId: writer.id, argsHash: "a".repeat(64), turnId: "turn_1", toolCallIds: [], seq: 1 },
          { skillId: ghost.id, argsHash: "b".repeat(64), turnId: "turn_2", toolCallIds: [], seq: 2 },
        ]}
        onList={vi.fn()}
        onSelect={vi.fn()}
        onToggle={vi.fn()}
        onInstall={vi.fn()}
        onUninstall={vi.fn()}
      />,
    );
    const strip = screen.getByTestId("skill-invoked");
    const items = strip.querySelectorAll("li");
    expect(items).toHaveLength(2);
    // reverse() puts the higher seq (ghost) first.
    expect(items[0]).toHaveTextContent(shortOf(ghost.id));
  });
});

function shortOf(id: string): string {
  return id.replace(/^skill_/, "").slice(0, 8);
}
