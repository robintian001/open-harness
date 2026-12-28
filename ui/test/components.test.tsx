import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import {
  ApprovalPanel,
  AttributionPanel,
  CheckpointPanel,
  EventStreamPanel,
  GatePanel,
  LoginPanel,
  ToolsPanel,
} from "../src/components";
import type { SessionEvent } from "@open-harness/sdk";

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
