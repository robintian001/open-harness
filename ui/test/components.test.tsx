import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { ApprovalPanel, CheckpointPanel, EventStreamPanel, LoginPanel, ToolsPanel } from "../src/components";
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
