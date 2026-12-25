import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { ApprovalPanel, EventStreamPanel, LoginPanel, ToolsPanel } from "../src/components";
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
