/**
 * Unit tests for `@open-harness/sdk`, driven by an in-memory fake WebSocket so
 * they assert the pure wire behaviour: request/reply correlation, notification
 * routing, the auth handshake, JSON-RPC error mapping and `fetchToken`.
 */
import { describe, expect, it, vi } from "vitest";
import { HarnessClient, fetchToken, Codes, EVENT_KINDS, branchIsReadonly, rangeCovers, rangeIsEmpty, runIsOpen } from "../src/index.js";
import type { SocketLike } from "../src/index.js";

/** A controllable fake socket that records outbound frames. */
class FakeSocket implements SocketLike {
  readyState = 1;
  sent: string[] = [];
  onopen: ((ev?: unknown) => void) | null = null;
  onmessage: ((ev: { data: string | ArrayBuffer | Uint8Array }) => void) | null = null;
  onclose: ((ev?: unknown) => void) | null = null;
  onerror: ((ev?: unknown) => void) | null = null;
  send(data: string): void {
    this.sent.push(data);
  }
  close(): void {
    this.readyState = 3;
    this.onclose?.();
  }
  /** Simulate an inbound frame from the server. */
  receive(obj: unknown): void {
    this.onmessage?.({ data: JSON.stringify(obj) });
  }
  lastRequest() {
    return JSON.parse(this.sent[this.sent.length - 1]!);
  }
}

function makeClient(): HarnessClient {
  return new HarnessClient("ws://test/ws", {
    socketFactory: () => {
      const sock = new FakeSocket();
      // Fire open asynchronously so connect() resolves.
      setTimeout(() => sock.onopen?.(), 0);
      return sock;
    },
  });
}

/** Reach into the client's current socket to drive inbound frames in tests. */
function socketOf(client: HarnessClient): FakeSocket {
  return (client as unknown as { socket: FakeSocket }).socket;
}

describe("HarnessClient request/reply codec", () => {
  it("correlates a reply by id and resolves the result", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.healthPing();
    const req = sock.lastRequest();
    expect(req).toMatchObject({ jsonrpc: "2.0", method: "health/ping" });
    expect(typeof req.id).toBe("number");
    sock.receive({ jsonrpc: "2.0", id: req.id, result: { pong: true } });

    await expect(p).resolves.toEqual({ pong: true });
  });

  it("rejects with the JSON-RPC error object, preserving the code", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.sessionGet("missing");
    const req = sock.lastRequest();
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      error: { code: Codes.SessionNotFound, message: "no such session" },
    });

    await expect(p).rejects.toMatchObject({ code: Codes.SessionNotFound });
  });

  it("routes session/event notifications to subscribers", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const seen: unknown[] = [];
    client.onEvent((e) => seen.push(e));
    client.notify("event/subscribe", { session_id: "s1" });
    sock.receive({
      jsonrpc: "2.0",
      method: "session/event",
      params: { seq: 1, kind: "turn/start@1", session_id: "s1" },
    });

    expect(seen).toHaveLength(1);
    expect((seen[0] as { kind: string }).kind).toBe("turn/start@1");
  });

  it("unsubscribes when the returned disposer is called", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const handler = vi.fn();
    const off = client.onDelta(handler);
    off();
    sock.receive({
      jsonrpc: "2.0",
      method: "session/delta",
      params: { session_id: "s1", delta: "hi" },
    });
    expect(handler).not.toHaveBeenCalled();
  });

  it("auth handshake resolves scope from the reply", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.authenticate("jwt-thing");
    const req = sock.lastRequest();
    expect(req.method).toBe("auth");
    expect(req.params).toEqual({ token: "jwt-thing" });
    sock.receive({ jsonrpc: "2.0", id: req.id, result: { auth: "ok", scope: "acme/tenant" } });

    await expect(p).resolves.toEqual({ auth: "ok", scope: "acme/tenant" });
  });

  it("toolsCall sends {name, arguments} and returns the typed result", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.toolsCall("fs.read", { path: "a.txt" });
    const req = sock.lastRequest();
    expect(req.params).toEqual({ name: "fs.read", arguments: { path: "a.txt" } });
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: { status: "ok", content: "hi", truncated: false, duration_ms: 1, error: null },
    });
    await expect(p).resolves.toMatchObject({ status: "ok", content: "hi" });
  });

  it("rejects a request when the socket closes", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.configGet();
    sock.close();
    await expect(p).rejects.toMatchObject({ message: "connection closed" });
  });
});

describe("checkpoint method surface (§22.1, M6 PR-A)", () => {
  it("checkpointSet sends {session_id, at_event_id[, actor]} and returns the row state", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.checkpointSet("s1", "e-anchor", "ops");
    const req = sock.lastRequest();
    expect(req.method).toBe("checkpoint/set");
    expect(req.params).toEqual({ session_id: "s1", at_event_id: "e-anchor", actor: "ops" });
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        checkpoint_id: "cp1",
        session_id: "s1",
        at_event_id: "e-anchor",
        status: "armed",
      },
    });
    await expect(p).resolves.toMatchObject({ checkpoint_id: "cp1", status: "armed" });

    // `actor` is optional and must not appear when absent (server parses it as str).
    const q = client.checkpointSet("s1", "e-anchor");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", at_event_id: "e-anchor" });
    sock.receive({ jsonrpc: "2.0", id: sock.lastRequest().id, result: { status: "armed" } });
    await q;
  });

  it("checkpointClear sends {checkpoint_id}", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.checkpointClear("cp1");
    const req = sock.lastRequest();
    expect(req.method).toBe("checkpoint/clear");
    expect(req.params).toEqual({ checkpoint_id: "cp1" });
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: { checkpoint_id: "cp1", cleared: true, status: "cleared" },
    });
    await expect(p).resolves.toEqual({ checkpoint_id: "cp1", cleared: true, status: "cleared" });
  });

  it("checkpointRelease sends {checkpoint_id, next[, text]} and echoes the code-side next", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.checkpointRelease("cp1", "insert", "use the second plan");
    const req = sock.lastRequest();
    expect(req.method).toBe("checkpoint/release");
    expect(req.params).toEqual({
      checkpoint_id: "cp1",
      next: "insert",
      text: "use the second plan",
    });
    // `insert` is a request-side word only: the server answers with `advance`.
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: { checkpoint_id: "cp1", released: true, status: "released", next: "advance" },
    });
    await expect(p).resolves.toMatchObject({ released: true, status: "released", next: "advance" });

    const q = client.checkpointRelease("cp2", "stop");
    expect(sock.lastRequest().params).toEqual({ checkpoint_id: "cp2", next: "stop" });
    sock.receive({ jsonrpc: "2.0", id: sock.lastRequest().id, result: { next: "hold" } });
    await expect(q).resolves.toMatchObject({ next: "hold" });
  });

  it("classifies a 1011 reply as CHECKPOINT_WAITING, not an unknown error", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.sessionSend("s1", "while parked");
    const req = sock.lastRequest();
    expect(Codes.CheckpointWaiting).toBe(1011);
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      error: { code: 1011, message: "checkpoint hit; awaiting release" },
    });
    const err = await p.then(() => null).catch((e) => e as { code: number; message: string });
    expect(err?.code).toBe(Codes.CheckpointWaiting);
    // 1011 is distinct from 1007 BUSY: the right reaction is release, not retry.
    expect(err?.code).not.toBe(Codes.Busy);
  });
});

describe("event kind surface (§17.2/§17.3, M6 PR-C + PR-D + PR-E)", () => {
  it("carries every kind the harness speaks with its own voice", () => {
    // `system/message@1` is how a compaction notice, a budget warning or a
    // crash-recovery statement reaches the transcript; `session/end-seed@1` is the
    // boundary a derived history stops at and the trailer of every export.
    expect(EVENT_KINDS).toContain("system/message@1");
    expect(EVENT_KINDS).toContain("session/end-seed@1");
    // §32: the attribution record, written by the pipeline's post_process stage.
    expect(EVENT_KINDS).toContain("file/change@1");
    // §33: one verification run closing — the single kind for all three verdicts.
    expect(EVENT_KINDS).toContain("gate/result@1");
    // §34 (M6 PR-F): the promotion is an event, so the log is the only place it is recorded.
    expect(EVENT_KINDS).toContain("session/branch_promoted@1");
    // §17.2 (M7 A2): a plugin's tools entering/leaving the registry, incl. a hot-replace.
    expect(EVENT_KINDS).toContain("plugin/loaded@1");
    expect(EVENT_KINDS).toContain("plugin/unloaded@1");
    // §11 / §17.2 (M7 B1): the skill lifecycle — loaded/unloaded/invoked/toggle.
    expect(EVENT_KINDS).toContain("skill/loaded@1");
    expect(EVENT_KINDS).toContain("skill/unloaded@1");
    expect(EVENT_KINDS).toContain("skill/invoked@1");
    expect(EVENT_KINDS).toContain("skill/toggle@1");
    // §11 / §17.2 (M7 A3/A4): the core self-update flow — check/apply/abort/rollback.
    expect(EVENT_KINDS).toContain("update/check@1");
    expect(EVENT_KINDS).toContain("update/apply@1");
    expect(EVENT_KINDS).toContain("update/abort@1");
    expect(EVENT_KINDS).toContain("update/rollback@1");
    // §17.3 (M8-B): a workflow unit's relayed output — the durable copy of the
    // in-memory `{phase}/{unit}` map a downstream phase consumes.
    expect(EVENT_KINDS).toContain("workflow/unit-output@1");
    // The list mirrors `EventPayload::KINDS` in harness-core — §36.4 diffs the two
    // files, and the count is the early warning for a kind added on one side only.
    expect(EVENT_KINDS).toHaveLength(38);
    expect(new Set(EVENT_KINDS).size).toBe(EVENT_KINDS.length);
  });
});

describe("attribution surface (§32, M6 PR-D)", () => {
  it("attributionLookup sends {session_id, file, line} and returns the chain", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.attributionLookup("s1", "src/main.rs", 42);
    const req = sock.lastRequest();
    expect(req.method).toBe("attribution/lookup");
    expect(req.params).toEqual({ session_id: "s1", file: "src/main.rs", line: 42 });
    const chain = [
      {
        change_id: "chg-bare-uuid",
        file: "src/main.rs",
        old_range: { start: 40, end: 41 },
        new_range: { start: 40, end: 44 },
        event_id: "evt-1",
        event_seq: 17,
        task_id: null,
        intent_version: 3,
        supersedes: null,
      },
    ];
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: { session_id: "s1", file: "src/main.rs", line: 42, chain },
    });
    const got = await p;
    expect(got.chain).toHaveLength(1);
    // `event_seq` is what makes the reply jumpable without a second round trip (§19).
    expect(got.chain[0]!.event_seq).toBe(17);
    expect(rangeCovers(got.chain[0]!.new_range, 42)).toBe(true);
  });

  it("attributionHistory maps the camelCase filters onto the wire's snake_case", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const byTask = client.attributionHistory("s1", { taskId: "t1", limit: 5 });
    expect(sock.lastRequest().method).toBe("attribution/history");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", task_id: "t1", limit: 5 });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { session_id: "s1", count: 0, changes: [] },
    });
    await expect(byTask).resolves.toMatchObject({ count: 0 });

    const byEvent = client.attributionHistory("s1", { eventId: "e1" });
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", event_id: "e1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { session_id: "s1", count: 1, changes: [{ change_id: "c1" }] },
    });
    await expect(byEvent).resolves.toMatchObject({ count: 1 });

    // No filter at all is the session's whole history, and no stray keys appear.
    const all = client.attributionHistory("s1");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1" });
    sock.receive({ jsonrpc: "2.0", id: sock.lastRequest().id, result: { count: 0 } });
    await expect(all).resolves.toEqual({ count: 0 });
  });

  it("classifies a 1012 reply as ATTRIBUTION_MISS, not an empty chain", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.attributionLookup("s1", "README.md", 999);
    const req = sock.lastRequest();
    expect(Codes.AttributionMiss).toBe(1012);
    sock.receive({ jsonrpc: "2.0", id: req.id, error: { code: 1012, message: "no block owns that line" } });
    const err = await p.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.AttributionMiss);
    // 1012 says "this line is not ours"; a disabled index says nothing, so the two must
    // not collapse into the same UI state (§24.2).
    expect(err?.code).not.toBe(Codes.ToolNotFound);
  });

  it("treats §32's empty range as a marker rather than a line span", () => {
    // A pure insertion has an old range with nothing in it; rendering it as line 5 → 4
    // would be worse than rendering nothing.
    expect(rangeIsEmpty({ start: 5, end: 4 })).toBe(true);
    expect(rangeCovers({ start: 5, end: 4 }, 5)).toBe(false);
    expect(rangeIsEmpty({ start: 1, end: 3 })).toBe(false);
    expect(rangeCovers({ start: 1, end: 3 }, 3)).toBe(true);
    expect(rangeCovers({ start: 1, end: 3 }, 4)).toBe(false);
  });
});

describe("gate surface (§33, M6 PR-E)", () => {
  /** One closed L1 row, spelled the way `gate/*` serialises it (§17.3's field names). */
  function passedRun(over: Record<string, unknown> = {}) {
    return {
      verification_id: "ver-1",
      session_id: "s1",
      scope: "acme/tenant",
      task_id: "task-1",
      trace_event_id: "evt-9",
      level: "l1",
      kind: "unit",
      command: { argv: ["cargo", "check", "--workspace", "--all-targets"], timeout_secs: 900 },
      command_line: "cargo check --workspace --all-targets",
      status: "passed",
      verdict: "passed",
      failures: [],
      duration_ms: 4210,
      branch: "main",
      ...over,
    };
  }

  it("gateRun sends {session_id, task_id, level[, kinds][, requires]}", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.gateRun("s1", "task-1", "l1");
    const req = sock.lastRequest();
    expect(req.method).toBe("gate/run");
    // Omitting `kinds` means "every command the level advertises", so the key stays off
    // the wire instead of arriving as an empty filter.
    expect(req.params).toEqual({ session_id: "s1", task_id: "task-1", level: "l1" });
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        session_id: "s1",
        task_id: "task-1",
        level: "l1",
        verdict: "passed",
        passed: true,
        duration_ms: 4210,
        runs: [passedRun()],
        regressions: [],
        bars: [],
        blocked: null,
      },
    });
    const got = await p;
    expect(got.passed).toBe(true);
    expect(got.runs[0]!.verdict).toBe("passed");
    // One uuid, one spelling: the row never echoes back a bare `id`.
    expect(got.runs[0]!.verification_id).toBe("ver-1");
    expect((got.runs[0] as unknown as { id?: string }).id).toBeUndefined();

    const q = client.gateRun("s1", "task-2", "l0", {
      kinds: ["lint"],
      requires: ["task-1"],
    });
    expect(sock.lastRequest().params).toEqual({
      session_id: "s1",
      task_id: "task-2",
      level: "l0",
      kinds: ["lint"],
      requires: ["task-1"],
    });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { verdict: "skipped", passed: false, runs: [], regressions: [], bars: [], blocked: null },
    });
    // A skipped level is neither a green light nor a failure (§33).
    await expect(q).resolves.toMatchObject({ verdict: "skipped", passed: false });
  });

  it("gateStatus reads one run back and gate/list reports the strip", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.gateStatus("s1", "ver-1");
    expect(sock.lastRequest().method).toBe("gate/status");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", verification_id: "ver-1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: {
        session_id: "s1",
        verification_id: "ver-1",
        task_id: "task-1",
        status: "passed",
        verdict: "passed",
        run: passedRun(),
      },
    });
    await expect(p).resolves.toMatchObject({ verification_id: "ver-1", status: "passed" });

    const q = client.gateList("s1", { taskId: "task-1", level: "l1", limit: 5 });
    expect(sock.lastRequest().method).toBe("gate/list");
    expect(sock.lastRequest().params).toEqual({
      session_id: "s1",
      task_id: "task-1",
      level: "l1",
      limit: 5,
    });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: {
        session_id: "s1",
        count: 2,
        runs: [passedRun(), passedRun({ verification_id: "ver-0", status: "running", verdict: null })],
        advertised: ["l0", "l1", "l2"],
        enabled: true,
        bars: [
          {
            task_id: "task-1",
            requires: "task-0",
            gate: "l1",
            summary: "task task-0 needs task task-1 to pass gate l1",
            reason: "task-1 is blocked: its newest run is failed",
          },
        ],
        blocked: {
          task_id: "task-1",
          requires: "task-0",
          gate: "l1",
          summary: "task task-0 needs task task-1 to pass gate l1",
          reason: "task-1 is blocked: its newest run is failed",
        },
      },
    });
    const got = await q;
    expect(got.advertised).toEqual(["l0", "l1", "l2"]);
    // An open row has no verdict yet; `runIsOpen` is how a panel tells amber from green.
    expect(runIsOpen(got.runs[1]!)).toBe(true);
    expect(got.runs[1]!.verdict).toBeNull();
    expect(runIsOpen(got.runs[0]!)).toBe(false);
    // The strip's wording is core's, so the panel and a refused 1009 cannot disagree.
    expect(got.blocked?.reason).toContain("is blocked:");

    // No filter is the session's whole run history.
    const all = client.gateList("s1");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { count: 0, runs: [], advertised: [], enabled: false, bars: [], blocked: null },
    });
    await expect(all).resolves.toMatchObject({ count: 0, enabled: false });
  });

  it("separates a 1009 verdict from a -32602 config mistake (§24.2)", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const unknown = client.gateStatus("s1", "ver-missing");
    const req = sock.lastRequest();
    expect(Codes.TaskGateUnmet).toBe(1009);
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      error: { code: Codes.TaskGateUnmet, message: "no such verification run" },
    });
    const err = await unknown.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.TaskGateUnmet);

    // L3 not advertised by `[gate].levels` is a caller/config error, not a verdict about
    // a task, so it must not arrive under the same code.
    const unadvertised = client.gateRun("s1", "task-1", "l3");
    const req2 = sock.lastRequest();
    sock.receive({
      jsonrpc: "2.0",
      id: req2.id,
      error: { code: -32602, message: "gate level l3 is not in [gate].levels" },
    });
    const err2 = await unadvertised.then(() => null).catch((e) => e as { code: number });
    expect(err2?.code).toBe(-32602);
    expect(err2?.code).not.toBe(Codes.TaskGateUnmet);
  });
});

describe("replay (§34)", () => {
  function recordOf(over: Record<string, unknown> = {}) {
    return {
      replay_id: "rpl-1",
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
  const diffOf = {
    branch: "branch_1",
    from_seq: 7,
    trunk: [{ seq: 8, kind: "assistant/message@1", summary: "sha:aaa", tokens: 12 }],
    replay: [{ seq: 8, kind: "tool/call@1", summary: "sha:bbb", tokens: 30 }],
    diverged_at: [0],
    trunk_tokens: 12,
    replay_tokens: 30,
    promoted: false,
  };

  it("replayStart omits an unset model and reports the branch it wrote", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.replayStart("s1", "evt-7", "换个写法");
    const req = sock.lastRequest();
    expect(req.method).toBe("replay/start");
    // No `model` key: an absent override means "the trunk's own model", and sending `null`
    // would make the record's `model` field ambiguous.
    expect(req.params).toEqual({
      session_id: "s1",
      from_event_id: "evt-7",
      new_instruction: "换个写法",
    });
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        session_id: "s1",
        replay_id: "rpl-1",
        branch: "branch_1",
        record: recordOf(),
        diff: diffOf,
      },
    });
    const got = await p;
    expect(got.record.status).toBe("completed");
    expect(got.branch).toBe("branch_1");
    expect(got.diff.diverged_at).toEqual([0]);
    expect(branchIsReadonly(got.record)).toBe(true);

    const q = client.replayStart("s1", "evt-7", "换个模型", { model: "gpt-4o-mini" });
    expect(sock.lastRequest().params).toEqual({
      session_id: "s1",
      from_event_id: "evt-7",
      new_instruction: "换个模型",
      model: "gpt-4o-mini",
    });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { record: recordOf({ model: "gpt-4o-mini" }), diff: diffOf },
    });
    await expect(q).resolves.toMatchObject({ record: { model: "gpt-4o-mini" } });
  });

  it("replayStatus answers writability, and a promotion releases it", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.replayStatus("s1", "rpl-1");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", replay_id: "rpl-1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: {
        ...recordOf(),
        trunk_sees_branch: false,
        writable: false,
        readonly_reason: "session s1 is on branch branch_1 and a replay branch is read-only",
      },
    });
    const st = await p;
    expect(st.writable).toBe(false);
    expect(st.trunk_sees_branch).toBe(false);
    expect(st.readonly_reason).toContain("read-only");

    const q = client.replayPromote("s1", "rpl-1");
    expect(sock.lastRequest().method).toBe("replay/promote");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", replay_id: "rpl-1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { ...recordOf({ status: "promoted", readonly: false }), writable: true, trunk_events: 12 },
    });
    const promoted = await q;
    expect(promoted.writable).toBe(true);
    expect(branchIsReadonly(promoted)).toBe(false);
  });

  it("replayDiff names a branch either way, never both", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const byBranch = client.replayDiff("s1", { branch: "branch_1" });
    expect(sock.lastRequest().method).toBe("replay/diff");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", branch: "branch_1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { session_id: "s1", diff: diffOf },
    });
    await expect(byBranch).resolves.toMatchObject({ diff: { promoted: false } });

    const byId = client.replayDiff("s1", { replayId: "rpl-1" });
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", replay_id: "rpl-1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { session_id: "s1", diff: diffOf },
    });
    await expect(byId).resolves.toMatchObject({ diff: { replay_tokens: 30, trunk_tokens: 12 } });
  });

  it("keeps 1010 apart from 1007, and sends a branch only when one is named (§24.2)", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    expect(Codes.ReplayReadonly).toBe(1010);
    const plain = client.sessionSend("s1", "hi");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", text: "hi" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { session_id: "s1", branch: "main", streaming: true },
    });
    await expect(plain).resolves.toMatchObject({ branch: "main" });

    const onBranch = client.sessionSend("s1", "继续改", { branch: "branch_1" });
    expect(sock.lastRequest().params).toEqual({
      session_id: "s1",
      text: "继续改",
      branch: "branch_1",
    });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      error: { code: Codes.ReplayReadonly, message: "replay branch is read-only" },
    });
    const err = await onBranch.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.ReplayReadonly);
    // A busy session is somebody else's turn; a read-only branch is this caller's address.
    expect(err?.code).not.toBe(Codes.Busy);
  });
});

describe("intent/task surface (§14, M6 PR-G)", () => {
  it("intentCreate defaults away an unset source and returns the v1", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.intentCreate("s1", "把导出改成 CSV");
    const req = sock.lastRequest();
    expect(req.method).toBe("intent/create");
    // No `source` key when omitted: the server defaults it to user_edit, and sending
    // `null` would be an unknown source rather than a default.
    expect(req.params).toEqual({ session_id: "s1", statement: "把导出改成 CSV" });
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      result: { intent_id: "int-1", version: 1, source: "user_edit", supersedes: null },
    });
    await expect(p).resolves.toMatchObject({ version: 1, supersedes: null });

    const q = client.intentCreate("s1", "回滚", { source: "regression_feedback" });
    expect(sock.lastRequest().params).toEqual({
      session_id: "s1",
      statement: "回滚",
      source: "regression_feedback",
    });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { intent_id: "int-2", version: 1, source: "regression_feedback", supersedes: null },
    });
    await expect(q).resolves.toMatchObject({ source: "regression_feedback" });
  });

  it("intentGet/List read the chain, taskList omits an unset limit", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const g = client.intentGet("s1", "int-1");
    expect(sock.lastRequest()).toMatchObject({ method: "intent/get" });
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", intent_id: "int-1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: {
        intent_id: "int-1",
        head: 2,
        revisions: [
          { version: 1, statement: "初稿", supersedes: null, source: "user_edit" },
          { version: 2, statement: "改法", supersedes: 1, source: "user_edit" },
        ],
      },
    });
    await expect(g).resolves.toMatchObject({ head: 2, revisions: [{ version: 1 }, { version: 2 }] });

    const l = client.intentList("s1");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { session_id: "s1", count: 1, intents: [] },
    });
    await expect(l).resolves.toMatchObject({ count: 1 });

    const t = client.taskList("s1");
    expect(sock.lastRequest().method).toBe("task/list");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { session_id: "s1", count: 0, tasks: [] },
    });
    await expect(t).resolves.toMatchObject({ count: 0 });
  });

  it("taskStateSet forwards reason/actor only when set", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.taskStateSet("s1", "task-1", "running");
    expect(sock.lastRequest().method).toBe("task/state/set");
    expect(sock.lastRequest().params).toEqual({ session_id: "s1", task_id: "task-1", to: "running" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { task_id: "task-1", from: "pending", to: "running", reason: null, actor: "a-1" },
    });
    await expect(p).resolves.toMatchObject({ from: "pending", to: "running" });

    const q = client.taskStateSet("s1", "task-1", "done", { reason: "验收通过", actor: "agent-9" });
    expect(sock.lastRequest().params).toEqual({
      session_id: "s1",
      task_id: "task-1",
      to: "done",
      reason: "验收通过",
      actor: "agent-9",
    });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { task_id: "task-1", from: "running", to: "done", reason: "验收通过", actor: "agent-9" },
    });
    await expect(q).resolves.toMatchObject({ to: "done", actor: "agent-9" });
  });

  it("separates a 1008 stale-base verdict from a -32602 ahead-base mistake (§24.2)", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    expect(Codes.IntentVersionStale).toBe(1008);

    const stale = client.intentUpdate("s1", "int-1", "再改", 1);
    const req = sock.lastRequest();
    expect(req.method).toBe("intent/update");
    expect(req.params).toEqual({
      session_id: "s1",
      intent_id: "int-1",
      statement: "再改",
      intent_version: 1,
    });
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      error: { code: Codes.IntentVersionStale, message: "intent is at v2, base v1 is stale" },
    });
    const err = await stale.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.IntentVersionStale);

    // A base ahead of the head is a bad anchor, not a concurrency verdict, so it must not
    // arrive under 1008.
    const ahead = client.intentUpdate("s1", "int-1", "超前", 9);
    const req2 = sock.lastRequest();
    sock.receive({
      jsonrpc: "2.0",
      id: req2.id,
      error: { code: -32602, message: "intent_version v9 is ahead of head v2" },
    });
    const err2 = await ahead.then(() => null).catch((e) => e as { code: number });
    expect(err2?.code).toBe(-32602);
    expect(err2?.code).not.toBe(Codes.IntentVersionStale);
  });
});

describe("update method surface (§11 / §24.1, M7 A5)", () => {
  it("updateCheck omits current_version unless given", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const p = client.updateCheck();
    expect(sock.lastRequest().method).toBe("update/check");
    expect(sock.lastRequest().params).toEqual({});
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { enabled: true, channel: "stable", current_version: "0.6.0", available_version: "0.7.0", manifest_id: "m1" },
    });
    await expect(p).resolves.toMatchObject({ enabled: true, available_version: "0.7.0" });

    const q = client.updateCheck("0.5.0");
    expect(sock.lastRequest().params).toEqual({ current_version: "0.5.0" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { enabled: false, channel: "stable", current_version: "0.5.0" },
    });
    await expect(q).resolves.toMatchObject({ enabled: false });
  });

  it("updateApply / updateRollback forward target only when set", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const a = client.updateApply();
    expect(sock.lastRequest().method).toBe("update/apply");
    expect(sock.lastRequest().params).toEqual({});
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { target: "/usr/bin/harness", duration_ms: 3, applied: [] },
    });
    await expect(a).resolves.toMatchObject({ duration_ms: 3 });

    const r = client.updateRollback("/usr/bin/harness");
    expect(sock.lastRequest().method).toBe("update/rollback");
    expect(sock.lastRequest().params).toEqual({ target: "/usr/bin/harness" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { target: "/usr/bin/harness", rollback: { target: "core", manifest_id: "m1", backup_path: "/x.old" } },
    });
    await expect(r).resolves.toMatchObject({ rollback: { manifest_id: "m1" } });
  });

  it("updateStatus reads the queue and 1013 surfaces as UpdateUnavailable", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    expect(Codes.UpdateUnavailable).toBe(1013);

    const s = client.updateStatus();
    expect(sock.lastRequest().method).toBe("update/status");
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { manifests: [{ manifest_id: "m1", target: "core", version: "0.7.0", channel: "stable", status: "pending", created_at: 1 }] },
    });
    await expect(s).resolves.toMatchObject({ manifests: [{ manifest_id: "m1", status: "pending" }] });

    const off = client.updateApply();
    const req = sock.lastRequest();
    sock.receive({
      jsonrpc: "2.0",
      id: req.id,
      error: { code: Codes.UpdateUnavailable, message: "self-update is off" },
    });
    const err = await off.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.UpdateUnavailable);
  });
});

describe("skill method surface (§11 / §24.1, M7 B4)", () => {
  it("skillList / skillGet carry the right params and codes", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    expect(Codes.SkillNotFound).toBe(1014);
    expect(Codes.SkillDenied).toBe(1015);

    const l = client.skillList();
    expect(sock.lastRequest().method).toBe("skill/list");
    expect(sock.lastRequest().params).toEqual({});
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { skills: [{ id: "s1", name: "writer", enabled: true, scope: "local/default", source: { kind: "plugin", plugin_id: "p1" } }] },
    });
    await expect(l).resolves.toMatchObject({ skills: [{ id: "s1", name: "writer" }] });

    const g = client.skillGet("s1");
    expect(sock.lastRequest().method).toBe("skill/get");
    expect(sock.lastRequest().params).toEqual({ skill_id: "s1" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      error: { code: Codes.SkillNotFound, message: "no skill s1" },
    });
    const err = await g.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.SkillNotFound);
  });

  it("skillToggle sends enabled only when given", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const flip = client.skillToggle("s1");
    expect(sock.lastRequest().method).toBe("skill/toggle");
    expect(sock.lastRequest().params).toEqual({ skill_id: "s1" });
    sock.receive({ jsonrpc: "2.0", id: sock.lastRequest().id, result: { skill_id: "s1", enabled: false } });
    await expect(flip).resolves.toMatchObject({ enabled: false });

    const off = client.skillToggle("s1", false);
    expect(sock.lastRequest().params).toEqual({ skill_id: "s1", enabled: false });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      error: { code: Codes.SkillDenied, message: "skill denied" },
    });
    const err = await off.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.SkillDenied);
  });

  it("skillInstall / skillUninstall address a plugin by id", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const inst = client.skillInstall("p1");
    expect(sock.lastRequest().method).toBe("skill/install");
    expect(sock.lastRequest().params).toEqual({ plugin_id: "p1" });
    sock.receive({ jsonrpc: "2.0", id: sock.lastRequest().id, result: { plugin_id: "p1", installed: 2 } });
    await expect(inst).resolves.toMatchObject({ installed: 2 });

    const un = client.skillUninstall("p1");
    expect(sock.lastRequest().method).toBe("skill/uninstall");
    expect(sock.lastRequest().params).toEqual({ plugin_id: "p1" });
    sock.receive({ jsonrpc: "2.0", id: sock.lastRequest().id, result: { plugin_id: "p1", removed: 2 } });
    await expect(un).resolves.toMatchObject({ removed: 2 });
  });
});

describe("audit method surface (§18 / §24.1, M7 C1)", () => {
  it("auditList omits absent filters and echoes the durable chain", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const all = client.auditList();
    expect(sock.lastRequest().method).toBe("audit/list");
    expect(sock.lastRequest().params).toEqual({});
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: {
        available: true,
        scope: "local/default",
        count: 1,
        entries: [
          { audit_id: "a1", ts: 1, scope: "local/default", actor: "u", kind: "session/start", target: "s1", payload: {}, prev_hash: "0", hash: "h1" },
        ],
      },
    });
    await expect(all).resolves.toMatchObject({ available: true, count: 1, entries: [{ kind: "session/start" }] });

    const filtered = client.auditList({ scope: "org/x", kind: "tools/call", limit: 10 });
    expect(sock.lastRequest().params).toEqual({ scope: "org/x", kind: "tools/call", limit: 10 });
    // A cross-tenant read is refused 1003 (the shared code, no new kind needed).
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      error: { code: Codes.ScopeDenied, message: "scope not reachable (§27)" },
    });
    const err = await filtered.then(() => null).catch((e) => e as { code: number });
    expect(err?.code).toBe(Codes.ScopeDenied);
  });

  it("auditVerify sends scope only when given and reports the chain status", async () => {
    const client = makeClient();
    await client.connect();
    const sock = socketOf(client);

    const own = client.auditVerify();
    expect(sock.lastRequest().method).toBe("audit/verify");
    expect(sock.lastRequest().params).toEqual({});
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { available: true, scope: "local/default", ok: true, rows: 3, broken_at: null, reason: null },
    });
    await expect(own).resolves.toMatchObject({ available: true, ok: true, rows: 3 });

    const named = client.auditVerify("org/x");
    expect(sock.lastRequest().params).toEqual({ scope: "org/x" });
    sock.receive({
      jsonrpc: "2.0",
      id: sock.lastRequest().id,
      result: { available: false, ok: true, rows: 0, reason: "this backend keeps no audit table (§18)" },
    });
    await expect(named).resolves.toMatchObject({ available: false, ok: true });
  });
});

describe("fetchToken", () => {
  it("POSTs to /auth/token and parses the bearer response", async () => {
    const calls: { url: string; init: Record<string, unknown> }[] = [];
    const fakeFetch = vi.fn(async (url: string, init: Record<string, unknown>) => {
      calls.push({ url, init });
      return {
        ok: true,
        status: 200,
        text: async () => JSON.stringify({ access_token: "abc", token_type: "Bearer", expires_in: 3600 }),
      };
    });
    const resp = await fetchToken("http://127.0.0.1:8765/", {
      subject: "tenant-1",
      scope: "acme/tenant",
      bootstrapToken: "boot",
      fetchImpl: fakeFetch as never,
    });
    expect(resp.access_token).toBe("abc");
    expect(calls[0]!.url).toBe("http://127.0.0.1:8765/auth/token");
    const init = calls[0]!.init;
    expect(init.method).toBe("POST");
    expect((init.headers as Record<string, string>).authorization).toBe("Bearer boot");
    expect(JSON.parse(init.body as string)).toEqual({ subject: "tenant-1", scope: "acme/tenant" });
  });

  it("throws on a non-2xx response", async () => {
    const fakeFetch = vi.fn(async () => ({ ok: false, status: 503, text: async () => "no key" }));
    await expect(fetchToken("http://h", { fetchImpl: fakeFetch as never })).rejects.toThrow(/503/);
  });
});
