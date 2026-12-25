/**
 * Unit tests for `@open-harness/sdk`, driven by an in-memory fake WebSocket so
 * they assert the pure wire behaviour: request/reply correlation, notification
 * routing, the auth handshake, JSON-RPC error mapping and `fetchToken`.
 */
import { describe, expect, it, vi } from "vitest";
import { HarnessClient, fetchToken, Codes, EVENT_KINDS, rangeCovers, rangeIsEmpty } from "../src/index.js";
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

describe("event kind surface (§17.2/§17.3, M6 PR-C + PR-D)", () => {
  it("carries every kind the harness speaks with its own voice", () => {
    // `system/message@1` is how a compaction notice, a budget warning or a
    // crash-recovery statement reaches the transcript; `session/end-seed@1` is the
    // boundary a derived history stops at and the trailer of every export.
    expect(EVENT_KINDS).toContain("system/message@1");
    expect(EVENT_KINDS).toContain("session/end-seed@1");
    // §32: the attribution record, written by the pipeline's post_process stage.
    expect(EVENT_KINDS).toContain("file/change@1");
    // The list mirrors `EventPayload::KINDS` in harness-core — §36.4 diffs the two
    // files, and the count is the early warning for a kind added on one side only.
    expect(EVENT_KINDS).toHaveLength(25);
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
