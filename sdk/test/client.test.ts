/**
 * Unit tests for `@open-harness/sdk`, driven by an in-memory fake WebSocket so
 * they assert the pure wire behaviour: request/reply correlation, notification
 * routing, the auth handshake, JSON-RPC error mapping and `fetchToken`.
 */
import { describe, expect, it, vi } from "vitest";
import { HarnessClient, fetchToken, Codes } from "../src/index.js";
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
