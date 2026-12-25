/**
 * Wire types for the open-harness §24 JSON-RPC/WS protocol.
 *
 * These mirror the Rust server exactly: the request/response envelope from
 * `harness-server/src/rpc.rs`, the method table from `handlers/mod.rs`, the two
 * notification streams (`session/event`, `session/delta`) and the §17 event
 * `kind` vocabulary (the 22 payload kinds, unchanged since M1 — new kinds are
 * additive only, so this union grows but never breaks).
 */

/** Standard JSON-RPC 2.0 error codes plus the harness domain codes (§24.1/§24.2). */
export const Codes = {
  ParseError: -32700,
  InvalidRequest: -32600,
  MethodNotFound: -32601,
  InvalidParams: -32602,
  InternalError: -32603,
  SessionNotFound: 1001,
  Unauthorized: 1002,
  ScopeDenied: 1003,
  ApprovalRequired: 1004,
  ToolNotFound: 1005,
  Busy: 1007,
} as const;

/** The `kind` discriminator carried by every persisted session event (§17). */
export type EventKind =
  | "turn/start@1"
  | "turn/end@1"
  | "step/start@1"
  | "step/end@1"
  | "user/message@1"
  | "assistant/message@1"
  | "assistant/attempt@1"
  | "tool/call@1"
  | "tool/result@1"
  | "request/header@1"
  | "request/context@1"
  | "compaction/apply@1"
  | "approval/request@1"
  | "approval/decision@1"
  | "subagent/spawn@1"
  | "subagent/result@1"
  | "team/assign@1"
  | "workflow/phase@1"
  | "task/state@1"
  | "intent/version@1"
  | "checkpoint/hit@1"
  | "goal/state@1";

/** A decoded event frame pushed on the `session/event` notification (§17). */
export interface SessionEvent {
  seq: number;
  /**
   * Backend-assigned identity (§17.1). Present on every event that has gone
   * through a store; it is what `parent_event_id` and `checkpoint/set`'s
   * `at_event_id` point at. Bare uuid on the wire — no `ses_`-style prefix.
   */
  event_id?: string;
  ts: number;
  session_id: string;
  scope: string;
  branch: string;
  kind: EventKind | string;
  parent_event_id?: string;
  task_id?: string;
  /** `[intent_id, version]`, mirroring the Rust tuple (§32 attribution). */
  intent_version?: [string, number];
  /** Payload-specific fields are flattened alongside the envelope. */
  data?: Record<string, unknown>;
  [key: string]: unknown;
}

export interface ToolDescriptor {
  name: string;
  description: string;
  parameters: Record<string, unknown>;
}

export interface SessionMeta {
  session_id: string;
  scope?: string;
  [key: string]: unknown;
}

/** The `tools/call` result shape from the server handler (§24.2). */
export interface ToolCallResult {
  status: "ok" | "error";
  content: string;
  truncated: boolean;
  duration_ms: number;
  error: string | null;
}

/** A `session/delta` streaming notification body (§5.4). */
export interface DeltaEvent {
  session_id: string;
  delta: string;
}

export interface RpcError {
  code: number;
  message: string;
  data?: unknown;
}

/** An inbound JSON-RPC frame: a reply (has `id`) or a notification (has `method`). */
export interface InboundFrame {
  jsonrpc: "2.0";
  id?: number | string | null;
  method?: string;
  params?: unknown;
  result?: unknown;
  error?: RpcError;
}

/** Access token mint response from `POST /auth/token` (§24.3, M5). */
export interface TokenResponse {
  access_token: string;
  token_type: "Bearer";
  expires_in: number;
}
