/**
 * `@open-harness/sdk` — the TypeScript entry point.
 *
 * Re-exports the {@link HarnessClient} WebSocket client, the {@link fetchToken}
 * JWT mint helper and the wire types, so consumers `import { HarnessClient } from
 * "@open-harness/sdk"`.
 */
export { HarnessClient } from "./client.js";
export type {
  HarnessClientOptions,
  SocketFactory,
  SocketLike,
} from "./client.js";

export { fetchToken } from "./auth.js";
export type { FetchLike, FetchTokenOptions } from "./auth.js";

export { Codes, EVENT_KINDS } from "./types.js";
export type {
  ApiErrorCode,
  CheckpointClearResult,
  CheckpointReleaseResult,
  CheckpointSetResult,
  CheckpointStatus,
  CheckpointTransition,
  DeltaEvent,
  EventKind,
  InboundFrame,
  ReleaseNext,
  ReleaseNextEcho,
  RpcError,
  SessionEvent,
  SessionMeta,
  ToolCallResult,
  ToolDescriptor,
  TokenResponse,
} from "./types.js";
