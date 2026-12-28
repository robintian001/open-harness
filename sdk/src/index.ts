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

export { Codes, EVENT_KINDS, branchIsReadonly, rangeCovers, rangeIsEmpty, runIsOpen } from "./types.js";
export type {
  ApiErrorCode,
  AttributionChange,
  AttributionHistoryResult,
  AttributionLookupResult,
  BranchDiff,
  BranchPromotedData,
  BranchStep,
  CheckpointClearResult,
  CheckpointReleaseResult,
  CheckpointSetResult,
  CheckpointStatus,
  CheckpointTransition,
  DeltaEvent,
  EventKind,
  FileChangeData,
  GateBar,
  GateCommandSpec,
  GateFailure,
  GateKind,
  GateLevel,
  GateListResult,
  GateResultData,
  GateRunResult,
  GateStatusResult,
  GateVerdict,
  InboundFrame,
  IntentCreateResult,
  IntentListResult,
  IntentRevision,
  IntentSource,
  IntentUpdateResult,
  IntentView,
  LineRange,
  ReleaseNext,
  ReleaseNextEcho,
  ReplayDiffResult,
  ReplayPromoteResult,
  ReplayRecord,
  ReplayStartResult,
  ReplayStatus,
  ReplayStatusResult,
  RpcError,
  SessionEvent,
  SessionMeta,
  TaskListResult,
  TaskStateSetResult,
  TaskStatus,
  TaskView,
  ToolCallResult,
  ToolDescriptor,
  TokenResponse,
  VerificationRun,
  VerificationStatus,
} from "./types.js";
