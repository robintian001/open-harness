/**
 * Wire types for the open-harness §24 JSON-RPC/WS protocol.
 *
 * These mirror the Rust server exactly: the request/response envelope from
 * `harness-server/src/rpc.rs`, the method table from `handlers/mod.rs`, the two
 * notification streams (`session/event`, `session/delta`) and the §17 event
 * `kind` vocabulary (33 kinds as of M7 B1 — new kinds are additive only, so this
 * union grows but never breaks).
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
  BudgetExceeded: 1006,
  Busy: 1007,
  IntentVersionStale: 1008,
  TaskGateUnmet: 1009,
  ReplayReadonly: 1010,
  CheckpointWaiting: 1011,
  AttributionMiss: 1012,
  UpdateUnavailable: 1013,
  SkillNotFound: 1014,
  SkillDenied: 1015,
} as const;

/**
 * The §24.2 domain value range. Mirrors `harness_core::error::codes` 1001–1015;
 * consumers switch on this instead of magic numbers (same table the UI uses).
 */
export type ApiErrorCode =
  | typeof Codes.SessionNotFound
  | typeof Codes.Unauthorized
  | typeof Codes.ScopeDenied
  | typeof Codes.ApprovalRequired
  | typeof Codes.ToolNotFound
  | typeof Codes.BudgetExceeded
  | typeof Codes.Busy
  | typeof Codes.IntentVersionStale
  | typeof Codes.TaskGateUnmet
  | typeof Codes.ReplayReadonly
  | typeof Codes.CheckpointWaiting
  | typeof Codes.AttributionMiss
  | typeof Codes.UpdateUnavailable
  | typeof Codes.SkillNotFound
  | typeof Codes.SkillDenied;

/**
 * Lifecycle of a `checkpoint/set` anchor (§14.3, §22.1). The server serialises it
 * with `CheckpointStatus::as_str`, so these four strings are the wire truth.
 */
export type CheckpointStatus = "armed" | "hit" | "released" | "cleared";

/** The caller's three-way answer to a parked turn (§22.1). */
export type ReleaseNext = "continue" | "insert" | "stop";

/**
 * `next` as echoed back by `checkpoint/release`: the code-side names, where both
 * `continue` and `insert` map to `advance` and `stop` maps to `hold`.
 */
export type ReleaseNextEcho = "advance" | "hold";

/** `checkpoint/set` response (`handlers/checkpoint.rs::set`). */
export interface CheckpointSetResult {
  checkpoint_id: string;
  session_id: string;
  at_event_id: string;
  status: CheckpointStatus;
}

/** `checkpoint/clear` response. */
export interface CheckpointClearResult {
  checkpoint_id: string;
  cleared: boolean;
  status: CheckpointStatus;
}

/** `checkpoint/release` response. */
export interface CheckpointReleaseResult {
  checkpoint_id: string;
  released: boolean;
  status: CheckpointStatus;
  next: ReleaseNextEcho;
}

/** The `transition` discriminator of a `checkpoint/hit@1` event (§22.1). */
export type CheckpointTransition = "hit" | "released" | "cleared";

/**
 * Every event `kind` the server can put on the wire (§17.2/§17.3).
 *
 * This list is the mirror of `EventPayload::KINDS` in
 * `crates/harness-core/src/event/payload.rs`; §36.4 carries the command that diffs the
 * two. A kind the server publishes and this list lacks still typechecks — `SessionEvent.kind`
 * is `EventKind | string` — but the timeline would render it unlabelled.
 */
export const EVENT_KINDS = [
  "turn/start@1",
  "turn/end@1",
  "step/start@1",
  "step/end@1",
  "user/message@1",
  "assistant/message@1",
  "assistant/attempt@1",
  "tool/call@1",
  "tool/result@1",
  "request/header@1",
  "request/context@1",
  "compaction/apply@1",
  "approval/request@1",
  "approval/decision@1",
  "subagent/spawn@1",
  "subagent/result@1",
  "team/assign@1",
  "workflow/phase@1",
  // §17.3 (M8-B): a workflow unit's relayed output, the durable copy of the
  // in-memory `{phase}/{unit}` map a downstream phase consumes.
  "workflow/unit-output@1",
  "task/state@1",
  "intent/version@1",
  "checkpoint/hit@1",
  // §17.2 (M6 PR-C): the harness's own channel, and the boundary a derived history
  // stops at. `session/end-seed@1` also closes every `session/export` stream.
  "system/message@1",
  "session/end-seed@1",
  "goal/state@1",
  // §32 (M6 PR-D): one attributed change to one file, emitted by the pipeline's
  // `post_process` stage (§23 stage 6) whenever a tool touched the workspace.
  "file/change@1",
  // §33 (M6 PR-E): one executed verification, one per command of the level. A run that
  // never finished publishes nothing — `pending`/`running` have no verdict (§17.3).
  "gate/result@1",
  // §34 (M6 PR-F): the only place a branch's promotion is recorded — an append on the trunk,
  // which is what makes the branch's rows part of the trunk's derived history (§34 「新提交」).
  "session/branch_promoted@1",
  // §17.2 (M7 A2): a plugin's tools joining or leaving the registry, including a runtime
  // hot-replace. The log records the change; it never rewrites what the plugin already did.
  "plugin/loaded@1",
  "plugin/unloaded@1",
  // §11 / §17.2 (M7 B1): the skill lifecycle — a SKILL.md or plugin-shipped skill
  // loading, unloading, being invoked in a turn, or having its enabled flag toggled.
  "skill/loaded@1",
  "skill/unloaded@1",
  "skill/invoked@1",
  "skill/toggle@1",
  // §11 / §17.2 (M7 A3): the core self-update flow — a check against a release channel,
  // a pending manifest applied onto a binary, and an abort that names the live turns the
  // swap interrupted (§15.2 restart handoff). `update/rollback@1` (A4) restores the
  // `.old` backup a prior apply left behind.
  "update/check@1",
  "update/apply@1",
  "update/abort@1",
  "update/rollback@1",
] as const;

/** The `kind` discriminator carried by every persisted session event (§17). */
export type EventKind = (typeof EVENT_KINDS)[number];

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
  /**
   * The payload body, adjacency-tagged by `kind` (§17.3: `#[serde(tag, content)]`),
   * so every kind-specific field lives here rather than on the envelope.
   */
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

/**
 * A 1-based inclusive span of lines in one view of a file (§32).
 *
 * `end === start - 1` is the *empty* range: a pure insertion's `old_range`, or a pure
 * deletion's `new_range`. It is a value, not an absence, which is why the helpers below
 * exist instead of an `Option`/`null` the consumer has to guess at.
 */
export interface LineRange {
  start: number;
  end: number;
}

/** The `file/change@1` body (`FileChangePayload`, §17.3/§32). */
export interface FileChangeData {
  change_id: string;
  file: string;
  old_range: LineRange;
  new_range: LineRange;
  task_id?: string;
  /** `IntentVersion` on the wire: the ordinal, not `v7`. */
  intent_version?: number;
  supersedes?: string;
  /**
   * §11 / M7 B3: the skill that drove this change, when the harness can say so.
   * It rides only the append-only event JSON (never a `change_blocks` column, so
   * `SCHEMA_VERSION` stays 14); absent it, correlate `skill/invoked@1` by `turn_id`.
   */
  skill_id?: string;
}

/**
 * One entry of an attribution chain: the block, plus the `event_seq` its event landed at
 * so a consumer can jump straight into the timeline (§19 attribution-jump contract).
 * Ids are byte-identical to the ones in `file/change@1` — no `chg_` prefix on the wire.
 */
export interface AttributionChange {
  change_id: string;
  file: string;
  old_range: LineRange;
  new_range: LineRange;
  event_id: string;
  event_seq?: number | null;
  task_id?: string | null;
  intent_version?: number | null;
  supersedes?: string | null;
}

/** `attribution/lookup(session_id, file, line)` response (§24.1). */
export interface AttributionLookupResult {
  session_id: string;
  file: string;
  line: number;
  /** Newest first; each entry may point at the change it superseded. */
  chain: AttributionChange[];
}

/** `attribution/history(session_id, task_id|event_id[, limit])` response. */
export interface AttributionHistoryResult {
  session_id: string;
  count: number;
  changes: AttributionChange[];
}

/** §32: is this the empty marker (nothing was / is at these lines)? */
export function rangeIsEmpty(range: LineRange): boolean {
  return range.end < range.start;
}

/** §32: does the range own `line`? An empty range never owns any line. */
export function rangeCovers(range: LineRange, line: number): boolean {
  return !rangeIsEmpty(range) && line >= range.start && line <= range.end;
}

/** §33 gate level, cheapest first (`[gate].levels` advertises a subset). */
export type GateLevel = "l0" | "l1" | "l2" | "l3";

/** §33 `kind`: which family of verification a run belongs to. */
export type GateKind =
  | "syntax"
  | "unit"
  | "integration"
  | "lint"
  | "security"
  | "manual";

/** §33 `VerificationStatus` — where the run itself is. */
export type VerificationStatus =
  | "pending"
  | "running"
  | "passed"
  | "failed"
  | "skipped";

/** §17.3: the three readings a closed run publishes as `gate/result@1`. */
export type GateVerdict = "passed" | "failed" | "skipped";

/** §33 `TestFailure { test, message }`. */
export interface GateFailure {
  test: string;
  message: string;
}

/**
 * §33 `CommandSpec`: the CI entry point in argv form, with the budget it ran under.
 * The server stores the whole spec, so a timeout reads as a timeout rather than a hang.
 */
export interface GateCommandSpec {
  argv: string[];
  cwd?: string;
  timeout_secs: number;
}

/**
 * §33 `TaskDependency`: a DAG edge that carries a gate bar. `summary` is core's short
 * label; `reason` is the sentence 1009 will carry, present only on the bar that is
 * actually holding the task (`GateLedger::block_reason`, worded once in the tree).
 */
export interface GateBar {
  task_id: string;
  requires: string;
  gate: GateLevel;
  summary: string;
  reason?: string | null;
}

/**
 * §33 `VerificationRun` as `gate/*` serialises it. The row's own field is `id`; the wire
 * calls it `verification_id`, byte-identical to `gate/result@1`'s payload field.
 */
export interface VerificationRun {
  verification_id: string;
  session_id: string;
  scope: string;
  task_id: string;
  /** The event this verification checked (§17.1's parent of the landed event). */
  trace_event_id: string;
  level: GateLevel;
  kind: GateKind;
  command: GateCommandSpec;
  command_line: string;
  status: VerificationStatus;
  /** `null`/absent while the run is open (§17.3 has no pending verdict). */
  verdict?: GateVerdict | null;
  failures: GateFailure[];
  /** Set on a regression follow-up: the event it exists to re-check (§33 喂回). */
  regression_of?: string;
  started_at?: number;
  finished_at?: number;
  duration_ms: number;
  exit_code?: number | null;
  branch: string;
}

/** The `gate/result@1` body (`GateResultPayload`, §17.3). */
export interface GateResultData {
  verification_id: string;
  task_id: string;
  level: GateLevel;
  kind: GateKind;
  verdict: GateVerdict;
  failures: GateFailure[];
  regression_of?: string;
  duration_ms: number;
}

/** `gate/run(session_id, task_id, level[, kinds][, requires])` response (§24.1). */
export interface GateRunResult {
  session_id: string;
  task_id: string;
  level: GateLevel;
  /** The roll-up of every command the level ran; a skipped run is not a pass. */
  verdict: GateVerdict;
  passed: boolean;
  duration_ms: number;
  runs: VerificationRun[];
  /** Pending follow-ups this call opened (§33's regression feed-back). */
  regressions: VerificationRun[];
  bars: GateBar[];
  blocked: GateBar | null;
}

/** `gate/status(session_id, verification_id)` response. */
export interface GateStatusResult {
  session_id: string;
  verification_id: string;
  task_id: string;
  status: VerificationStatus;
  verdict?: GateVerdict | null;
  run: VerificationRun;
}

/** `gate/list(session_id[, task_id][, level][, limit])` response. */
export interface GateListResult {
  session_id: string;
  count: number;
  runs: VerificationRun[];
  /** What `[gate]` advertises, so a panel can tell "no row" from "never advertised". */
  advertised: GateLevel[];
  enabled: boolean;
  bars: GateBar[];
  blocked: GateBar | null;
}

/** §33: is the run still open (so a verdict has not been published for it)? */
export function runIsOpen(run: VerificationRun): boolean {
  return run.status === "pending" || run.status === "running";
}

/** §34 `ReplayStatus` — where one what-if is. */
export type ReplayStatus = "running" | "completed" | "failed" | "promoted";

/**
 * §34 `ReplayRecord`, the `replays` row as `replay/*` serialises it. The ids are the bare
 * §17.3 spelling (`Serialize`), not `Display`'s `rpl_…` form.
 */
export interface ReplayRecord {
  replay_id: string;
  session_id: string;
  scope: string;
  /** `branch_N`, allocated by the engine rather than by the caller (§34). */
  branch: string;
  from_event_id: string;
  from_seq: number;
  new_instruction: string;
  /** Present only when the request overrode the model; nothing else about the loop changes. */
  model?: string;
  status: ReplayStatus;
  /** The events the continuation appended, in seq order. */
  events: string[];
  /** §15.3: the snapshot seqs written for this branch, newest last. */
  snapshots: number[];
  error?: string | null;
  created_at: number;
  finished_at?: number | null;
  /** `[replay].readonly_by_default` as applied to this branch at the time of the reply. */
  readonly: boolean;
}

/** §34 `BranchStep`: one step of one trajectory, with a digest a reader compares on. */
export interface BranchStep {
  seq: number;
  event_id?: string | null;
  kind: string;
  /** A bounded, deterministic digest of the payload — the thing that says "this step changed". */
  summary: string;
  tokens: number;
}

/** §34 `BranchDiff`: the two trajectories side by side plus where and what they cost. */
export interface BranchDiff {
  branch: string;
  from_seq: number;
  trunk: BranchStep[];
  replay: BranchStep[];
  /** 0-based positions after the fork where the two differ (same kind, different digest counts). */
  diverged_at: number[];
  trunk_tokens: number;
  replay_tokens: number;
  promoted: boolean;
}

/** `replay/start(session_id, from_event_id, new_instruction[, model])` response (§24.1). */
export interface ReplayStartResult {
  session_id: string;
  replay_id: string;
  branch: string;
  record: ReplayRecord;
  diff: BranchDiff;
}

/**
 * `replay/status(session_id, replay_id)` response: the record plus the two answers a panel
 * cannot derive from it — whether the trunk has absorbed the branch (only
 * `session/branch_promoted@1` says so) and whether the branch takes a write now.
 */
export interface ReplayStatusResult extends ReplayRecord {
  trunk_sees_branch: boolean;
  writable: boolean;
  /** The sentence 1010 will carry, present exactly while `writable` is false. */
  readonly_reason?: string | null;
}

/** `replay/diff(session_id, branch | replay_id)` response. */
export interface ReplayDiffResult {
  session_id: string;
  diff: BranchDiff;
}

/** `replay/promote(session_id, replay_id)` response. */
export interface ReplayPromoteResult extends ReplayRecord {
  writable: boolean;
  /** The trunk's own event count after the promotion, i.e. what a reader derives now. */
  trunk_events: number;
}

/** §17.3: the `session/branch_promoted@1` body (`BranchPromotedPayload`). */
export interface BranchPromotedData {
  replay_id: string;
  branch: string;
  from_event_id: string;
  fork_seq: number;
  through_seq: number;
  branch_events: number;
  superseded?: string[];
}

/** §17.2 (M7 A2): the `plugin/loaded@1` body (`PluginLoadedPayload`). */
export interface PluginLoadedData {
  plugin_id: string;
  version?: string;
  tools?: string[];
  replaced: boolean;
}

/** §17.2 (M7 A2): the `plugin/unloaded@1` body (`PluginUnloadedPayload`). */
export interface PluginUnloadedData {
  plugin_id: string;
  tools?: string[];
}

/** §11 / §17.2 (M7 B1): the `skill/loaded@1` body (`SkillLoadedPayload`). */
export interface SkillLoadedData {
  skill_id: string;
  name: string;
  source: string;
  version?: string;
  replaced: boolean;
}

/** §11 / §17.2 (M7 B1): the `skill/unloaded@1` body (`SkillUnloadedPayload`). */
export interface SkillUnloadedData {
  skill_id: string;
  name: string;
}

/** §11 / §17.2 (M7 B1): the `skill/invoked@1` body (`SkillInvokedPayload`). */
export interface SkillInvokedData {
  skill_id: string;
  args_hash: string;
  turn_id: string;
  tool_call_ids?: string[];
}

/** §11 / §17.2 (M7 B1): the `skill/toggle@1` body (`SkillTogglePayload`). */
export interface SkillToggleData {
  skill_id: string;
  name: string;
  enabled: boolean;
}

/**
 * §11 / §24.1 (M7 B4): where a skill came from, as the `skill/*` RPC reports it.
 * A filesystem skill carries its `path`; a plugin skill carries its `plugin_id`
 * (the durable source `skill/install` / `skill/uninstall` address by).
 */
export interface SkillSource {
  kind: "filesystem" | "plugin";
  path?: string;
  plugin_id?: string;
}

/** §11 (M7 B4): a skill's parsed frontmatter (`SkillMeta` on the server). */
export interface SkillMeta {
  name: string;
  description?: string;
  allowed_tools?: string[];
  subscribes?: string[];
  version?: string | null;
}

/** §11 (M7 B4): a skill summary as `skill/list` returns it (no body). */
export interface SkillSummary {
  id: string;
  name: string;
  description: string;
  enabled: boolean;
  scope: string;
  source: SkillSource;
}

/** §11 (M7 B4): a full skill as `skill/get` returns it — the summary plus body/frontmatter. */
export interface SkillView extends SkillSummary {
  body: string;
  frontmatter: SkillMeta;
}

/** §11 (M7 B4): the `skill/list` result envelope. */
export interface SkillListResult {
  skills: SkillSummary[];
}

/**
 * §18 (M7 C1): one committed audit row as `audit/list` surfaces it — the wire view of
 * the tamper-evident chain, including the identity/timestamp/digest fields a writer cannot
 * supply. `payload` is the row's action detail (a JSON object, or a string the backend could
 * not parse back into one). `prev_hash`/`hash` are the chain links an operator re-verifies.
 */
export interface AuditRow {
  audit_id: string;
  ts: number;
  scope: string;
  actor: string;
  kind: string;
  target: string;
  payload: unknown;
  prev_hash: string;
  hash: string;
}

/** §18 (M7 C1): the `audit/list` envelope; `available` is false with no durable table. */
export interface AuditListResult {
  available: boolean;
  scope?: string;
  count: number;
  entries: AuditRow[];
}

/**
 * §18 (M7 C1): the `audit/verify` report. `ok` iff every row re-hashes and links; the first
 * offending row is named by `broken_at` (0-based, chain order) and `reason` when it broke.
 */
export interface AuditVerifyResult {
  available: boolean;
  scope?: string;
  ok: boolean;
  rows: number;
  broken_at?: number | null;
  reason?: string | null;
}

/** §11 / §17.2 (M7 A3): the `update/check@1` body (`UpdateCheckPayload`). */
export interface UpdateCheckData {
  channel: string;
  current_version: string;
  available_version?: string;
  manifest_id?: string;
}

/** §11 / §17.2 (M7 A3): the `update/apply@1` body (`UpdateApplyPayload`). */
export interface UpdateApplyData {
  target: string;
  version: string;
  manifest_id: string;
  backup_path?: string;
}

/** §11 / §17.2 (M7 A3): the `update/abort@1` body (`UpdateAbortPayload`). */
export interface UpdateAbortData {
  manifest_id: string;
  turn_ids?: string[];
  reason: string;
}

/** §11 / §17.2 (M7 A4): the `update/rollback@1` body (`UpdateRollbackPayload`). */
export interface UpdateRollbackData {
  target: string;
  manifest_id: string;
  to_version?: string;
  backup_path?: string;
}

/** §34: does this record still refuse writes on its branch? Promotion is the only release. */
export function branchIsReadonly(record: ReplayRecord): boolean {
  return record.status !== "promoted";
}

// §14.1 / §14.2 — intent and task read projections (§24.1).

/** What triggered an intent revision (§14.1). Wire spelling is snake_case. */
export type IntentSource = "user_edit" | "approval_reject" | "regression_feedback";

/** Task lifecycle states (§14.2). */
export type TaskStatus =
  | "pending"
  | "running"
  | "blocked"
  | "waiting_approval"
  | "done"
  | "dropped";

/** One immutable intent revision (§14.1). */
export interface IntentRevision {
  version: number;
  statement: string;
  supersedes: number | null;
  source: IntentSource;
}

/** The full §14.1 read shape: the whole chain plus a pointer at the head. */
export interface IntentView {
  intent_id: string;
  head: number | null;
  revisions: IntentRevision[];
}

/** `intent/create` — the v1 that was just agreed to. */
export interface IntentCreateResult {
  intent_id: string;
  version: number;
  source: IntentSource;
  supersedes: null;
}

/** `intent/update` — the new head, superseding the version the caller named. */
export interface IntentUpdateResult {
  intent_id: string;
  version: number;
  source: IntentSource;
  supersedes: number | null;
}

/** `intent/list` — every intent the session has agreed to. */
export interface IntentListResult {
  session_id: string;
  count: number;
  intents: IntentView[];
}

/** A §14.2 task row as the RPC projects it. */
export interface TaskView {
  task_id: string;
  title: string;
  status: TaskStatus;
  assignee: string | null;
  session_id: string | null;
  intent_id: string | null;
}

/** `task/list` — the session's tasks, title-then-id ordered. */
export interface TaskListResult {
  session_id: string;
  count: number;
  tasks: TaskView[];
}

/** `task/state/set` — the transition that was recorded (`task/state@1`). */
export interface TaskStateSetResult {
  task_id: string;
  from: TaskStatus;
  to: TaskStatus;
  reason: string | null;
  actor: string;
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
