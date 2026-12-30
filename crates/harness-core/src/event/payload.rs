//! Session event payloads (§17.2, M1 subset).
//!
//! M1 covers only the events needed to run a single turn with one tool call:
//! `turn/start`, `turn/end`, `step/start`, `step/end`, `user/message`,
//! `assistant/message`, `assistant/attempt`, `tool/call`, `tool/result`,
//! `request/header`, `request/context`, plus `compaction/apply` (§17.3, which
//! the projection fold must understand from the moment cached projections
//! exist). Governance / orchestration events (`approval/*`, `subagent/*`,
//! `update/*`, `gate/result@1` …) land in later milestones per §31.3;
//! `file/change@1` (§32) landed with M6 PR-D.

use crate::attribution::{ChangeFile, LineRange};
use crate::error::ErrorInfo;
use crate::gate::{GateKind, GateLevel, TestFailure};
use crate::ids::{
    ActorId, AgentId, ApprovalId, BranchId, ChangeId, CheckpointId, CompactionId, ContentRef,
    EventId, GoalId, IntentId, IntentVersion, MessageId, ModelId, PluginId, ReplayId, SkillId,
    StepId, TaskId, ToolCallId, TurnId, VerificationId, WorkflowId,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// Unified message content carrier. M1 supports text; multimodal / image
/// offload is left for §12 (context compaction) follow-ups.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
#[derive(Default)]
pub enum Content {
    Text {
        text: String,
    },
    #[default]
    Empty,
}

impl Content {
    pub fn text(s: impl Into<String>) -> Self {
        Content::Text { text: s.into() }
    }
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Content::Text { text } => Some(text.as_str()),
            Content::Empty => None,
        }
    }
    pub fn is_empty(&self) -> bool {
        matches!(self, Content::Empty)
    }
}

/// Attachment reference (file / image URL) — reserved for later; M1 never
/// populates it but the field keeps the wire shape forward-compatible.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct AttachmentRef {
    pub ref_id: String,
    pub kind: String,
}

/// Reference to a tool call embedded inside an assistant message.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct ToolCallRef {
    pub tool_call_id: ToolCallId,
    pub name: String,
    pub arguments: JsonValue,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnCause {
    UserInput,
    Followup,
    Subagent,
    Scheduled,
    Goal,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Completed,
    Stopped,
    Error,
    Interrupted,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StepStatus {
    Completed,
    Cancelled,
    Error,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    ToolCalls,
    Length,
    ContentFilter,
    Cancelled,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolResultStatus {
    Ok,
    Error,
    Cancelled,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    Error,
    Retry,
    Cancelled,
}

// --- payload structs, one per kind (§17.2) ---------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct TurnStartPayload {
    pub turn_id: TurnId,
    pub agent_id: AgentId,
    pub cause: TurnCause,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<MessageId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct TurnEndPayload {
    pub turn_id: TurnId,
    pub status: TurnStatus,
    pub steps: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct StepStartPayload {
    pub turn_id: TurnId,
    pub step_id: StepId,
    pub model: ModelId,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct StepEndPayload {
    pub step_id: StepId,
    pub tool_calls: u32,
    pub status: StepStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct UserMessagePayload {
    pub message_id: MessageId,
    pub content: Content,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AttachmentRef>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SystemMessageReason {
    /// A tool output carried as a system message, for providers without a native
    /// tool role (§17.2; the enum position is reserved, the harness has no
    /// producer for it yet — tool results ride `tool/result@1`).
    ToolResult,
    /// A segment the harness injects into the prompt: a compaction notice, a
    /// restored-context banner (§12, §15.2).
    PromptSegment,
    /// A governance notice the operator, not the model, is the primary reader:
    /// a budget warning, a crash-recovery statement (§12, §15.2).
    Policy,
}

impl SystemMessageReason {
    /// The wire spelling (§17.2 keeps its reason vocabulary in snake_case), for
    /// renderers that must not depend on `{:?}` of an enum they do not own.
    pub fn as_str(&self) -> &'static str {
        match self {
            SystemMessageReason::ToolResult => "tool_result",
            SystemMessageReason::PromptSegment => "prompt_segment",
            SystemMessageReason::Policy => "policy",
        }
    }
}

/// `system/message@1` (§17.2): the carrier for text the harness itself puts into
/// the conversation. Before this kind existed these messages were smuggled
/// through `assistant/*` or dropped into the log as plain tracing, which made a
/// replay unable to tell a model statement from a harness statement.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub struct SystemMessagePayload {
    pub message_id: MessageId,
    pub content: Content,
    pub reason: SystemMessageReason,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct AssistantMessagePayload {
    pub message_id: MessageId,
    pub content: Content,
    pub finish_reason: FinishReason,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCallRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct AssistantAttemptPayload {
    pub message_id: MessageId,
    pub attempt_no: u32,
    pub status: AttemptStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial: Option<Content>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct ToolCallPayload {
    pub tool_call_id: ToolCallId,
    pub step_id: StepId,
    pub tool_name: String,
    pub arguments: JsonValue,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct ToolResultPayload {
    pub tool_call_id: ToolCallId,
    pub status: ToolResultStatus,
    pub output: Content,
    pub truncated: bool,
    pub duration_ms: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct RequestHeaderPayload {
    pub step_id: StepId,
    pub model: ModelId,
    pub provider: String,
    pub max_tokens: u32,
    pub budget_before: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct RequestContextPayload {
    pub step_id: StepId,
    pub context_hash: String,
    pub messages: Vec<MessageId>,
    pub tokens: u32,
}

// --- envelope of the tagged payload union ---------------------------------

/// Compression strategy that produced a `compaction/apply@1` (§17.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CompactionStrategy {
    Basic,
    ToolResultPrune,
    ImageOffload,
}

impl CompactionStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            CompactionStrategy::Basic => "basic",
            CompactionStrategy::ToolResultPrune => "tool_result_prune",
            CompactionStrategy::ImageOffload => "image_offload",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "basic" => Some(CompactionStrategy::Basic),
            "tool_result_prune" => Some(CompactionStrategy::ToolResultPrune),
            "image_offload" => Some(CompactionStrategy::ImageOffload),
            _ => None,
        }
    }
}

/// `compaction/apply@1` — fields exactly as §17.3. The summary body itself
/// lives outside the log (spill file, §12); the event only carries the
/// reference, so the log stays the single source of truth while remaining
/// small enough to replay.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct CompactionApplyPayload {
    pub compaction_id: CompactionId,
    pub strategy: CompactionStrategy,
    /// Inclusive `(from_seq, to_seq)` of the events folded away.
    pub range: (u64, u64),
    pub summary_ref: ContentRef,
    pub saved_tokens: u32,
}

// --- approval event payloads (§17.3, M3) ---------------------------------------

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalVerdict {
    Allow,
    Deny,
    Timeout,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalActor {
    User,
    Policy,
    System,
}

/// `approval/request@1` (§17.3): emitted when a tool invocation requires
/// human or policy confirmation before execution proceeds.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct ApprovalRequestPayload {
    pub approval_id: ApprovalId,
    pub tool_call_id: ToolCallId,
    pub requestor: AgentId,
    pub reason: String,
    pub policy: String,
    pub deadline: i64,
}

/// `approval/decision@1` (§17.3): emitted once an approval is resolved.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct ApprovalDecisionPayload {
    pub approval_id: ApprovalId,
    pub verdict: ApprovalVerdict,
    pub actor: ApprovalActor,
}

// --- orchestration event payloads (§14, §17.3, M4) -----------------------------

/// How a sub-agent was created (§14): `fork` inherits the parent's derived
/// context, `spawn` starts from a bare task.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubagentMode {
    Fork,
    Spawn,
}

/// Where the sub-agent runs (§14). M4 only ever emits `InProcess`; `Separate`
/// is reserved so the wire shape stays forward-compatible.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubagentHost {
    InProcess,
    Separate,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubagentStatus {
    Completed,
    Failed,
    Cancelled,
}

/// `subagent/spawn@1` (§17.3): emitted when a sub-agent session is created.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SubagentSpawnPayload {
    pub subagent_id: AgentId,
    pub parent_id: AgentId,
    pub mode: SubagentMode,
    pub host: SubagentHost,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_ref: Option<ContentRef>,
}

/// `subagent/result@1` (§17.3): emitted once a sub-agent turn concludes.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SubagentResultPayload {
    pub subagent_id: AgentId,
    pub status: SubagentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_ref: Option<ContentRef>,
}

/// `team/assign@1` (§17.3): a team member is given a role and (optionally) a
/// task.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct TeamAssignPayload {
    pub team_id: AgentId,
    pub member_id: AgentId,
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PhaseStatus {
    Start,
    End,
}

/// `workflow/phase@1` (§17.3): a workflow DAG phase begins or ends.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct WorkflowPhasePayload {
    pub workflow_id: WorkflowId,
    pub phase: String,
    pub status: PhaseStatus,
}

/// `workflow/unit-output@1` (§17.3, M8-B): one workflow unit produced the relay
/// text a downstream phase consumes. The in-memory `{phase}/{unit}` output map
/// the engine relays through is per-run and process-local; writing each non-empty
/// unit output as an event makes that same data durable, so a replay or a
/// different host can rebuild the relay instead of only seeing the phase
/// `start`/`end` bookkeeping. `text` is the full output (the prompt-side budget
/// in `build_prompt` trims only what a child is fed, never what is recorded).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct UnitOutputPayload {
    pub workflow_id: WorkflowId,
    pub phase: String,
    pub unit: String,
    pub text: String,
}

/// Task lifecycle states (§14.2). `snake_case` on the wire.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    Running,
    Blocked,
    WaitingApproval,
    Done,
    Dropped,
}

/// `task/state@1` (§17.3): a task moved between lifecycle states.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct TaskStatePayload {
    pub task_id: TaskId,
    pub from: TaskStatus,
    pub to: TaskStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub actor: ActorId,
}

/// What triggered an intent revision (§14.1).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IntentSource {
    UserEdit,
    ApprovalReject,
    RegressionFeedback,
}

/// `intent/version@1` (§17.3): a new immutable intent version supersedes the
/// prior one.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct IntentVersionPayload {
    pub intent_id: IntentId,
    pub version: IntentVersion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes: Option<IntentVersion>,
    pub source: IntentSource,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointTransition {
    Hit,
    Released,
    Cleared,
}

/// What should happen after a checkpoint is hit (§14). `Hold` keeps the run
/// suspended until released; `Advance` lets it proceed.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointNext {
    Advance,
    Hold,
}

/// `checkpoint/hit@1` (§17.3): a checkpoint barrier was reached, released or
/// cleared.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct CheckpointHitPayload {
    pub checkpoint_id: CheckpointId,
    pub at_event_id: EventId,
    pub transition: CheckpointTransition,
    pub actor: ActorId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<CheckpointNext>,
}

/// Why a session log was seeded shut (§17.2 `session/end-seed@1`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EndSeedReason {
    /// An export took its terminal frame; the durable log keeps running.
    Exported,
    /// `Session::close` ended the log; a replay stops here (§15.2).
    Closed,
}

impl EndSeedReason {
    /// Wire spelling, as above.
    pub fn as_str(&self) -> &'static str {
        match self {
            EndSeedReason::Exported => "exported",
            EndSeedReason::Closed => "closed",
        }
    }
}

/// The reference §17.2's `session/end-seed@1` carries. It names *where the
/// derived history ended* rather than copying it, so a reader can check its own
/// fold against `context_hash` before trusting the seed (§19 snapshot
/// consistency, §15.3).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub struct SeedRef {
    /// Seq of the last event the seed's history covers (the seed itself is next).
    pub last_seq: u64,
    pub reason: EndSeedReason,
    /// Hex digest over the derived history at `last_seq`; `None` when the writer
    /// had no resolver for compaction summaries and therefore could not derive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_hash: Option<String>,
}

/// `session/end-seed@1` (§17.2): the seed a re-import or a replay stops at.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub struct EndSeedPayload {
    pub seed_ref: SeedRef,
}

/// Goal lifecycle states (§14 goal state machine).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    Active,
    Blocked,
    Done,
    Dropped,
}

/// `goal/state@1` (§17.3, new in M4): a goal transitioned between states.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct GoalStatePayload {
    pub goal_id: GoalId,
    pub from: GoalStatus,
    pub to: GoalStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `file/change@1` (§17.3, §32): one hunk of a change a tool made to a file.
///
/// The event is the attribution source of truth — the §32 index is a projection of
/// it — so the payload states the ranges the index needs and nothing it cannot
/// recompute: the workspace-relative `file`, the old and new line spans, and the
/// `supersedes` link that carries a line through later drift. The change's owner is
/// the envelope's (§17.1 `task_id` / `intent_version`), which is why those two are
/// optional here: a caller that states them must agree with the envelope, and the
/// `ChangeBlock::from_event` read prefers the envelope's answer.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct FileChangePayload {
    pub change_id: ChangeId,
    pub file: ChangeFile,
    pub old_range: LineRange,
    pub new_range: LineRange,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent_version: Option<IntentVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes: Option<ChangeId>,
    /// §11 / M7 B3: the skill that drove this change, when the harness can say
    /// so confidently. It rides only the append-only `file/change@1` JSON (§17.1),
    /// never a `change_blocks` column, so `SCHEMA_VERSION` stays 14; a reader
    /// without the field falls back to correlating `skill/invoked@1` by `turn_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_id: Option<SkillId>,
}

/// `gate/result@1` (§17.3, §33): the §33 `verdict` field, which replaced the original
/// `gate.passed` / `gate.failed` pair of kinds.
///
/// Three values because §33 needs the third one honestly: a level that is advertised
/// but has no command configured (`[gate].per_level_commands` without an L2 entry, as in
/// the stock config) reported as `skipped`, which is neither a green light nor a
/// failure. A run that could not be expressed at all is a harness error, not an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GateVerdict {
    Passed,
    Failed,
    Skipped,
}

impl GateVerdict {
    pub fn as_str(&self) -> &'static str {
        match self {
            GateVerdict::Passed => "passed",
            GateVerdict::Failed => "failed",
            GateVerdict::Skipped => "skipped",
        }
    }
}

impl std::fmt::Display for GateVerdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `gate/result@1` (§17.3, §33): one verification run closing.
///
/// §17.3's row verbatim, with two deliberate omissions: no `command` and no
/// `session_id`. The command is on the run row (`verification_runs`) and in the trace
/// span, and repeating it per event would put an operator-editable string in the log the
/// projection folds; the session is the envelope's. `task_id` is required here rather
/// than optional, per §17.1's rule that orchestration and gate events name their task.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct GateResultPayload {
    pub verification_id: VerificationId,
    pub task_id: TaskId,
    pub level: GateLevel,
    pub kind: GateKind,
    pub verdict: GateVerdict,
    pub failures: Vec<TestFailure>,
    /// A regression run names the failure event it exists to re-check (§33 闭环).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regression_of: Option<EventId>,
    pub duration_ms: u32,
}

/// `session/branch_promoted@1` (§17.3, §34): the decision to absorb a replay branch into
/// the trunk.
///
/// §34's promote is 「新提交」, not an `UPDATE`: the branch's rows keep their `branch` value
/// and stay replayable on their own, while this event — written on the trunk — is what makes
/// them part of the trunk's derived history. That is the only place promotion is recorded,
/// which is why there is no `promoted` column to fall out of sync with the log.
/// `superseded` names the branches this promotion archives (§31 R6's 引用标记), so a reader
/// can tell "an older what-if was replaced" from "this branch joined alone".
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct BranchPromotedPayload {
    pub replay_id: ReplayId,
    pub branch: BranchId,
    /// The trunk event the branch forked from, so the joined range is addressable without
    /// re-reading `replays`.
    pub from_event_id: EventId,
    pub fork_seq: u64,
    /// The branch's last seq, making the absorbed window `[fork_seq, through_seq]` explicit.
    pub through_seq: u64,
    /// How many events joined. A count, not a list: `branch_events` would duplicate what
    /// the log already says and double the payload of the one event that is pure metadata.
    pub branch_events: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub superseded: Vec<BranchId>,
}

/// `plugin/loaded@1` (§17.2, M7 A2): a plugin's tools joined the registry, either at
/// startup or through a runtime hot-replace. `tools` names the contributed tools so a
/// reader can see what the load made callable without re-walking the registry; the
/// record is metadata, not an authorization — the grant stays the authority (§5.3).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct PluginLoadedPayload {
    pub plugin_id: PluginId,
    /// The plugin's declared version, when the manifest carries one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Names of the tools this load installed, sorted for a stable golden comparison.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<String>,
    /// True when this load replaced a previously registered plugin of the same id
    /// (§30 hot-replace), so a reader can tell a fresh install from a swap.
    #[serde(default)]
    pub replaced: bool,
}

/// `plugin/unloaded@1` (§17.2, M7 A2): a plugin's tools were withdrawn from the
/// registry. Prior events are untouched — the log records the removal, it never
/// rewrites the history the plugin produced while live (§17.1 append-only).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct PluginUnloadedPayload {
    pub plugin_id: PluginId,
    /// Names of the tools withdrawn, sorted for a stable golden comparison.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<String>,
}

/// `skill/loaded@1` (§11 / §17.2, M7 B1): a skill joined the registry, either
/// from a filesystem scan (B2) or a plugin install (B4). `source` names which so
/// a reader can tell a hand-authored `SKILL.md` from a shipped one; like its
/// plugin sibling this is metadata, not an authorization.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SkillLoadedPayload {
    pub skill_id: SkillId,
    pub name: String,
    /// `"filesystem"` or `"plugin"`, mirroring [`crate::skill::SkillSource`].
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// True when a skill already lived under `name` and this load superseded it
    /// (project-level overriding a user-level skill of the same name, §11).
    #[serde(default)]
    pub replaced: bool,
}

/// `skill/unloaded@1` (§11 / §17.2, M7 B1): a skill was withdrawn. The log
/// records the removal; history the skill produced while live is untouched.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SkillUnloadedPayload {
    pub skill_id: SkillId,
    pub name: String,
}

/// `skill/invoked@1` (§11 / §17.2, M7 B1): a skill was driven in a turn. It
/// carries the identity of the call so a reader can trace which skill produced
/// which tool calls. `args_hash` (not the raw arguments) keeps the event small
/// and free of prompt content; `tool_call_ids` point at the `tool/call@1` events
/// the skill's `SkillTool` issued through the §23 pipeline (B3).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SkillInvokedPayload {
    pub skill_id: SkillId,
    /// Hex sha-256 of the invocation arguments, for correlation without leaking
    /// the payload.
    pub args_hash: String,
    pub turn_id: TurnId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_call_ids: Vec<ToolCallId>,
}

/// `skill/toggle@1` (§11 / §17.2, M7 B1): a skill's `enabled` flag flipped. The
/// toggle is in-memory only, so this event is the sole durable record of it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SkillTogglePayload {
    pub skill_id: SkillId,
    pub name: String,
    /// The state applied, so a reader replays to the right enabled-ness.
    pub enabled: bool,
}

/// `update/check@1` (§11 / §17.2, M7 A3): an update check ran against a release
/// channel. Records what was asked and what was found, so a reader can tell "no
/// update" from "a manifest is pending" without re-reading `update_manifests`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct UpdateCheckPayload {
    /// `"stable"`, `"beta"` or `"canary"`.
    pub channel: String,
    /// The version this build is running.
    pub current_version: String,
    /// The candidate version the channel offered, when a newer signed manifest was
    /// fetched and parked as pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_version: Option<String>,
    /// Identity of the pending manifest, when one was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_id: Option<String>,
}

/// `update/apply@1` (§11 / §17.2, M7 A3): one pending manifest was applied — the
/// target binary or unit was atomically replaced. `backup_path` is where the previous
/// artifact moved, which is what a later `update rollback` restores from (§11 A4).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct UpdateApplyPayload {
    /// `"core"`, `"plugin"` or `"skill"` (mirrors `Target::kind_label`).
    pub target: String,
    pub version: String,
    pub manifest_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_path: Option<String>,
}

/// `update/abort@1` (§11 / §17.2, M7 A3): the update flow interrupted running work so
/// the new binary could take over, or abandoned a pending manifest (§15.2 restart
/// handoff). Turns already committed stay in the log; only live work is named here.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct UpdateAbortPayload {
    pub manifest_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub turn_ids: Vec<TurnId>,
    pub reason: String,
}

/// `update/rollback@1` (§11 / §17.2, M7 A4): a previously applied core update was
/// undone by restoring the `.old` backup the applier left behind. `manifest_id` names
/// the apply being reversed; `to_version` is the version that becomes live again when
/// it can be resolved from the durable queue; `backup_path` is where the swapped-out
/// (newer) artifact now sits, so a rollback is itself reversible.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct UpdateRollbackPayload {
    pub target: String,
    pub manifest_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_path: Option<String>,
}

/// Discriminated union of every event payload, tagged on-wire by `kind`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(tag = "kind", content = "data")]
pub enum EventPayload {
    #[serde(rename = "turn/start@1")]
    TurnStart(TurnStartPayload),
    #[serde(rename = "turn/end@1")]
    TurnEnd(TurnEndPayload),
    #[serde(rename = "step/start@1")]
    StepStart(StepStartPayload),
    #[serde(rename = "step/end@1")]
    StepEnd(StepEndPayload),
    #[serde(rename = "user/message@1")]
    UserMessage(UserMessagePayload),
    #[serde(rename = "assistant/message@1")]
    AssistantMessage(AssistantMessagePayload),
    #[serde(rename = "assistant/attempt@1")]
    AssistantAttempt(AssistantAttemptPayload),
    #[serde(rename = "tool/call@1")]
    ToolCall(ToolCallPayload),
    #[serde(rename = "tool/result@1")]
    ToolResult(ToolResultPayload),
    #[serde(rename = "request/header@1")]
    RequestHeader(RequestHeaderPayload),
    #[serde(rename = "request/context@1")]
    RequestContext(RequestContextPayload),
    #[serde(rename = "compaction/apply@1")]
    CompactionApply(CompactionApplyPayload),
    #[serde(rename = "approval/request@1")]
    ApprovalRequest(ApprovalRequestPayload),
    #[serde(rename = "approval/decision@1")]
    ApprovalDecision(ApprovalDecisionPayload),
    #[serde(rename = "subagent/spawn@1")]
    SubagentSpawn(SubagentSpawnPayload),
    #[serde(rename = "subagent/result@1")]
    SubagentResult(SubagentResultPayload),
    #[serde(rename = "team/assign@1")]
    TeamAssign(TeamAssignPayload),
    #[serde(rename = "workflow/phase@1")]
    WorkflowPhase(WorkflowPhasePayload),
    #[serde(rename = "workflow/unit-output@1")]
    UnitOutput(UnitOutputPayload),
    #[serde(rename = "task/state@1")]
    TaskState(TaskStatePayload),
    #[serde(rename = "intent/version@1")]
    IntentVersioned(IntentVersionPayload),
    #[serde(rename = "checkpoint/hit@1")]
    CheckpointHit(CheckpointHitPayload),
    #[serde(rename = "system/message@1")]
    SystemMessage(SystemMessagePayload),
    #[serde(rename = "session/end-seed@1")]
    SessionEndSeed(EndSeedPayload),
    #[serde(rename = "goal/state@1")]
    GoalState(GoalStatePayload),
    #[serde(rename = "file/change@1")]
    FileChange(FileChangePayload),
    #[serde(rename = "gate/result@1")]
    GateResult(GateResultPayload),
    #[serde(rename = "session/branch_promoted@1")]
    BranchPromoted(BranchPromotedPayload),
    #[serde(rename = "plugin/loaded@1")]
    PluginLoaded(PluginLoadedPayload),
    #[serde(rename = "plugin/unloaded@1")]
    PluginUnloaded(PluginUnloadedPayload),
    #[serde(rename = "skill/loaded@1")]
    SkillLoaded(SkillLoadedPayload),
    #[serde(rename = "skill/unloaded@1")]
    SkillUnloaded(SkillUnloadedPayload),
    #[serde(rename = "skill/invoked@1")]
    SkillInvoked(SkillInvokedPayload),
    #[serde(rename = "skill/toggle@1")]
    SkillToggle(SkillTogglePayload),
    #[serde(rename = "update/check@1")]
    UpdateCheck(UpdateCheckPayload),
    #[serde(rename = "update/apply@1")]
    UpdateApply(UpdateApplyPayload),
    #[serde(rename = "update/abort@1")]
    UpdateAbort(UpdateAbortPayload),
    #[serde(rename = "update/rollback@1")]
    UpdateRollback(UpdateRollbackPayload),
}

/// Convenience for `(IntentId, IntentVersion)` stored in envelope when set.
pub type IntentVersionRef = (IntentId, IntentVersion);

impl EventPayload {
    /// Every `kind` this build publishes on the wire (§17.2 / §17.3), at the
    /// version producers actually write.
    ///
    /// Hand-maintained beside [`EventPayload::kind`] and pinned against the
    /// schema-derived variant set by `payload::the_kind_list_matches_the_union`,
    /// so a variant cannot join the union without joining §17.4's migration
    /// table too.
    pub const KINDS: &'static [&'static str] = &[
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
        "workflow/unit-output@1",
        "task/state@1",
        "intent/version@1",
        "checkpoint/hit@1",
        "system/message@1",
        "session/end-seed@1",
        "goal/state@1",
        "file/change@1",
        "gate/result@1",
        "session/branch_promoted@1",
        "plugin/loaded@1",
        "plugin/unloaded@1",
        "skill/loaded@1",
        "skill/unloaded@1",
        "skill/invoked@1",
        "skill/toggle@1",
        "update/check@1",
        "update/apply@1",
        "update/abort@1",
        "update/rollback@1",
    ];

    /// The stable wire `kind` tag for this payload (§17.2), e.g.
    /// `"turn/start@1"`. Lets in-process consumers (hooks, plugin dispatch)
    /// filter on the kind string without serializing the whole event.
    pub fn kind(&self) -> &'static str {
        match self {
            EventPayload::TurnStart(_) => "turn/start@1",
            EventPayload::TurnEnd(_) => "turn/end@1",
            EventPayload::StepStart(_) => "step/start@1",
            EventPayload::StepEnd(_) => "step/end@1",
            EventPayload::UserMessage(_) => "user/message@1",
            EventPayload::AssistantMessage(_) => "assistant/message@1",
            EventPayload::AssistantAttempt(_) => "assistant/attempt@1",
            EventPayload::ToolCall(_) => "tool/call@1",
            EventPayload::ToolResult(_) => "tool/result@1",
            EventPayload::RequestHeader(_) => "request/header@1",
            EventPayload::RequestContext(_) => "request/context@1",
            EventPayload::CompactionApply(_) => "compaction/apply@1",
            EventPayload::ApprovalRequest(_) => "approval/request@1",
            EventPayload::ApprovalDecision(_) => "approval/decision@1",
            EventPayload::SubagentSpawn(_) => "subagent/spawn@1",
            EventPayload::SubagentResult(_) => "subagent/result@1",
            EventPayload::TeamAssign(_) => "team/assign@1",
            EventPayload::WorkflowPhase(_) => "workflow/phase@1",
            EventPayload::UnitOutput(_) => "workflow/unit-output@1",
            EventPayload::TaskState(_) => "task/state@1",
            EventPayload::IntentVersioned(_) => "intent/version@1",
            EventPayload::CheckpointHit(_) => "checkpoint/hit@1",
            EventPayload::SystemMessage(_) => "system/message@1",
            EventPayload::SessionEndSeed(_) => "session/end-seed@1",
            EventPayload::GoalState(_) => "goal/state@1",
            EventPayload::FileChange(_) => "file/change@1",
            EventPayload::GateResult(_) => "gate/result@1",
            EventPayload::BranchPromoted(_) => "session/branch_promoted@1",
            EventPayload::PluginLoaded(_) => "plugin/loaded@1",
            EventPayload::PluginUnloaded(_) => "plugin/unloaded@1",
            EventPayload::SkillLoaded(_) => "skill/loaded@1",
            EventPayload::SkillUnloaded(_) => "skill/unloaded@1",
            EventPayload::SkillInvoked(_) => "skill/invoked@1",
            EventPayload::SkillToggle(_) => "skill/toggle@1",
            EventPayload::UpdateCheck(_) => "update/check@1",
            EventPayload::UpdateApply(_) => "update/apply@1",
            EventPayload::UpdateAbort(_) => "update/abort@1",
            EventPayload::UpdateRollback(_) => "update/rollback@1",
        }
    }
}

/// The published kind list as an owned iterator (§17.4's migration table reads it
/// this way so it stays one hop from [`EventPayload::KINDS`]).
pub fn all_kinds() -> Vec<&'static str> {
    EventPayload::KINDS.to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{ActorId, CheckpointId, GoalId, PluginId, WorkflowId};
    use serde_json::json;

    fn roundtrip_kind(p: EventPayload, want: &str) {
        let v = serde_json::to_value(&p).unwrap();
        assert_eq!(v["kind"], json!(want), "kind mismatch");
        let back: EventPayload = serde_json::from_value(v).unwrap();
        assert_eq!(back, p, "roundtrip mismatch for {want}");
    }

    #[test]
    fn subagent_spawn_roundtrips() {
        roundtrip_kind(
            EventPayload::SubagentSpawn(SubagentSpawnPayload {
                subagent_id: AgentId::new(),
                parent_id: AgentId::new(),
                mode: SubagentMode::Fork,
                host: SubagentHost::InProcess,
                task_ref: Some(ContentRef::new("task:1")),
            }),
            "subagent/spawn@1",
        );
    }

    #[test]
    fn subagent_result_roundtrips() {
        roundtrip_kind(
            EventPayload::SubagentResult(SubagentResultPayload {
                subagent_id: AgentId::new(),
                status: SubagentStatus::Completed,
                result_ref: None,
            }),
            "subagent/result@1",
        );
    }

    #[test]
    fn team_assign_roundtrips() {
        roundtrip_kind(
            EventPayload::TeamAssign(TeamAssignPayload {
                team_id: AgentId::new(),
                member_id: AgentId::new(),
                role: "researcher".into(),
                task_id: Some(TaskId::new()),
            }),
            "team/assign@1",
        );
    }

    #[test]
    fn workflow_phase_roundtrips() {
        roundtrip_kind(
            EventPayload::WorkflowPhase(WorkflowPhasePayload {
                workflow_id: WorkflowId::new(),
                phase: "plan".into(),
                status: PhaseStatus::Start,
            }),
            "workflow/phase@1",
        );
    }

    #[test]
    fn unit_output_roundtrips() {
        roundtrip_kind(
            EventPayload::UnitOutput(UnitOutputPayload {
                workflow_id: WorkflowId::new(),
                phase: "collect".into(),
                unit: "fetch".into(),
                text: "weekly notes".into(),
            }),
            "workflow/unit-output@1",
        );
    }

    #[test]
    fn task_state_roundtrips() {
        roundtrip_kind(
            EventPayload::TaskState(TaskStatePayload {
                task_id: TaskId::new(),
                from: TaskStatus::Pending,
                to: TaskStatus::Running,
                reason: Some("dispatched".into()),
                actor: ActorId::new(),
            }),
            "task/state@1",
        );
    }

    #[test]
    fn intent_version_roundtrips() {
        roundtrip_kind(
            EventPayload::IntentVersioned(IntentVersionPayload {
                intent_id: IntentId::new(),
                version: IntentVersion::new(2),
                supersedes: Some(IntentVersion::new(1)),
                source: IntentSource::UserEdit,
            }),
            "intent/version@1",
        );
    }

    #[test]
    fn checkpoint_hit_roundtrips() {
        roundtrip_kind(
            EventPayload::CheckpointHit(CheckpointHitPayload {
                checkpoint_id: CheckpointId::new(),
                at_event_id: EventId::new(),
                transition: CheckpointTransition::Hit,
                actor: ActorId::new(),
                next: Some(CheckpointNext::Hold),
            }),
            "checkpoint/hit@1",
        );
    }

    #[test]
    fn goal_state_roundtrips() {
        roundtrip_kind(
            EventPayload::GoalState(GoalStatePayload {
                goal_id: GoalId::new(),
                from: GoalStatus::Active,
                to: GoalStatus::Done,
                reason: None,
            }),
            "goal/state@1",
        );
    }

    #[test]
    fn task_status_is_snake_case_on_wire() {
        let v = serde_json::to_value(TaskStatus::WaitingApproval).unwrap();
        assert_eq!(v, json!("waiting_approval"));
        let v = serde_json::to_value(SubagentMode::Fork).unwrap();
        assert_eq!(v, json!("fork"));
        let v = serde_json::to_value(GoalStatus::Blocked).unwrap();
        assert_eq!(v, json!("blocked"));
    }

    #[test]
    fn plugin_id_prefix_is_plug() {
        // Sanity that the new ids the events reference carry the right prefix.
        assert!(PluginId::new().to_string().starts_with("plug_"));
    }

    /// §17.2: the system channel is a message, so it carries a message id and the
    /// §17.2 reason vocabulary (`tool_result` / `prompt_segment` / `policy`).
    #[test]
    fn system_message_roundtrips() {
        roundtrip_kind(
            EventPayload::SystemMessage(SystemMessagePayload {
                message_id: MessageId::new(),
                content: Content::text("session recovered from an unclean shutdown"),
                reason: SystemMessageReason::Policy,
            }),
            "system/message@1",
        );
        let v = serde_json::to_value(SystemMessageReason::PromptSegment).unwrap();
        assert_eq!(v, json!("prompt_segment"));
    }

    /// §17.2: the end seed is the derive stop marker, so its `last_seq` must survive
    /// a round trip exactly.
    #[test]
    fn end_seed_roundtrips() {
        roundtrip_kind(
            EventPayload::SessionEndSeed(EndSeedPayload {
                seed_ref: SeedRef {
                    last_seq: 4127,
                    reason: EndSeedReason::Exported,
                    context_hash: Some("sha256:2f".into()),
                },
            }),
            "session/end-seed@1",
        );
        roundtrip_kind(
            EventPayload::SessionEndSeed(EndSeedPayload {
                seed_ref: SeedRef {
                    last_seq: 8,
                    reason: EndSeedReason::Closed,
                    context_hash: None,
                },
            }),
            "session/end-seed@1",
        );
    }

    /// §34: the promotion event is the only record that a branch joined the trunk, so its
    /// seq window and its archive list have to survive the wire — a reader that lost
    /// `superseded` would report an archived branch as still live.
    #[test]
    fn branch_promoted_roundtrips() {
        roundtrip_kind(
            EventPayload::BranchPromoted(BranchPromotedPayload {
                replay_id: ReplayId::new(),
                branch: BranchId::replay(2),
                from_event_id: EventId::new(),
                fork_seq: 7,
                through_seq: 19,
                branch_events: 12,
                superseded: vec![BranchId::replay(1)],
            }),
            "session/branch_promoted@1",
        );
        let bare = EventPayload::BranchPromoted(BranchPromotedPayload {
            replay_id: ReplayId::new(),
            branch: BranchId::replay(1),
            from_event_id: EventId::new(),
            fork_seq: 1,
            through_seq: 3,
            branch_events: 2,
            superseded: vec![],
        });
        let v = serde_json::to_value(&bare).unwrap();
        assert!(
            v["data"].get("superseded").is_none(),
            "an unarchived promotion says nothing about siblings: {v}"
        );
        roundtrip_kind(bare, "session/branch_promoted@1");
    }

    /// §11 / M7 B1: the four skill kinds carry ids and a couple of optional /
    /// defaulted fields, so they must survive the wire and drop empty collections.
    #[test]
    fn skill_kinds_roundtrip() {
        roundtrip_kind(
            EventPayload::SkillLoaded(SkillLoadedPayload {
                skill_id: SkillId::new(),
                name: "polish".into(),
                source: "filesystem".into(),
                version: Some("1.0.0".into()),
                replaced: true,
            }),
            "skill/loaded@1",
        );
        roundtrip_kind(
            EventPayload::SkillUnloaded(SkillUnloadedPayload {
                skill_id: SkillId::new(),
                name: "polish".into(),
            }),
            "skill/unloaded@1",
        );
        roundtrip_kind(
            EventPayload::SkillInvoked(SkillInvokedPayload {
                skill_id: SkillId::new(),
                args_hash: "a1b2".into(),
                turn_id: TurnId::new(),
                tool_call_ids: vec![ToolCallId::new()],
            }),
            "skill/invoked@1",
        );
        roundtrip_kind(
            EventPayload::SkillToggle(SkillTogglePayload {
                skill_id: SkillId::new(),
                name: "polish".into(),
                enabled: false,
            }),
            "skill/toggle@1",
        );
        // An invocation with no tool calls yet omits the empty list on the wire.
        let bare = EventPayload::SkillInvoked(SkillInvokedPayload {
            skill_id: SkillId::new(),
            args_hash: "00".into(),
            turn_id: TurnId::new(),
            tool_call_ids: vec![],
        });
        let v = serde_json::to_value(&bare).unwrap();
        assert!(
            v["data"].get("tool_call_ids").is_none(),
            "an empty tool-call list stays off the wire: {v}"
        );
        roundtrip_kind(bare, "skill/invoked@1");
    }

    /// §11 / M7 A3: the three update kinds carry a mix of required and defaulted
    /// fields, so they must survive the wire and drop the empty `turn_ids`.
    #[test]
    fn update_kinds_roundtrip() {
        roundtrip_kind(
            EventPayload::UpdateCheck(UpdateCheckPayload {
                channel: "stable".into(),
                current_version: "0.6.0".into(),
                available_version: Some("0.7.0".into()),
                manifest_id: Some("m1".into()),
            }),
            "update/check@1",
        );
        // A check that found nothing omits both optional fields on the wire.
        let none = EventPayload::UpdateCheck(UpdateCheckPayload {
            channel: "beta".into(),
            current_version: "0.6.0".into(),
            available_version: None,
            manifest_id: None,
        });
        let v = serde_json::to_value(&none).unwrap();
        assert!(v["data"].get("available_version").is_none(), "{v}");
        assert!(v["data"].get("manifest_id").is_none(), "{v}");
        roundtrip_kind(none, "update/check@1");
        roundtrip_kind(
            EventPayload::UpdateApply(UpdateApplyPayload {
                target: "core".into(),
                version: "0.7.0".into(),
                manifest_id: "m1".into(),
                backup_path: Some("/usr/bin/harness.old".into()),
            }),
            "update/apply@1",
        );
        roundtrip_kind(
            EventPayload::UpdateAbort(UpdateAbortPayload {
                manifest_id: "m1".into(),
                turn_ids: vec![TurnId::new()],
                reason: "restart for update".into(),
            }),
            "update/abort@1",
        );
        let bare = EventPayload::UpdateAbort(UpdateAbortPayload {
            manifest_id: "m2".into(),
            turn_ids: vec![],
            reason: "pending manifest superseded".into(),
        });
        let v = serde_json::to_value(&bare).unwrap();
        assert!(
            v["data"].get("turn_ids").is_none(),
            "empty turn list stays off: {v}"
        );
        roundtrip_kind(bare, "update/abort@1");
        roundtrip_kind(
            EventPayload::UpdateRollback(UpdateRollbackPayload {
                target: "core".into(),
                manifest_id: "m1".into(),
                to_version: Some("0.6.0".into()),
                backup_path: Some("/usr/bin/harness.old".into()),
            }),
            "update/rollback@1",
        );
    }

    /// `EventPayload::KINDS` is the input to §17.4's migration table, so it has to be
    /// the union's own variant list and not a copy that rotted. The schema is derived
    /// from the enum by `JsonSchema`, which makes it an independent witness: adding a
    /// variant without a `KINDS` entry (or the reverse) fails here rather than in the
    /// field.
    #[test]
    fn the_kind_list_matches_the_union() {
        let schema = serde_json::to_value(schemars::schema_for!(EventPayload)).unwrap();
        let mut derived: std::collections::BTreeSet<String> = Default::default();
        collect_kinds(&schema, &mut derived);
        let declared: std::collections::BTreeSet<String> = EventPayload::KINDS
            .iter()
            .map(|k| (*k).to_string())
            .collect();
        assert_eq!(
            declared.len(),
            EventPayload::KINDS.len(),
            "KINDS has a duplicate"
        );
        assert_eq!(
            derived, declared,
            "§17.2/§17.3 kind list drifted from the EventPayload union"
        );
    }

    /// Pull every `a/b@n`-shaped string out of the generated schema: schemars spells an
    /// internally tagged enum's discriminator as a `const` (and, depending on the
    /// version, an `enum`), so a recursive scan is the shape-stable way to read it.
    fn collect_kinds(v: &serde_json::Value, out: &mut std::collections::BTreeSet<String>) {
        const KIND_SHAPE: fn(&str) -> bool = |s: &str| {
            let Some((name, version)) = s.rsplit_once('@') else {
                return false;
            };
            name.contains('/')
                && !name.contains('@')
                && version.chars().all(|c| c.is_ascii_digit())
                && !version.is_empty()
        };
        match v {
            serde_json::Value::String(s) if KIND_SHAPE(s) => {
                out.insert(s.clone());
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    collect_kinds(item, out);
                }
            }
            serde_json::Value::Object(map) => {
                for item in map.values() {
                    collect_kinds(item, out);
                }
            }
            _ => {}
        }
    }
}
