//! Session event payloads (§17.2, M1 subset).
//!
//! M1 covers only the events needed to run a single turn with one tool call:
//! `turn/start`, `turn/end`, `step/start`, `step/end`, `user/message`,
//! `assistant/message`, `assistant/attempt`, `tool/call`, `tool/result`,
//! `request/header`, `request/context`, plus `compaction/apply` (§17.3, which
//! the projection fold must understand from the moment cached projections
//! exist). Governance / orchestration events (`approval/*`, `subagent/*`,
//! `update/*`, `file/change@1`, `gate/result@1` …) land in later milestones
//! per §31.3.

use crate::error::ErrorInfo;
use crate::ids::{
    AgentId, ApprovalId, CompactionId, ContentRef, IntentId, IntentVersion, MessageId, ModelId,
    StepId, ToolCallId, TurnId,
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
}

/// Convenience for `(IntentId, IntentVersion)` stored in envelope when set.
pub type IntentVersionRef = (IntentId, IntentVersion);
