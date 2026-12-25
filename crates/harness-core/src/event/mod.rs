//! Event envelope (§17.1) + payload union (§17.2) + JSONL framing.

pub mod frame;
pub mod payload;

pub use frame::{decode_line, encode_line, MAX_FRAME_LEN};
pub use payload::{
    ApprovalActor, ApprovalDecisionPayload, ApprovalRequestPayload, ApprovalVerdict,
    AssistantAttemptPayload, AssistantMessagePayload, AttachmentRef, AttemptStatus,
    CheckpointHitPayload, CheckpointNext, CheckpointTransition, CompactionApplyPayload,
    CompactionStrategy, Content, EventPayload, FinishReason, GoalStatePayload, GoalStatus,
    IntentSource, IntentVersionPayload, IntentVersionRef, PhaseStatus, RequestContextPayload,
    RequestHeaderPayload, StepEndPayload, StepStartPayload, StepStatus, SubagentHost, SubagentMode,
    SubagentResultPayload, SubagentSpawnPayload, SubagentStatus, TaskStatePayload, TaskStatus,
    TeamAssignPayload, ToolCallPayload, ToolCallRef, ToolResultPayload, ToolResultStatus,
    TurnCause, TurnEndPayload, TurnStartPayload, TurnStatus, UserMessagePayload,
    WorkflowPhasePayload,
};

use crate::ids::{BranchId, EventId, IntentId, IntentVersion, ScopeId, SessionId, TaskId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A single session event: envelope fields (shared by every kind) + a
/// discriminated payload tagged by `kind`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct SessionEvent {
    pub seq: u64,
    pub ts: i64,
    pub session_id: SessionId,
    pub scope: ScopeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_event_id: Option<EventId>,
    pub branch: BranchId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent_version: Option<IntentVersionRef>,
    #[serde(flatten)]
    pub payload: EventPayload,
}

/// Builder to construct a `SessionEvent` with defaults for optional fields.
pub struct EventBuilder {
    seq: u64,
    ts: i64,
    session_id: SessionId,
    scope: ScopeId,
    branch: BranchId,
    parent_event_id: Option<EventId>,
    task_id: Option<TaskId>,
    intent_version: Option<(IntentId, IntentVersion)>,
}

impl EventBuilder {
    pub fn new(seq: u64, ts: i64, session_id: SessionId) -> Self {
        Self {
            seq,
            ts,
            session_id,
            scope: ScopeId::default_local(),
            branch: BranchId::main(),
            parent_event_id: None,
            task_id: None,
            intent_version: None,
        }
    }

    pub fn scope(mut self, s: ScopeId) -> Self {
        self.scope = s;
        self
    }
    pub fn branch(mut self, b: BranchId) -> Self {
        self.branch = b;
        self
    }
    pub fn parent(mut self, id: EventId) -> Self {
        self.parent_event_id = Some(id);
        self
    }
    pub fn task(mut self, id: TaskId) -> Self {
        self.task_id = Some(id);
        self
    }
    pub fn intent(mut self, id: IntentId, v: IntentVersion) -> Self {
        self.intent_version = Some((id, v));
        self
    }

    pub fn build(self, payload: EventPayload) -> SessionEvent {
        SessionEvent {
            seq: self.seq,
            ts: self.ts,
            session_id: self.session_id,
            scope: self.scope,
            parent_event_id: self.parent_event_id,
            branch: self.branch,
            task_id: self.task_id,
            intent_version: self.intent_version,
            payload,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{AgentId, MessageId, StepId, ToolCallId, TurnId};
    use serde_json::json;

    fn sample_turn_start() -> SessionEvent {
        let sid = SessionId::new();
        let payload = EventPayload::TurnStart(TurnStartPayload {
            turn_id: TurnId::new(),
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: Some(MessageId::new()),
        });
        EventBuilder::new(1, 1_700_000_000_000, sid).build(payload)
    }

    #[test]
    fn serialized_event_contains_kind_and_flattened_envelope() {
        let ev = sample_turn_start();
        let v = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["kind"], json!("turn/start@1"));
        assert!(v["data"]["turn_id"].is_string());
        assert_eq!(v["seq"], json!(1));
        assert_eq!(v["ts"], json!(1_700_000_000_000i64));
        assert!(v["session_id"].is_string());
        assert_eq!(v["branch"], json!("main"));
        // skipped optional fields
        assert!(v.get("parent_event_id").is_none());
        assert!(v.get("task_id").is_none());
        assert!(v.get("intent_version").is_none());
    }

    #[test]
    fn json_roundtrip_preserves_structure() {
        let ev = sample_turn_start();
        let s = serde_json::to_string(&ev).unwrap();
        let back: SessionEvent = serde_json::from_str(&s).unwrap();
        assert_eq!(ev, back);
    }

    #[test]
    fn tool_call_payload_keeps_json_arguments_verbatim() {
        let sid = SessionId::new();
        let args = json!({"path": "README.md", "limit": 10});
        let payload = EventPayload::ToolCall(ToolCallPayload {
            tool_call_id: ToolCallId::new(),
            step_id: StepId::new(),
            tool_name: "fs.read".into(),
            arguments: args.clone(),
        });
        let ev = EventBuilder::new(2, 1_700_000_000_001, sid).build(payload);
        let v = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["kind"], json!("tool/call@1"));
        assert_eq!(v["data"]["arguments"], args);
        assert_eq!(v["data"]["tool_name"], json!("fs.read"));
    }

    #[test]
    fn optional_parent_and_task_are_serialized_when_present() {
        let ev_base = sample_turn_start();
        let mut ev = ev_base.clone();
        ev.parent_event_id = Some(EventId::new());
        ev.task_id = Some(TaskId::new());
        let v = serde_json::to_value(&ev).unwrap();
        assert!(v["parent_event_id"].is_string());
        assert!(v["task_id"].is_string());
    }

    #[test]
    fn content_enum_is_tagged() {
        let v = serde_json::to_value(Content::text("hi")).unwrap();
        assert_eq!(v, json!({"type": "text", "text": "hi"}));
        let v = serde_json::to_value(Content::Empty).unwrap();
        assert_eq!(v, json!({"type": "empty"}));
    }
}
