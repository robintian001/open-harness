//! Agent loop state machine — M1 minimum subset (§4, §22).
//!
//! M1 states:
//!   Idle → TurnStarted → StepStarted → Requesting → Streaming
//!        → Evaluating → ToolExec | StepEnded → TurnEnded → Idle
//!
//! Skipped: `deriving`, `compacting`, `approval_wait`, `interrupted`,
//! `checkpoint_wait` — all land with later milestones (§12, §13, §22.1).
//!
//! The loop owns event emission; it does NOT own HTTP / tool execution —
//! those are abstracted behind `LlmAdapter` (from `crate::llm`) and
//! `ToolInvoker` (defined here and implemented in `harness-tools`).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{Map as JsonMap, Value as JsonValue};
use thiserror::Error;

use crate::chat::ChatMessage;
use crate::config::LlmConfig;
use crate::error::ErrorInfo;
use crate::event::payload::{
    AssistantMessagePayload, Content, EventPayload, FinishReason, ToolCallPayload, ToolCallRef,
    ToolResultPayload, ToolResultStatus, TurnCause, TurnEndPayload, TurnStartPayload, TurnStatus,
    UserMessagePayload,
};
use crate::event::SessionEvent;
use crate::ids::{AgentId, MessageId, StepId, ToolCallId, TurnId};
use crate::llm::{ChatChunk, ChatRequest, LlmAdapter, LlmError, ToolSpec};
use crate::session::SessionLog;

/// Loop-facing abstraction over the tool registry so `harness-core` does not
/// have to depend on `harness-tools`. Implemented by the CLI bridge.
#[async_trait]
pub trait ToolInvoker: Send + Sync {
    /// Schemas to advertise on the wire.
    fn tool_specs(&self) -> Vec<ToolSpec>;
    /// Resolve a tool by name; `None` means "unknown tool".
    fn has_tool(&self, name: &str) -> bool;
    /// Run one tool invocation. Implementations are responsible for their
    /// own timeout / cancellation semantics beyond what the loop awaits.
    async fn invoke(&self, name: &str, arguments: JsonValue) -> InvokeOutcome;
}

#[derive(Debug, Clone)]
pub struct InvokeOutcome {
    pub status: InvokeStatus,
    pub content: String,
    pub truncated: bool,
    pub duration_ms: u32,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvokeStatus {
    Ok,
    Error,
}

#[derive(Debug, Error)]
pub enum LoopError {
    #[error("llm error: {0}")]
    Llm(#[from] LlmError),
    #[error("core error: {0}")]
    Core(#[from] crate::error::CoreError),
    #[error("step budget exhausted after {0} steps")]
    BudgetExceeded(u32),
}

/// Result of `AgentLoop::run_turn`.
#[derive(Debug, Clone)]
pub struct TurnOutcome {
    pub turn_id: TurnId,
    pub steps: u32,
    pub final_text: String,
    pub status: TurnStatus,
    pub error: Option<ErrorInfo>,
    /// Every event the loop appended, in order — handy for tests.
    pub events: Vec<SessionEvent>,
}

pub struct AgentLoop {
    pub agent_id: AgentId,
    pub llm: Arc<dyn LlmAdapter>,
    pub tools: Arc<dyn ToolInvoker>,
    pub model: crate::ids::ModelId,
    pub max_tokens: u32,
    pub max_steps_per_turn: u32,
    /// Optional system prompt prepended to every request.
    pub system_prompt: Option<String>,
    emitted: Mutex<Vec<SessionEvent>>,
}

impl AgentLoop {
    pub fn new(llm: Arc<dyn LlmAdapter>, tools: Arc<dyn ToolInvoker>, llm_cfg: &LlmConfig) -> Self {
        Self {
            agent_id: AgentId::new(),
            llm,
            tools,
            model: llm_cfg.model.clone(),
            max_tokens: llm_cfg.max_tokens,
            max_steps_per_turn: 8,
            system_prompt: None,
            emitted: Mutex::new(Vec::new()),
        }
    }

    pub fn with_system_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = Some(prompt.into());
        self
    }

    pub fn with_max_steps(mut self, n: u32) -> Self {
        self.max_steps_per_turn = n;
        self
    }

    /// Execute one turn end-to-end, appending every event to `session`.
    pub async fn run_turn(
        &self,
        session: &SessionLog,
        user_input: &str,
    ) -> Result<TurnOutcome, LoopError> {
        let turn_id = TurnId::new();
        let user_msg_id = MessageId::new();

        // 1. append user/message@1
        let user_ev = session.append(EventPayload::UserMessage(UserMessagePayload {
            message_id: user_msg_id,
            content: Content::text(user_input),
            attachments: Vec::new(),
        }))?;
        self.record(user_ev);

        // 2. append turn/start@1
        let turn_start = session.append(EventPayload::TurnStart(TurnStartPayload {
            turn_id,
            agent_id: self.agent_id,
            cause: TurnCause::UserInput,
            input: Some(user_msg_id),
        }))?;
        self.record(turn_start);

        let mut history = session.derive_history()?;
        let mut step_count: u32 = 0;
        let mut final_text = String::new();
        let mut status = TurnStatus::Completed;
        let mut err_info: Option<ErrorInfo> = None;

        loop {
            step_count += 1;
            if step_count > self.max_steps_per_turn {
                status = TurnStatus::Error;
                err_info = Some(ErrorInfo::new(
                    crate::error::codes::BUDGET_EXCEEDED,
                    format!("step budget ({}) exhausted", self.max_steps_per_turn),
                    false,
                ));
                break;
            }

            let step_id = StepId::new();
            let step_start = session.append(EventPayload::StepStart(
                crate::event::payload::StepStartPayload {
                    turn_id,
                    step_id,
                    model: self.model.clone(),
                },
            ))?;
            self.record(step_start);

            // 3. request/context@1 (context_hash = stable hash of history len + last seq)
            let ctx_hash = derive_context_hash(&history);
            let ctx_msg_ids: Vec<MessageId> = (0..history.len())
                .map(|i| MessageId::from_uuid(uuid::Uuid::from_u128(i as u128)))
                .collect();
            let req_ctx = session.append(EventPayload::RequestContext(
                crate::event::payload::RequestContextPayload {
                    step_id,
                    context_hash: ctx_hash,
                    messages: ctx_msg_ids,
                    tokens: estimate_tokens(&history),
                },
            ))?;
            self.record(req_ctx);
            let req_hdr = session.append(EventPayload::RequestHeader(
                crate::event::payload::RequestHeaderPayload {
                    step_id,
                    model: self.model.clone(),
                    provider: self.llm.name().to_string(),
                    max_tokens: self.max_tokens,
                    budget_before: estimate_tokens(&history),
                },
            ))?;
            self.record(req_hdr);

            // 4. call LLM and stream chunks
            let messages = self.build_messages(&history);
            let tools = self.tools.tool_specs();
            let mut req = ChatRequest::new(self.model.clone(), messages, tools);
            req.max_tokens = self.max_tokens;
            let mut stream = match self.llm.chat_stream(req).await {
                Ok(s) => s,
                Err(e) => {
                    status = TurnStatus::Error;
                    err_info = Some(ErrorInfo::new(-1, e.to_string(), true));
                    let step_end = session.append(EventPayload::StepEnd(
                        crate::event::payload::StepEndPayload {
                            step_id,
                            tool_calls: 0,
                            status: crate::event::payload::StepStatus::Error,
                        },
                    ))?;
                    self.record(step_end);
                    break;
                }
            };

            let mut text = String::new();
            let mut calls: Vec<(ToolCallId, String, String)> = Vec::new(); // (id, name, args_json)
            let mut finish: Option<FinishReason> = None;

            while let Some(chunk) = stream.next().await {
                match chunk? {
                    ChatChunk::TextDelta(d) => text.push_str(&d),
                    ChatChunk::ToolCallStart { tool_call_id, name } => {
                        calls.push((tool_call_id, name, String::new()));
                    }
                    ChatChunk::ToolCallArgsDelta {
                        tool_call_id,
                        delta,
                    } => {
                        if let Some(last) = calls.iter_mut().rev().find(|c| c.0 == tool_call_id) {
                            last.2.push_str(&delta);
                        }
                    }
                    ChatChunk::ToolCallEnd { .. } => {}
                    ChatChunk::Usage { .. } => {}
                    ChatChunk::Done => {
                        finish = Some(if calls.is_empty() {
                            FinishReason::Stop
                        } else {
                            FinishReason::ToolCalls
                        });
                        break;
                    }
                }
            }
            let finish = finish.unwrap_or(FinishReason::Stop);

            // 5. append assistant/message@1
            let asst_msg_id = MessageId::new();
            let tool_refs: Vec<ToolCallRef> = calls
                .iter()
                .map(|(id, name, args)| ToolCallRef {
                    tool_call_id: *id,
                    name: name.clone(),
                    arguments: parse_args_loose(args),
                })
                .collect();
            let asst = session.append(EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: asst_msg_id,
                content: if text.is_empty() {
                    Content::Empty
                } else {
                    Content::text(text.clone())
                },
                finish_reason: finish,
                tool_calls: tool_refs.clone(),
            }))?;
            self.record(asst);

            // 6. no tool calls → step/end + turn/end
            if tool_refs.is_empty() {
                final_text = text;
                let step_end = session.append(EventPayload::StepEnd(
                    crate::event::payload::StepEndPayload {
                        step_id,
                        tool_calls: 0,
                        status: crate::event::payload::StepStatus::Completed,
                    },
                ))?;
                self.record(step_end);
                break;
            }

            // 7. dispatch each tool call, append tool/call@1 + tool/result@1
            history.push(ChatMessage::assistant_with_tools(
                if text.is_empty() {
                    Content::Empty
                } else {
                    Content::text(text.clone())
                },
                tool_refs.clone(),
            ));
            for tr in &tool_refs {
                let tc_id = tr.tool_call_id;
                let name = tr.name.clone();
                let call_ev = session.append(EventPayload::ToolCall(ToolCallPayload {
                    tool_call_id: tc_id,
                    step_id,
                    tool_name: name.clone(),
                    arguments: tr.arguments.clone(),
                }))?;
                self.record(call_ev);

                let outcome = if !self.tools.has_tool(&name) {
                    InvokeOutcome {
                        status: InvokeStatus::Error,
                        content: format!("unknown tool: {name}"),
                        truncated: false,
                        duration_ms: 0,
                        error: Some(format!("unknown tool: {name}")),
                    }
                } else {
                    self.tools.invoke(&name, tr.arguments.clone()).await
                };

                let result_ev = session.append(EventPayload::ToolResult(ToolResultPayload {
                    tool_call_id: tc_id,
                    status: if outcome.status == InvokeStatus::Ok {
                        ToolResultStatus::Ok
                    } else {
                        ToolResultStatus::Error
                    },
                    output: Content::text(outcome.content.clone()),
                    truncated: outcome.truncated,
                    duration_ms: outcome.duration_ms,
                    error: outcome.error.as_ref().map(|m| {
                        ErrorInfo::new(crate::error::codes::TOOL_NOT_FOUND, m.clone(), false)
                    }),
                }))?;
                self.record(result_ev);

                history.push(ChatMessage::tool(tc_id, Content::text(outcome.content)));
            }

            let step_end = session.append(EventPayload::StepEnd(
                crate::event::payload::StepEndPayload {
                    step_id,
                    tool_calls: tool_refs.len() as u32,
                    status: crate::event::payload::StepStatus::Completed,
                },
            ))?;
            self.record(step_end);
        }

        let turn_end = session.append(EventPayload::TurnEnd(TurnEndPayload {
            turn_id,
            status,
            steps: step_count,
            error: err_info.clone(),
        }))?;
        self.record(turn_end);

        let events = std::mem::take(&mut *self.emitted.lock().expect("loop poisoned"));
        Ok(TurnOutcome {
            turn_id,
            steps: step_count,
            final_text,
            status,
            error: err_info,
            events,
        })
    }

    fn build_messages(&self, history: &[ChatMessage]) -> Vec<ChatMessage> {
        let mut out = Vec::with_capacity(history.len() + 1);
        if let Some(sp) = &self.system_prompt {
            out.push(ChatMessage::system(sp.clone()));
        }
        out.extend(history.iter().cloned());
        out
    }

    fn record(&self, ev: SessionEvent) {
        self.emitted.lock().expect("loop poisoned").push(ev);
    }
}

fn derive_context_hash(history: &[ChatMessage]) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    history.len().hash(&mut h);
    for m in history {
        m.role.hash(&mut h);
        if let Content::Text { text } = &m.content {
            text.hash(&mut h);
        }
        for tc in &m.tool_calls {
            tc.name.hash(&mut h);
            tc.arguments.to_string().hash(&mut h);
        }
    }
    format!("{:016x}", h.finish())
}

fn estimate_tokens(history: &[ChatMessage]) -> u32 {
    let mut chars = 0usize;
    for m in history {
        if let Content::Text { text } = &m.content {
            chars += text.len();
        }
    }
    (chars / 4).max(1) as u32
}

fn parse_args_loose(raw: &str) -> JsonValue {
    if raw.trim().is_empty() {
        return JsonValue::Object(JsonMap::new());
    }
    serde_json::from_str(raw).unwrap_or_else(|_| JsonValue::String(raw.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SessionId;
    use tempfile::tempdir;

    struct ScriptedLlm {
        turns: Mutex<Vec<Vec<ChatChunk>>>,
    }
    #[async_trait]
    impl LlmAdapter for ScriptedLlm {
        fn name(&self) -> &'static str {
            "scripted"
        }
        async fn chat_stream(
            &self,
            _req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            let turn = self.turns.lock().unwrap().remove(0);
            Ok(Box::pin(futures::stream::iter(turn.into_iter().map(Ok))))
        }
    }

    struct FixedTools;
    #[async_trait]
    impl ToolInvoker for FixedTools {
        fn tool_specs(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "fs.read".into(),
                description: "read".into(),
                parameters: JsonValue::Object(JsonMap::new()),
            }]
        }
        fn has_tool(&self, name: &str) -> bool {
            name == "fs.read"
        }
        async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
            InvokeOutcome {
                status: InvokeStatus::Ok,
                content: "hello from fs.read".into(),
                truncated: false,
                duration_ms: 1,
                error: None,
            }
        }
    }

    fn session_log(dir: &std::path::Path) -> SessionLog {
        let (log, _) = SessionLog::open(dir.join("s.jsonl"), SessionId::new()).unwrap();
        log
    }

    #[tokio::test]
    async fn plain_text_reply_completes_without_tools() {
        let dir = tempdir().unwrap();
        let log = session_log(dir.path());
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
                ChatChunk::TextDelta("ok".into()),
                ChatChunk::Done,
            ]]),
        });
        let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
        let out = loop_engine.run_turn(&log, "ping").await.unwrap();
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "ok");
        assert_eq!(out.steps, 1);
        let kinds: Vec<&str> = out
            .events
            .iter()
            .map(|e| match &e.payload {
                EventPayload::UserMessage(_) => "user/message@1",
                EventPayload::TurnStart(_) => "turn/start@1",
                EventPayload::StepStart(_) => "step/start@1",
                EventPayload::RequestContext(_) => "request/context@1",
                EventPayload::RequestHeader(_) => "request/header@1",
                EventPayload::AssistantMessage(_) => "assistant/message@1",
                EventPayload::StepEnd(_) => "step/end@1",
                EventPayload::TurnEnd(_) => "turn/end@1",
                _ => "other",
            })
            .collect();
        assert!(kinds.contains(&"turn/end@1"));
    }

    #[tokio::test]
    async fn tool_call_round_trip_emits_call_and_result() {
        let dir = tempdir().unwrap();
        let log = session_log(dir.path());
        let tcid = ToolCallId::new();
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![
                vec![
                    ChatChunk::ToolCallStart {
                        tool_call_id: tcid,
                        name: "fs.read".into(),
                    },
                    ChatChunk::ToolCallArgsDelta {
                        tool_call_id: tcid,
                        delta: "{\"path\":\"x.txt\"}".into(),
                    },
                    ChatChunk::ToolCallEnd { tool_call_id: tcid },
                    ChatChunk::Done,
                ],
                vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
            ]),
        });
        let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
        let out = loop_engine.run_turn(&log, "read x.txt").await.unwrap();
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "done");
        let tool_calls: Vec<_> = out
            .events
            .iter()
            .filter(|e| matches!(e.payload, EventPayload::ToolCall(_)))
            .collect();
        let tool_results: Vec<_> = out
            .events
            .iter()
            .filter(|e| matches!(e.payload, EventPayload::ToolResult(_)))
            .collect();
        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_results.len(), 1);
        assert_eq!(out.steps, 2);
    }
}
