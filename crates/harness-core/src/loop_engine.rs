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

use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{Map as JsonMap, Value as JsonValue};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::chat::{context_hash, estimate_tokens, ChatMessage};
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
use crate::session::Session;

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
    #[error("turn task failed to join: {0}")]
    Join(String),
}

/// Live, non-persisted progress of a turn (§7-2 streaming).
///
/// The durable log is unchanged by streaming: a turn still lands one complete
/// `assistant/message@1`. Deltas exist only for whoever is watching right now,
/// which is why they travel on a channel instead of becoming a new event kind
/// (§17.2 has no stream events; §22 `assistant/stream` is a hook, not an event).
#[derive(Debug, Clone)]
pub enum TurnUpdate {
    /// Copy of an event that was just appended to the log.
    Event(SessionEvent),
    /// Incremental assistant text.
    TextDelta { step_id: StepId, delta: String },
    /// Incremental `tool/call@1` argument bytes.
    ToolCallDelta {
        tool_call_id: ToolCallId,
        delta: String,
    },
}

/// Buffer for the per-turn update channel; a slow consumer applies backpressure
/// rather than growing memory without bound.
const UPDATE_BUFFER: usize = 256;

/// Handle for a turn spawned by [`AgentLoop::start_turn`].
///
/// Drain [`TurnHandle::updates`] (it closes when the turn ends) and then call
/// [`TurnHandle::join`] for the outcome.
pub struct TurnHandle {
    pub updates: mpsc::Receiver<TurnUpdate>,
    /// Cancelling asks the turn to stop at its next await point.
    pub cancel: CancellationToken,
    join: tokio::task::JoinHandle<Result<TurnOutcome, LoopError>>,
}

impl TurnHandle {
    /// Request cancellation of the running turn.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Await the finished turn. Must not be called before the update channel
    /// has been drained, or the turn may be parked on a full channel.
    pub async fn join(self) -> Result<TurnOutcome, LoopError> {
        self.join
            .await
            .map_err(|e| LoopError::Join(e.to_string()))?
    }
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

#[derive(Clone)]
pub struct AgentLoop {
    pub agent_id: AgentId,
    pub llm: Arc<dyn LlmAdapter>,
    pub tools: Arc<dyn ToolInvoker>,
    pub model: crate::ids::ModelId,
    pub max_tokens: u32,
    pub max_steps_per_turn: u32,
    /// Optional system prompt prepended to every request.
    pub system_prompt: Option<String>,
    /// Upper bound on tool calls executing at once inside one turn (§23).
    pub max_tool_concurrency: usize,
}

/// Per-turn event collector.
///
/// The loop must stay free of shared mutable state: an `AgentLoop` is `&self`
/// and may drive several sessions concurrently, so the events of one turn
/// are accumulated here (owned by `run_turn`) instead of on the loop itself.
struct TurnRecorder<'a> {
    session: &'a Session,
    events: Vec<SessionEvent>,
    updates: TurnPublisher,
}

impl<'a> TurnRecorder<'a> {
    fn new(session: &'a Session, updates: TurnPublisher) -> Self {
        Self {
            session,
            events: Vec::new(),
            updates,
        }
    }

    /// Append one event to the durable log, remember it for this turn and
    /// mirror it to any live watcher.
    async fn emit(&mut self, payload: EventPayload) -> Result<SessionEvent, LoopError> {
        let ev = self.session.append(payload).await?;
        self.events.push(ev.clone());
        self.updates.publish(TurnUpdate::Event(ev.clone())).await;
        Ok(ev)
    }

    async fn publish(&self, update: TurnUpdate) {
        self.updates.publish(update).await;
    }

    fn into_events(self) -> Vec<SessionEvent> {
        self.events
    }
}

/// Optional live sink for one turn.
///
/// `run_turn` has none (a caller that only wants the outcome pays nothing);
/// `run_turn_streaming` / `start_turn` supply one.
#[derive(Clone)]
struct TurnPublisher {
    tx: Option<mpsc::Sender<TurnUpdate>>,
}

impl TurnPublisher {
    fn silent() -> Self {
        Self { tx: None }
    }

    fn live(tx: mpsc::Sender<TurnUpdate>) -> Self {
        Self { tx: Some(tx) }
    }

    /// A closed channel means nobody is watching any more; the turn carries on
    /// because the log, not the feed, is the source of truth.
    async fn publish(&self, update: TurnUpdate) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(update).await;
        }
    }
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
            max_tool_concurrency: crate::config::DEFAULT_TOOL_CONCURRENCY,
        }
    }

    pub fn with_tool_concurrency(mut self, n: usize) -> Self {
        self.max_tool_concurrency = n.max(1);
        self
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
    ///
    /// Claims the session's single turn slot first: a second concurrent call on
    /// the same session fails with [`CoreError::Busy`] (RPC 1007) instead of
    /// interleaving events. Different sessions are independent (§7-2).
    pub async fn run_turn(
        &self,
        session: &Session,
        user_input: &str,
    ) -> Result<TurnOutcome, LoopError> {
        self.run_turn_streaming(session, user_input, None).await
    }

    /// Same turn, with a live feed of [`TurnUpdate`] alongside the log.
    ///
    /// Nothing about what gets persisted changes — the channel is additive, so
    /// a streamed turn replays identically to a non-streamed one (§19).
    pub async fn run_turn_streaming(
        &self,
        session: &Session,
        user_input: &str,
        updates: Option<mpsc::Sender<TurnUpdate>>,
    ) -> Result<TurnOutcome, LoopError> {
        let updates = match updates {
            Some(tx) => TurnPublisher::live(tx),
            None => TurnPublisher::silent(),
        };
        self.run_turn_inner(session, user_input, updates).await
    }

    /// Spawn the turn so the caller can consume updates as they arrive and
    /// cancel while it runs (§7-2 streaming + cancellation).
    pub fn start_turn(&self, session: &Arc<Session>, user_input: &str) -> TurnHandle {
        let (tx, rx) = mpsc::channel(UPDATE_BUFFER);
        let cancel = CancellationToken::new();
        let engine = self.clone();
        let session = session.clone();
        let input = user_input.to_string();
        let join =
            tokio::spawn(
                async move { engine.run_turn_streaming(&session, &input, Some(tx)).await },
            );
        TurnHandle {
            updates: rx,
            cancel,
            join,
        }
    }

    async fn run_turn_inner(
        &self,
        session: &Session,
        user_input: &str,
        updates: TurnPublisher,
    ) -> Result<TurnOutcome, LoopError> {
        let _turn = session.begin_turn().await?;
        let turn_id = TurnId::new();
        let user_msg_id = MessageId::new();
        let mut rec = TurnRecorder::new(session, updates);

        // 1. append user/message@1
        rec.emit(EventPayload::UserMessage(UserMessagePayload {
            message_id: user_msg_id,
            content: Content::text(user_input),
            attachments: Vec::new(),
        }))
        .await?;

        // 2. append turn/start@1
        rec.emit(EventPayload::TurnStart(TurnStartPayload {
            turn_id,
            agent_id: self.agent_id,
            cause: TurnCause::UserInput,
            input: Some(user_msg_id),
        }))
        .await?;

        let mut history = session.derive_history().await?;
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
            rec.emit(EventPayload::StepStart(
                crate::event::payload::StepStartPayload {
                    turn_id,
                    step_id,
                    model: self.model.clone(),
                },
            ))
            .await?;

            // 3. request/context@1 (context_hash = stable hash of history len + last seq)
            let ctx_hash = context_hash(&history);
            let ctx_msg_ids: Vec<MessageId> = (0..history.len())
                .map(|i| MessageId::from_uuid(uuid::Uuid::from_u128(i as u128)))
                .collect();
            rec.emit(EventPayload::RequestContext(
                crate::event::payload::RequestContextPayload {
                    step_id,
                    context_hash: ctx_hash,
                    messages: ctx_msg_ids,
                    tokens: estimate_tokens(&history),
                },
            ))
            .await?;
            rec.emit(EventPayload::RequestHeader(
                crate::event::payload::RequestHeaderPayload {
                    step_id,
                    model: self.model.clone(),
                    provider: self.llm.name().to_string(),
                    max_tokens: self.max_tokens,
                    budget_before: estimate_tokens(&history),
                },
            ))
            .await?;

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
                    rec.emit(EventPayload::StepEnd(
                        crate::event::payload::StepEndPayload {
                            step_id,
                            tool_calls: 0,
                            status: crate::event::payload::StepStatus::Error,
                        },
                    ))
                    .await?;
                    break;
                }
            };

            let mut text = String::new();
            let mut calls: Vec<(ToolCallId, String, String)> = Vec::new(); // (id, name, args_json)
            let mut finish: Option<FinishReason> = None;

            while let Some(chunk) = stream.next().await {
                match chunk? {
                    ChatChunk::TextDelta(d) => {
                        text.push_str(&d);
                        rec.publish(TurnUpdate::TextDelta { step_id, delta: d })
                            .await;
                    }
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
                        rec.publish(TurnUpdate::ToolCallDelta {
                            tool_call_id,
                            delta,
                        })
                        .await;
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
            rec.emit(EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: asst_msg_id,
                content: if text.is_empty() {
                    Content::Empty
                } else {
                    Content::text(text.clone())
                },
                finish_reason: finish,
                tool_calls: tool_refs.clone(),
            }))
            .await?;

            // 6. no tool calls → step/end + turn/end
            if tool_refs.is_empty() {
                final_text = text;
                rec.emit(EventPayload::StepEnd(
                    crate::event::payload::StepEndPayload {
                        step_id,
                        tool_calls: 0,
                        status: crate::event::payload::StepStatus::Completed,
                    },
                ))
                .await?;
                break;
            }

            // 7. dispatch the tool calls (§23). Every `tool/call@1` is recorded
            // first in the model's order; the invocations then run concurrently
            // under a semaphore and each `tool/result@1` is appended as it
            // finishes, so the log records completion order — which is what a
            // replay must reproduce, and seq stays monotonic either way.
            for tr in &tool_refs {
                rec.emit(EventPayload::ToolCall(ToolCallPayload {
                    tool_call_id: tr.tool_call_id,
                    step_id,
                    tool_name: tr.name.clone(),
                    arguments: tr.arguments.clone(),
                }))
                .await?;
            }

            let permits = Arc::new(tokio::sync::Semaphore::new(
                self.max_tool_concurrency.max(1),
            ));
            let mut set = tokio::task::JoinSet::new();
            let mut awaiting: Vec<ToolCallId> = Vec::new();
            for tr in &tool_refs {
                let id = tr.tool_call_id;
                let name = tr.name.clone();
                let arguments = tr.arguments.clone();
                let tools = self.tools.clone();
                let permits = permits.clone();
                awaiting.push(id);
                set.spawn(async move {
                    if !tools.has_tool(&name) {
                        return (
                            id,
                            InvokeOutcome {
                                status: InvokeStatus::Error,
                                content: format!("unknown tool: {name}"),
                                truncated: false,
                                duration_ms: 0,
                                error: Some(format!("unknown tool: {name}")),
                            },
                        );
                    }
                    // A closed semaphore (impossible here, but cheap to honour)
                    // still runs the call rather than dropping it.
                    let _permit = permits.acquire_owned().await.ok();
                    let outcome = tools.invoke(&name, arguments).await;
                    (id, outcome)
                });
            }
            while let Some(joined) = set.join_next().await {
                let (tool_call_id, outcome) = match joined {
                    Ok(pair) => {
                        awaiting.retain(|x| *x != pair.0);
                        pair
                    }
                    Err(e) => {
                        // A panicked task cannot report its own id, so the
                        // error is attributed to the first call still without a
                        // result: `tool/call@1` never dangles unanswered (§15).
                        let Some(id) = awaiting.first().copied() else {
                            continue;
                        };
                        awaiting.retain(|x| *x != id);
                        let msg = if e.is_cancelled() {
                            "tool task cancelled".to_string()
                        } else {
                            "tool task panicked".to_string()
                        };
                        (
                            id,
                            InvokeOutcome {
                                status: InvokeStatus::Error,
                                content: msg.clone(),
                                truncated: false,
                                duration_ms: 0,
                                error: Some(msg),
                            },
                        )
                    }
                };
                rec.emit(tool_result_event(tool_call_id, &outcome)).await?;
            }

            // History is re-derived from the event log rather than accumulated
            // by hand: the log is the single source of truth (§5.1), so the
            // next request always matches what a replay would produce.
            // `harness-persist` turns this into an incremental projection
            // update (M2 PR-3/4).
            history = session.derive_history().await?;

            rec.emit(EventPayload::StepEnd(
                crate::event::payload::StepEndPayload {
                    step_id,
                    tool_calls: tool_refs.len() as u32,
                    status: crate::event::payload::StepStatus::Completed,
                },
            ))
            .await?;
        }

        rec.emit(EventPayload::TurnEnd(TurnEndPayload {
            turn_id,
            status,
            steps: step_count,
            error: err_info.clone(),
        }))
        .await?;

        Ok(TurnOutcome {
            turn_id,
            steps: step_count,
            final_text,
            status,
            error: err_info,
            events: rec.into_events(),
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
}

fn parse_args_loose(raw: &str) -> JsonValue {
    if raw.trim().is_empty() {
        return JsonValue::Object(JsonMap::new());
    }
    serde_json::from_str(raw).unwrap_or_else(|_| JsonValue::String(raw.to_string()))
}

/// The `tool/result@1` an invocation outcome contributes to the log.
fn tool_result_event(tool_call_id: ToolCallId, outcome: &InvokeOutcome) -> EventPayload {
    EventPayload::ToolResult(ToolResultPayload {
        tool_call_id,
        status: if outcome.status == InvokeStatus::Ok {
            ToolResultStatus::Ok
        } else {
            ToolResultStatus::Error
        },
        output: Content::text(outcome.content.clone()),
        truncated: outcome.truncated,
        duration_ms: outcome.duration_ms,
        error: outcome
            .error
            .as_ref()
            .map(|m| ErrorInfo::new(crate::error::codes::TOOL_NOT_FOUND, m.clone(), false)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SessionId;
    use std::sync::Mutex;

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

    /// A session on the in-memory reference backend; the loop is agnostic to
    /// which `SessionPersistence` it runs on.
    async fn session() -> Session {
        Session::open(
            Arc::new(crate::persist::InMemoryPersistence::new()),
            SessionId::new(),
            crate::ids::ScopeId::default_local(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn plain_text_reply_completes_without_tools() {
        let session = session().await;
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
                ChatChunk::TextDelta("ok".into()),
                ChatChunk::Done,
            ]]),
        });
        let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
        let out = loop_engine.run_turn(&session, "ping").await.unwrap();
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
        let session = session().await;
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
        let out = loop_engine.run_turn(&session, "read x.txt").await.unwrap();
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

    /// Stateless adapter that echoes back the newest user message. Lets a test
    /// tell which session produced which reply.
    struct EchoLlm;
    #[async_trait]
    impl LlmAdapter for EchoLlm {
        fn name(&self) -> &'static str {
            "echo"
        }
        async fn chat_stream(
            &self,
            req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            let text = req
                .messages
                .iter()
                .rev()
                .find(|m| m.role == crate::chat::Role::User)
                .and_then(|m| m.content.as_text())
                .unwrap_or_default()
                .to_string();
            Ok(Box::pin(futures::stream::iter(vec![
                Ok(ChatChunk::TextDelta(text)),
                Ok(ChatChunk::Done),
            ])))
        }
    }

    /// Regression guard for the M1 defect where emitted events lived on
    /// `AgentLoop` itself: two turns driven by the same loop must not observe
    /// each other's events.
    #[tokio::test]
    async fn concurrent_turns_on_one_loop_keep_their_events_separate() {
        let sid_a = SessionId::new();
        let sid_b = SessionId::new();
        let store = Arc::new(crate::persist::InMemoryPersistence::new());
        let log_a = Session::open(store.clone(), sid_a, crate::ids::ScopeId::default_local())
            .await
            .unwrap();
        let log_b = Session::open(store.clone(), sid_b, crate::ids::ScopeId::default_local())
            .await
            .unwrap();

        let engine = AgentLoop::new(
            Arc::new(EchoLlm),
            Arc::new(FixedTools),
            &LlmConfig::default(),
        );
        let (ra, rb) = tokio::join!(
            engine.run_turn(&log_a, "alpha"),
            engine.run_turn(&log_b, "beta")
        );
        let a = ra.unwrap();
        let b = rb.unwrap();

        assert_eq!(a.final_text, "alpha");
        assert_eq!(b.final_text, "beta");
        assert!(a.events.iter().all(|e| e.session_id == sid_a));
        assert!(b.events.iter().all(|e| e.session_id == sid_b));
        assert_eq!(a.events.len(), 8);
        assert_eq!(b.events.len(), 8);
        // Each session log holds only its own turn.
        assert_eq!(log_a.read_all().await.unwrap().len(), 8);
        assert_eq!(log_b.read_all().await.unwrap().len(), 8);
        // Both starts the seq space at 1 — no cross-session counter leak.
        assert_eq!(a.events.first().unwrap().seq, 1);
        assert_eq!(b.events.first().unwrap().seq, 1);
        // One shared backend still accounts 16 events across two sessions.
        assert_eq!(store.event_count(), 16);
    }

    /// The history the loop sends must be what a replay of the log yields,
    /// so a restart reproduces the same context (§5.1).
    #[tokio::test]
    async fn derived_history_matches_the_persisted_log() {
        let session = session().await;
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
                ChatChunk::TextDelta("ok".into()),
                ChatChunk::Done,
            ]]),
        });
        let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
        engine.run_turn(&session, "ping").await.unwrap();
        let replay = session.rebuild_projection().await.unwrap();
        let cached = session.derive_history().await.unwrap();
        assert_eq!(replay, cached);
        // user input + the assistant reply are both in the log.
        assert_eq!(replay.len(), 2);
        assert_eq!(replay[0].content.as_text(), Some("ping"));
        assert_eq!(replay[1].content.as_text(), Some("ok"));
    }

    fn script(text: &[&str]) -> Arc<ScriptedLlm> {
        Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![text
                .iter()
                .map(|t| ChatChunk::TextDelta((*t).to_string()))
                .chain(std::iter::once(ChatChunk::Done))
                .collect()]),
        })
    }

    /// Streaming is additive: the text deltas rebuild the final answer and every
    /// `TurnUpdate::Event` mirrors, in order, the event that hit the log.
    #[tokio::test]
    async fn start_turn_streams_deltas_and_event_copies() {
        let session = Arc::new(session().await);
        let engine = AgentLoop::new(
            script(&["hel", "lo ", "world"]),
            Arc::new(FixedTools),
            &LlmConfig::default(),
        );
        let mut handle = engine.start_turn(&session, "ping");

        let mut text = String::new();
        let mut streamed: Vec<SessionEvent> = Vec::new();
        while let Some(update) = handle.updates.recv().await {
            match update {
                TurnUpdate::TextDelta { delta, .. } => text.push_str(&delta),
                TurnUpdate::Event(ev) => streamed.push(ev),
                TurnUpdate::ToolCallDelta { .. } => {}
            }
        }
        let out = handle.join().await.unwrap();

        assert_eq!(text, "hello world");
        assert_eq!(text, out.final_text);
        assert_eq!(streamed.len(), out.events.len());
        for (live, logged) in streamed.iter().zip(out.events.iter()) {
            assert_eq!(live.seq, logged.seq);
            assert_eq!(live.payload, logged.payload);
        }
    }

    /// Tool argument fragments surface as `ToolCallDelta` while the persisted
    /// `tool/call@1` still carries the whole arguments object (§17.2).
    #[tokio::test]
    async fn tool_call_arguments_stream_as_deltas() {
        let session = Arc::new(session().await);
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
                        delta: "{\"path\":".into(),
                    },
                    ChatChunk::ToolCallArgsDelta {
                        tool_call_id: tcid,
                        delta: "\"x.txt\"}".into(),
                    },
                    ChatChunk::ToolCallEnd { tool_call_id: tcid },
                    ChatChunk::Done,
                ],
                vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
            ]),
        });
        let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
        let mut handle = engine.start_turn(&session, "read x.txt");

        let mut arg_feed = String::new();
        let mut ids = Vec::new();
        while let Some(update) = handle.updates.recv().await {
            if let TurnUpdate::ToolCallDelta {
                tool_call_id,
                delta,
            } = update
            {
                ids.push(tool_call_id);
                arg_feed.push_str(&delta);
            }
        }
        let out = handle.join().await.unwrap();

        assert_eq!(arg_feed, "{\"path\":\"x.txt\"}");
        assert!(ids.iter().all(|id| *id == tcid));
        assert_eq!(out.status, TurnStatus::Completed);
        let called = out
            .events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::ToolCall(p) => Some(p),
                _ => None,
            })
            .next()
            .unwrap();
        assert_eq!(
            called.arguments.get("path").and_then(|v| v.as_str()),
            Some("x.txt")
        );
    }

    /// The same script must land the same durable sequence whether or not
    /// somebody was watching it live — the stream never invents events.
    #[tokio::test]
    async fn streamed_and_plain_turns_persist_the_same_log() {
        let chunks = vec![
            ChatChunk::TextDelta("a".into()),
            ChatChunk::TextDelta("b".into()),
            ChatChunk::Done,
        ];
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![chunks.clone(), chunks]),
        });
        let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
        let plain = Arc::new(session().await);
        let live = Arc::new(session().await);

        let out_plain = engine.run_turn(&plain, "ping").await.unwrap();
        let mut handle = engine.start_turn(&live, "ping");
        while handle.updates.recv().await.is_some() {}
        let out_live = handle.join().await.unwrap();

        // Ids are freshly generated per turn, so compare the event kinds and
        // seq space — that is what a replay depends on.
        let shape = |evs: &[SessionEvent]| -> Vec<(u64, String)> {
            evs.iter()
                .map(|e| {
                    let kind = serde_json::to_value(&e.payload)
                        .unwrap()
                        .get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string();
                    (e.seq, kind)
                })
                .collect()
        };
        assert_eq!(shape(&out_plain.events), shape(&out_live.events));
        assert_eq!(out_plain.final_text, out_live.final_text);
        assert_eq!(
            plain.read_all().await.unwrap().len(),
            live.read_all().await.unwrap().len()
        );
    }

    /// The log, not the feed, is the source of truth: a viewer that hangs up
    /// mid-turn must not stall or truncate the turn itself.
    #[tokio::test]
    async fn a_closed_update_channel_does_not_stall_the_turn() {
        let session = Arc::new(session().await);
        let engine = AgentLoop::new(script(&["ok"]), Arc::new(FixedTools), &LlmConfig::default());
        let mut handle = engine.start_turn(&session, "ping");
        handle.updates.close();

        let out = handle.join().await.unwrap();
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "ok");
        assert_eq!(session.read_all().await.unwrap().len(), out.events.len());
    }
}
