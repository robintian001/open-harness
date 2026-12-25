//! Agent loop state machine — M1 minimum subset (§4, §22).
//!
//! M1 states:
//!   Idle → TurnStarted → StepStarted → Requesting → Streaming
//!        → Evaluating → ToolExec | StepEnded → TurnEnded → Idle
//!
//! Skipped: `approval_wait`, `checkpoint_wait` — they land with later
//! milestones (§13, §22.1). `deriving` / `compacting` are realised by the
//! §12 budget check in [`AgentLoop::fit_history`].
//!
//! The loop owns event emission; it does NOT own HTTP / tool execution —
//! those are abstracted behind `LlmAdapter` (from `crate::llm`) and
//! `ToolInvoker` (defined here and implemented in `harness-tools`).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Map as JsonMap, Value as JsonValue};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::chat::{context_hash, ChatMessage};
use crate::config::{ContextConfig, LlmConfig, RetryConfig};
use crate::context::{Budget, CharRatioEstimator, Compaction, TokenEstimator, UsageTracker};
use crate::error::ErrorInfo;
use crate::event::payload::{
    AssistantAttemptPayload, AssistantMessagePayload, AttemptStatus, CompactionApplyPayload,
    Content, EventPayload, FinishReason, StepStatus, ToolCallPayload, ToolCallRef,
    ToolResultPayload, ToolResultStatus, TurnCause, TurnEndPayload, TurnStartPayload, TurnStatus,
    UserMessagePayload,
};
use crate::event::SessionEvent;
use crate::hooks::{HookOutcome, HookPoint, HookRegistry};
use crate::ids::{AgentId, CompactionId, MessageId, StepId, ToolCallId, TurnId};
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
// The `Event` variant is intentionally inline: it is the common case on the
// streaming path and boxing it would force a deref/clone at every consumer.
#[allow(clippy::large_enum_variant)]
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

/// How [`AgentLoop::run_turn_with`] should drive one turn.
///
/// Both fields are optional: the default is a silent, uncancellable turn, which
/// is exactly what [`AgentLoop::run_turn`] does.
#[derive(Default)]
pub struct TurnOptions {
    /// Live feed of [`TurnUpdate`]; dropped when the turn ends.
    pub updates: Option<mpsc::Sender<TurnUpdate>>,
    /// Observed at every await point inside the turn (§7-2 cancellation).
    pub cancel: CancellationToken,
}

impl TurnOptions {
    /// A turn that streams but cannot be cancelled.
    pub fn streaming(tx: mpsc::Sender<TurnUpdate>) -> Self {
        Self {
            updates: Some(tx),
            cancel: CancellationToken::new(),
        }
    }

    /// A turn that can be cancelled but is not streamed.
    pub fn cancellable(cancel: CancellationToken) -> Self {
        Self {
            updates: None,
            cancel,
        }
    }
}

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
    /// Tokens the provider reported for this turn (§12). Zero until an adapter
    /// emits `ChatChunk::Usage`, since the estimate is a budget signal only.
    pub usage: UsageTracker,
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
    /// Transient-failure policy for LLM requests and retriable tool calls.
    pub retry: RetryConfig,
    /// §12 context window limits checked before every request.
    pub context: ContextConfig,
    /// Measures the derived history; the numbers written into
    /// `request/context@1` and `request/header@1` come from here, so a replay
    /// can reproduce them.
    pub estimator: Arc<dyn TokenEstimator>,
    /// What to do when the history no longer fits. `None` never rewrites the
    /// context (§12).
    pub compaction: Option<Arc<dyn Compaction>>,
    /// Named interception points observed by the loop (§22, §23). `None` runs
    /// the loop with no hook overhead.
    pub hooks: Option<Arc<HookRegistry>>,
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
            retry: RetryConfig::default(),
            context: ContextConfig::default(),
            estimator: Arc::new(CharRatioEstimator::new()),
            compaction: None,
            hooks: None,
        }
    }

    /// Attach a [`HookRegistry`] so the loop fires the §22/§23 interception
    /// points (`agent/pre-step`, `tools/pre-execute`, `tools/post-execute`).
    pub fn with_hooks(mut self, hooks: Arc<HookRegistry>) -> Self {
        self.hooks = Some(hooks);
        self
    }

    /// Inject the §12 measurement (§29 wiring lives in `harness-context`).
    pub fn with_estimator(mut self, estimator: Arc<dyn TokenEstimator>) -> Self {
        self.estimator = estimator;
        self
    }

    /// Enable budget enforcement with these limits.
    pub fn with_context(mut self, cfg: &ContextConfig) -> Self {
        self.context = cfg.clone();
        self
    }

    /// Allow the loop to fold an over-budget history (§12). Without an estimator
    /// override the char-ratio default measures the budget against.
    pub fn with_compaction(mut self, compaction: Arc<dyn Compaction>) -> Self {
        self.compaction = Some(compaction);
        self
    }

    pub fn with_retry(mut self, retry: RetryConfig) -> Self {
        self.retry = retry;
        self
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
        self.run_turn_with(session, user_input, TurnOptions::default())
            .await
    }

    /// Run one turn with a live feed and/or a cancellation token.
    ///
    /// Nothing about what gets persisted changes because somebody is watching —
    /// the channel is additive — and cancellation only appends the terminal
    /// events a stopped turn needs, so a streamed turn replays identically to a
    /// plain one (§19).
    pub async fn run_turn_with(
        &self,
        session: &Session,
        user_input: &str,
        opts: TurnOptions,
    ) -> Result<TurnOutcome, LoopError> {
        let _turn = session.begin_turn().await?;
        // Register the token before the first await so [`Session::cancel`]
        // reaches a turn that is already in flight.
        session.attach_cancel(&opts.cancel);
        let updates = match opts.updates {
            Some(tx) => TurnPublisher::live(tx),
            None => TurnPublisher::silent(),
        };
        self.run_turn_inner(session, user_input, updates, &opts.cancel)
            .await
    }

    /// Spawn the turn so the caller can consume updates as they arrive and
    /// cancel while it runs (§7-2 streaming + cancellation).
    pub fn start_turn(&self, session: &Arc<Session>, user_input: &str) -> TurnHandle {
        let (tx, rx) = mpsc::channel(UPDATE_BUFFER);
        let cancel = CancellationToken::new();
        let engine = self.clone();
        let session = session.clone();
        let input = user_input.to_string();
        let token = cancel.clone();
        let join = tokio::spawn(async move {
            engine
                .run_turn_with(
                    &session,
                    &input,
                    TurnOptions {
                        updates: Some(tx),
                        cancel: token,
                    },
                )
                .await
        });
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
        cancel: &CancellationToken,
    ) -> Result<TurnOutcome, LoopError> {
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
        let mut usage = UsageTracker::new();
        // One fold per turn: a basic compaction frees most of the window, and
        // re-compacting inside the same turn would only churn the log (§12).
        let mut compacted = false;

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

            if !compacted {
                let (fitted, applied) = self.fit_history(session, &mut rec, history).await?;
                history = fitted;
                compacted |= applied;
            }

            // §22 `agent/pre-step`: a rejection stops the loop before the step
            // runs; the turn still closes normally (no invented output).
            if let Some(reg) = &self.hooks {
                if let HookOutcome::Reject(_) = reg
                    .run(
                        HookPoint::AgentPreStep,
                        json!({"step": step_count, "turn_id": turn_id.to_string()}),
                    )
                    .await
                {
                    step_count = step_count.saturating_sub(1);
                    break;
                }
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
            let tokens = self.estimator.estimate_messages(&history);
            let ctx_msg_ids: Vec<MessageId> = (0..history.len())
                .map(|i| MessageId::from_uuid(uuid::Uuid::from_u128(i as u128)))
                .collect();
            rec.emit(EventPayload::RequestContext(
                crate::event::payload::RequestContextPayload {
                    step_id,
                    context_hash: ctx_hash,
                    messages: ctx_msg_ids,
                    tokens,
                },
            ))
            .await?;
            rec.emit(EventPayload::RequestHeader(
                crate::event::payload::RequestHeaderPayload {
                    step_id,
                    model: self.model.clone(),
                    provider: self.llm.name().to_string(),
                    max_tokens: self.max_tokens,
                    budget_before: tokens,
                },
            ))
            .await?;

            // 4. call the LLM, retrying transient failures and stopping on a
            // cancellation request (§7-2). Every attempt that did not yield the
            // answer is recorded as `assistant/attempt@1`, so a retry or a
            // crash leaves a trace instead of an invented message.
            let messages = self.build_messages(&history);
            let tools = self.tools.tool_specs();
            let mut req = ChatRequest::new(self.model.clone(), messages, tools);
            req.max_tokens = self.max_tokens;

            let (text, tool_refs, finish) = match self
                .run_step(&req, step_id, &mut rec, cancel, &mut usage)
                .await?
            {
                StepOutcome::Answer {
                    text,
                    tool_calls,
                    finish,
                } => (text, tool_calls, finish),
                StepOutcome::Cancelled => {
                    status = TurnStatus::Interrupted;
                    err_info = Some(ErrorInfo::new(
                        crate::error::codes::TURN_CANCELLED,
                        "turn cancelled by the caller",
                        true,
                    ));
                    rec.emit(step_end(step_id, 0, StepStatus::Cancelled))
                        .await?;
                    break;
                }
                StepOutcome::Failed { error } => {
                    status = TurnStatus::Error;
                    err_info = Some(error);
                    rec.emit(step_end(step_id, 0, StepStatus::Error)).await?;
                    break;
                }
            };

            // 5. append assistant/message@1
            rec.emit(EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: MessageId::new(),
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
                rec.emit(step_end(step_id, 0, StepStatus::Completed))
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

            // §23 `tools/pre-execute`: a rejection short-circuits a call into an
            // error result (never invoked); a modification rewrites the
            // arguments handed to the tool. Name is kept for the post-execute
            // hook, which only sees the tool_call_id coming back from the task.
            let mut pre_reject: HashMap<ToolCallId, String> = HashMap::new();
            let mut pre_args: HashMap<ToolCallId, JsonValue> = HashMap::new();
            let mut names: HashMap<ToolCallId, String> = HashMap::new();
            for tr in &tool_refs {
                names.insert(tr.tool_call_id, tr.name.clone());
                if let Some(reg) = &self.hooks {
                    let data = json!({
                        "tool_name": tr.name,
                        "tool_call_id": tr.tool_call_id.to_string(),
                        "arguments": tr.arguments,
                    });
                    match reg.run(HookPoint::ToolsPreExecute, data).await {
                        HookOutcome::Reject(reason) => {
                            pre_reject.insert(tr.tool_call_id, reason);
                        }
                        HookOutcome::Modified(d) => {
                            if let Some(args) = d.get("arguments") {
                                pre_args.insert(tr.tool_call_id, args.clone());
                            }
                        }
                        HookOutcome::Proceed => {}
                    }
                }
            }

            let permits = Arc::new(tokio::sync::Semaphore::new(
                self.max_tool_concurrency.max(1),
            ));
            let mut set = tokio::task::JoinSet::new();
            let mut awaiting: Vec<ToolCallId> = Vec::new();
            for tr in &tool_refs {
                let id = tr.tool_call_id;
                // A pre-execute rejection is answered below without invoking.
                if pre_reject.contains_key(&id) {
                    continue;
                }
                let name = tr.name.clone();
                let arguments = pre_args
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| tr.arguments.clone());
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
            // Answer rejected calls immediately; their `tool/call@1` is already
            // on the log and must not dangle unanswered (§15).
            for tr in &tool_refs {
                if let Some(reason) = pre_reject.get(&tr.tool_call_id) {
                    rec.emit(EventPayload::ToolResult(ToolResultPayload {
                        tool_call_id: tr.tool_call_id,
                        status: ToolResultStatus::Error,
                        output: Content::text(reason.clone()),
                        truncated: false,
                        duration_ms: 0,
                        error: Some(ErrorInfo::new(
                            crate::error::codes::APPROVAL_REQUIRED,
                            reason.clone(),
                            false,
                        )),
                    }))
                    .await?;
                }
            }
            // Results are collected as they finish. A cancellation wins over a
            // finished task (biased) so stopping is prompt, and every
            // `tool/call@1` already in the log still gets an answer (§15).
            let mut interrupted = false;
            loop {
                if set.is_empty() {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        interrupted = true;
                        break;
                    }
                    joined = set.join_next() => {
                        let Some(joined) = joined else {
                            continue;
                        };
                        let (tool_call_id, outcome) = match joined {
                            Ok(pair) => {
                                awaiting.retain(|x| *x != pair.0);
                                pair
                            }
                            Err(e) => {
                                // A panicked task cannot report its own id, so the
                                // error is attributed to the first call still without
                                // a result: `tool/call@1` never dangles unanswered.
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
                        let outcome = self
                            .run_post_execute(names.get(&tool_call_id), tool_call_id, outcome)
                            .await;
                        rec.emit(tool_result_event(tool_call_id, &outcome)).await?;
                    }
                }
            }
            if interrupted {
                // Abort the remaining calls and wait for the tasks to drop.
                set.shutdown().await;
                for id in awaiting.drain(..) {
                    rec.emit(EventPayload::ToolResult(ToolResultPayload {
                        tool_call_id: id,
                        status: ToolResultStatus::Cancelled,
                        output: Content::Empty,
                        truncated: false,
                        duration_ms: 0,
                        error: Some(ErrorInfo::new(
                            crate::error::codes::TURN_CANCELLED,
                            "cancelled before the tool returned",
                            true,
                        )),
                    }))
                    .await?;
                }
                status = TurnStatus::Interrupted;
                err_info = Some(ErrorInfo::new(
                    crate::error::codes::TURN_CANCELLED,
                    "turn cancelled by the caller",
                    true,
                ));
                rec.emit(step_end(
                    step_id,
                    tool_refs.len() as u32,
                    StepStatus::Cancelled,
                ))
                .await?;
                break;
            }

            // History is re-derived from the event log rather than accumulated
            // by hand: the log is the single source of truth (§5.1), so the
            // next request always matches what a replay would produce.
            if !compacted {
                let (fitted, applied) = self
                    .fit_history(session, &mut rec, session.derive_history().await?)
                    .await?;
                history = fitted;
                compacted |= applied;
            } else {
                history = session.derive_history().await?;
            }

            rec.emit(step_end(
                step_id,
                tool_refs.len() as u32,
                StepStatus::Completed,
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

        // Usage is storage bookkeeping, not an event: the counters live beside
        // the session meta so `session list` and budget decisions can read them
        // without replaying the log (§12).
        session.record_usage(&usage).await?;

        Ok(TurnOutcome {
            turn_id,
            steps: step_count,
            final_text,
            status,
            error: err_info,
            events: rec.into_events(),
            usage,
        })
    }

    /// §12 derive → compact → derive: measure the history against the window and,
    /// when it no longer fits, record one fold and re-derive.
    ///
    /// The fold is written to the log as `compaction/apply@1` and the history is
    /// then re-derived, so what the loop sends is exactly what a later replay
    /// rebuilds — a patched-in-place view would drift from the log (§5.1).
    /// Returns the history to use and whether an event was written.
    async fn fit_history(
        &self,
        session: &Session,
        rec: &mut TurnRecorder<'_>,
        history: Vec<ChatMessage>,
    ) -> Result<(Vec<ChatMessage>, bool), LoopError> {
        let Some(compaction) = self.compaction.as_deref() else {
            return Ok((history, false));
        };
        let tokens = self.estimator.estimate_messages(&history);
        if !Budget::new(&self.context, tokens).over() {
            return Ok((history, false));
        }
        // The range a compactor picks is expressed in message positions, so the
        // seqs behind them have to come from a cold replay.
        let (numbered, seqs) = session.derive_history_provenance().await?;
        let used = self.estimator.estimate_messages(&numbered);
        let Some(plan) = compaction.maybe_apply(&numbered, &Budget::new(&self.context, used))
        else {
            return Ok((history, false));
        };
        let (from, to) = seq_range(&seqs, plan.range);
        rec.emit(EventPayload::CompactionApply(CompactionApplyPayload {
            // Derived from the folded range rather than random, so the same fold
            // always carries the same id (§19 replay stability).
            compaction_id: CompactionId::new(format!("cmp_{from}_{to}")),
            strategy: compaction.strategy(),
            range: (from, to),
            summary_ref: plan.summary_ref.clone(),
            saved_tokens: plan.saved_tokens,
        }))
        .await?;
        tracing::info!(
            tokens_before = used,
            saved_tokens = plan.saved_tokens,
            range = ?(from, to),
            "compacted the derived history (§12)"
        );
        Ok((session.derive_history().await?, true))
    }

    /// §23 `tools/post-execute`: let a hook rewrite or reject a completed
    /// invocation before its `tool/result@1` reaches the log.
    async fn run_post_execute(
        &self,
        name: Option<&String>,
        tool_call_id: ToolCallId,
        mut outcome: InvokeOutcome,
    ) -> InvokeOutcome {
        let (Some(reg), Some(name)) = (&self.hooks, name) else {
            return outcome;
        };
        let data = json!({
            "tool_name": name,
            "tool_call_id": tool_call_id.to_string(),
            "content": outcome.content,
            "status": if outcome.status == InvokeStatus::Ok { "ok" } else { "error" },
        });
        match reg.run(HookPoint::ToolsPostExecute, data).await {
            HookOutcome::Modified(d) => {
                if let Some(c) = d.get("content").and_then(|v| v.as_str()) {
                    outcome.content = c.to_string();
                }
            }
            HookOutcome::Reject(reason) => {
                outcome.status = InvokeStatus::Error;
                outcome.error = Some(reason.clone());
                outcome.content = reason;
            }
            HookOutcome::Proceed => {}
        }
        outcome
    }

    fn build_messages(&self, history: &[ChatMessage]) -> Vec<ChatMessage> {
        let mut out = Vec::with_capacity(history.len() + 1);
        if let Some(sp) = &self.system_prompt {
            out.push(ChatMessage::system(sp.clone()));
        }
        out.extend(history.iter().cloned());
        out
    }

    /// Issue one request, retrying only transient failures (§7-2).
    ///
    /// Each attempt that does not produce the answer becomes an
    /// `assistant/attempt@1`: `retry` while the budget lasts, `error` when it
    /// does not or when the failure is deterministic, `cancelled` when the
    /// caller stopped the turn. The backoff sleep is itself interruptible, so a
    /// cancel is never delayed by the retry policy.
    async fn run_step(
        &self,
        req: &ChatRequest,
        step_id: StepId,
        rec: &mut TurnRecorder<'_>,
        cancel: &CancellationToken,
        usage: &mut UsageTracker,
    ) -> Result<StepOutcome, LoopError> {
        let max_attempts = self.retry.max_attempts().max(1);
        let mut attempt_no: u32 = 0;
        loop {
            attempt_no += 1;
            match self.try_attempt(req, step_id, rec, cancel, usage).await {
                AttemptOutcome::Ok {
                    text,
                    tool_calls,
                    finish,
                } => {
                    return Ok(StepOutcome::Answer {
                        text,
                        tool_calls,
                        finish,
                    })
                }
                AttemptOutcome::Cancelled { partial } => {
                    self.emit_attempt(rec, attempt_no, AttemptStatus::Cancelled, &partial, None)
                        .await?;
                    return Ok(StepOutcome::Cancelled);
                }
                AttemptOutcome::Failed {
                    error,
                    partial,
                    retryable,
                } => {
                    let will_retry = retryable && attempt_no < max_attempts;
                    let status = if will_retry {
                        AttemptStatus::Retry
                    } else {
                        AttemptStatus::Error
                    };
                    self.emit_attempt(rec, attempt_no, status, &partial, Some(&error))
                        .await?;
                    if !will_retry {
                        return Ok(StepOutcome::Failed { error });
                    }
                    let backoff = self.retry.backoff_for(attempt_no);
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Ok(StepOutcome::Cancelled),
                        _ = tokio::time::sleep(backoff) => {}
                    }
                }
            }
        }
    }

    /// A single request + stream read. Errors and cancellation are returned as
    /// values rather than propagated with `?`, which is what lets the loop
    /// always reach a `turn/end@1` (§15.2: no dangling turn on a failed step).
    async fn try_attempt(
        &self,
        req: &ChatRequest,
        step_id: StepId,
        rec: &mut TurnRecorder<'_>,
        cancel: &CancellationToken,
        usage: &mut UsageTracker,
    ) -> AttemptOutcome {
        if cancel.is_cancelled() {
            return AttemptOutcome::Cancelled {
                partial: String::new(),
            };
        }
        let mut stream = match self.llm.chat_stream(req.clone()).await {
            Ok(s) => s,
            Err(e) => {
                let retryable = e.retryable();
                return AttemptOutcome::Failed {
                    error: llm_error_info(&e, retryable),
                    partial: String::new(),
                    retryable,
                };
            }
        };

        let mut text = String::new();
        // (tool_call_id, name, accumulated arguments)
        let mut calls: Vec<(ToolCallId, String, String)> = Vec::new();
        let mut finish: Option<FinishReason> = None;
        let mut failed: Option<LlmError> = None;

        loop {
            if finish.is_some() || failed.is_some() {
                break;
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return AttemptOutcome::Cancelled { partial: text };
                }
                chunk = stream.next() => match chunk {
                    None => break,
                    Some(Err(e)) => {
                        failed = Some(e);
                    }
                    Some(Ok(ChatChunk::TextDelta(d))) => {
                        text.push_str(&d);
                        rec.publish(TurnUpdate::TextDelta { step_id, delta: d })
                            .await;
                    }
                    Some(Ok(ChatChunk::ToolCallStart { tool_call_id, name })) => {
                        calls.push((tool_call_id, name, String::new()));
                    }
                    Some(Ok(ChatChunk::ToolCallArgsDelta {
                        tool_call_id,
                        delta,
                    })) => {
                        if let Some(last) = calls.iter_mut().rev().find(|c| c.0 == tool_call_id) {
                            last.2.push_str(&delta);
                        }
                        rec.publish(TurnUpdate::ToolCallDelta {
                            tool_call_id,
                            delta,
                        })
                        .await;
                    }
                    Some(Ok(ChatChunk::ToolCallEnd { .. })) => {}
                    // Providers that report usage win over the estimate: these
                    // are the real billed tokens and go straight into the
                    // session counters (§12).
                    Some(Ok(ChatChunk::Usage {
                        input_tokens,
                        output_tokens,
                    })) => {
                        usage.add(input_tokens as u64, output_tokens as u64);
                    }
                    Some(Ok(ChatChunk::Done)) => {
                        finish = Some(if calls.is_empty() {
                            FinishReason::Stop
                        } else {
                            FinishReason::ToolCalls
                        });
                    }
                },
            }
        }

        if let Some(e) = failed {
            let retryable = e.retryable();
            return AttemptOutcome::Failed {
                error: llm_error_info(&e, retryable),
                partial: text,
                retryable,
            };
        }

        let tool_calls = calls
            .into_iter()
            .map(|(tool_call_id, name, args)| ToolCallRef {
                tool_call_id,
                name,
                arguments: parse_args_loose(&args),
            })
            .collect();
        AttemptOutcome::Ok {
            text,
            tool_calls,
            finish: finish.unwrap_or(FinishReason::Stop),
        }
    }

    async fn emit_attempt(
        &self,
        rec: &mut TurnRecorder<'_>,
        attempt_no: u32,
        status: AttemptStatus,
        partial: &str,
        error: Option<&ErrorInfo>,
    ) -> Result<(), LoopError> {
        rec.emit(EventPayload::AssistantAttempt(AssistantAttemptPayload {
            message_id: MessageId::new(),
            attempt_no,
            status,
            // Only text that really streamed in is recorded, and never as an
            // assistant message (§22 "不虚构历史").
            partial: (!partial.is_empty()).then(|| Content::text(partial.to_string())),
            error: error.cloned(),
        }))
        .await?;
        Ok(())
    }
}

/// How the LLM part of a step ended, after the retry policy was applied.
enum StepOutcome {
    Answer {
        text: String,
        tool_calls: Vec<ToolCallRef>,
        finish: FinishReason,
    },
    /// The caller cancelled; an `assistant/attempt@1(cancelled)` is already in
    /// the log for whatever partial output existed.
    Cancelled,
    /// The model failed and no retry is left.
    Failed { error: ErrorInfo },
}

/// Result of a single request to the adapter, before the retry decision.
enum AttemptOutcome {
    Ok {
        text: String,
        tool_calls: Vec<ToolCallRef>,
        finish: FinishReason,
    },
    Failed {
        error: ErrorInfo,
        partial: String,
        retryable: bool,
    },
    Cancelled {
        partial: String,
    },
}

/// A `step/end@1` payload, so the three ways a step stops stay consistent.
fn step_end(step_id: StepId, tool_calls: u32, status: StepStatus) -> EventPayload {
    EventPayload::StepEnd(crate::event::payload::StepEndPayload {
        step_id,
        tool_calls,
        status,
    })
}

/// The `error` shape carried by `assistant/attempt@1` / `turn/end@1`.
fn llm_error_info(e: &LlmError, retryable: bool) -> ErrorInfo {
    ErrorInfo::new(crate::error::codes::LLM_PROVIDER, e.to_string(), retryable)
}

fn parse_args_loose(raw: &str) -> JsonValue {
    if raw.trim().is_empty() {
        return JsonValue::Object(JsonMap::new());
    }
    serde_json::from_str(raw).unwrap_or_else(|_| JsonValue::String(raw.to_string()))
}

/// Translate a compactor's inclusive message-index range into the event seqs
/// §17.3 records, clamped to what the replay actually produced.
fn seq_range(seqs: &[u64], range: (u64, u64)) -> (u64, u64) {
    if seqs.is_empty() {
        return (range.0, range.1);
    }
    let last = seqs.len() - 1;
    let pick = |i: u64| seqs[(i as usize).min(last)];
    let from = pick(range.0);
    let to = pick(range.1);
    (from.min(to), from.max(to))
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
    use crate::config::RetryConfig;
    use crate::ids::SessionId;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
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

    // --- PR-7: failure, retry, cancellation --------------------------------

    /// Fails the first `errors.len()` requests with those errors, then answers.
    /// `mid_stream` delivers the error after some text instead of up front.
    struct FailingLlm {
        errors: Mutex<VecDeque<LlmError>>,
        reply: String,
        mid_stream: bool,
        requests: AtomicUsize,
    }

    impl FailingLlm {
        fn up_front(err: LlmError, reply: &str) -> Self {
            Self {
                errors: Mutex::new(VecDeque::from([err])),
                reply: reply.into(),
                mid_stream: false,
                requests: AtomicUsize::new(0),
            }
        }

        fn many(errs: Vec<LlmError>, reply: &str) -> Self {
            Self {
                errors: Mutex::new(VecDeque::from(errs)),
                reply: reply.into(),
                mid_stream: false,
                requests: AtomicUsize::new(0),
            }
        }

        fn in_stream(err: LlmError, reply: &str) -> Self {
            Self {
                errors: Mutex::new(VecDeque::from([err])),
                reply: reply.into(),
                mid_stream: true,
                requests: AtomicUsize::new(0),
            }
        }

        fn requests(&self) -> usize {
            self.requests.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl LlmAdapter for FailingLlm {
        fn name(&self) -> &'static str {
            "failing"
        }
        async fn chat_stream(
            &self,
            _req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            let err = self.errors.lock().unwrap().pop_front();
            let chunks: Vec<Result<ChatChunk, LlmError>> = match err {
                Some(e) if self.mid_stream => {
                    vec![Ok(ChatChunk::TextDelta("partial ".into())), Err(e)]
                }
                Some(e) => return Err(e),
                None => vec![
                    Ok(ChatChunk::TextDelta(self.reply.clone())),
                    Ok(ChatChunk::Done),
                ],
            };
            Ok(Box::pin(futures::stream::iter(chunks)))
        }
    }

    /// Streams a first delta immediately, then stalls — the window a test
    /// cancels inside.
    struct SlowLlm;
    #[async_trait]
    impl LlmAdapter for SlowLlm {
        fn name(&self) -> &'static str {
            "slow"
        }
        async fn chat_stream(
            &self,
            _req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            Ok(Box::pin(futures::stream::unfold(0u32, |i| async move {
                match i {
                    0 => Some((Ok(ChatChunk::TextDelta("he".into())), 1)),
                    1 => {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        Some((Ok(ChatChunk::TextDelta("llo".into())), 2))
                    }
                    2 => Some((Ok(ChatChunk::Done), 3)),
                    _ => None,
                }
            })))
        }
    }

    /// Tools that never return in time, so a cancel has to interrupt dispatch.
    struct SleepingTools;
    #[async_trait]
    impl ToolInvoker for SleepingTools {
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
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            InvokeOutcome {
                status: InvokeStatus::Ok,
                content: "too late".into(),
                truncated: false,
                duration_ms: 500,
                error: None,
            }
        }
    }

    fn fast_retry() -> RetryConfig {
        RetryConfig {
            max_retries: 2,
            backoff_ms: 1,
            backoff_factor: 1.0,
        }
    }

    fn attempts(out: &TurnOutcome) -> Vec<crate::event::payload::AssistantAttemptPayload> {
        out.events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::AssistantAttempt(p) => Some(p.clone()),
                _ => None,
            })
            .collect()
    }

    fn last_two(out: &TurnOutcome) -> (Option<StepStatus>, Option<TurnStatus>) {
        let step = out.events.iter().rev().find_map(|e| match &e.payload {
            EventPayload::StepEnd(p) => Some(p.status),
            _ => None,
        });
        let turn = out.events.iter().rev().find_map(|e| match &e.payload {
            EventPayload::TurnEnd(p) => Some(p.status),
            _ => None,
        });
        (step, turn)
    }

    fn engine_for(llm: Arc<ScriptedLlm>) -> AgentLoop {
        AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default())
    }

    #[tokio::test]
    async fn retryable_failure_retries_and_then_succeeds() {
        let s = session().await;
        let llm = Arc::new(FailingLlm::up_front(
            LlmError::Http("connection reset".into()),
            "recovered",
        ));
        let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
            .with_retry(fast_retry());
        let out = engine.run_turn(&s, "ping").await.unwrap();

        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "recovered");
        assert_eq!(llm.requests(), 2);
        let attempts = attempts(&out);
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].status, AttemptStatus::Retry);
        assert_eq!(attempts[0].attempt_no, 1);
        assert!(attempts[0].error.as_ref().unwrap().retryable);
    }

    #[tokio::test]
    async fn retry_budget_is_bounded_and_the_turn_reports_error() {
        let s = session().await;
        let errs = (0..5)
            .map(|_| LlmError::Provider("HTTP 503: unavailable".into()))
            .collect();
        let llm = Arc::new(FailingLlm::many(errs, "never"));
        let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
            .with_retry(fast_retry());
        let out = engine.run_turn(&s, "ping").await.unwrap();

        // 1 try + 2 retries.
        assert_eq!(llm.requests(), 3);
        let attempts = attempts(&out);
        assert_eq!(attempts.len(), 3);
        assert_eq!(attempts[0].status, AttemptStatus::Retry);
        assert_eq!(attempts[1].attempt_no, 2);
        assert_eq!(attempts[2].status, AttemptStatus::Error);
        assert_eq!(out.status, TurnStatus::Error);
        assert_eq!(
            out.error.as_ref().unwrap().code,
            crate::error::codes::LLM_PROVIDER
        );
        // A failed step ends with step/end(error) and a committed turn/end, so
        // §15.2 recovery never has to close a dangling turn.
        assert_eq!(
            last_two(&out),
            (Some(StepStatus::Error), Some(TurnStatus::Error))
        );
        // Nothing was invented into the history.
        assert_eq!(s.derive_history().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn non_retryable_failure_is_not_retried() {
        let s = session().await;
        let llm = Arc::new(FailingLlm::up_front(
            LlmError::MissingApiKey("OPENAI_API_KEY".into()),
            "never",
        ));
        let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
            .with_retry(fast_retry());
        let out = engine.run_turn(&s, "ping").await.unwrap();

        assert_eq!(llm.requests(), 1);
        let attempts = attempts(&out);
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].status, AttemptStatus::Error);
        assert!(!attempts[0].error.as_ref().unwrap().retryable);
        assert_eq!(out.status, TurnStatus::Error);
    }

    #[tokio::test]
    async fn a_stream_that_fails_after_text_retries_the_step() {
        let s = session().await;
        let llm = Arc::new(FailingLlm::in_stream(
            LlmError::Http("connection reset".into()),
            "whole answer",
        ));
        let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
            .with_retry(fast_retry());
        let out = engine.run_turn(&s, "ping").await.unwrap();

        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "whole answer");
        let attempts = attempts(&out);
        assert_eq!(attempts.len(), 1);
        // The half-received text is on the attempt, not in the history (§22).
        assert_eq!(
            attempts[0].partial.as_ref().and_then(|c| c.as_text()),
            Some("partial ")
        );
        let history = s.derive_history().await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[1].content.as_text(), Some("whole answer"));
    }

    #[tokio::test]
    async fn cancelling_a_streaming_turn_closes_it_as_interrupted() {
        let s = Arc::new(session().await);
        let engine = AgentLoop::new(
            Arc::new(SlowLlm),
            Arc::new(FixedTools),
            &LlmConfig::default(),
        );
        let mut handle = engine.start_turn(&s, "ping");

        // Wait until real output arrived, then stop the turn.
        while let Some(update) = handle.updates.recv().await {
            if matches!(update, TurnUpdate::TextDelta { .. }) {
                break;
            }
        }
        handle.cancel();
        while handle.updates.recv().await.is_some() {}
        let out = handle.join().await.unwrap();

        assert_eq!(out.status, TurnStatus::Interrupted);
        assert_eq!(
            out.error.as_ref().unwrap().code,
            crate::error::codes::TURN_CANCELLED
        );
        let kinds: Vec<&str> = out
            .events
            .iter()
            .map(|e| match &e.payload {
                EventPayload::AssistantAttempt(_) => "assistant/attempt@1",
                EventPayload::AssistantMessage(_) => "assistant/message@1",
                EventPayload::StepEnd(_) => "step/end@1",
                EventPayload::TurnEnd(_) => "turn/end@1",
                _ => "other",
            })
            .collect();
        let n = kinds.len();
        assert_eq!(
            &kinds[n - 3..],
            ["assistant/attempt@1", "step/end@1", "turn/end@1"]
        );
        assert!(!kinds.contains(&"assistant/message@1"));
        assert_eq!(
            last_two(&out),
            (Some(StepStatus::Cancelled), Some(TurnStatus::Interrupted))
        );
        let attempts = attempts(&out);
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].status, AttemptStatus::Cancelled);
        assert_eq!(
            attempts[0].partial.as_ref().and_then(|c| c.as_text()),
            Some("he")
        );
        // The derived history holds the user input and nothing made up.
        let history = s.derive_history().await.unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].content.as_text(), Some("ping"));
        // The slot was released, so the session is usable again.
        assert!(s.try_begin_turn().is_some());
    }

    #[tokio::test]
    async fn cancelling_during_tool_execution_answers_every_call() {
        let s = Arc::new(session().await);
        let tcid = ToolCallId::new();
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: tcid,
                    name: "fs.read".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: tcid },
                ChatChunk::Done,
            ]]),
        });
        let engine = AgentLoop::new(llm, Arc::new(SleepingTools), &LlmConfig::default());
        let mut handle = engine.start_turn(&s, "read x");
        // Cancel once the call is on the log but before the tool returns, so
        // the interrupt lands in the dispatch phase.
        while let Some(update) = handle.updates.recv().await {
            if matches!(update, TurnUpdate::Event(ev)
                if matches!(ev.payload, EventPayload::ToolCall(_)))
            {
                break;
            }
        }
        handle.cancel();
        while handle.updates.recv().await.is_some() {}
        let out = handle.join().await.unwrap();

        assert_eq!(out.status, TurnStatus::Interrupted);
        let called: Vec<ToolCallId> = out
            .events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::ToolCall(p) => Some(p.tool_call_id),
                _ => None,
            })
            .collect();
        let results: Vec<(ToolCallId, ToolResultStatus)> = out
            .events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::ToolResult(p) => Some((p.tool_call_id, p.status)),
                _ => None,
            })
            .collect();
        // No `tool/call@1` is left dangling (§15).
        assert_eq!(called, vec![tcid]);
        assert_eq!(results, vec![(tcid, ToolResultStatus::Cancelled)]);
        assert_eq!(
            last_two(&out),
            (Some(StepStatus::Cancelled), Some(TurnStatus::Interrupted))
        );
        // A cancelled tool result still answers the call in the derived
        // history: user, the assistant tool call, the cancellation.
        let history = s.derive_history().await.unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(history[2].role, crate::chat::Role::Tool);
    }

    #[tokio::test]
    async fn session_cancel_reaches_the_turn_that_is_running() {
        let s = Arc::new(session().await);
        // Idle: nobody to stop.
        assert!(!s.cancel());
        let engine = AgentLoop::new(
            Arc::new(SlowLlm),
            Arc::new(FixedTools),
            &LlmConfig::default(),
        );
        let session = s.clone();
        let run = tokio::spawn(async move {
            // Give the turn a chance to claim the slot and publish its token.
            while !session.is_turn_active() {
                tokio::task::yield_now().await;
            }
            assert!(session.cancel());
            session.cancel()
        });
        let out = engine.run_turn(&s, "ping").await.unwrap();
        assert!(run.await.unwrap(), "second cancel found a live turn");
        assert_eq!(out.status, TurnStatus::Interrupted);
        assert_eq!(attempts(&out)[0].status, AttemptStatus::Cancelled);
    }

    #[tokio::test]
    async fn an_unchanged_retry_policy_leaves_a_clean_turn_shape() {
        // Guards the golden sequence: a turn that never fails emits no attempt
        // event at all, however many retries are configured.
        let s = session().await;
        let engine = engine_for(Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
                ChatChunk::TextDelta("ok".into()),
                ChatChunk::Done,
            ]]),
        }))
        .with_retry(RetryConfig {
            max_retries: 9,
            backoff_ms: 1,
            backoff_factor: 1.0,
        });
        let out = engine.run_turn(&s, "ping").await.unwrap();
        assert!(attempts(&out).is_empty());
        assert_eq!(out.events.len(), 8);
    }

    /// A hook that halts the loop before any step runs (§22 `agent/pre-step`).
    struct HaltPreStep;
    #[async_trait]
    impl crate::hooks::Hook for HaltPreStep {
        fn point(&self) -> HookPoint {
            HookPoint::AgentPreStep
        }
        async fn intercept(&self, _ctx: &crate::hooks::HookContext) -> HookOutcome {
            HookOutcome::Reject("stopped before the step".into())
        }
    }

    /// §22 / §25: a pre-step rejection skips the step yet closes the turn
    /// normally — no `step/start@1`, no invented assistant message.
    #[tokio::test]
    async fn pre_step_hook_reject_skips_step_but_ends_turn() {
        let s = session().await;
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
                ChatChunk::TextDelta("should not run".into()),
                ChatChunk::Done,
            ]]),
        });
        let mut registry = crate::hooks::HookRegistry::new();
        registry.register(Arc::new(HaltPreStep));
        let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default())
            .with_hooks(Arc::new(registry));
        let out = engine.run_turn(&s, "ping").await.unwrap();

        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.steps, 0);
        // Only the user message, turn/start and turn/end are on the log.
        assert!(!out
            .events
            .iter()
            .any(|e| matches!(e.payload, EventPayload::StepStart(_))));
        assert!(!out
            .events
            .iter()
            .any(|e| matches!(e.payload, EventPayload::AssistantMessage(_))));
        assert!(matches!(
            out.events.last().unwrap().payload,
            EventPayload::TurnEnd(_)
        ));
    }
}
