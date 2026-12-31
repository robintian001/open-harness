//! Agent loop state machine — M1 minimum subset (§4, §22).
//!
//! M1 states:
//!   Idle → TurnStarted → StepStarted → Requesting → Streaming
//!        → Evaluating → ToolExec | StepEnded → TurnEnded → Idle
//!
//! Still skipped: `approval_wait` — §13 approval is answered on the RPC result
//! branch (`APPROVAL_REQUIRED` 1004), not by parking a turn. `checkpoint_wait`
//! (§22.1) has landed: an armed checkpoint parks the turn in place, and
//! `agent/pre-checkpoint` fires before it suspends. `deriving` / `compacting` are
//! realised by the §12 budget check in [`AgentLoop::fit_history`].
//!
//! The loop owns event emission; it does NOT own HTTP / tool execution —
//! those are abstracted behind `LlmAdapter` (from `crate::llm`) and
//! `ToolInvoker` (defined here and implemented in `harness-tools`).
//!
//! ## §17.1 DAG parent rule table
//!
//! `TurnRecorder` owns the anchors and files every event under exactly one
//! parent; this table is the authority (§17.1 mirrors it):
//!
//! | event | parent |
//! |---|---|
//! | `user/message@1` | — (turn root) |
//! | `turn/start@1` | this turn's `user/message@1` |
//! | `step/start@1` | previous `step/end@1`, first step: `turn/start@1` |
//! | `request/context@1` / `request/header@1` | this step's `step/start@1` |
//! | `assistant/attempt@1` (every attempt of the sync step) | `request/header@1` |
//! | `assistant/message@1` | this step's `step/start@1` |
//! | `tool/call@1` | this step's `assistant/message@1` |
//! | `tool/result@1` | its own `tool/call@1` |
//! | `step/end@1` | this step's `step/start@1` |
//! | `compaction/apply@1` | `turn/start@1` |
//! | `checkpoint/hit@1` | the anchor event that fired it |
//! | `turn/end@1` | `turn/start@1` |
//!
//! Retries are siblings under `request/header@1` rather than a chain: §17.1 calls
//! them parallel sub-events sharing one parent, and chaining would rewrite a
//! retried attempt into serial history. Parents are only ever resolved inside one
//! session — events are sharded by session, so a cross-session id (§34 sub-agent
//! forks) could not be resolved here.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Map as JsonMap, Value as JsonValue};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::chat::{context_hash, ChatMessage};
use crate::checkpoint::{CheckpointWatch, ReleaseDirective};
use crate::config::{ContextConfig, LlmConfig, RetryConfig};
use crate::context::{Budget, CharRatioEstimator, Compaction, TokenEstimator, UsageTracker};
use crate::error::ErrorInfo;
use crate::event::payload::{
    AssistantAttemptPayload, AssistantMessagePayload, AttemptStatus, CheckpointHitPayload,
    CheckpointNext, CheckpointTransition, CompactionApplyPayload, Content, EventPayload,
    FinishReason, RequestContextPayload, RequestHeaderPayload, SkillInvokedPayload,
    StepStartPayload, StepStatus, SystemMessagePayload, SystemMessageReason, ToolCallPayload,
    ToolCallRef, ToolResultPayload, ToolResultStatus, TurnCause, TurnEndPayload, TurnStartPayload,
    TurnStatus, UserMessagePayload,
};
use crate::event::SessionEvent;
use crate::hooks::{HookOutcome, HookPoint, HookRegistry};
use crate::ids::{
    AgentId, CompactionId, EventId, MessageId, SessionId, StepId, ToolCallId, TurnId,
};
use crate::llm::{ChatChunk, ChatRequest, LlmAdapter, LlmError, ToolSpec};
use crate::persist::EventDraft;
use crate::session::Session;
use sha2::{Digest as _, Sha256};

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
    /// Session-scoped variant used by the loop. Implementations that publish
    /// live bus events (the §13 approval stage) tag them with `session_id` so
    /// per-session subscribers actually receive them. The default ignores the
    /// session and delegates to [`Self::invoke`], so invokers without bus
    /// routing keep working untouched.
    async fn invoke_in(
        &self,
        session_id: SessionId,
        name: &str,
        arguments: JsonValue,
    ) -> InvokeOutcome {
        let _ = session_id;
        self.invoke(name, arguments).await
    }
}

#[derive(Debug, Clone)]
pub struct InvokeOutcome {
    pub status: InvokeStatus,
    pub content: String,
    pub truncated: bool,
    pub duration_ms: u32,
    pub error: Option<String>,
    /// §32: the line ranges the call rewrote, measured by the §23 `post_process` stage.
    /// An invoker that cannot see the workspace (a mock, a remote host) leaves this
    /// empty, which means "nothing is claimed about this call's writes" rather than
    /// "the call wrote nothing".
    pub changes: Vec<crate::attribution::ChangeHunk>,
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

/// Directive handed to the model on the *last* budgeted step, when the loop
/// switches to a tool-less call. A bare ReAct loop with a weak model otherwise
/// burns the whole step budget exploring and ends on `BUDGET_EXCEEDED` (1006)
/// without ever writing a reply — observed in a real `chat … "review the whole
/// project"` run that produced zero report. Reserving the final step for a
/// forced synthesis turns that failure into a best-effort answer: with no tools
/// to call, the only way the loop can end that step is by emitting text.
///
/// This changes no wire surface: no new event kind / RPC / schema. The directive
/// rides only on the transient LLM request (`messages`), never on `history`, so
/// `request/context` records and replay are unaffected.
const FINAL_SYNTHESIS_DIRECTIVE: &str = concat!(
    "[step budget reached] You have used every tool step allowed for this turn and ",
    "no tools are available now. Do NOT request any further tool calls. Using only ",
    "what you have already gathered above, write your complete final answer for the ",
    "user right now. If your findings are incomplete, state what is missing and ",
    "still give your best assessment. Answer in the user's language.",
);

/// Mirror of [`FINAL_SYNTHESIS_DIRECTIVE`] at the other end of the turn. When
/// `planner_enabled` is on, the very first step withholds every tool and asks
/// the model to commit to a short plan before it explores. This is the loop-level
/// structural brake against unbounded exploration: the model cannot dump the repo
/// on step one because step one has no tools — it must decide what to read first.
///
/// Same wire discipline as the synthesis directive: it rides only on the transient
/// request, adding 0 new event kind / RPC / schema. The plan the model writes is
/// recorded as a normal `assistant/message@1`, so it lives in the log and every
/// later step sees it through `derive_history` — no extra context plumbing.
const PLANNER_DIRECTIVE: &str = concat!(
    "[planning step] Before you use any tool, write a short plan for this request in the ",
    "user's language: (1) the concrete sub-questions you must answer, (2) the small set of ",
    "files or searches you will inspect for each, and (3) how you will know you are done. ",
    "Be selective — name only the highest-value locations, not the whole repo. No tools are ",
    "available on this step; output ONLY this plan as text now, then start executing it on ",
    "the next step.",
);

/// The follow-up nudge for a narrow failure mode of the planning step: a model
/// that obeys [`PLANNER_DIRECTIVE`], writes its plan, and then treats the *very
/// next* acting step as if it were already done — returning an empty message with
/// no tool call. Left alone, that blank step ends the turn on an empty
/// `final_text` (the loop's output contract is faithful, not fragile), which
/// silently drops synthesis-type deliverables. This directive buys that step one
/// genuine second chance — it tells the model to actually carry out the plan (call
/// a tool or write the real deliverable), never to restate the plan. Crucially it
/// does NOT launder the earlier plan text into the answer: if the model still
/// blanks after this push, the turn honestly closes empty. Same wire discipline
/// as the other directives — it rides only on the transient request, adding 0 new
/// event kind / RPC / schema, and it is only ever sent on the `planner_enabled`
/// path, so the default loop is untouched.
const PLAN_EXECUTION_DIRECTIVE: &str = concat!(
    "[execute the plan] You wrote a plan on the previous step but produced no result ",
    "after it. Do not restate or repeat the plan. Now actually carry it out: either ",
    "call a tool to gather what you still need, or write the complete final deliverable ",
    "the user asked for. If you truly have nothing more to do, say so in one concrete ",
    "sentence about the outcome — but do not leave the answer empty. Answer in the ",
    "user's language.",
);

/// How [`AgentLoop::run_turn_with`] should drive one turn.
///
/// Every field is optional: the default is a silent, uncancellable turn with no
/// checkpoints, which is exactly what [`AgentLoop::run_turn`] does.
#[derive(Default)]
pub struct TurnOptions {
    /// Live feed of [`TurnUpdate`]; dropped when the turn ends.
    pub updates: Option<mpsc::Sender<TurnUpdate>>,
    /// Observed at every await point inside the turn (§7-2 cancellation).
    pub cancel: CancellationToken,
    /// Armed anchors for this session (§22.1). `None` means the turn cannot park,
    /// which is what a plain `run_turn` pays nothing for.
    pub checkpoints: Option<Arc<CheckpointWatch>>,
    /// How long a parked turn waits for `checkpoint/release` (§14.3
    /// `[session].checkpoint_timeout`). `None` parks until a release or a cancel,
    /// since the turn slot is held either way and only the caller can free it.
    pub checkpoint_timeout: Option<Duration>,
}

impl TurnOptions {
    /// A turn that streams but cannot be cancelled.
    pub fn streaming(tx: mpsc::Sender<TurnUpdate>) -> Self {
        Self {
            updates: Some(tx),
            cancel: CancellationToken::new(),
            checkpoints: None,
            checkpoint_timeout: None,
        }
    }

    /// A turn that can be cancelled but is not streamed.
    pub fn cancellable(cancel: CancellationToken) -> Self {
        Self {
            updates: None,
            cancel,
            checkpoints: None,
            checkpoint_timeout: None,
        }
    }

    /// Attach the §22.1 suspension machinery.
    pub fn with_checkpoints(
        mut self,
        watch: Arc<CheckpointWatch>,
        timeout: Option<Duration>,
    ) -> Self {
        self.checkpoints = Some(watch);
        self.checkpoint_timeout = timeout;
        self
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
    /// When true, the last budgeted step withholds tools to force a text answer
    /// (see [`FINAL_SYNTHESIS_DIRECTIVE`]); when false the turn overrunning the
    /// budget ends on `BUDGET_EXCEEDED` exactly as before 4/22.
    pub final_step_synthesis: bool,
    /// Force the first step of a turn to be a tool-less planning step (see
    /// [`PLANNER_DIRECTIVE`]). Off by default; a dogfooding experiment.
    pub planner_enabled: bool,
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
    /// Hands the turn's token accounting to the host's metrics (§18). `None` is a
    /// loop that measures nothing, which is what a bare `AgentLoop` is.
    pub usage_sink: Option<Arc<dyn crate::observability::UsageSink>>,
    /// §11 / M7 B3: the skills this session may invoke. `None` runs the loop with
    /// no skill context at all (unchanged behaviour). When set, the enabled set is
    /// summarised into the system prompt and a completed `SkillTool` call appends
    /// `skill/invoked@1`. The registry is `Sync` (a `std::sync::RwLock`), read only
    /// under a short lock with the guard dropped before any `await`.
    pub skills: Option<crate::skill::SharedSkillRegistry>,
}

/// The event identities of the current turn that §17.1 parents are chosen from.
/// Kept beside the recorder rather than on `AgentLoop`, which is `&self` and
/// shared by concurrent sessions.
#[derive(Debug, Default)]
struct TurnAnchors {
    user_msg: Option<EventId>,
    turn_start: Option<EventId>,
    step_start: Option<EventId>,
    request_header: Option<EventId>,
    assistant_msg: Option<EventId>,
    step_end: Option<EventId>,
    /// Which `tool/call@1` a `tool/result@1` answers, by call id (§17.1).
    tool_calls: HashMap<ToolCallId, EventId>,
    /// Fallback for an event the rule table has no anchor for yet: keeping the
    /// log connected beats leaving an orphan.
    last: Option<EventId>,
}

impl TurnAnchors {
    /// The §17.1 parent for one payload — the module-header table, in code.
    fn parent_for(&self, payload: &EventPayload) -> Option<EventId> {
        match payload {
            // The turn root has no parent by definition.
            EventPayload::UserMessage(_) => None,
            EventPayload::TurnStart(_) => self.user_msg,
            EventPayload::StepStart(_) => self.step_end.or(self.turn_start),
            EventPayload::RequestContext(_) | EventPayload::RequestHeader(_) => self.step_start,
            // All attempts of one synchronous request are siblings (§17.1).
            EventPayload::AssistantAttempt(_) => self.request_header.or(self.step_start),
            EventPayload::AssistantMessage(_) => self.step_start,
            EventPayload::ToolCall(_) => self.assistant_msg.or(self.step_start),
            EventPayload::ToolResult(p) => self.parent_for_tool_result(p.tool_call_id),
            EventPayload::StepEnd(_) => self.step_start,
            EventPayload::CompactionApply(_) | EventPayload::TurnEnd(_) => self.turn_start,
            _ => self.last,
        }
    }

    /// Remember what the event just written is, so later rules can point at it.
    fn record(&mut self, payload: &EventPayload, id: Option<EventId>) {
        self.last = id.or(self.last);
        let Some(id) = id else { return };
        match payload {
            EventPayload::UserMessage(_) => self.user_msg = Some(id),
            EventPayload::TurnStart(_) => self.turn_start = Some(id),
            EventPayload::StepStart(_) => {
                self.step_start = Some(id);
                // Per-step anchors must not leak into the next step, or a
                // `tool/call@1` would point at the previous message.
                self.request_header = None;
                self.assistant_msg = None;
                self.tool_calls.clear();
            }
            EventPayload::RequestHeader(_) => self.request_header = Some(id),
            EventPayload::AssistantMessage(_) => self.assistant_msg = Some(id),
            EventPayload::ToolCall(p) => {
                self.tool_calls.insert(p.tool_call_id, id);
            }
            EventPayload::StepEnd(_) => self.step_end = Some(id),
            _ => {}
        }
    }

    /// A `tool/result@1` hangs off the `tool/call@1` it answers.
    fn parent_for_tool_result(&self, id: ToolCallId) -> Option<EventId> {
        self.tool_calls
            .get(&id)
            .copied()
            .or(self.assistant_msg)
            .or(self.step_start)
    }
}

/// What a parked checkpoint decided about the turn that was suspended (§22.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointHalt {
    /// `next = stop`: the turn ends as `stopped`.
    Stopped,
    /// Timeout, or the checkpoint was cleared underneath the turn: ends
    /// `interrupted` with 1011, the conservative branch — letting the run proceed
    /// on its own would quietly bypass the human gate.
    Expired,
    /// The caller cancelled while the turn was parked.
    Cancelled,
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
    anchors: TurnAnchors,
    /// §22.1 machinery, `None` for a turn that cannot park.
    checkpoints: Option<Arc<CheckpointWatch>>,
    checkpoint_timeout: Option<Duration>,
    hooks: Option<Arc<HookRegistry>>,
    cancel: CancellationToken,
    /// Set when a parked turn must not continue; `run_turn_inner` drains it at
    /// the next phase boundary and closes the turn accordingly.
    halt: Option<CheckpointHalt>,
    /// The §24.2 code that goes with `halt`, since 1011 (expired) and 3002
    /// (cancelled) mean different things to the caller.
    halt_code: Option<i64>,
}

impl<'a> TurnRecorder<'a> {
    fn new(session: &'a Session, updates: TurnPublisher) -> Self {
        Self {
            session,
            events: Vec::new(),
            updates,
            anchors: TurnAnchors::default(),
            checkpoints: None,
            checkpoint_timeout: None,
            hooks: None,
            cancel: CancellationToken::new(),
            halt: None,
            halt_code: None,
        }
    }

    /// Wire the §22.1 suspension into the recorder (called by `run_turn_inner`
    /// only when the turn was given a watch).
    fn with_checkpoint_context(
        mut self,
        checkpoints: Option<Arc<CheckpointWatch>>,
        timeout: Option<Duration>,
        hooks: Option<Arc<HookRegistry>>,
        cancel: &CancellationToken,
    ) -> Self {
        self.checkpoints = checkpoints;
        self.checkpoint_timeout = timeout;
        self.hooks = hooks;
        self.cancel = cancel.clone();
        self
    }

    /// Append one event to the durable log under the §17.1 parent the rule table
    /// picks, remember it for this turn and mirror it to any live watcher.
    ///
    /// The §22.1 checkpoint test runs *before* the write and is made against the
    /// event that is already last in the log: `checkpoint/set` can only name an id
    /// the caller read back, so arming always races the turn. Testing the pending
    /// anchor at the next write is what keeps a checkpoint armed a moment after its
    /// anchor landed able to hold the run (§22.1 / D6).
    async fn emit(&mut self, payload: EventPayload) -> Result<Option<SessionEvent>, LoopError> {
        self.park_if_armed().await?;
        // A checkpoint that resolved to stop / cleared while we were parked owns the
        // rest of the turn: the loop drains the halt at its next boundary and closes
        // the turn, so nothing further belongs on the log (§22.1).
        if self.halt.is_some() {
            return Ok(None);
        }
        let parent = self.anchors.parent_for(&payload);
        self.emit_raw(payload, parent).await.map(Some)
    }

    /// Write the event without consulting the checkpoints, so the
    /// `checkpoint/hit@1` records cannot each trigger another suspension.
    async fn emit_raw(
        &mut self,
        payload: EventPayload,
        parent: Option<EventId>,
    ) -> Result<SessionEvent, LoopError> {
        let ev = self
            .session
            .append_draft(
                payload.clone(),
                &EventDraft {
                    parent,
                    ..Default::default()
                },
            )
            .await?;
        self.anchors.record(&payload, ev.event_id);
        self.events.push(ev.clone());
        self.updates.publish(TurnUpdate::Event(ev.clone())).await;
        Ok(ev)
    }

    /// §32: turn the hunks a call produced into `file/change@1` events under the
    /// `tool/result@1` that carried them, and hand each landed event to the session's
    /// attribution index.
    ///
    /// The order matters for the rebuild invariant: the event is the fact, the index is
    /// a projection of it (§17), so an index or table write that fails is logged and
    /// skipped rather than unwriting the log or failing the turn.
    async fn record_changes(&mut self, outcome: &InvokeOutcome) -> Result<(), LoopError> {
        if outcome.changes.is_empty() {
            return Ok(());
        }
        for payload in self.session.plan_changes(&outcome.changes) {
            let file = payload.file.as_str().to_string();
            let Some(ev) = self.emit(EventPayload::FileChange(payload)).await? else {
                // The turn is halted; nothing more of this call belongs on the log.
                return Ok(());
            };
            if let Err(e) = self.session.record_file_change(&ev).await {
                tracing::warn!(
                    session = %self.session.id(),
                    file = %file,
                    "attribution index refused a landed change (§32): {e}"
                );
            }
        }
        Ok(())
    }

    /// §22.1 / D6: an armed checkpoint naming the last event in the log suspends
    /// the turn before the next event is written. The turn slot and the cancel
    /// token stay held, which is what makes releasing it continue the original
    /// path instead of restarting one (§22.1).
    ///
    /// A release carrying an instruction is filed as one `user/message@1` under the
    /// anchor; a stop, an expiry or a cancel records the cleared checkpoint and sets
    /// the halt [`AgentLoop::run_turn_inner`] drains at its next boundary.
    async fn park_if_armed(&mut self) -> Result<(), LoopError> {
        let Some(watch) = self.checkpoints.clone() else {
            return Ok(());
        };
        let Some(at) = self.anchors.last else {
            return Ok(());
        };
        let Some(cp) = watch.take_hit(at) else {
            return Ok(());
        };
        // §22 `agent/pre-checkpoint` runs before suspending, so a policy can
        // answer the checkpoint (`Modified` rewrites `next`) or veto the run
        // (`Reject` downgrades the park to a stop).
        let decided = match &self.hooks {
            Some(reg) => match reg
                .run(
                    HookPoint::AgentPreCheckpoint,
                    json!({
                        "checkpoint_id": cp.id.to_string(),
                        "at_event_id": at.to_string(),
                        "next": "hold",
                    }),
                )
                .await
            {
                HookOutcome::Reject(_) => Some(ParkOutcome::Stop),
                HookOutcome::Modified(d) => directive_from_json(&d),
                HookOutcome::Proceed => None,
            },
            None => None,
        };
        let hook_decided = decided.is_some();
        self.emit_raw(
            EventPayload::CheckpointHit(CheckpointHitPayload {
                checkpoint_id: cp.id,
                at_event_id: at,
                transition: CheckpointTransition::Hit,
                actor: cp.created_by,
                next: Some(CheckpointNext::Hold),
            }),
            Some(at),
        )
        .await?;
        let outcome = match decided {
            Some(d) => d,
            None => await_release(&watch, cp.id, self.checkpoint_timeout, &self.cancel).await,
        };
        match outcome {
            ParkOutcome::Advance { text } => {
                // The release itself belongs on the log: a replay has to show that
                // a human let this run through, not that it never stopped (§5.1).
                self.emit_raw(
                    EventPayload::CheckpointHit(CheckpointHitPayload {
                        checkpoint_id: cp.id,
                        at_event_id: at,
                        transition: CheckpointTransition::Released,
                        actor: cp.created_by,
                        next: Some(CheckpointNext::Advance),
                    }),
                    Some(at),
                )
                .await?;
                if let Some(text) = text.filter(|t| !t.is_empty()) {
                    let root = self.anchors.user_msg;
                    self.emit_raw(
                        EventPayload::UserMessage(UserMessagePayload {
                            message_id: MessageId::new(),
                            content: Content::text(text),
                            attachments: Vec::new(),
                        }),
                        Some(at),
                    )
                    .await?;
                    // The turn keeps the root that opened it, or a later
                    // `turn/start@1` would be re-parented onto an inserted
                    // instruction (§17.1).
                    self.anchors.user_msg = root;
                }
            }
            ParkOutcome::Stop => {
                // The suspension is resolved without letting the run continue. A
                // human said `next = stop`, so the log says the checkpoint was
                // released; a `agent/pre-checkpoint` veto cleared it instead, because
                // nobody was ever asked (§22.1, §22).
                let transition = if hook_decided {
                    CheckpointTransition::Cleared
                } else {
                    CheckpointTransition::Released
                };
                self.emit_raw(
                    EventPayload::CheckpointHit(CheckpointHitPayload {
                        checkpoint_id: cp.id,
                        at_event_id: at,
                        transition,
                        actor: cp.created_by,
                        next: Some(CheckpointNext::Hold),
                    }),
                    Some(at),
                )
                .await?;
                // Nothing will release this checkpoint any more.
                watch.clear(cp.id);
                self.halt = Some(CheckpointHalt::Stopped);
                self.halt_code = Some(crate::error::codes::TURN_CANCELLED);
            }
            ParkOutcome::Expired | ParkOutcome::Cancelled => {
                let code = if outcome == ParkOutcome::Cancelled {
                    crate::error::codes::TURN_CANCELLED
                } else {
                    crate::error::codes::CHECKPOINT_WAITING
                };
                self.emit_raw(
                    EventPayload::CheckpointHit(CheckpointHitPayload {
                        checkpoint_id: cp.id,
                        at_event_id: at,
                        transition: CheckpointTransition::Cleared,
                        actor: cp.created_by,
                        // Nothing is going to release it now (§14.3).
                        next: Some(CheckpointNext::Hold),
                    }),
                    Some(at),
                )
                .await?;
                watch.clear(cp.id);
                self.halt = Some(match outcome {
                    ParkOutcome::Cancelled => CheckpointHalt::Cancelled,
                    _ => CheckpointHalt::Expired,
                });
                self.halt_code = Some(code);
            }
        }
        Ok(())
    }

    /// Take the terminal state a parked turn decided on, if any.
    fn take_halt(&mut self) -> Option<(CheckpointHalt, i64)> {
        let halt = self.halt.take()?;
        let code = self.halt_code.take().unwrap_or(match halt {
            CheckpointHalt::Stopped => crate::error::codes::TURN_CANCELLED,
            CheckpointHalt::Expired => crate::error::codes::CHECKPOINT_WAITING,
            CheckpointHalt::Cancelled => crate::error::codes::TURN_CANCELLED,
        });
        Some((halt, code))
    }

    async fn publish(&self, update: TurnUpdate) {
        self.updates.publish(update).await;
    }

    fn into_events(self) -> Vec<SessionEvent> {
        self.events
    }
}

/// What waiting for a decision produced (§22.1).
#[derive(Debug, Clone, PartialEq, Eq)]
enum ParkOutcome {
    Advance { text: Option<String> },
    Stop,
    Expired,
    Cancelled,
}

/// Read a hook's answer out of its (arbitrary) JSON payload: `next` is
/// `advance` / `stop` / `hold`, with `text` carried along for the insert.
fn directive_from_json(v: &JsonValue) -> Option<ParkOutcome> {
    match v.get("next").and_then(|n| n.as_str()) {
        Some("advance") => Some(ParkOutcome::Advance {
            text: v.get("text").and_then(|t| t.as_str()).map(str::to_string),
        }),
        Some("stop") => Some(ParkOutcome::Stop),
        // Anything else — including `hold` and a payload that says nothing —
        // leaves the checkpoint to a human (§22.1).
        _ => None,
    }
}

/// Three-way wait (§22.1 / D7): a release, the configured timeout, or a cancel.
/// `biased` so neither a pending release nor a cancel loses to the timer by
/// accident when several resolve together.
async fn await_release(
    watch: &Arc<CheckpointWatch>,
    id: crate::ids::CheckpointId,
    timeout: Option<Duration>,
    cancel: &CancellationToken,
) -> ParkOutcome {
    let decided = watch.await_decision(id);
    let mapped = async {
        decided
            .await
            .map(to_park_outcome)
            .unwrap_or(ParkOutcome::Expired)
    };
    match timeout {
        Some(d) => tokio::select! {
            biased;
            out = mapped => out,
            _ = cancel.cancelled() => ParkOutcome::Cancelled,
            _ = tokio::time::sleep(d) => ParkOutcome::Expired,
        },
        None => tokio::select! {
            biased;
            out = mapped => out,
            _ = cancel.cancelled() => ParkOutcome::Cancelled,
        },
    }
}

fn to_park_outcome(d: ReleaseDirective) -> ParkOutcome {
    match d {
        ReleaseDirective::Advance { text } => ParkOutcome::Advance { text },
        ReleaseDirective::Stop => ParkOutcome::Stop,
        // Cleared underneath the turn: the conservative branch, never an
        // automatic proceed.
        ReleaseDirective::Abandon => ParkOutcome::Expired,
    }
}

/// §22.1: turn the halt a parked checkpoint produced into the terminal state the
/// loop must write, closing an in-flight step first so the log stays well-formed
/// (§15.2 "no dangling turn", and the same rule for its steps).
async fn drain_halt(
    rec: &mut TurnRecorder<'_>,
    open_step: Option<StepId>,
) -> Result<Option<(TurnStatus, ErrorInfo)>, LoopError> {
    let Some((halt, code)) = rec.take_halt() else {
        return Ok(None);
    };
    let (status, message, retryable) = match halt {
        CheckpointHalt::Stopped => (
            TurnStatus::Stopped,
            "turn stopped at a checkpoint (§22.1 next=stop)",
            false,
        ),
        CheckpointHalt::Expired => (
            TurnStatus::Interrupted,
            "checkpoint wait timed out (§14.3 checkpoint_timeout)",
            true,
        ),
        CheckpointHalt::Cancelled => (
            TurnStatus::Interrupted,
            "turn cancelled while parked on a checkpoint",
            true,
        ),
    };
    if let Some(step_id) = open_step {
        let parent = rec.anchors.step_start;
        rec.emit_raw(step_end(step_id, 0, StepStatus::Cancelled), parent)
            .await?;
    }
    Ok(Some((status, ErrorInfo::new(code, message, retryable))))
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
            max_steps_per_turn: llm_cfg.max_steps_per_turn,
            final_step_synthesis: llm_cfg.final_step_synthesis,
            planner_enabled: llm_cfg.planner_enabled,
            system_prompt: None,
            max_tool_concurrency: crate::config::DEFAULT_TOOL_CONCURRENCY,
            retry: RetryConfig::default(),
            context: ContextConfig::default(),
            estimator: Arc::new(CharRatioEstimator::new()),
            compaction: None,
            hooks: None,
            usage_sink: None,
            skills: None,
        }
    }

    /// Report this loop's token accounting to a §18 sink. Injected rather than
    /// reached for, because `harness-core` must not depend on the telemetry crate.
    pub fn with_usage_sink(mut self, sink: Arc<dyn crate::observability::UsageSink>) -> Self {
        self.usage_sink = Some(sink);
        self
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

    /// §11 / M7 B3: attach the skill registry so the loop summarises enabled skills
    /// into the prompt and tags their invocations. The host hands a registry that
    /// is already scope-filtered (§27); the loop only reads the `enabled` flag.
    pub fn with_skills(mut self, skills: crate::skill::SharedSkillRegistry) -> Self {
        self.skills = Some(skills);
        self
    }

    pub fn with_max_steps(mut self, n: u32) -> Self {
        self.max_steps_per_turn = n;
        self
    }

    /// Enable or disable the reserved-final-step synthesis (see
    /// [`FINAL_SYNTHESIS_DIRECTIVE`]). Off restores the historical behaviour
    /// where every budgeted step may call tools and overrunning ends on 1006.
    pub fn with_final_step_synthesis(mut self, on: bool) -> Self {
        self.final_step_synthesis = on;
        self
    }

    /// Force the first step of every turn to be a tool-less planning step (see
    /// [`PLANNER_DIRECTIVE`]). Off by default.
    pub fn with_planner_enabled(mut self, on: bool) -> Self {
        self.planner_enabled = on;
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
        self.run_turn_inner(session, user_input, &opts).await
    }

    /// Spawn the turn so the caller can consume updates as they arrive and
    /// cancel while it runs (§7-2 streaming + cancellation).
    pub fn start_turn(&self, session: &Arc<Session>, user_input: &str) -> TurnHandle {
        self.start_turn_opts(session, user_input, TurnOptions::default())
    }

    /// [`AgentLoop::start_turn`] with the §22.1 checkpoint context attached.
    /// The caller's `updates` / `cancel` are replaced by the handle's own.
    pub fn start_turn_opts(
        &self,
        session: &Arc<Session>,
        user_input: &str,
        base: TurnOptions,
    ) -> TurnHandle {
        let (tx, rx) = mpsc::channel(UPDATE_BUFFER);
        let cancel = CancellationToken::new();
        let engine = self.clone();
        let session = session.clone();
        let input = user_input.to_string();
        let token = cancel.clone();
        // §18: `tokio::spawn` does not carry the tracing context, so the request that
        // started this turn would drop out of the tree. Instrumenting the task with
        // the caller's span is what makes `rpc → turn → step → tool` a single trace;
        // a caller with no current span (a bare CLI turn) still gets a root `turn`.
        let caller = tracing::Span::current();
        let join = tokio::spawn(
            async move {
                engine
                    .run_turn_with(
                        &session,
                        &input,
                        TurnOptions {
                            updates: Some(tx),
                            cancel: token,
                            checkpoints: base.checkpoints,
                            checkpoint_timeout: base.checkpoint_timeout,
                        },
                    )
                    .await
            }
            .instrument(caller),
        );
        TurnHandle {
            updates: rx,
            cancel,
            join,
        }
    }

    /// §18: the root span of the observability tree. `step`, `tool`,
    /// `llm.request` and `compaction` nest under it, and the §18 attribute set
    /// (`session.id` / `scope` / `turn.id` / `task.id` / `intent.version`) is set
    /// here once so no child has to repeat it.
    fn turn_span(session: &Session, turn_id: TurnId) -> tracing::Span {
        let attribution = session.attribution();
        tracing::info_span!(
            "turn",
            session.id = %session.id(),
            scope = %session.scope(),
            turn.id = %turn_id,
            task.id = attribution
                .as_ref()
                .and_then(|a| a.0.map(|t| t.to_string()))
                .unwrap_or_else(|| "-".into()),
            intent.version = attribution
                .as_ref()
                .and_then(|a| a.1.map(|v| v.1 .0 as i64))
                .unwrap_or(-1),
        )
    }

    async fn run_turn_inner(
        &self,
        session: &Session,
        user_input: &str,
        opts: &TurnOptions,
    ) -> Result<TurnOutcome, LoopError> {
        let turn_id = TurnId::new();
        // Instrumenting the future (rather than entering a guard) keeps the turn
        // span current across every await, including the tool tasks this turn
        // spawns, without leaking a thread-local enter/exit pair (§18).
        let span = Self::turn_span(session, turn_id);
        self.run_turn_recorded(session, user_input, opts, turn_id)
            .instrument(span)
            .await
    }

    async fn run_turn_recorded(
        &self,
        session: &Session,
        user_input: &str,
        opts: &TurnOptions,
        turn_id: TurnId,
    ) -> Result<TurnOutcome, LoopError> {
        // The turn's machinery reads the options as separate values; binding them
        // here keeps the body straight while the signature stays one struct.
        let cancel = &opts.cancel;
        let updates = match &opts.updates {
            Some(tx) => TurnPublisher::live(tx.clone()),
            None => TurnPublisher::silent(),
        };
        let user_msg_id = MessageId::new();
        let mut rec = TurnRecorder::new(session, updates).with_checkpoint_context(
            opts.checkpoints.clone(),
            opts.checkpoint_timeout,
            self.hooks.clone(),
            cancel,
        );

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
        // One fold per turn by default: a basic compaction frees most of the
        // window, and re-compacting inside the same turn would only churn the log
        // (§12). A size-triggered strategy (tool_result_prune) opts into re-fitting
        // every step via `refit_each_step`, since a long tool-heavy turn keeps
        // reading new giant results after the first fold.
        let mut compacted = false;
        let refit_each_step = self
            .compaction
            .as_deref()
            .is_some_and(|c| c.refit_each_step());
        // The planner, when on, spends one tool-less step up front to write a plan.
        // This latch makes it fire at most once per turn, and the step it costs is
        // refunded below so planning does not eat an exploration step.
        let mut plan_pending = self.planner_enabled;
        // Armed the step *after* a forced plan, so that if the very next acting step
        // comes back blank with no tool call (a real DeepSeek failure mode on
        // synthesis units) the loop spends one more genuine request carrying
        // [`PLAN_EXECUTION_DIRECTIVE`] rather than ending on an empty deliverable.
        // `plan_watch` is cleared the moment it is consulted, and `plan_exec_pending`
        // is cleared when its directive is delivered, so the repush happens at most
        // once per turn and only ever on the `planner_enabled` path.
        let mut plan_watch = false;
        let mut plan_exec_pending = false;

        loop {
            // §22.1: a checkpoint that parked on `user/message@1`, `turn/start@1`
            // or the previous step's `step/end@1` ends the turn here.
            if let Some((halt_status, halt_err)) = drain_halt(&mut rec, None).await? {
                status = halt_status;
                err_info = Some(halt_err);
                break;
            }
            step_count += 1;
            if step_count > self.max_steps_per_turn {
                status = TurnStatus::Error;
                err_info = Some(ErrorInfo::new(
                    crate::error::codes::BUDGET_EXCEEDED,
                    format!("step budget ({}) exhausted", self.max_steps_per_turn),
                    false,
                ));
                // §17.2 `policy`: the cap is a configured limit rather than a model
                // decision, so the next request is told about it on the system channel
                // instead of finding the turn cut off with an unfinished tool call.
                rec.emit(EventPayload::SystemMessage(SystemMessagePayload {
                    message_id: MessageId::new(),
                    content: Content::text(format!(
                        "Turn stopped by the per-turn step budget of {}. Anything left to do \
                         needs a narrower next request.",
                        self.max_steps_per_turn
                    )),
                    reason: SystemMessageReason::Policy,
                }))
                .await?;
                break;
            }

            // This is the last step the budget allows: reserve it for a forced,
            // tool-less synthesis so the turn closes on a written answer rather
            // than an empty `BUDGET_EXCEEDED` (see [`FINAL_SYNTHESIS_DIRECTIVE`]).
            // When the operator disables the reserve, the step runs normal (tools
            // offered) and the next iteration trips the budget error as before.
            let final_step = self.final_step_synthesis && step_count == self.max_steps_per_turn;
            // The mirror brake at the other end: when the planner is on and the
            // budget still leaves room to act, spend this step writing a plan.
            // Suppressed on the last step so a `max_steps_per_turn == 1` turn still
            // reserves its only step for a report rather than a plan it cannot act on.
            let plan_step = plan_pending && !final_step;

            if !compacted || refit_each_step {
                // §18: the compaction segment is its own span, so a fold that ate
                // 8k tokens is visible next to the step it shortened.
                let (fitted, applied) = self
                    .fit_history(session, &mut rec, history)
                    .instrument(tracing::info_span!(
                        "compaction",
                        session.id = %session.id(),
                        turn.id = %turn_id,
                        step.id = %step_count,
                    ))
                    .await?;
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
            // §18: `step` sits between `turn` and everything the step pays for.
            let step_span = tracing::info_span!(
                "step",
                session.id = %session.id(),
                turn.id = %turn_id,
                step.id = %step_id,
                llm.model = %self.model,
            );
            rec.emit(EventPayload::StepStart(StepStartPayload {
                turn_id,
                step_id,
                model: self.model.clone(),
            }))
            .await?;

            // 3. request/context@1 (context_hash = stable hash of history len + last seq)
            let ctx_hash = context_hash(&history);
            let tokens = self.estimator.estimate_messages(&history);
            let ctx_msg_ids: Vec<MessageId> = (0..history.len())
                .map(|i| MessageId::from_uuid(uuid::Uuid::from_u128(i as u128)))
                .collect();
            rec.emit(EventPayload::RequestContext(RequestContextPayload {
                step_id,
                context_hash: ctx_hash,
                messages: ctx_msg_ids,
                tokens,
            }))
            .await?;
            rec.emit(EventPayload::RequestHeader(RequestHeaderPayload {
                step_id,
                model: self.model.clone(),
                provider: self.llm.name().to_string(),
                max_tokens: self.max_tokens,
                budget_before: tokens,
            }))
            .await?;

            // §22.1: a checkpoint that parked on `step/start@1` or on the request
            // records is answered before the request is paid for, and the open step
            // is closed so nothing dangles (§15.2).
            if let Some((halt_status, halt_err)) = drain_halt(&mut rec, Some(step_id)).await? {
                status = halt_status;
                err_info = Some(halt_err);
                break;
            }

            // 4. call the LLM, retrying transient failures and stopping on a
            // cancellation request (§7-2). Every attempt that did not yield the
            // answer is recorded as `assistant/attempt@1`, so a retry or a
            // crash leaves a trace instead of an invented message.
            // On the final step, withhold every tool and append the synthesis
            // directive: with no tools offered, the model can only answer in text,
            // and the empty `tool_refs` below ends the turn on `final_text`.
            let (messages, tools) = if final_step {
                let mut m = self.build_messages(&history);
                m.push(ChatMessage::user(FINAL_SYNTHESIS_DIRECTIVE));
                (m, Vec::new())
            } else if plan_step {
                // Tool-less first step carrying the planning directive: the model
                // can only answer with a plan, which the log keeps as an ordinary
                // `assistant/message@1` so later steps see it via replay. The latch
                // is cleared here so a stray tool call cannot re-trigger planning.
                let mut m = self.build_messages(&history);
                m.push(ChatMessage::user(PLANNER_DIRECTIVE));
                plan_pending = false;
                (m, Vec::new())
            } else if plan_exec_pending {
                // The one bounded repush after a plan→blank: keep the tools offered
                // (this is a real acting step) but append the execute-the-plan nudge so
                // the model produces a result instead of an empty completion. The latch
                // is consumed here, so it can never fire twice in a turn.
                let mut m = self.build_messages(&history);
                m.push(ChatMessage::user(PLAN_EXECUTION_DIRECTIVE));
                plan_exec_pending = false;
                (m, self.tools.tool_specs())
            } else {
                (self.build_messages(&history), self.tools.tool_specs())
            };
            let mut req = ChatRequest::new(self.model.clone(), messages, tools);
            req.max_tokens = self.max_tokens;

            let (text, tool_refs, finish) = match self
                .run_step(&req, step_id, &mut rec, cancel, &mut usage)
                .instrument(step_span.clone())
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

            // §22.1: a checkpoint may have parked on the step's own events; the
            // in-flight step is closed so nothing dangles (§15.2).
            if let Some((halt_status, halt_err)) = drain_halt(&mut rec, Some(step_id)).await? {
                status = halt_status;
                err_info = Some(halt_err);
                break;
            }

            // 6. no tool calls → step/end + turn/end
            if tool_refs.is_empty() {
                // The planning step is tool-less by design, so an empty tool list is
                // its expected result, not a final answer. Keep the plan (already on
                // the log), re-derive history so the next step sees it, refund the
                // step so planning costs no exploration budget, and continue. The
                // latch guarantees this path runs at most once per turn.
                if plan_step {
                    step_count = step_count.saturating_sub(1);
                    rec.emit(step_end(step_id, 0, StepStatus::Completed))
                        .await?;
                    history = session.derive_history().await?;
                    // Arm the one-shot repush watch for the next acting step, but only
                    // when a planner actually drove this turn.
                    plan_watch = self.planner_enabled;
                    continue;
                }
                // The planner wrote a plan on the previous step, yet this acting step
                // came back blank with no tool call. Rather than close on an empty
                // deliverable, spend exactly one more genuine request carrying
                // [`PLAN_EXECUTION_DIRECTIVE`]. The watch is consumed the instant it is
                // consulted, so this can never loop; and if the repush also blanks we
                // fall through to the faithful empty answer below (never launder the
                // plan into the output).
                if plan_watch && text.is_empty() && !final_step {
                    plan_watch = false;
                    plan_exec_pending = true;
                    // The directive is transient (never enters history/events, so a
                    // replay stays byte-identical), which would make this fire
                    // invisible. Emit a structured log line under the turn span so an
                    // operator can still confirm a plan→blank repush actually happened
                    // without adding an event kind or a payload schema version.
                    tracing::info!(
                        step = %step_id,
                        "planner blank-after-plan: issuing one-shot plan-execution repush"
                    );
                    rec.emit(step_end(step_id, 0, StepStatus::Completed))
                        .await?;
                    history = session.derive_history().await?;
                    continue;
                }
                final_text = text;
                rec.emit(step_end(step_id, 0, StepStatus::Completed))
                    .await?;
                break;
            }
            // The step produced tool calls, so any plan→blank watch is over.
            plan_watch = false;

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
            // §11 / M7 B3: the arguments actually handed to each call, so a
            // `skill/invoked@1` can carry their hash without re-deriving them.
            let mut sent_args: HashMap<ToolCallId, JsonValue> = HashMap::new();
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
                sent_args.insert(id, arguments.clone());
                let tools = self.tools.clone();
                let permits = permits.clone();
                let session_id = session.id();
                awaiting.push(id);
                // The call runs on its own task, so the span travels with the
                // future instead of inheriting the current one (§18 `tool`).
                let tool_span = tracing::info_span!(
                    parent: &step_span,
                    "tool",
                    session.id = %session.id(),
                    turn.id = %turn_id,
                    step.id = %step_id,
                    tool.name = %name,
                    tool.call_id = %id,
                );
                set.spawn(
                    async move {
                        if !tools.has_tool(&name) {
                            return (
                                id,
                                InvokeOutcome {
                                    status: InvokeStatus::Error,
                                    content: format!("unknown tool: {name}"),
                                    truncated: false,
                                    duration_ms: 0,
                                    error: Some(format!("unknown tool: {name}")),
                                    changes: Vec::new(),
                                },
                            );
                        }
                        // A closed semaphore (impossible here, but cheap to honour)
                        // still runs the call rather than dropping it.
                        let _permit = permits.acquire_owned().await.ok();
                        let outcome = tools.invoke_in(session_id, &name, arguments).await;
                        (id, outcome)
                    }
                    .instrument(tool_span),
                );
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
                                        changes: Vec::new(),
                                    },
                                )
                            }
                        };
                        let outcome = self
                            .run_post_execute(names.get(&tool_call_id), tool_call_id, outcome)
                            .await;
                        rec.emit(tool_result_event(tool_call_id, &outcome)).await?;
                        // §32: the change hunks travel with the result they came from,
                        // so "who changed this line" resolves through the same event
                        // chain the tool call is already part of.
                        rec.record_changes(&outcome).await?;
                        // §11 / M7 B3: a completed call whose name is an enabled skill's
                        // `SkillTool` is a skill invocation. Tag it so a reader attributes
                        // the turn's later `fs.write` changes back to the skill through
                        // the shared `turn_id`, without a `change_blocks` column (§32).
                        if outcome.status == InvokeStatus::Ok {
                            let skill_id = self.skills.as_ref().and_then(|reg| {
                                let name = names.get(&tool_call_id).map(|n| n.as_str())?;
                                let g = reg.read().ok()?;
                                g.enabled_by_name(name).map(|s| s.id)
                            });
                            if let Some(skill_id) = skill_id {
                                let args = sent_args
                                    .get(&tool_call_id)
                                    .cloned()
                                    .unwrap_or(JsonValue::Null);
                                let mut hasher = Sha256::new();
                                hasher.update(args.to_string().as_bytes());
                                let args_hash = hex::encode(hasher.finalize());
                                rec.emit(EventPayload::SkillInvoked(SkillInvokedPayload {
                                    skill_id,
                                    args_hash,
                                    turn_id,
                                    tool_call_ids: vec![tool_call_id],
                                }))
                                .await?;
                            }
                        }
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

            // §22.1: a checkpoint parked on a `tool/call@1` / `tool/result@1`.
            if let Some((halt_status, halt_err)) = drain_halt(&mut rec, Some(step_id)).await? {
                status = halt_status;
                err_info = Some(halt_err);
                break;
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
        // §18: the same numbers, out to the host's instruments. What the window
        // still has left is measured the way §12 measures it before a request, so
        // the gauge and the budget decisions cannot disagree.
        if let Some(sink) = self.usage_sink.as_ref() {
            let used = self.estimator.estimate_messages(&history);
            sink.record_turn_usage(
                usage.input_tokens,
                usage.output_tokens,
                Budget::new(&self.context, used).remaining() as i64,
            );
        }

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
        // Whether a fold is warranted is the strategy's own call, not the loop's:
        // `Basic` triggers only once the history crosses the window, while
        // `ToolResultPrune` triggers on stale tool-output size even under budget.
        // The budget is still handed down so a window-aware strategy can consult
        // it; gating it here would recreate the bug where a tool-heavy turn never
        // compacts because the window was never full (§12, the compaction finding).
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
        // §17.2: the fold is also stated on the system channel, so the model is told
        // in words that its context was shortened instead of only noticing a smaller
        // history. `prompt_segment` is the honest reason — the message exists because
        // of how this request was assembled, not because the user said anything.
        rec.emit(EventPayload::SystemMessage(SystemMessagePayload {
            message_id: MessageId::new(),
            content: Content::text(format!(
                "Context compacted: events {from}..{to} were folded into a summary, freeing \
                 about {} tokens. Earlier detail may be missing; ask for a specific range if \
                 you need it verbatim.",
                plan.saved_tokens
            )),
            reason: SystemMessageReason::PromptSegment,
        }))
        .await?;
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
        let mut out = Vec::with_capacity(history.len() + 2);
        if let Some(sp) = &self.system_prompt {
            out.push(ChatMessage::system(sp.clone()));
        }
        // §11 / M7 B3: append the enabled-skill summaries as their own system turn,
        // after the host's prompt so they read as standing context. The short read
        // lock is dropped at the end of the statement, before any `await` (there are
        // none here) and before `history` is cloned.
        if let Some(section) = self
            .skills
            .as_ref()
            .and_then(|reg| reg.read().ok().and_then(|g| g.prompt_section()))
        {
            out.push(ChatMessage::system(section));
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
            // §18: one `llm.request` per attempt, including its streamed
            // segments, so a retry storm is visible rather than averaged away.
            let request_span = tracing::info_span!(
                "llm.request",
                llm.model = %req.model,
                llm.attempt = attempt_no as i64,
                step.id = %step_id,
            );
            match self
                .try_attempt(req, step_id, rec, cancel, usage)
                .instrument(request_span)
                .await
            {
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
mod tests;
