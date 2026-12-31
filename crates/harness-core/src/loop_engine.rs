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
mod tests {
    use super::*;
    use crate::checkpoint::Checkpoint;
    use crate::config::RetryConfig;
    use crate::ids::{ContentRef, SessionId};
    use crate::skill::SkillRegistry;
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
                changes: Vec::new(),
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

    /// §18: a turn's token accounting leaves the loop through the sink the host
    /// injected — the billed tokens the provider reported and the window still
    /// available after the derived history, measured the same way §12 measures it.
    #[tokio::test]
    async fn the_turn_hands_its_usage_to_the_injected_sink() {
        #[derive(Default)]
        struct Recording(Mutex<Vec<(u64, u64, i64)>>);
        impl crate::observability::UsageSink for Recording {
            fn record_turn_usage(&self, input: u64, output: u64, remaining: i64) {
                self.0.lock().unwrap().push((input, output, remaining));
            }
        }
        let sink = Arc::new(Recording::default());
        let session = session().await;
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
                ChatChunk::Usage {
                    input_tokens: 11,
                    output_tokens: 4,
                },
                ChatChunk::TextDelta("ok".into()),
                ChatChunk::Done,
            ]]),
        });
        let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default())
            .with_usage_sink(sink.clone());
        loop_engine.run_turn(&session, "ping").await.unwrap();

        let seen = sink.0.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "one reading per completed turn");
        assert_eq!(
            (seen[0].0, seen[0].1),
            (11, 4),
            "billed tokens reach the sink"
        );
        assert!(
            seen[0].2 > 0,
            "the window left is a budget, not zero: {seen:?}"
        );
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

    /// §11 / M7 B3: an invoker that serves a tool named after a skill, standing in
    /// for the `harness-tools` `SkillTool` (which core cannot depend on).
    struct SkillNamedTools;
    #[async_trait]
    impl ToolInvoker for SkillNamedTools {
        fn tool_specs(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "polish".into(),
                description: "polish skill".into(),
                parameters: JsonValue::Object(JsonMap::new()),
            }]
        }
        fn has_tool(&self, name: &str) -> bool {
            name == "polish"
        }
        async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
            InvokeOutcome {
                status: InvokeStatus::Ok,
                content: "POLISH BODY".into(),
                truncated: false,
                duration_ms: 1,
                error: None,
                changes: Vec::new(),
            }
        }
    }

    fn skill_named(name: &str, desc: &str, enabled: bool) -> crate::skill::Skill {
        let mut s = crate::skill::Skill::from_filesystem(
            crate::skill::SkillMeta {
                name: name.into(),
                description: desc.into(),
                ..Default::default()
            },
            "SECRET BODY",
            std::path::PathBuf::from("/p"),
            crate::ids::ScopeId::default_local(),
        );
        s.enabled = enabled;
        s
    }

    /// §11 / M7 B3: the enabled-skill summaries ride a dedicated system turn; a
    /// disabled skill and the skill body stay out, and a loop with no skills is
    /// byte-for-byte the pre-B3 prompt.
    #[test]
    fn build_messages_injects_enabled_skill_summaries_as_a_system_turn() {
        let mut reg = SkillRegistry::new();
        reg.insert(skill_named("polish", "refine prose", true));
        reg.insert(skill_named("hidden", "d", false));
        let engine = AgentLoop::new(
            Arc::new(ScriptedLlm {
                turns: Mutex::new(vec![]),
            }),
            Arc::new(FixedTools),
            &LlmConfig::default(),
        )
        .with_system_prompt("BASE")
        .with_skills(crate::skill::shared_skill_registry(reg));
        let msgs = engine.build_messages(&[ChatMessage::user("hi")]);
        // base system + skills system + user
        assert_eq!(msgs.len(), 3);
        assert!(matches!(msgs[0].role, crate::chat::Role::System));
        assert_eq!(msgs[0].content.as_text(), Some("BASE"));
        assert!(matches!(msgs[1].role, crate::chat::Role::System));
        let injected = msgs[1].content.as_text().unwrap();
        assert!(injected.contains("polish: refine prose"));
        assert!(
            !injected.contains("SECRET BODY"),
            "only the summary is always-present"
        );
        assert!(
            !injected.contains("hidden"),
            "a disabled skill is not advertised"
        );
        assert!(matches!(msgs[2].role, crate::chat::Role::User));

        // No skills wired: the pre-B3 shape is untouched (system + user only).
        let bare = AgentLoop::new(
            Arc::new(ScriptedLlm {
                turns: Mutex::new(vec![]),
            }),
            Arc::new(FixedTools),
            &LlmConfig::default(),
        )
        .with_system_prompt("BASE");
        assert_eq!(bare.build_messages(&[ChatMessage::user("hi")]).len(), 2);
    }

    /// §11 / M7 B3: a completed `SkillTool` call appends `skill/invoked@1` under the
    /// turn, carrying the skill id, the hashing of the arguments and the call id, so a
    /// reader attributes the turn's later changes back to the skill (§32).
    #[tokio::test]
    async fn a_skill_tool_call_appends_skill_invoked_under_the_turn() {
        let session = session().await;
        let tcid = ToolCallId::new();
        let mut reg = SkillRegistry::new();
        let skill = skill_named("polish", "refine", true);
        let sid = skill.id;
        reg.insert(skill);
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![
                vec![
                    ChatChunk::ToolCallStart {
                        tool_call_id: tcid,
                        name: "polish".into(),
                    },
                    ChatChunk::ToolCallArgsDelta {
                        tool_call_id: tcid,
                        delta: "{}".into(),
                    },
                    ChatChunk::ToolCallEnd { tool_call_id: tcid },
                    ChatChunk::Done,
                ],
                vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
            ]),
        });
        let engine = AgentLoop::new(llm, Arc::new(SkillNamedTools), &LlmConfig::default())
            .with_skills(crate::skill::shared_skill_registry(reg));
        let out = engine.run_turn(&session, "polish this").await.unwrap();
        assert_eq!(out.status, TurnStatus::Completed);

        let invoked: Vec<_> = out
            .events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::SkillInvoked(p) => Some(p.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(invoked.len(), 1, "one skill/invoked per skill tool call");
        assert_eq!(invoked[0].skill_id, sid);
        assert_eq!(invoked[0].tool_call_ids, vec![tcid]);
        assert_eq!(invoked[0].turn_id, out.turn_id, "tagged to this turn");
        assert_eq!(invoked[0].args_hash.len(), 64, "hex sha-256");
        // It lands after the tool/result it annotates, not before the call.
        let kinds = kinds(&out.events);
        let ri = kinds.iter().position(|k| *k == "tool/result@1").unwrap();
        let si = kinds.iter().position(|k| *k == "skill/invoked@1").unwrap();
        assert!(si > ri, "skill/invoked follows the tool/result");
    }

    /// §11 / M7 B3: a disabled skill is never recognised as an invocation target, so a
    /// call to it yields no `skill/invoked@1` even if the model somehow asks.
    #[tokio::test]
    async fn a_disabled_skill_call_emits_no_invoked_event() {
        let session = session().await;
        let tcid = ToolCallId::new();
        let mut reg = SkillRegistry::new();
        reg.insert(skill_named("polish", "refine", false));
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![
                vec![
                    ChatChunk::ToolCallStart {
                        tool_call_id: tcid,
                        name: "polish".into(),
                    },
                    ChatChunk::ToolCallArgsDelta {
                        tool_call_id: tcid,
                        delta: "{}".into(),
                    },
                    ChatChunk::ToolCallEnd { tool_call_id: tcid },
                    ChatChunk::Done,
                ],
                vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
            ]),
        });
        let engine = AgentLoop::new(llm, Arc::new(SkillNamedTools), &LlmConfig::default())
            .with_skills(crate::skill::shared_skill_registry(reg));
        let out = engine.run_turn(&session, "polish this").await.unwrap();
        assert!(
            !kinds(&out.events).contains(&"skill/invoked@1"),
            "a disabled skill must not be tagged as invoked"
        );
    }

    fn kinds(ev: &[SessionEvent]) -> Vec<&'static str> {
        ev.iter().map(|e| e.payload.kind()).collect()
    }

    /// An invoker whose call rewrote line 2 of `src/note.rs` (§32's producer side, which
    /// `harness-tools` fills from its `post_process` diff).
    struct WritingTools;
    #[async_trait]
    impl ToolInvoker for WritingTools {
        fn tool_specs(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "fs.write".into(),
                description: "write".into(),
                parameters: JsonValue::Object(JsonMap::new()),
            }]
        }
        fn has_tool(&self, name: &str) -> bool {
            name == "fs.write"
        }
        async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
            InvokeOutcome {
                status: InvokeStatus::Ok,
                content: "wrote".into(),
                truncated: false,
                duration_ms: 1,
                error: None,
                changes: vec![crate::attribution::ChangeHunk {
                    file: std::path::PathBuf::from("src/note.rs"),
                    old_range: crate::attribution::LineRange::new(2, 2),
                    new_range: crate::attribution::LineRange::new(2, 3),
                }],
            }
        }
    }

    /// §32: the hunks a call reports become `file/change@1` events directly under the
    /// `tool/result@1` that carried them, and the session's index answers for the lines
    /// they own — which is the whole "who changed this line" chain in one turn.
    #[tokio::test]
    async fn a_write_lands_a_file_change_event_and_an_index_entry() {
        let session = session().await;
        let tcid = ToolCallId::new();
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![
                vec![
                    ChatChunk::ToolCallStart {
                        tool_call_id: tcid,
                        name: "fs.write".into(),
                    },
                    ChatChunk::ToolCallArgsDelta {
                        tool_call_id: tcid,
                        delta: "{\"path\":\"src/note.rs\"}".into(),
                    },
                    ChatChunk::ToolCallEnd { tool_call_id: tcid },
                    ChatChunk::Done,
                ],
                vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
            ]),
        });
        let loop_engine = AgentLoop::new(llm, Arc::new(WritingTools), &LlmConfig::default());
        let out = loop_engine.run_turn(&session, "edit it").await.unwrap();
        assert_eq!(out.status, TurnStatus::Completed);

        let changes: Vec<_> = out
            .events
            .iter()
            .filter(|e| matches!(e.payload, EventPayload::FileChange(_)))
            .collect();
        assert_eq!(changes.len(), 1, "{:?}", kinds(&out.events));
        let result_at = out
            .events
            .iter()
            .position(|e| matches!(e.payload, EventPayload::ToolResult(_)))
            .expect("a tool result");
        let change_at = out
            .events
            .iter()
            .position(|e| matches!(e.payload, EventPayload::FileChange(_)))
            .expect("a file change");
        assert_eq!(change_at, result_at + 1, "the change follows its result");
        // §17.1: it is not an orphan — its parent is the result it came from.
        let ev = &out.events[change_at];
        assert_eq!(ev.parent_event_id, out.events[result_at].event_id, "{ev:?}");

        let chain = session
            .attribution_lookup(std::path::Path::new("src/note.rs"), 2)
            .await
            .unwrap();
        assert_eq!(chain.len(), 1, "current → original: {chain:?}");
        assert_eq!(chain[0].event_id, ev.event_id.unwrap());
        assert_eq!(chain[0].new_range, crate::attribution::LineRange::new(2, 3));
        // The line the change added is attributed too, and a line nobody wrote is the
        // 1012 case (§24.2) rather than an empty answer.
        assert!(session
            .attribution_lookup(std::path::Path::new("src/note.rs"), 3)
            .await
            .is_ok());
        let miss = session
            .attribution_lookup(std::path::Path::new("src/note.rs"), 9)
            .await
            .unwrap_err();
        assert!(
            matches!(miss, crate::error::CoreError::AttributionMiss(_)),
            "{miss}"
        );
    }

    /// §17.2 `system/message@1` with reason `policy`: the step cap is a configured
    /// limit, so the log has to say so on the harness's own channel — a reader of the
    /// next request (or of a replay) must be able to tell "the harness stopped this"
    /// from "the model stopped talking".
    #[tokio::test]
    async fn a_turn_cut_off_by_the_step_budget_says_so_on_the_system_channel() {
        let session = session().await;
        let tcid = ToolCallId::new();
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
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
            ]]),
        });
        let loop_engine =
            AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default()).with_max_steps(1);
        let out = loop_engine
            .run_turn(&session, "read forever")
            .await
            .unwrap();
        assert_eq!(out.status, TurnStatus::Error);
        let err = out.events.iter().find_map(|e| match &e.payload {
            EventPayload::TurnEnd(p) => p.error.clone(),
            _ => None,
        });
        assert_eq!(
            err.map(|e| e.code),
            Some(crate::error::codes::BUDGET_EXCEEDED)
        );

        let notes: Vec<&SessionEvent> = out
            .events
            .iter()
            .filter(|e| matches!(e.payload, EventPayload::SystemMessage(_)))
            .collect();
        assert_eq!(
            notes.len(),
            1,
            "one cap, one notice: {:?}",
            kinds(&out.events)
        );
        let EventPayload::SystemMessage(note) = &notes[0].payload else {
            unreachable!()
        };
        assert_eq!(note.reason, SystemMessageReason::Policy);
        let body = note.content.as_text().unwrap_or_default();
        assert!(body.contains("step budget of 1"), "{body}");
        // The notice is conversation, not tracing: a derived history carries it.
        let history = session.derive_history().await.unwrap();
        assert!(history
            .iter()
            .any(|m| { m.role == crate::chat::Role::System && m.content.as_text() == Some(body) }));
    }

    /// `LlmConfig.max_steps_per_turn` (not just `with_max_steps`) drives the
    /// budget, so an operator can raise the conversation cap with
    /// `--set llm.max_steps_per_turn=N` and no code change; the default 8 keeps
    /// every existing engine behaving as before.
    #[tokio::test]
    async fn the_llm_config_step_budget_caps_the_turn_without_the_builder() {
        let session = session().await;
        let tcid = ToolCallId::new();
        let llm = Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![vec![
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
            ]]),
        });
        let cfg = LlmConfig {
            max_steps_per_turn: 1,
            ..LlmConfig::default()
        };
        // No `.with_max_steps` here: the budget must come from the config.
        let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &cfg);
        let out = loop_engine
            .run_turn(&session, "read forever")
            .await
            .unwrap();
        assert_eq!(out.status, TurnStatus::Error);
        let err = out.events.iter().find_map(|e| match &e.payload {
            EventPayload::TurnEnd(p) => p.error.clone(),
            _ => None,
        });
        assert_eq!(
            err.as_ref().map(|e| e.code),
            Some(crate::error::codes::BUDGET_EXCEEDED)
        );
        assert!(
            err.map(|e| e.message.contains("(1)")).unwrap_or(false),
            "the configured cap shows up in the message"
        );
    }

    /// An adapter that keeps calling tools for as long as any are offered, and
    /// only writes a text answer once the request carries no tools — a stand-in
    /// for the weak model that, in the real `review the whole project` run,
    /// explored until `BUDGET_EXCEEDED` and never produced a report. It lets us
    /// prove the reserved-final-step synthesis: the loop must withhold tools on
    /// the last step, so the model's only move is to answer, and the turn closes
    /// on that answer instead of the budget error.
    struct ObedientUntilToolless;
    #[async_trait]
    impl LlmAdapter for ObedientUntilToolless {
        fn name(&self) -> &'static str {
            "obedient"
        }
        async fn chat_stream(
            &self,
            req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            let turn = if req.tools.is_empty() {
                assert!(
                    req.messages.last().is_some_and(|m| m
                        .content
                        .as_text()
                        .unwrap_or_default()
                        .contains("step budget reached")),
                    "the tool-less final request must carry the synthesis directive"
                );
                vec![
                    ChatChunk::TextDelta("SYNTHESIZED REPORT".into()),
                    ChatChunk::Done,
                ]
            } else {
                let id = ToolCallId::new();
                vec![
                    ChatChunk::ToolCallStart {
                        tool_call_id: id,
                        name: "fs.read".into(),
                    },
                    ChatChunk::ToolCallArgsDelta {
                        tool_call_id: id,
                        delta: "{\"path\":\"x.txt\"}".into(),
                    },
                    ChatChunk::ToolCallEnd { tool_call_id: id },
                    ChatChunk::Done,
                ]
            };
            Ok(Box::pin(futures::stream::iter(turn.into_iter().map(Ok))))
        }
    }

    #[tokio::test]
    async fn the_reserved_final_step_forces_a_report_instead_of_the_budget_error() {
        let session = session().await;
        let llm = Arc::new(ObedientUntilToolless);
        let cfg = LlmConfig {
            max_steps_per_turn: 3,
            ..LlmConfig::default()
        };
        let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &cfg);
        let out = loop_engine
            .run_turn(&session, "review the whole project")
            .await
            .unwrap();
        // Steps 1-2 offered tools (the model explored); step 3 was reserved as a
        // tool-less synthesis, so the model answered and the turn completed on a
        // report — the outcome the bare loop failed to reach at 1006.
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "SYNTHESIZED REPORT");
        assert!(
            !out.events.iter().any(|e| matches!(
                &e.payload,
                EventPayload::TurnEnd(p)
                    if p.error.as_ref().map(|x| x.code)
                        == Some(crate::error::codes::BUDGET_EXCEEDED)
            )),
            "the budget error must not fire once the final step forces synthesis"
        );
    }

    #[tokio::test]
    async fn disabling_the_reserve_restores_the_budget_error() {
        let session = session().await;
        let llm = Arc::new(ObedientUntilToolless);
        let cfg = LlmConfig {
            max_steps_per_turn: 3,
            final_step_synthesis: false,
            ..LlmConfig::default()
        };
        let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &cfg);
        let out = loop_engine
            .run_turn(&session, "review the whole project")
            .await
            .unwrap();
        // With the reserve off, all three budgeted steps offer tools, the model
        // keeps calling one, and the turn overruns to the historical 1006 with no
        // invented report — the exact behaviour the reserve was added to replace.
        assert_eq!(out.status, TurnStatus::Error);
        assert!(out.final_text.is_empty());
        assert!(
            out.events.iter().any(|e| matches!(
                &e.payload,
                EventPayload::TurnEnd(p)
                    if p.error.as_ref().map(|x| x.code)
                        == Some(crate::error::codes::BUDGET_EXCEEDED)
            )),
            "disabling the reserve must let BUDGET_EXCEEDED fire again"
        );
    }

    /// A model that obeys the loop's structural brakes so the planner's wiring can
    /// be proven without a real provider: a tool-less request carrying the planning
    /// directive answers with a plan, one carrying the synthesis directive answers
    /// with a report, and any request that offers tools acts on the plan (here by
    /// answering once). Each request's shape is recorded so a test can assert the
    /// plan was forced first and then carried into the acting step through the log.
    struct ObeyingPlanner {
        requests: Mutex<Vec<PlannerRequest>>,
    }
    struct PlannerRequest {
        tools_offered: bool,
        texts: Vec<String>,
    }
    #[async_trait]
    impl LlmAdapter for ObeyingPlanner {
        fn name(&self) -> &'static str {
            "obeying-planner"
        }
        async fn chat_stream(
            &self,
            req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            let tools_offered = !req.tools.is_empty();
            let texts: Vec<String> = req
                .messages
                .iter()
                .map(|m| m.content.as_text().unwrap_or_default().to_string())
                .collect();
            let last = texts.last().cloned().unwrap_or_default();
            self.requests.lock().unwrap().push(PlannerRequest {
                tools_offered,
                texts,
            });
            let chunks = if last.contains("[planning step]") {
                assert!(!tools_offered, "the planning step must withhold every tool");
                vec![
                    ChatChunk::TextDelta("PLAN: read main.rs then report".into()),
                    ChatChunk::Done,
                ]
            } else if last.contains("step budget reached") {
                vec![ChatChunk::TextDelta("REPORT".into()), ChatChunk::Done]
            } else {
                vec![
                    ChatChunk::TextDelta("ACTED: per the plan I read main.rs".into()),
                    ChatChunk::Done,
                ]
            };
            Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
        }
    }

    #[tokio::test]
    async fn the_first_step_is_asked_for_a_plan_when_planner_enabled() {
        let session = session().await;
        let llm = Arc::new(ObeyingPlanner {
            requests: Mutex::new(vec![]),
        });
        let cfg = LlmConfig {
            max_steps_per_turn: 4,
            planner_enabled: true,
            ..LlmConfig::default()
        };
        let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
        let out = loop_engine
            .run_turn(&session, "review the project")
            .await
            .unwrap();
        let reqs = llm.requests.lock().unwrap();
        // Step one was the forced planning step: no tools, carrying the directive.
        assert!(
            !reqs[0].tools_offered,
            "the first step must withhold tools to force a plan"
        );
        assert!(
            reqs[0].texts.last().unwrap().contains("[planning step]"),
            "the first request must carry the planning directive"
        );
        // The plan did not end the turn: an acting step followed, tools were offered
        // again, and it could see the plan the previous step wrote (carried through
        // the event log, not hidden state).
        assert_eq!(
            reqs.len(),
            2,
            "planning must be followed by an acting step, not a turn end"
        );
        assert!(
            reqs[1].tools_offered,
            "the acting step may use tools again after planning"
        );
        assert!(
            reqs[1]
                .texts
                .iter()
                .any(|t| t.contains("PLAN: read main.rs")),
            "the plan written on step one must reach the acting step"
        );
        drop(reqs);
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "ACTED: per the plan I read main.rs");
    }

    #[tokio::test]
    async fn disabling_the_planner_leaves_step_one_unchanged() {
        let session = session().await;
        let llm = Arc::new(ObeyingPlanner {
            requests: Mutex::new(vec![]),
        });
        // planner_enabled defaults to false.
        let cfg = LlmConfig {
            max_steps_per_turn: 4,
            ..LlmConfig::default()
        };
        let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
        let out = loop_engine
            .run_turn(&session, "review the project")
            .await
            .unwrap();
        let reqs = llm.requests.lock().unwrap();
        // No forced planning: the very first step already offers tools and carries no
        // planning directive — the pre-planner behaviour, unchanged.
        assert_eq!(reqs.len(), 1, "the turn should not gain a planning step");
        assert!(
            reqs[0].tools_offered,
            "step one must still offer tools when the planner is off"
        );
        assert!(
            reqs[0].texts.iter().all(|t| !t.contains("[planning step]")),
            "no planning directive may appear when the planner is off"
        );
        assert!(
            reqs.iter()
                .all(|r| r.texts.iter().all(|t| !t.contains("[execute the plan]"))),
            "the plan-repush directive must never appear when the planner is off"
        );
        drop(reqs);
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "ACTED: per the plan I read main.rs");
        assert_eq!(out.steps, 1);
    }

    /// A model that obeys the planning step but then answers every acting step with
    /// an empty message. This is the exact shape DeepSeek produced for a synthesis
    /// sub-agent in the planner A/B: it wrote the plan, then considered itself done
    /// and returned nothing on the follow-up. It proves the loop's output contract
    /// stays *faithful* even with the plan→blank repush in place: the loop spends
    /// exactly one extra genuine request carrying the execute-the-plan directive, and
    /// when the model still blanks the turn closes empty — the plan is never laundered
    /// into `final_text` (which would masquerade a plan as a deliverable and corrupt
    /// any downstream quality metric). Records each request's last message so a test
    /// can assert the directive fired exactly once.
    struct BlanksAfterPlanning {
        requests: Mutex<Vec<String>>,
    }
    #[async_trait]
    impl LlmAdapter for BlanksAfterPlanning {
        fn name(&self) -> &'static str {
            "blanks-after-planning"
        }
        async fn chat_stream(
            &self,
            req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            let last = req
                .messages
                .last()
                .map(|m| m.content.as_text().unwrap_or_default().to_string())
                .unwrap_or_default();
            self.requests.lock().unwrap().push(last.clone());
            let chunks = if last.contains("[planning step]") {
                vec![
                    ChatChunk::TextDelta("PLAN: synthesize the upstream reports".into()),
                    ChatChunk::Done,
                ]
            } else {
                // Acting step and the repush alike: no text, no tool call.
                vec![ChatChunk::Done]
            };
            Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
        }
    }

    #[tokio::test]
    async fn a_blank_acting_step_after_a_plan_does_not_fabricate_output() {
        let session = session().await;
        let llm = Arc::new(BlanksAfterPlanning {
            requests: Mutex::new(vec![]),
        });
        let cfg = LlmConfig {
            max_steps_per_turn: 4,
            planner_enabled: true,
            ..LlmConfig::default()
        };
        let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
        let out = loop_engine.run_turn(&session, "compose").await.unwrap();
        let reqs = llm.requests.lock().unwrap();
        // The repush fired exactly once — one request carried the execute-the-plan
        // directive, and it did not spiral into repeated nudges.
        let repushes = reqs
            .iter()
            .filter(|t| t.contains("[execute the plan]"))
            .count();
        assert_eq!(
            repushes, 1,
            "a plan followed by a blank acting step must trigger exactly one repush"
        );
        drop(reqs);
        // The turn still completes honestly with an empty deliverable: the plan stays
        // on the log (reachable via the session) but is NOT laundered into final_text.
        assert_eq!(out.status, TurnStatus::Completed);
        assert!(
            out.final_text.is_empty(),
            "a still-blank repush must not fabricate a final answer, got: {:?}",
            out.final_text
        );
        // The plan itself is preserved in the event log so the run stays auditable.
        assert!(out.events.iter().any(|e| matches!(
            &e.payload,
            EventPayload::AssistantMessage(p)
                if p.content.as_text().map(|t| t.contains("PLAN:")).unwrap_or(false)
        )));
    }

    /// A model that blanks the first acting step after planning but produces a real
    /// deliverable once nudged with the execute-the-plan directive. This is the happy
    /// path the repush exists to rescue: the second *genuine* attempt becomes the
    /// turn output, proving the mechanism recovers real work rather than inventing it.
    struct BlanksThenAnswers {
        requests: Mutex<Vec<String>>,
    }
    #[async_trait]
    impl LlmAdapter for BlanksThenAnswers {
        fn name(&self) -> &'static str {
            "blanks-then-answers"
        }
        async fn chat_stream(
            &self,
            req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            let last = req
                .messages
                .last()
                .map(|m| m.content.as_text().unwrap_or_default().to_string())
                .unwrap_or_default();
            self.requests.lock().unwrap().push(last.clone());
            let chunks = if last.contains("[planning step]") {
                vec![
                    ChatChunk::TextDelta("PLAN: synthesize the upstream reports".into()),
                    ChatChunk::Done,
                ]
            } else if last.contains("[execute the plan]") {
                vec![
                    ChatChunk::TextDelta("REPORT: the real synthesized deliverable".into()),
                    ChatChunk::Done,
                ]
            } else {
                // First acting step: blank, exactly the DeepSeek failure shape.
                vec![ChatChunk::Done]
            };
            Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
        }
    }

    #[tokio::test]
    async fn the_second_genuine_attempt_after_a_blank_plan_step_is_used() {
        let session = session().await;
        let llm = Arc::new(BlanksThenAnswers {
            requests: Mutex::new(vec![]),
        });
        let cfg = LlmConfig {
            max_steps_per_turn: 4,
            planner_enabled: true,
            ..LlmConfig::default()
        };
        let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
        let out = loop_engine.run_turn(&session, "compose").await.unwrap();
        let reqs = llm.requests.lock().unwrap();
        let repushes = reqs
            .iter()
            .filter(|t| t.contains("[execute the plan]"))
            .count();
        assert_eq!(repushes, 1, "the blank acting step must earn one repush");
        drop(reqs);
        // The rescued answer — not the plan, not an empty string — becomes the output.
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(
            out.final_text, "REPORT: the real synthesized deliverable",
            "the second genuine attempt must be adopted as final_text"
        );
    }

    /// The nth event of one kind, by wire name (§17.2).
    fn event_at<'a>(ev: &'a [SessionEvent], kind: &str, n: usize) -> &'a SessionEvent {
        ev.iter()
            .filter(|e| e.payload.kind() == kind)
            .nth(n)
            .unwrap_or_else(|| panic!("no {kind} #{n} in {:?}", kinds(ev)))
    }

    /// §17.1: the loop is the only producer of DAG parents, so a real tool turn has
    /// to land every row of the rule table — including the second step hanging off
    /// the first `step/end@1` and a `tool/result@1` answering its own call.
    #[tokio::test]
    async fn dag_parents_follow_the_rule_table() {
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
        let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
        let out = engine.run_turn(&session, "read x.txt").await.unwrap();
        let ev = out.events.as_slice();

        // Parenting needs an identity on every row, and it must not have cost the
        // dense seq space anything (§17.1).
        assert!(
            ev.iter().all(|e| e.event_id.is_some()),
            "a backend-appended event always carries an id"
        );
        assert_eq!(
            ev.iter().map(|e| e.seq).collect::<Vec<u64>>(),
            (1..=ev.len() as u64).collect::<Vec<u64>>()
        );
        let id = |kind: &str, n: usize| event_at(ev, kind, n).event_id.expect("id checked above");
        let parent = |kind: &str, n: usize| event_at(ev, kind, n).parent_event_id;

        assert_eq!(parent("user/message@1", 0), None, "the turn root");
        assert_eq!(parent("turn/start@1", 0), Some(id("user/message@1", 0)));
        assert_eq!(
            parent("step/start@1", 0),
            Some(id("turn/start@1", 0)),
            "the first step hangs off turn/start"
        );
        assert_eq!(
            parent("step/start@1", 1),
            Some(id("step/end@1", 0)),
            "a later step hangs off the previous step/end"
        );
        assert_eq!(parent("request/context@1", 0), Some(id("step/start@1", 0)));
        assert_eq!(parent("request/header@1", 0), Some(id("step/start@1", 0)));
        assert_eq!(
            parent("assistant/message@1", 0),
            Some(id("step/start@1", 0))
        );
        assert_eq!(parent("tool/call@1", 0), Some(id("assistant/message@1", 0)));
        assert_eq!(parent("tool/result@1", 0), Some(id("tool/call@1", 0)));
        assert_eq!(parent("step/end@1", 0), Some(id("step/start@1", 0)));
        assert_eq!(parent("step/end@1", 1), Some(id("step/start@1", 1)));
        assert_eq!(parent("turn/end@1", 0), Some(id("turn/start@1", 0)));

        // Every parent is an event of the same session written earlier, so the log
        // is a history rather than a forecast (§17.1) and nothing dangles.
        for e in ev {
            let Some(p) = e.parent_event_id else { continue };
            let pe = ev
                .iter()
                .find(|c| c.event_id == Some(p))
                .unwrap_or_else(|| panic!("parent {p} of seq {} is not in the turn", e.seq));
            assert_eq!(pe.session_id, e.session_id);
            assert!(pe.seq < e.seq, "parent of seq {} sits at {}", e.seq, pe.seq);
        }
        // The recorder reported exactly what the log holds.
        assert_eq!(session.read_all().await.unwrap().len(), ev.len());
    }

    /// §17.1: retries are parallel sub-events sharing one parent, so every
    /// `assistant/attempt@1` of a step is a sibling under that step's
    /// `request/header@1` — chaining them would rewrite a retry into serial history.
    #[tokio::test]
    async fn retried_attempts_are_siblings_under_the_request_header() {
        let s = session().await;
        let errs = (0..3)
            .map(|_| LlmError::Provider("HTTP 503: unavailable".into()))
            .collect();
        let llm = Arc::new(FailingLlm::many(errs, "never"));
        let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default())
            .with_retry(fast_retry());
        let out = engine.run_turn(&s, "ping").await.unwrap();
        let ev = out.events.as_slice();

        let header = event_at(ev, "request/header@1", 0)
            .event_id
            .expect("appended through a backend");
        let tried: Vec<_> = ev
            .iter()
            .filter(|e| e.payload.kind() == "assistant/attempt@1")
            .collect();
        assert_eq!(tried.len(), 3);
        assert!(
            tried.iter().all(|e| e.parent_event_id == Some(header)),
            "every attempt shares the one request header parent"
        );
        assert_eq!(
            event_at(ev, "step/end@1", 0).parent_event_id,
            event_at(ev, "step/start@1", 0).event_id,
            "the step still closes under its own start"
        );
    }

    /// The rows a scripted turn cannot reach on its own — a fold and a checkpoint
    /// hit — asserted against the same table, plus the fallback that keeps an
    /// unmodelled kind connected instead of orphaned.
    #[test]
    fn the_anchor_table_covers_every_row() {
        let (user, start, step, header, msg, end, last) = (
            EventId::new(),
            EventId::new(),
            EventId::new(),
            EventId::new(),
            EventId::new(),
            EventId::new(),
            EventId::new(),
        );
        let anchors = TurnAnchors {
            user_msg: Some(user),
            turn_start: Some(start),
            step_start: Some(step),
            request_header: Some(header),
            assistant_msg: Some(msg),
            step_end: Some(end),
            tool_calls: HashMap::new(),
            last: Some(last),
        };
        let compaction = EventPayload::CompactionApply(CompactionApplyPayload {
            compaction_id: CompactionId::new("cmp_0_1"),
            strategy: crate::event::payload::CompactionStrategy::Basic,
            range: (1, 2),
            summary_ref: ContentRef::new("cmp"),
            saved_tokens: 10,
        });
        assert_eq!(anchors.parent_for(&compaction), Some(start));
        let hit = EventPayload::CheckpointHit(CheckpointHitPayload {
            checkpoint_id: crate::ids::CheckpointId::new(),
            at_event_id: last,
            transition: CheckpointTransition::Hit,
            actor: crate::ids::ActorId::new(),
            next: Some(CheckpointNext::Hold),
        });
        // A hit is filed by `park_if_armed` with an explicit parent (the anchor),
        // so the table only has to keep it connected if that is ever relaxed.
        assert_eq!(anchors.parent_for(&hit), Some(last));
        let task = EventPayload::TaskState(crate::event::payload::TaskStatePayload {
            task_id: crate::ids::TaskId::new(),
            from: crate::event::payload::TaskStatus::Pending,
            to: crate::event::payload::TaskStatus::Running,
            reason: None,
            actor: crate::ids::ActorId::new(),
        });
        assert_eq!(anchors.parent_for(&task), Some(last));
        // The roots of a fresh turn stay roots even once anchors exist.
        let user_row = EventPayload::UserMessage(UserMessagePayload {
            message_id: MessageId::new(),
            content: Content::text("x"),
            attachments: Vec::new(),
        });
        assert_eq!(anchors.parent_for(&user_row), None);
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
                changes: Vec::new(),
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

    // ---------------------------------------------------------------------------
    // §22.1 checkpoint_wait
    // ---------------------------------------------------------------------------

    /// An adapter whose stream does not start until the test opens the gate, so the
    /// turn is provably mid-flight while a checkpoint gets armed.
    struct GatedLlm {
        gate: tokio::sync::watch::Receiver<bool>,
    }

    #[async_trait]
    impl LlmAdapter for GatedLlm {
        fn name(&self) -> &'static str {
            "gated"
        }
        async fn chat_stream(
            &self,
            _req: ChatRequest,
        ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
            let gate = self.gate.clone();
            Ok(Box::pin(futures::stream::unfold(0u32, move |i| {
                let mut gate = gate.clone();
                async move {
                    match i {
                        0 => {
                            if !*gate.borrow_and_update() && gate.changed().await.is_err() {
                                return None;
                            }
                            Some((Ok(ChatChunk::TextDelta("after the gate".into())), 1))
                        }
                        1 => Some((Ok(ChatChunk::Done), 2)),
                        _ => None,
                    }
                }
            })))
        }
    }

    fn hit_transition(ev: &SessionEvent) -> Option<CheckpointTransition> {
        match &ev.payload {
            EventPayload::CheckpointHit(p) => Some(p.transition),
            _ => None,
        }
    }

    /// A turn parked on a checkpoint naming its own `request/header@1`. The anchor is
    /// written before the parking happens, which is all a random id can name (§22.1 /
    /// D6); the turn then holds its slot and cancel token while it waits (§22.1 / D7).
    struct Parked {
        session: Arc<Session>,
        watch: Arc<CheckpointWatch>,
        handle: Option<TurnHandle>,
        anchor: EventId,
        checkpoint: crate::ids::CheckpointId,
    }

    impl Parked {
        async fn arm(
            hooks: Option<Arc<crate::hooks::HookRegistry>>,
            timeout: Option<Duration>,
        ) -> Parked {
            let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
            let mut engine = AgentLoop::new(
                Arc::new(GatedLlm { gate: gate_rx }),
                Arc::new(FixedTools),
                &LlmConfig::default(),
            );
            if let Some(reg) = hooks {
                engine = engine.with_hooks(reg);
            }
            let session = Arc::new(session().await);
            let watch = Arc::new(CheckpointWatch::new());
            let mut handle = engine.start_turn_opts(
                &session,
                "ping",
                TurnOptions::default().with_checkpoints(watch.clone(), timeout),
            );
            // Read as far as the anchor, arm on it, then let the request finish: the
            // next append is where the run has to stop.
            let anchor = loop {
                let up = handle.updates.recv().await.expect("turn ended early");
                if let TurnUpdate::Event(ev) = up {
                    if ev.payload.kind() == "request/header@1" {
                        break ev.event_id.expect("the backend mints ids");
                    }
                }
            };
            let cp = Checkpoint::armed(session.id(), anchor, crate::ids::ActorId::new());
            let checkpoint = cp.id;
            watch.arm(cp);
            let _ = gate_tx.send(true);
            // Wait until the suspension is on the log, so a release cannot overtake
            // the park.
            loop {
                let up = handle.updates.recv().await.expect("turn ended early");
                if let TurnUpdate::Event(ev) = up {
                    if ev.payload.kind() == "checkpoint/hit@1" {
                        break;
                    }
                }
            }
            // Whether the turn is still parked once this returns depends on who
            // answers: a `agent/pre-checkpoint` decision resolves the wait before the
            // hit event is even observed here, so the release-based helpers assert on
            // the slot themselves.
            Self {
                session,
                watch,
                handle: Some(handle),
                anchor,
                checkpoint,
            }
        }

        fn take_handle(&mut self) -> TurnHandle {
            self.handle.take().expect("the turn was already joined")
        }

        async fn release(mut self, directive: ReleaseDirective) -> TurnOutcome {
            assert!(
                self.watch.release(self.checkpoint, directive),
                "a turn is parked on this checkpoint"
            );
            let handle = self.take_handle();
            drain_and_join(handle).await
        }

        /// The turn resolves on its own: a hook answered it, or the wait expires.
        async fn resolve(mut self) -> TurnOutcome {
            let handle = self.take_handle();
            drain_and_join(handle).await
        }

        async fn cancel(mut self) -> TurnOutcome {
            let handle = self.take_handle();
            handle.cancel();
            drain_and_join(handle).await
        }
    }

    async fn drain_and_join(mut handle: TurnHandle) -> TurnOutcome {
        while handle.updates.recv().await.is_some() {}
        handle.join().await.expect("the turn task failed")
    }

    /// §22.1: a release with `next = insert` continues the *same* turn — the parked
    /// step is not closed and restarted — and files the instruction as one
    /// `user/message@1` under the anchor, between `hit` and `released`.
    #[tokio::test]
    async fn checkpoint_release_with_insert_continues_the_original_turn() {
        let parked = Parked::arm(None, None).await;
        let anchor = parked.anchor;
        let session = parked.session.clone();
        let out = parked
            .release(ReleaseDirective::Advance {
                text: Some("use the shorter path".into()),
            })
            .await;

        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "after the gate");
        assert_eq!(out.steps, 1, "the parked turn finished the step it was in");
        let ev = out.events.as_slice();
        let hits: Vec<_> = ev
            .iter()
            .filter(|e| e.payload.kind() == "checkpoint/hit@1")
            .collect();
        assert_eq!(hits.len(), 2, "hit then released, both under the anchor");
        assert_eq!(
            hits.iter().map(|e| hit_transition(e)).collect::<Vec<_>>(),
            vec![
                Some(CheckpointTransition::Hit),
                Some(CheckpointTransition::Released)
            ]
        );
        assert!(hits.iter().all(|e| e.parent_event_id == Some(anchor)));
        // The instruction landed as a user message hanging off the anchor, and it is
        // not the turn's root: `turn/start@1` still points at the original input.
        assert_eq!(event_count(ev, "user/message@1"), 2);
        let inserted = event_at(ev, "user/message@1", 1);
        assert_eq!(inserted.parent_event_id, Some(anchor));
        assert_eq!(
            inserted.payload.kind(),
            "user/message@1",
            "the release text is on the log"
        );
        assert_eq!(
            event_at(ev, "turn/start@1", 0).parent_event_id,
            event_at(ev, "user/message@1", 0).event_id
        );
        // Nothing was skipped: the assistant answer that the park delayed still came,
        // after the release rather than before it.
        let assistant = event_at(ev, "assistant/message@1", 0);
        assert!(
            assistant.seq > event_at(ev, "checkpoint/hit@1", 1).seq,
            "the parked event is written after the release"
        );
        assert_eq!(session.read_all().await.unwrap().len(), ev.len());
        assert_eq!(
            ev.iter().map(|e| e.seq).collect::<Vec<u64>>(),
            (1..=ev.len() as u64).collect::<Vec<u64>>()
        );
    }

    fn event_count(ev: &[SessionEvent], kind: &str) -> usize {
        ev.iter().filter(|e| e.payload.kind() == kind).count()
    }

    /// §22.1: `next = stop` ends the turn as `stopped` without writing the event the
    /// turn was about to append, and closes the open step (§15.2).
    #[tokio::test]
    async fn checkpoint_release_with_stop_ends_the_turn_stopped() {
        let parked = Parked::arm(None, None).await;
        let out = parked.release(ReleaseDirective::Stop).await;

        let ev = out.events.as_slice();
        assert_eq!(out.status, TurnStatus::Stopped);
        assert_eq!(
            out.error.as_ref().unwrap().code,
            crate::error::codes::TURN_CANCELLED
        );
        assert_eq!(out.final_text, "");
        // The suspended write never happened; the step was closed instead.
        assert_eq!(event_count(ev, "assistant/message@1"), 0);
        assert_eq!(
            hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
            Some(CheckpointTransition::Released),
            "a human answered, with stop"
        );
        assert_eq!(
            last_two(&out),
            (Some(StepStatus::Cancelled), Some(TurnStatus::Stopped))
        );
    }

    /// §14.3 / D7: nobody released it in time, so the conservative branch is taken —
    /// the checkpoint is cleared and the turn ends `interrupted` on 1011 rather than
    /// quietly running past a human gate.
    #[tokio::test]
    async fn checkpoint_wait_timeout_interrupts_with_1011() {
        let parked = Parked::arm(None, Some(Duration::from_millis(30))).await;
        let watch = parked.watch.clone();
        let out = parked.resolve().await;

        assert_eq!(out.status, TurnStatus::Interrupted);
        let err = out.error.as_ref().expect("an interrupted turn says why");
        assert_eq!(err.code, crate::error::codes::CHECKPOINT_WAITING);
        assert!(err.retryable, "the caller can send again");
        let ev = out.events.as_slice();
        assert_eq!(
            hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
            Some(CheckpointTransition::Cleared)
        );
        assert!(
            !watch.is_waiting(),
            "the cleared checkpoint freed the session's wait slot"
        );
        assert!(
            watch.waiting_on().is_none(),
            "and a later event cannot be parked on it again"
        );
    }

    /// §7-2 / §22.1: cancelling while parked still closes the turn — `turn/end@1`
    /// exists, the checkpoint is cleared, and the code is the cancellation one.
    #[tokio::test]
    async fn cancelling_a_turn_parked_on_a_checkpoint_closes_it() {
        let parked = Parked::arm(None, None).await;
        let out = parked.cancel().await;

        assert_eq!(out.status, TurnStatus::Interrupted);
        assert_eq!(
            out.error.as_ref().unwrap().code,
            crate::error::codes::TURN_CANCELLED
        );
        let ev = out.events.as_slice();
        assert_eq!(
            hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
            Some(CheckpointTransition::Cleared)
        );
        assert!(matches!(
            ev.last().unwrap().payload,
            EventPayload::TurnEnd(_)
        ));
    }

    /// §22: `agent/pre-checkpoint` is a real interception point now. A rejection
    /// downgrades the suspension to a stop without ever asking a human.
    struct VetoCheckpoint;
    #[async_trait]
    impl crate::hooks::Hook for VetoCheckpoint {
        fn point(&self) -> HookPoint {
            HookPoint::AgentPreCheckpoint
        }
        async fn intercept(&self, _ctx: &crate::hooks::HookContext) -> HookOutcome {
            HookOutcome::Reject("policy will not let this through".into())
        }
    }

    #[tokio::test]
    async fn pre_checkpoint_hook_reject_stops_the_turn_without_asking() {
        let mut registry = crate::hooks::HookRegistry::new();
        registry.register(Arc::new(VetoCheckpoint));
        let parked = Parked::arm(Some(Arc::new(registry)), None).await;
        // Nothing is released: the hook decided, so the turn resolves on its own.
        let out = parked.resolve().await;

        assert_eq!(out.status, TurnStatus::Stopped);
        let ev = out.events.as_slice();
        assert_eq!(
            hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
            Some(CheckpointTransition::Cleared),
            "a veto is not a human release"
        );
        assert_eq!(event_count(ev, "assistant/message@1"), 0);
    }

    /// A hook may also answer the checkpoint instead of vetoing it: `Modified` with
    /// `next = advance` continues the run without a release RPC, and its `text` is
    /// the instruction filed on the log (§22.1).
    struct AdvanceCheckpointHook;
    #[async_trait]
    impl crate::hooks::Hook for AdvanceCheckpointHook {
        fn point(&self) -> HookPoint {
            HookPoint::AgentPreCheckpoint
        }
        async fn intercept(&self, _ctx: &crate::hooks::HookContext) -> HookOutcome {
            HookOutcome::Modified(json!({"next": "advance", "text": "carry on"}))
        }
    }

    #[tokio::test]
    async fn pre_checkpoint_hook_modify_can_advance_the_turn() {
        let mut registry = crate::hooks::HookRegistry::new();
        registry.register(Arc::new(AdvanceCheckpointHook));
        let parked = Parked::arm(Some(Arc::new(registry)), None).await;
        let session = parked.session.clone();
        let out = parked.resolve().await;

        assert_eq!(out.status, TurnStatus::Completed);
        let ev = out.events.as_slice();
        assert_eq!(
            hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
            Some(CheckpointTransition::Released)
        );
        assert_eq!(event_count(ev, "user/message@1"), 2);
        assert_eq!(session.read_all().await.unwrap().len(), ev.len());
    }

    /// A turn with no checkpoint machinery attached must not pay for it: same shape,
    /// no `checkpoint/hit@1`, and an armed anchor for another session is inert.
    #[tokio::test]
    async fn a_turn_without_a_watch_is_unaffected_by_armed_checkpoints() {
        let s = session().await;
        let watch = Arc::new(CheckpointWatch::new());
        watch.arm(Checkpoint::armed(
            s.id(),
            EventId::new(),
            crate::ids::ActorId::new(),
        ));
        let engine = engine_for(script(&["fine"]));
        let out = engine.run_turn(&s, "ping").await.unwrap();

        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.events.len(), 8);
        assert_eq!(event_count(&out.events, "checkpoint/hit@1"), 0);
        assert!(!watch.is_waiting());
    }
}
