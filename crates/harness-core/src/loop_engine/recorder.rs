//! Per-turn event-recording family (§17.1 / §22.1).
//!
//! Moved out of `loop_engine.rs` verbatim (split plan stage 1); the
//! `§17.1` DAG parent-rule table in the crate module doc is the authority
//! these types implement.
use super::*;

/// The event identities of the current turn that §17.1 parents are chosen from.
/// Kept beside the recorder rather than on `AgentLoop`, which is `&self` and
/// shared by concurrent sessions.
#[derive(Debug, Default)]
pub(crate) struct TurnAnchors {
    pub(crate) user_msg: Option<EventId>,
    pub(crate) turn_start: Option<EventId>,
    pub(crate) step_start: Option<EventId>,
    pub(crate) request_header: Option<EventId>,
    pub(crate) assistant_msg: Option<EventId>,
    pub(crate) step_end: Option<EventId>,
    /// Which `tool/call@1` a `tool/result@1` answers, by call id (§17.1).
    pub(crate) tool_calls: HashMap<ToolCallId, EventId>,
    /// Fallback for an event the rule table has no anchor for yet: keeping the
    /// log connected beats leaving an orphan.
    pub(crate) last: Option<EventId>,
}

impl TurnAnchors {
    /// The §17.1 parent for one payload — the module-header table, in code.
    pub(crate) fn parent_for(&self, payload: &EventPayload) -> Option<EventId> {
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
pub(crate) struct TurnRecorder<'a> {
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
    pub(crate) fn new(session: &'a Session, updates: TurnPublisher) -> Self {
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
    pub(crate) fn with_checkpoint_context(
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
    pub(crate) async fn emit(
        &mut self,
        payload: EventPayload,
    ) -> Result<Option<SessionEvent>, LoopError> {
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
    pub(crate) async fn record_changes(
        &mut self,
        outcome: &InvokeOutcome,
    ) -> Result<(), LoopError> {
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

    pub(crate) async fn publish(&self, update: TurnUpdate) {
        self.updates.publish(update).await;
    }

    pub(crate) fn into_events(self) -> Vec<SessionEvent> {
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
pub(crate) async fn drain_halt(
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
pub(crate) struct TurnPublisher {
    tx: Option<mpsc::Sender<TurnUpdate>>,
}

impl TurnPublisher {
    pub(crate) fn silent() -> Self {
        Self { tx: None }
    }

    pub(crate) fn live(tx: mpsc::Sender<TurnUpdate>) -> Self {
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
