//! Session handle: durable event log + derived chat history (§5.1, §5.4, §17).
//!
//! `Session` is a thin, cheap-to-share front on a [`SessionPersistence`]
//! backend. It owns three things the backend does not:
//!
//!   * the in-process identity of the session (id + scope);
//!   * the concurrency gate — one turn at a time per session, anything else
//!     gets [`CoreError::Busy`] (§24.2 code 1007);
//!   * the live event fan-out (`subscribe`), which mirrors appends to any
//!     number of in-process listeners (§22 hooks, §24 `event/subscribe`).
//!
//! seq / ts are assigned by the backend inside its write transaction, so no
//! counter lives here that two tasks could race.
//!
//! History derivation reads through the backend's projection cache and folds
//! only the events past the watermark (§5.4 "投影缓存"). The result is provably
//! identical to a full replay: the fold is a per-event append, and the one
//! event kind that rewrites earlier output (`compaction/apply@1`) forces the
//! full-replay path instead of an incremental one.

pub mod manager;

use std::sync::Arc;

use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::chat::{context_hash, ChatMessage};
use crate::context::{estimate_history_tokens, UsageTracker};
use crate::error::{CoreError, Result};
use crate::event::payload::{
    AssistantMessagePayload, CompactionApplyPayload, EventPayload, IntentVersionRef,
    ToolResultPayload, UserMessagePayload,
};
use crate::event::SessionEvent;
use crate::event_bus::EventBus;
use crate::ids::{ContentRef, EventId, ScopeId, SessionId, TaskId};
use crate::persist::{EventDraft, Projection, SessionPersistence, SessionStatus};

/// A session bound to a persistence backend.
pub struct Session {
    id: SessionId,
    scope: ScopeId,
    store: Arc<dyn SessionPersistence>,
    compaction: Option<Arc<dyn CompactionResolver>>,
    /// Held for the duration of one turn; a failed `try_lock` is the BUSY
    /// signal (§24.2 1007) rather than a queue.
    turn_lock: tokio::sync::Mutex<()>,
    /// Token of the turn that currently holds the slot, so another task — or
    /// the CLI's `session cancel` — can ask it to stop (§22 cancel edge).
    active_cancel: std::sync::Mutex<Option<CancellationToken>>,
    /// Live fan-out channel, decoupled from the durable log (§5.1). Shared
    /// across sessions by the [`SessionManager`](manager::SessionManager) so a
    /// server has a single broadcast point; a standalone session owns one.
    bus: Arc<EventBus>,
    /// Session-level attribution context (§14.1 / §14.2): the task and intent
    /// version an event belongs to when the caller does not name one. Kept on
    /// the handle rather than on `TurnOptions` because the manager caches
    /// `Arc<Session>`, so every connection to a session shares one context.
    attribution: std::sync::Mutex<Option<(Option<TaskId>, Option<IntentVersionRef>)>>,
}

impl Session {
    /// Bind `id` / `scope` to `store`, registering the session if new.
    pub async fn open(
        store: Arc<dyn SessionPersistence>,
        id: SessionId,
        scope: ScopeId,
    ) -> Result<Self> {
        store.ensure_session(id, scope.clone()).await?;
        Ok(Self {
            id,
            scope,
            store,
            compaction: None,
            turn_lock: tokio::sync::Mutex::new(()),
            active_cancel: std::sync::Mutex::new(None),
            bus: Arc::new(EventBus::with_default_capacity()),
            attribution: std::sync::Mutex::new(None),
        })
    }

    /// Open a session that publishes onto a shared [`EventBus`] (§5.1) instead
    /// of a private channel, so several sessions fan out through one bus.
    pub async fn open_with_bus(
        store: Arc<dyn SessionPersistence>,
        id: SessionId,
        scope: ScopeId,
        bus: Arc<EventBus>,
    ) -> Result<Self> {
        store.ensure_session(id, scope.clone()).await?;
        Ok(Self {
            id,
            scope,
            store,
            compaction: None,
            turn_lock: tokio::sync::Mutex::new(()),
            active_cancel: std::sync::Mutex::new(None),
            bus,
            attribution: std::sync::Mutex::new(None),
        })
    }

    /// Open a session behind an `Arc`, which is what
    /// [`AgentLoop::start_turn`](crate::loop_engine::AgentLoop::start_turn)
    /// takes.
    pub async fn shared(
        store: Arc<dyn SessionPersistence>,
        id: SessionId,
        scope: ScopeId,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self::open(store, id, scope).await?))
    }

    /// Attach the spill-store-backed summary resolver (§12). Without it a
    /// `compaction/apply@1` cannot be replayed and the range stays expanded.
    pub fn with_compaction_resolver(mut self, resolver: Arc<dyn CompactionResolver>) -> Self {
        self.compaction = Some(resolver);
        self
    }

    pub fn id(&self) -> SessionId {
        self.id
    }

    /// Alias kept for M1 call sites.
    pub fn session_id(&self) -> SessionId {
        self.id
    }

    pub fn scope(&self) -> ScopeId {
        self.scope.clone()
    }

    pub fn store(&self) -> &Arc<dyn SessionPersistence> {
        &self.store
    }

    /// Where the events actually go, for the CLI header line.
    pub fn location(&self) -> String {
        self.store.location()
    }

    /// Append one event; the backend assigns seq / ts.
    pub async fn append(&self, payload: EventPayload) -> Result<SessionEvent> {
        self.append_draft(payload, &EventDraft::default()).await
    }

    /// Append with the §17.1 envelope fields the caller wants stated (DAG
    /// parent, branch, task, intent version). Anything the draft leaves unset
    /// falls back to the session's
    /// [`attribution`](Session::set_attribution) slot; the draft always wins.
    pub async fn append_draft(
        &self,
        payload: EventPayload,
        draft: &EventDraft,
    ) -> Result<SessionEvent> {
        let effective = draft.or(&self.attribution_draft());
        let ev = self
            .store
            .append(self.id, &self.scope, payload, &effective)
            .await?;
        // A bus with no receivers drops the event without affecting the log.
        self.bus.publish(Arc::new(ev.clone()));
        Ok(ev)
    }

    /// Resolve an event identity to its `seq` (§14.3 `at_event_id`, §32, §34).
    pub async fn resolve_event(&self, event: EventId) -> Result<Option<u64>> {
        self.store.resolve_event(self.id, event).await
    }

    /// Record the task / intent version that later appends belong to (§14.1,
    /// §14.2). `None` components are left as they were, so a caller that only
    /// knows the intent does not erase the task.
    pub fn set_attribution(
        &self,
        task: Option<TaskId>,
        intent: Option<IntentVersionRef>,
    ) -> (Option<TaskId>, Option<IntentVersionRef>) {
        let mut slot = self.attribution.lock().unwrap_or_else(|e| e.into_inner());
        let next = (
            task.or_else(|| slot.as_ref().and_then(|s| s.0)),
            intent.or_else(|| slot.as_ref().and_then(|s| s.1)),
        );
        *slot = Some(next);
        next
    }

    /// Current session-level attribution context.
    pub fn attribution(&self) -> Option<(Option<TaskId>, Option<IntentVersionRef>)> {
        *self.attribution.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The slot expressed as a draft, for [`Session::append_draft`].
    fn attribution_draft(&self) -> EventDraft {
        match self.attribution() {
            Some((task_id, intent)) => EventDraft {
                task_id,
                intent,
                ..Default::default()
            },
            None => EventDraft::default(),
        }
    }

    /// Every persisted event, oldest first.
    pub async fn read_all(&self) -> Result<Vec<SessionEvent>> {
        self.store.read(self.id, 0, None).await
    }

    /// Events with `seq > after_seq`.
    pub async fn read_after(&self, after_seq: u64) -> Result<Vec<SessionEvent>> {
        self.store.read(self.id, after_seq, None).await
    }

    pub async fn latest_seq(&self) -> Result<u64> {
        self.store.latest_seq(self.id).await
    }

    /// The live event bus this session publishes onto (§5.1, §22, §24).
    pub fn event_bus(&self) -> &Arc<EventBus> {
        &self.bus
    }

    /// Live feed of events appended through this handle, delegated to the
    /// shared [`EventBus`].
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<SessionEvent>> {
        self.bus.subscribe()
    }

    /// Claim the right to run a turn, or `None` if one is already running.
    pub fn try_begin_turn(&self) -> Option<TurnGuard<'_>> {
        self.turn_lock.try_lock().ok().map(|guard| TurnGuard {
            _guard: guard,
            session: self,
        })
    }

    /// Same as [`Session::try_begin_turn`] but reports
    /// [`CoreError::Busy`] instead of `None`.
    pub async fn begin_turn(&self) -> Result<TurnGuard<'_>> {
        self.turn_lock
            .try_lock()
            .map(|guard| TurnGuard {
                _guard: guard,
                session: self,
            })
            .map_err(|_| CoreError::Busy)
    }

    /// Publish the cancellation token of the turn that just claimed the slot.
    /// [`Session::cancel`] uses it; the slot clears itself when the turn's
    /// [`TurnGuard`] drops, so a failed turn cannot leave a stale token behind.
    pub fn attach_cancel(&self, token: &CancellationToken) {
        *self.cancel_slot() = Some(token.clone());
    }

    /// Ask the in-flight turn to stop at its next await point (§7-2).
    /// Returns `true` only when a turn was actually running here — cancelling
    /// an idle session is a no-op the caller can ignore.
    pub fn cancel(&self) -> bool {
        match self.cancel_slot().clone() {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }

    /// Whether a turn currently holds this session's slot.
    pub fn is_turn_active(&self) -> bool {
        self.turn_lock.try_lock().is_err()
    }

    fn cancel_slot(&self) -> std::sync::MutexGuard<'_, Option<CancellationToken>> {
        self.active_cancel.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub async fn set_status(&self, status: SessionStatus) -> Result<()> {
        self.store.set_status(self.id, status).await
    }

    /// Session row: status plus cumulative token usage (§12).
    pub async fn meta(&self) -> Result<Option<crate::persist::SessionMeta>> {
        self.store.meta(self.id).await
    }

    /// Export the session's events as JSONL frames (§17.1 codec; a debug /
    /// migration format — the backend is the source of truth).
    pub async fn export_jsonl(&self) -> Result<Vec<u8>> {
        self.store.export_jsonl(self.id).await
    }

    /// Derive the LLM-facing history (§5.1: the log is the truth, the history
    /// is a view). Reads the cached projection and folds only the tail when the
    /// watermark is usable; otherwise replays from seq 0 and refreshes the
    /// cache.
    pub async fn derive_history(&self) -> Result<Vec<ChatMessage>> {
        let latest = self.store.latest_seq(self.id).await?;
        let cached = self.store.projection(self.id).await?;
        let watermark = cached.as_ref().map(|p| p.up_to_seq).unwrap_or(0);
        let cache_usable = cached
            .as_ref()
            .map(|p| p.up_to_seq <= latest)
            .unwrap_or(true);

        if !cache_usable {
            return self.rebuild_projection().await;
        }

        let tail = self.store.read(self.id, watermark, None).await?;
        // A compaction sitting past the watermark has not been folded in yet,
        // and applying it needs per-message provenance an incremental fold
        // cannot carry — so it takes the full-replay path.
        if tail
            .iter()
            .any(|ev| matches!(ev.payload, EventPayload::CompactionApply(_)))
        {
            return self.rebuild_projection().await;
        }

        let mut history = cached.map(|p| p.messages).unwrap_or_default();
        fold_into_history(&mut history, &tail);

        if watermark != latest {
            let projection = Projection::of(latest, history.clone());
            self.store.save_projection(self.id, &projection).await?;
        }
        Ok(history)
    }

    /// Full replay from seq 0, refreshing the cache. Also the recovery entry
    /// point after a projection has been invalidated (§15.2 step 2).
    pub async fn rebuild_projection(&self) -> Result<Vec<ChatMessage>> {
        Ok(self.derive_history_provenance().await?.0)
    }

    /// The derived history plus the seq of the event that produced each message.
    ///
    /// §17.3 records a compaction as an event-seq range while a compactor works
    /// on message positions, so the loop needs this mapping to write the event.
    /// Always a cold replay — provenance is not something a cached fold keeps.
    pub async fn derive_history_provenance(&self) -> Result<(Vec<ChatMessage>, Vec<u64>)> {
        let events = self.store.read(self.id, 0, None).await?;
        let (history, seqs) = events_to_history_provenance(&events, self.compaction.as_deref());
        let latest = events.last().map(|e| e.seq).unwrap_or(0);
        let projection = Projection::of(latest, history.clone());
        self.store.save_projection(self.id, &projection).await?;
        Ok((history, seqs))
    }

    /// Add this turn's tokens to the session's cumulative counters (§12). The
    /// numbers land in `session_meta`, not in the event stream: usage is storage
    /// bookkeeping, and a replay recomputes it from the request events.
    pub async fn record_usage(&self, usage: &UsageTracker) -> Result<()> {
        if usage.total() == 0 {
            return Ok(());
        }
        self.store
            .record_usage(self.id, usage.input_tokens, usage.output_tokens)
            .await
    }

    /// Replay an event stream exactly as a cold reader would (§19 snapshot
    /// consistency: this output is what the cache must match).
    pub fn replay(&self, events: &[SessionEvent]) -> Vec<ChatMessage> {
        events_to_history_with(events, self.compaction.as_deref())
    }
}

/// RAII guard for the per-session turn slot; dropping it admits the next turn
/// and forgets that turn's cancellation token.
pub struct TurnGuard<'a> {
    _guard: tokio::sync::MutexGuard<'a, ()>,
    session: &'a Session,
}

impl Drop for TurnGuard<'_> {
    fn drop(&mut self) {
        *self.session.cancel_slot() = None;
    }
}

/// Turns the summary reference of a `compaction/apply@1` back into the message
/// that replaced the folded range.
///
/// The body lives outside the log (§12 spill), so a replay needs whoever owns
/// the spill store to hand it back. `harness-context` implements this on its
/// `SpillStore`; without a resolver the fold leaves the range expanded, which
/// is correct but over budget.
pub trait CompactionResolver: Send + Sync {
    fn resolve(&self, reference: &ContentRef) -> Option<ChatMessage>;
}

/// Fold events into an existing history, appending what they imply.
///
/// Append-only on purpose: `fold(fold(∅, e₁..eₙ), eₙ₊₁..)` equals
/// `fold(∅, e₁..eₙ₊₁)`, which is what lets a cached projection and a cold
/// replay agree. `compaction/apply@1` is skipped here — it rewrites earlier
/// output, so [`Session::derive_history`] routes it through the full-replay
/// path instead.
pub fn fold_into_history(history: &mut Vec<ChatMessage>, events: &[SessionEvent]) {
    for ev in events {
        if let Some(m) = message_from(ev) {
            history.push(m);
        }
    }
}

/// The single message an event contributes to the derived history, if any.
fn message_from(ev: &SessionEvent) -> Option<ChatMessage> {
    match &ev.payload {
        EventPayload::UserMessage(UserMessagePayload { content, .. }) => {
            if content.is_empty() {
                return None;
            }
            Some(ChatMessage {
                role: crate::chat::Role::User,
                content: content.clone(),
                tool_calls: Vec::new(),
                tool_call_id: None,
            })
        }
        EventPayload::AssistantMessage(AssistantMessagePayload {
            content,
            tool_calls,
            ..
        }) => {
            if content.is_empty() && tool_calls.is_empty() {
                return None;
            }
            Some(ChatMessage {
                role: crate::chat::Role::Assistant,
                content: content.clone(),
                tool_calls: tool_calls.clone(),
                tool_call_id: None,
            })
        }
        EventPayload::ToolResult(ToolResultPayload {
            tool_call_id,
            output,
            ..
        }) => Some(ChatMessage {
            role: crate::chat::Role::Tool,
            content: output.clone(),
            tool_calls: Vec::new(),
            tool_call_id: Some(*tool_call_id),
        }),
        _ => None,
    }
}

/// Convert a linear event stream into the LLM-facing message list, with no
/// spill store available to resolve compaction summaries.
pub fn events_to_history(events: &[SessionEvent]) -> Vec<ChatMessage> {
    events_to_history_with(events, None)
}

/// Full replay: fold every event and apply each `compaction/apply@1` to the
/// messages its range covers.
///
/// Provenance is tracked alongside the fold so a range maps back to the exact
/// messages the folded events produced; the summary is inserted where the
/// first replaced message sat, keeping user / assistant order intact.
pub fn events_to_history_with(
    events: &[SessionEvent],
    resolver: Option<&dyn CompactionResolver>,
) -> Vec<ChatMessage> {
    events_to_history_provenance(events, resolver).0
}

/// Same fold, but also reporting which event produced each message.
///
/// A compactor works on message positions while §17.3 `compaction/apply@1`
/// records an event-seq range, so writing the event needs this mapping (§12).
/// The summary a compaction inserts is attributed to the applying event.
pub fn events_to_history_provenance(
    events: &[SessionEvent],
    resolver: Option<&dyn CompactionResolver>,
) -> (Vec<ChatMessage>, Vec<u64>) {
    let mut history: Vec<ChatMessage> = Vec::new();
    let mut origin: Vec<u64> = Vec::new();
    for ev in events {
        match &ev.payload {
            EventPayload::CompactionApply(p) => {
                apply_compaction(&mut history, &mut origin, ev.seq, p, resolver)
            }
            _ => {
                if let Some(m) = message_from(ev) {
                    history.push(m);
                    origin.push(ev.seq);
                }
            }
        }
    }
    (history, origin)
}

fn apply_compaction(
    history: &mut Vec<ChatMessage>,
    origin: &mut Vec<u64>,
    apply_seq: u64,
    plan: &CompactionApplyPayload,
    resolver: Option<&dyn CompactionResolver>,
) {
    let (from, to) = plan.range;
    let hits: Vec<usize> = origin
        .iter()
        .enumerate()
        .filter(|(_, s)| **s >= from && **s <= to)
        .map(|(i, _)| i)
        .collect();
    if hits.is_empty() {
        return;
    }
    let Some(summary) = resolver.and_then(|r| r.resolve(&plan.summary_ref)) else {
        tracing::warn!(
            seq = apply_seq,
            compaction = %plan.compaction_id,
            "compaction summary reference unresolved; derived history left expanded"
        );
        return;
    };
    let at = hits[0];
    let replaced: std::collections::HashSet<usize> = hits.into_iter().collect();
    let mut next: Vec<ChatMessage> = Vec::with_capacity(history.len() - replaced.len() + 1);
    let mut next_origin: Vec<u64> = Vec::with_capacity(history.len() - replaced.len() + 1);
    let mut inserted = false;
    for i in 0..history.len() {
        if replaced.contains(&i) {
            // The summary takes the slot of the first replaced message so the
            // collapsed prefix stays at the front.
            if !inserted {
                next.push(summary.clone());
                next_origin.push(apply_seq.max(at as u64));
                inserted = true;
            }
            continue;
        }
        next.push(history[i].clone());
        next_origin.push(origin[i]);
    }
    if !inserted {
        next.push(summary);
        next_origin.push(apply_seq);
    }
    *history = next;
    *origin = next_origin;
}

/// Token count of a derived history, matching what `request/context@1`
/// records so a cached projection and a fresh replay agree (§12).
pub fn history_tokens(history: &[ChatMessage]) -> u32 {
    estimate_history_tokens(history)
}

/// Fingerprint of a derived history (§15.2 step 2 watermark check).
pub fn history_hash(history: &[ChatMessage]) -> String {
    context_hash(history)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::payload::{
        Content, FinishReason, ToolCallRef, ToolResultStatus, TurnCause, TurnEndPayload,
        TurnStartPayload, TurnStatus,
    };
    use crate::event::EventBuilder;
    use crate::ids::{AgentId, MessageId, ToolCallId, TurnId};
    use serde_json::json;

    fn user_text(sid: SessionId, seq: u64, text: &str) -> SessionEvent {
        EventBuilder::new(seq, 1_700_000_000_000 + seq as i64, sid).build(
            EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(text),
                attachments: Vec::new(),
            }),
        )
    }

    async fn session() -> Session {
        Session::open(
            Arc::new(crate::persist::InMemoryPersistence::new()),
            SessionId::new(),
            ScopeId::default_local(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn append_returns_dense_seq_and_is_readable() {
        let s = session().await;
        let ev = s
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text("hi"),
                attachments: Vec::new(),
            }))
            .await
            .unwrap();
        assert_eq!(ev.seq, 1);
        let back = s.read_all().await.unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0], ev);
        assert_eq!(s.latest_seq().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn appended_events_reach_subscribers() {
        let s = session().await;
        let mut rx = s.subscribe();
        s.append(EventPayload::TurnStart(TurnStartPayload {
            turn_id: TurnId::new(),
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: None,
        }))
        .await
        .unwrap();
        let got = rx.recv().await.unwrap();
        assert!(matches!(got.payload, EventPayload::TurnStart(_)));
    }

    #[tokio::test]
    async fn only_one_turn_at_a_time() {
        let s = session().await;
        let guard = s.try_begin_turn().expect("first claim wins");
        assert!(s.try_begin_turn().is_none());
        assert!(matches!(s.begin_turn().await, Err(CoreError::Busy)));
        drop(guard);
        assert!(s.try_begin_turn().is_some());
    }

    #[tokio::test]
    async fn cached_projection_equals_full_replay() {
        let s = session().await;
        for i in 0..5u64 {
            s.append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(format!("q{i}")),
                attachments: Vec::new(),
            }))
            .await
            .unwrap();
            // Read mid-stream so the incremental path is the one being fed.
            if i == 2 {
                s.derive_history().await.unwrap();
            }
        }
        let incremental = s.derive_history().await.unwrap();
        let full = s.rebuild_projection().await.unwrap();
        assert_eq!(incremental, full);
        assert_eq!(incremental.len(), 5);
        assert_eq!(
            history_hash(&incremental),
            s.store()
                .projection(s.id())
                .await
                .unwrap()
                .unwrap()
                .context_hash
        );
    }

    #[tokio::test]
    async fn seq_keeps_climbing_across_turns() {
        let s = session().await;
        for _ in 0..3 {
            s.append(EventPayload::TurnStart(TurnStartPayload {
                turn_id: TurnId::new(),
                agent_id: AgentId::new(),
                cause: TurnCause::UserInput,
                input: None,
            }))
            .await
            .unwrap();
        }
        assert_eq!(s.latest_seq().await.unwrap(), 3);
        assert_eq!(s.read_all().await.unwrap().len(), 3);
    }

    struct FixedSummary(ChatMessage);
    impl CompactionResolver for FixedSummary {
        fn resolve(&self, _reference: &ContentRef) -> Option<ChatMessage> {
            Some(self.0.clone())
        }
    }

    #[test]
    fn events_to_history_preserves_user_assistant_tool_order() {
        let sid = SessionId::new();
        let tcid = ToolCallId::new();
        let mut evs = Vec::new();
        evs.push(user_text(sid, 1, "read README"));
        evs.push(EventBuilder::new(2, 1_700_000_000_002, sid).build(
            EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: MessageId::new(),
                content: Content::Empty,
                finish_reason: FinishReason::ToolCalls,
                tool_calls: vec![ToolCallRef {
                    tool_call_id: tcid,
                    name: "fs.read".into(),
                    arguments: json!({"path": "README.md"}),
                }],
            }),
        ));
        evs.push(
            EventBuilder::new(3, 1_700_000_000_003, sid).build(EventPayload::ToolResult(
                ToolResultPayload {
                    tool_call_id: tcid,
                    status: ToolResultStatus::Ok,
                    output: Content::text("hello"),
                    truncated: false,
                    duration_ms: 1,
                    error: None,
                },
            )),
        );
        let hist = events_to_history(&evs);
        assert_eq!(hist.len(), 3);
        assert_eq!(hist[0].role, crate::chat::Role::User);
        assert_eq!(hist[1].role, crate::chat::Role::Assistant);
        assert_eq!(hist[1].tool_calls.len(), 1);
        assert_eq!(hist[2].role, crate::chat::Role::Tool);
        assert_eq!(hist[2].tool_call_id, Some(tcid));
    }

    #[test]
    fn compaction_apply_replaces_the_folded_range() {
        let sid = SessionId::new();
        let mut evs = vec![
            user_text(sid, 1, "first"),
            user_text(sid, 2, "second"),
            user_text(sid, 3, "third"),
        ];
        // No resolver: the range stays expanded rather than being guessed at.
        let plan = EventBuilder::new(4, 10, sid).build(EventPayload::CompactionApply(
            CompactionApplyPayload {
                compaction_id: crate::ids::CompactionId::new("cmp_1"),
                strategy: crate::event::payload::CompactionStrategy::Basic,
                range: (1, 2),
                summary_ref: ContentRef::new("spill/1"),
                saved_tokens: 7,
            },
        ));
        let without = events_to_history_with(&[evs.clone(), vec![plan.clone()]].concat(), None);
        assert_eq!(without.len(), 3);

        evs.push(plan);
        let resolver = FixedSummary(ChatMessage::system("summary of 1-2"));
        let hist = events_to_history_with(&evs, Some(&resolver));
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[0].content.as_text(), Some("summary of 1-2"));
        assert_eq!(hist[1].content.as_text(), Some("third"));
    }

    #[tokio::test]
    async fn compaction_past_the_watermark_forces_a_replay() {
        let s = Session::open(
            Arc::new(crate::persist::InMemoryPersistence::new()),
            SessionId::new(),
            ScopeId::default_local(),
        )
        .await
        .unwrap()
        .with_compaction_resolver(Arc::new(FixedSummary(ChatMessage::system("s"))));
        for text in ["a", "b", "c"] {
            s.append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(text),
                attachments: Vec::new(),
            }))
            .await
            .unwrap();
        }
        // Prime the cache, then compact the first two events.
        assert_eq!(s.derive_history().await.unwrap().len(), 3);
        s.append(EventPayload::CompactionApply(CompactionApplyPayload {
            compaction_id: crate::ids::CompactionId::new("cmp_2"),
            strategy: crate::event::payload::CompactionStrategy::Basic,
            range: (1, 2),
            summary_ref: ContentRef::new("spill/2"),
            saved_tokens: 4,
        }))
        .await
        .unwrap();
        let hist = s.derive_history().await.unwrap();
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[0].content.as_text(), Some("s"));
        assert_eq!(hist[1].content.as_text(), Some("c"));
    }

    #[tokio::test]
    async fn turn_end_closes_the_log_and_status_moves() {
        let s = session().await;
        let turn_id = TurnId::new();
        s.append(EventPayload::TurnStart(TurnStartPayload {
            turn_id,
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: None,
        }))
        .await
        .unwrap();
        s.append(EventPayload::TurnEnd(TurnEndPayload {
            turn_id,
            status: TurnStatus::Completed,
            steps: 1,
            error: None,
        }))
        .await
        .unwrap();
        s.set_status(SessionStatus::Idle).await.unwrap();
        assert_eq!(s.meta().await.unwrap().unwrap().status, SessionStatus::Idle);
    }
}
