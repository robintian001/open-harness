//! Session persistence contract (§5.4, §15, §17.1).
//!
//! The event log is the single source of truth (§5.1); everything else — the
//! chat history sent to the model, the token accounting, the session status —
//! is a derived view that a backend may cache. `harness-persist` implements
//! this trait on SQLite (the primary store); the in-memory backend defined
//! here doubles as the reference implementation and as the fixture other
//! crates test against, which keeps `harness-core` free of a dependency on
//! any concrete backend.
//!
//! Seq assignment lives in the backend, not in the caller: `append` takes a
//! bare payload and returns the event with `seq` / `ts` filled in inside one
//! atomic step (§17.1 requires `(session_id, seq)` to be dense and unique), so
//! concurrent writers cannot race an application-level counter.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::chat::ChatMessage;
use crate::checkpoint::CheckpointStore;
use crate::error::{CoreError, ErrorInfo, Result};
use crate::event::frame;
use crate::event::payload::{
    AssistantAttemptPayload, AttemptStatus, Content, EventPayload, IntentVersionRef,
    TurnEndPayload, TurnStatus,
};
use crate::event::{EventBuilder, SessionEvent};
use crate::ids::{BranchId, EventId, MessageId, ScopeId, SessionId, TaskId};

/// Envelope fields a caller asks the backend to attach to one event (§17.1).
///
/// The backend owns `seq` / `ts` and mints the `event_id` when the draft does not
/// name one, so the DAG / attribution fields are the only part a caller can
/// state. An all-`None` draft is what every plain `append` used to mean, so the
/// default keeps the old behaviour exactly.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventDraft {
    /// Use this identity rather than minting a new one. Only the JSONL import
    /// path needs it: renumbering `seq` there must not orphan the children that
    /// already point at a source `parent_event_id`.
    pub event_id: Option<EventId>,
    /// DAG parent (§17.1): retries and parallel sub-events share one parent.
    pub parent: Option<EventId>,
    /// Branch to file the event under; `None` means `main`.
    pub branch: Option<BranchId>,
    /// Owning task (§14.2), required by orchestration / gate / replay events.
    pub task_id: Option<TaskId>,
    /// Owning intent version (§14.1), read directly by attribution lookups.
    pub intent: Option<IntentVersionRef>,
}

impl EventDraft {
    /// The §17.1 parent link only.
    pub fn with_parent(parent: EventId) -> Self {
        Self {
            parent: Some(parent),
            ..Default::default()
        }
    }

    /// A draft that keeps a decoded event's own envelope fields (§17.1 export /
    /// import round trip).
    pub fn from_event(ev: &SessionEvent) -> Self {
        Self {
            event_id: ev.event_id,
            parent: ev.parent_event_id,
            branch: (ev.branch != BranchId::main()).then(|| ev.branch.clone()),
            task_id: ev.task_id,
            intent: ev.intent_version,
        }
    }

    /// Fill the fields `self` leaves unset from `fallback` (§14.2 session-level
    /// attribution context). Named values always win.
    pub fn or(&self, fallback: &EventDraft) -> Self {
        Self {
            event_id: self.event_id.or(fallback.event_id),
            parent: self.parent.or(fallback.parent),
            branch: self.branch.clone().or_else(|| fallback.branch.clone()),
            task_id: self.task_id.or(fallback.task_id),
            intent: self.intent.or(fallback.intent),
        }
    }
}

/// Milliseconds since the UNIX epoch. Backends call this when they assign the
/// envelope timestamp.
pub fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Lifecycle state recorded in `session_meta.status`.
///
/// `Interrupted` is only ever set by crash recovery (§15.2): a turn that was
/// in flight when the process died is closed out rather than replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Idle,
    Active,
    Interrupted,
}

impl SessionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            SessionStatus::Idle => "idle",
            SessionStatus::Active => "active",
            SessionStatus::Interrupted => "interrupted",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "idle" => Some(SessionStatus::Idle),
            "active" => Some(SessionStatus::Active),
            "interrupted" => Some(SessionStatus::Interrupted),
            _ => None,
        }
    }
}

/// One row of the session index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionMeta {
    pub session_id: SessionId,
    pub scope: ScopeId,
    pub created_at: i64,
    /// Highest seq durably flushed (§17.1 watermark for the projection cache).
    pub last_flush_seq: u64,
    pub status: SessionStatus,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

impl SessionMeta {
    pub fn new(session_id: SessionId, scope: ScopeId) -> Self {
        Self {
            session_id,
            scope,
            created_at: now_ms(),
            last_flush_seq: 0,
            status: SessionStatus::Idle,
            input_tokens: 0,
            output_tokens: 0,
        }
    }
}

/// Cached derived view of the event log (§5.4 "投影缓存").
///
/// `up_to_seq` is the watermark: the projection is exactly
/// `events_to_history(events with seq <= up_to_seq)`, so a reader can fold
/// only the tail and still reproduce a full replay bit for bit (§19 snapshot
/// consistency).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Projection {
    pub up_to_seq: u64,
    pub messages: Vec<ChatMessage>,
    pub token_count: u32,
    pub context_hash: String,
}

impl Projection {
    pub fn empty() -> Self {
        Self {
            up_to_seq: 0,
            messages: Vec::new(),
            token_count: 0,
            context_hash: crate::chat::context_hash(&[]),
        }
    }

    /// Build a projection from an already-derived history, computing the
    /// derived columns so callers cannot store a self-inconsistent row.
    pub fn of(up_to_seq: u64, messages: Vec<ChatMessage>) -> Self {
        let token_count = crate::context::estimate_history_tokens(&messages);
        let context_hash = crate::chat::context_hash(&messages);
        Self {
            up_to_seq,
            messages,
            token_count,
            context_hash,
        }
    }
}

/// Outcome of a crash-recovery pass (§15.2 steps 1-2-4).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Turns that had a `turn/start@1` but no `turn/end@1` and were closed.
    pub interrupted_turns: u64,
    /// Events removed because they sat behind the last committed turn.
    pub truncated_events: u64,
}

/// Durable event store for one or more sessions.
#[async_trait]
pub trait SessionPersistence: Send + Sync {
    /// Register a session if it does not exist yet; idempotent.
    async fn ensure_session(&self, session: SessionId, scope: ScopeId) -> Result<()>;

    /// Atomically allocate `seq`, persist the event and advance the session
    /// watermark. Returns the event as stored.
    async fn append(
        &self,
        session: SessionId,
        scope: &ScopeId,
        payload: EventPayload,
        draft: &EventDraft,
    ) -> Result<SessionEvent>;

    /// Which `seq` an event identity was stored at (§14.3 `at_event_id`, §32
    /// attribution, §34 replay all anchor by id). The default scans the log —
    /// correct on any backend; a store with an index over `event_id` should
    /// override it.
    async fn resolve_event(&self, session: SessionId, event: EventId) -> Result<Option<u64>> {
        Ok(self
            .read(session, 0, None)
            .await?
            .iter()
            .find(|ev| ev.event_id == Some(event))
            .map(|ev| ev.seq))
    }

    /// §P0-2: a cheap liveness probe backing `/readyz`. The default answers `Ok` for
    /// backends with no external dependency (the in-memory store); a durable store
    /// overrides it to prove its connection pool is reachable, so a wedged database
    /// surfaces as *not ready* rather than silently accepting turns it cannot persist.
    async fn ping(&self) -> Result<()> {
        Ok(())
    }

    /// The §14.3 checkpoint registry sharing this backend, so a server needs one
    /// store rather than two databases. `None` = this backend keeps no checkpoint
    /// table, and the caller falls back to a process-local registry (§22.1).
    fn checkpoint_store(&self) -> Option<Arc<dyn CheckpointStore>> {
        None
    }

    /// §18: the append-only audit channel sharing this backend. `None` = this
    /// store keeps no audit table, and the server records nothing (rather than
    /// failing the RPC), since a memory store is a test/embedder choice.
    fn audit_sink(&self) -> Option<Arc<dyn crate::audit::AuditSink>> {
        None
    }

    /// §18 / M7 C1: the read half of the audit channel (list a scope's rows,
    /// verify its hash chain). `None` = this backend keeps no durable audit table
    /// (a memory store is a test/embedder choice), so `audit/list` and
    /// `audit/verify` answer `available: false` rather than inventing a chain.
    fn audit_reader(&self) -> Option<Arc<dyn crate::audit::AuditReader>> {
        None
    }

    /// §32: the change-block table sharing this backend, so an attribution query can
    /// read persisted history without a second database. `None` = this store keeps no
    /// attribution rows, and the caller answers from the live index alone (a rebuild
    /// then reads the event log, which is the same fact source).
    fn attribution_store(&self) -> Option<Arc<dyn crate::attribution::AttributionStore>> {
        None
    }

    /// §33: the verification-run table sharing this backend, so a gate decision outlives
    /// the process that made it — which is what lets 1009 be answered from rows after a
    /// restart instead of only from a live ledger. `None` = this store keeps no run rows,
    /// and the caller adjudicates from what it has seen in-process.
    fn gate_store(&self) -> Option<Arc<dyn crate::gate::GateStore>> {
        None
    }

    /// §34 / §15.3: the replay-snapshot table sharing this backend. `None` = this store
    /// keeps no `replay_snapshots` rows, and the caller materializes every replay start
    /// point from the log — the §15.2 step 2 fallback, which is correct and merely slower.
    fn snapshot_store(&self) -> Option<Arc<dyn crate::replay::SnapshotStore>> {
        None
    }

    /// §34: the `replays` registry sharing this backend, so `replay/status` and
    /// `replay/promote` can find a branch created by an earlier request — possibly from an
    /// earlier process. `None` = records live only in this process.
    fn replay_store(&self) -> Option<Arc<dyn crate::replay::ReplayStore>> {
        None
    }

    /// §11 / M7 A3: the `update_manifests` queue sharing this backend, so an
    /// interrupted apply resumes from the pending set after a restart (§15.2). `None`
    /// = this store keeps no manifest rows, and the caller can only fetch-and-apply in
    /// one sitting (nothing survives to resume).
    fn update_store(&self) -> Option<Arc<dyn crate::update::UpdateManifestStore>> {
        None
    }

    /// §11 / M7 B4: the durable plugin-shipped skill set sharing this backend
    /// (migration V14). `skill/install` reads a plugin's rows from here to activate
    /// its skills, and a restart re-seeds the live registry from `list_all`. `None` =
    /// this store keeps no skill table, so plugin skills never survive a restart.
    fn skill_store(&self) -> Option<Arc<dyn crate::skill::SkillStore>> {
        None
    }

    /// Events with `seq > after_seq` in ascending order, capped at `limit`.
    async fn read(
        &self,
        session: SessionId,
        after_seq: u64,
        limit: Option<u64>,
    ) -> Result<Vec<SessionEvent>>;

    /// Highest persisted seq (0 for an empty or unknown session).
    async fn latest_seq(&self, session: SessionId) -> Result<u64>;

    async fn list_sessions(&self) -> Result<Vec<SessionMeta>>;

    /// §16: list the sessions a tenant may see. The default implementation
    /// filters [`SessionPersistence::list_sessions`] with the scope-tree rule,
    /// so every backend is tenant-aware for free; a store with large session
    /// counts can override it with a `WHERE` on the `scope` column to save the
    /// scan. `tree` mirrors `[auth].scope_tree` — `false` keeps exact match.
    async fn list_sessions_visible(&self, scope: &ScopeId, tree: bool) -> Result<Vec<SessionMeta>> {
        Ok(self
            .list_sessions()
            .await?
            .into_iter()
            .filter(|m| scope.can_access(&m.scope, tree))
            .collect())
    }
    async fn meta(&self, session: SessionId) -> Result<Option<SessionMeta>>;
    async fn set_status(&self, session: SessionId, status: SessionStatus) -> Result<()>;

    /// Add to the cumulative token counters (§12 usage accounting).
    async fn record_usage(&self, session: SessionId, input: u64, output: u64) -> Result<()>;

    async fn projection(&self, session: SessionId) -> Result<Option<Projection>>;
    async fn save_projection(&self, session: SessionId, projection: &Projection) -> Result<()>;

    /// §15.2 steps 1-2-4: close dangling turns, drop events past the last
    /// committed turn, and invalidate projections whose watermark no longer
    /// matches the log.
    async fn recover(&self) -> Result<RecoveryReport>;

    /// Serialize a session's events with the §17.1 JSONL frame codec. This is
    /// an exchange format for debugging and migration, not the primary store.
    async fn export_jsonl(&self, session: SessionId) -> Result<Vec<u8>>;

    /// Human-readable storage description for CLI / log output.
    fn location(&self) -> String {
        "session store".to_string()
    }
}

/// Reference `SessionPersistence` on plain HashMaps.
///
/// Not intended for production use — it has no crash semantics beyond atomic
/// per-call mutation — but it enforces the same seq / watermark invariants, so
/// backend tests and unit tests in other crates can assert against one shape.
/// `harness-persist` re-exports it as `harness_persist::memory::InMemoryPersistence`.
#[derive(Debug, Default)]
pub struct InMemoryPersistence {
    inner: Mutex<MemoryInner>,
    /// §32: the reference store shares the event store's lifetime, so a session built
    /// on the memory backend gets an attribution index that is as durable (and as
    /// ephemeral) as its log.
    attribution: Arc<crate::attribution::InMemoryAttributionStore>,
    /// §33: same arrangement for the gate rows — the reference store owns a run table
    /// with the same lifetime as its log, so an embedder on memory keeps the §33
    /// behaviour instead of losing the durable half of it.
    gates: Arc<crate::gate::InMemoryGateStore>,
    /// §34 / §15.3: the snapshot and replay registries, on the same lifetime rule.
    snapshots: Arc<crate::replay::InMemorySnapshotStore>,
    replays: Arc<crate::replay::InMemoryReplayStore>,
    /// §11 / M7 A3: the pending-manifest queue, on the same lifetime rule.
    manifests: Arc<crate::update::InMemoryUpdateStore>,
    /// §11 / M7 B4: the plugin-shipped skill table, on the same lifetime rule.
    skills: Arc<crate::skill::InMemorySkillStore>,
}

#[derive(Debug, Default)]
struct MemoryInner {
    sessions: Vec<SessionMeta>,
    events: HashMap<SessionId, Vec<SessionEvent>>,
    projections: HashMap<SessionId, Projection>,
}

impl InMemoryPersistence {
    pub fn new() -> Self {
        Self::default()
    }

    /// The §32 change-block table behind this store, for test assertions.
    pub fn attribution_rows(&self) -> Arc<crate::attribution::InMemoryAttributionStore> {
        self.attribution.clone()
    }

    /// The §33 verification-run table behind this store, for test assertions.
    pub fn gate_rows(&self) -> Arc<crate::gate::InMemoryGateStore> {
        self.gates.clone()
    }

    /// The §15.3 snapshot table behind this store, for test assertions.
    pub fn snapshot_rows(&self) -> Arc<crate::replay::InMemorySnapshotStore> {
        self.snapshots.clone()
    }

    /// The §34 replay registry behind this store, for test assertions.
    pub fn replay_rows(&self) -> Arc<crate::replay::InMemoryReplayStore> {
        self.replays.clone()
    }

    /// The §11 pending-manifest queue behind this store, for test assertions.
    pub fn manifest_rows(&self) -> Arc<crate::update::InMemoryUpdateStore> {
        self.manifests.clone()
    }

    /// The §11 / M7 B4 plugin-shipped skill table behind this store, for test assertions.
    pub fn skill_rows(&self) -> Arc<crate::skill::InMemorySkillStore> {
        self.skills.clone()
    }

    /// Total events persisted across all sessions (test assertion helper).
    pub fn event_count(&self) -> usize {
        self.guard().events.values().map(|v| v.len()).sum()
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, MemoryInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn with_inner<T>(&self, f: impl FnOnce(&mut MemoryInner) -> Result<T>) -> Result<T> {
        f(&mut self.guard())
    }

    fn find_meta_mut(inner: &mut MemoryInner, session: SessionId) -> Result<&mut SessionMeta> {
        inner
            .sessions
            .iter_mut()
            .find(|m| m.session_id == session)
            .ok_or_else(|| CoreError::SessionNotFound(session.to_string()))
    }
}

#[async_trait]
impl SessionPersistence for InMemoryPersistence {
    async fn ensure_session(&self, session: SessionId, scope: ScopeId) -> Result<()> {
        self.with_inner(|inner| {
            if !inner.sessions.iter().any(|m| m.session_id == session) {
                inner.sessions.push(SessionMeta::new(session, scope));
            }
            Ok(())
        })
    }

    async fn append(
        &self,
        session: SessionId,
        scope: &ScopeId,
        payload: EventPayload,
        draft: &EventDraft,
    ) -> Result<SessionEvent> {
        self.with_inner(|inner| {
            if !inner.sessions.iter().any(|m| m.session_id == session) {
                inner
                    .sessions
                    .push(SessionMeta::new(session, scope.clone()));
            }
            let seq = inner
                .events
                .get(&session)
                .and_then(|v| v.last())
                .map(|e| e.seq + 1)
                .unwrap_or(1);
            let mut builder = EventBuilder::new(seq, now_ms(), session).scope(scope.clone());
            // Same rule as the SQLite backend: the draft names an identity only
            // when it is carrying a decoded event through; otherwise the store
            // mints one, because an id-less event cannot be a DAG parent (§17.1).
            builder = builder.event_id(draft.event_id.unwrap_or_default());
            if let Some(p) = draft.parent {
                builder = builder.parent(p);
            }
            if let Some(b) = &draft.branch {
                builder = builder.branch(b.clone());
            }
            if let Some(t) = draft.task_id {
                builder = builder.task(t);
            }
            if let Some((id, v)) = draft.intent {
                builder = builder.intent(id, v);
            }
            let ev = builder.build(payload);
            inner.events.entry(session).or_default().push(ev.clone());
            Self::find_meta_mut(inner, session)?.last_flush_seq = seq;
            Ok(ev)
        })
    }

    async fn read(
        &self,
        session: SessionId,
        after_seq: u64,
        limit: Option<u64>,
    ) -> Result<Vec<SessionEvent>> {
        self.with_inner(|inner| {
            let empty = Vec::new();
            let all = inner.events.get(&session).unwrap_or(&empty);
            let mut out: Vec<SessionEvent> =
                all.iter().filter(|e| e.seq > after_seq).cloned().collect();
            if let Some(n) = limit {
                out.truncate(n as usize);
            }
            Ok(out)
        })
    }

    async fn latest_seq(&self, session: SessionId) -> Result<u64> {
        self.with_inner(|inner| {
            Ok(inner
                .events
                .get(&session)
                .and_then(|v| v.last())
                .map(|e| e.seq)
                .unwrap_or(0))
        })
    }

    async fn list_sessions(&self) -> Result<Vec<SessionMeta>> {
        self.with_inner(|inner| {
            let mut out = inner.sessions.clone();
            out.sort_by_key(|m| m.created_at);
            Ok(out)
        })
    }

    async fn meta(&self, session: SessionId) -> Result<Option<SessionMeta>> {
        self.with_inner(|inner| {
            Ok(inner
                .sessions
                .iter()
                .find(|m| m.session_id == session)
                .cloned())
        })
    }

    async fn set_status(&self, session: SessionId, status: SessionStatus) -> Result<()> {
        self.with_inner(|inner| {
            Self::find_meta_mut(inner, session)?.status = status;
            Ok(())
        })
    }

    async fn record_usage(&self, session: SessionId, input: u64, output: u64) -> Result<()> {
        self.with_inner(|inner| {
            let meta = Self::find_meta_mut(inner, session)?;
            meta.input_tokens += input;
            meta.output_tokens += output;
            Ok(())
        })
    }

    async fn projection(&self, session: SessionId) -> Result<Option<Projection>> {
        self.with_inner(|inner| Ok(inner.projections.get(&session).cloned()))
    }

    async fn save_projection(&self, session: SessionId, projection: &Projection) -> Result<()> {
        self.with_inner(|inner| {
            inner.projections.insert(session, projection.clone());
            Ok(())
        })
    }

    async fn recover(&self) -> Result<RecoveryReport> {
        // An in-memory store cannot outlive the process, so there is no torn
        // state to repair; the method keeps the contract uniform and lets
        // `find_dangling_turns` be exercised without a disk backend.
        Ok(RecoveryReport::default())
    }

    async fn export_jsonl(&self, session: SessionId) -> Result<Vec<u8>> {
        let events = self.read(session, 0, None).await?;
        let mut buf = Vec::new();
        for ev in &events {
            buf.extend(frame::encode_line(ev).map_err(CoreError::Frame)?);
        }
        Ok(buf)
    }

    fn location(&self) -> String {
        "in-memory".to_string()
    }

    fn attribution_store(&self) -> Option<Arc<dyn crate::attribution::AttributionStore>> {
        Some(self.attribution.clone())
    }

    fn gate_store(&self) -> Option<Arc<dyn crate::gate::GateStore>> {
        Some(self.gates.clone())
    }

    fn snapshot_store(&self) -> Option<Arc<dyn crate::replay::SnapshotStore>> {
        Some(self.snapshots.clone())
    }

    fn replay_store(&self) -> Option<Arc<dyn crate::replay::ReplayStore>> {
        Some(self.replays.clone())
    }

    fn update_store(&self) -> Option<Arc<dyn crate::update::UpdateManifestStore>> {
        Some(self.manifests.clone())
    }

    fn skill_store(&self) -> Option<Arc<dyn crate::skill::SkillStore>> {
        Some(self.skills.clone())
    }
}

/// Finds turns that were opened but never closed (§15.2 step 1) and returns the
/// repair events that would bring each to a terminal state.
///
/// A turn is dangling when its `turn/start@1` has no matching `turn/end@1`.
/// Repairs continue the existing dense numbering, so the caller can append
/// them verbatim and a later replay still sees a well-formed log.
pub fn find_dangling_turns(events: &[SessionEvent]) -> Vec<SessionEvent> {
    let mut open: Vec<SessionEvent> = Vec::new();
    for ev in events {
        match &ev.payload {
            EventPayload::TurnStart(_) => open.push(ev.clone()),
            EventPayload::TurnEnd(_) => {
                open.pop();
            }
            _ => {}
        }
    }
    let mut max_seq = events.last().map(|e| e.seq).unwrap_or(0);
    let mut repairs = Vec::new();
    for start in open {
        let patch = interrupt_events(&start, events, max_seq + 1);
        max_seq += patch.len() as u64;
        repairs.extend(patch);
    }
    repairs
}

/// The `assistant/attempt@1` + `turn/end@1(interrupted)` pair that closes one
/// unfinished turn (§15.2, §22 "不虚构历史": nothing is written that the log
/// does not already prove happened).
pub fn interrupt_events(
    turn_start: &SessionEvent,
    all: &[SessionEvent],
    next_seq: u64,
) -> Vec<SessionEvent> {
    let EventPayload::TurnStart(p) = &turn_start.payload else {
        return Vec::new();
    };
    let turn_id = p.turn_id;
    let ts = now_ms();
    // The repair hangs off the turn it is closing, so the DAG stays connected
    // even for a turn a crash left open (§17.1). A hand-built event with no
    // identity yet simply starts a new root.
    let parent = turn_start.event_id;
    let mut attempt_builder =
        EventBuilder::new(next_seq, ts, turn_start.session_id).scope(turn_start.scope.clone());
    if let Some(p) = parent {
        attempt_builder = attempt_builder.parent(p);
    }
    let attempt = attempt_builder.build(EventPayload::AssistantAttempt(AssistantAttemptPayload {
        message_id: MessageId::new(),
        attempt_no: 1,
        status: AttemptStatus::Cancelled,
        partial: Some(Content::Empty),
        error: None,
    }));
    let steps_after_start = all
        .iter()
        .filter(|e| e.seq > turn_start.seq && matches!(e.payload, EventPayload::StepStart(_)))
        .count() as u32;
    let mut end_builder =
        EventBuilder::new(next_seq + 1, ts, turn_start.session_id).scope(turn_start.scope.clone());
    if let Some(p) = parent {
        end_builder = end_builder.parent(p);
    }
    // §17.1 keeps both repairs under the turn they close; the repair events are
    // built here rather than appended, so they carry no identity of their own
    // and nothing downstream can point at them.
    let end = end_builder.build(EventPayload::TurnEnd(TurnEndPayload {
        turn_id,
        status: TurnStatus::Interrupted,
        steps: steps_after_start,
        error: Some(ErrorInfo::new(
            crate::error::codes::PERSISTENCE_INTERRUPTED,
            "turn interrupted by process exit",
            false,
        )),
    }));
    vec![attempt, end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::decode_line;
    use crate::event::payload::{TurnCause, TurnStartPayload};
    use crate::ids::{AgentId, TurnId};
    use std::sync::Arc;

    fn store() -> Arc<InMemoryPersistence> {
        Arc::new(InMemoryPersistence::new())
    }

    fn turn_start(turn_id: TurnId) -> EventPayload {
        EventPayload::TurnStart(TurnStartPayload {
            turn_id,
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: None,
        })
    }

    /// The draft every caller used before §17.1 had envelope fields to state.
    fn plain() -> EventDraft {
        EventDraft::default()
    }

    #[tokio::test]
    async fn append_assigns_dense_seq_and_watermark() {
        let s = store();
        let sid = SessionId::new();
        s.ensure_session(sid, ScopeId::default_local())
            .await
            .unwrap();
        for i in 1..=3u64 {
            let ev = s
                .append(
                    sid,
                    &ScopeId::default_local(),
                    turn_start(TurnId::new()),
                    &plain(),
                )
                .await
                .unwrap();
            assert_eq!(ev.seq, i);
            assert_eq!(ev.session_id, sid);
        }
        assert_eq!(s.latest_seq(sid).await.unwrap(), 3);
        assert_eq!(s.meta(sid).await.unwrap().unwrap().last_flush_seq, 3);
    }

    #[tokio::test]
    async fn read_filters_by_watermark() {
        let s = store();
        let sid = SessionId::new();
        for _ in 0..4 {
            s.append(
                sid,
                &ScopeId::default_local(),
                turn_start(TurnId::new()),
                &plain(),
            )
            .await
            .unwrap();
        }
        let tail = s.read(sid, 2, None).await.unwrap();
        assert_eq!(tail.len(), 2);
        assert_eq!(tail[0].seq, 3);
        assert_eq!(s.read(sid, 0, Some(1)).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn concurrent_appends_never_duplicate_or_skip_seq() {
        let s = store();
        let sid = SessionId::new();
        let scope = ScopeId::default_local();
        let mut handles = Vec::new();
        for _ in 0..50 {
            let s = s.clone();
            let scope = scope.clone();
            handles.push(tokio::spawn(async move {
                s.append(sid, &scope, turn_start(TurnId::new()), &plain())
                    .await
                    .unwrap()
            }));
        }
        let mut seqs = Vec::new();
        for h in handles {
            seqs.push(h.await.unwrap().seq);
        }
        seqs.sort_unstable();
        assert_eq!(seqs, (1..=50u64).collect::<Vec<u64>>());
    }

    #[tokio::test]
    async fn projection_roundtrips() {
        let s = store();
        let sid = SessionId::new();
        assert!(s.projection(sid).await.unwrap().is_none());
        let p = Projection::of(3, vec![ChatMessage::user("hi")]);
        s.save_projection(sid, &p).await.unwrap();
        assert_eq!(s.projection(sid).await.unwrap(), Some(p));
    }

    #[tokio::test]
    async fn usage_accumulates() {
        let s = store();
        let sid = SessionId::new();
        s.ensure_session(sid, ScopeId::default_local())
            .await
            .unwrap();
        s.record_usage(sid, 10, 3).await.unwrap();
        s.record_usage(sid, 5, 2).await.unwrap();
        let m = s.meta(sid).await.unwrap().unwrap();
        assert_eq!((m.input_tokens, m.output_tokens), (15, 5));
    }

    #[tokio::test]
    async fn export_jsonl_decodes_back_to_the_same_events() {
        let s = store();
        let sid = SessionId::new();
        let mut written = Vec::new();
        for _ in 0..3 {
            written.push(
                s.append(
                    sid,
                    &ScopeId::default_local(),
                    turn_start(TurnId::new()),
                    &plain(),
                )
                .await
                .unwrap(),
            );
        }
        let bytes = s.export_jsonl(sid).await.unwrap();
        let mut cursor = std::io::Cursor::new(bytes);
        let mut back = Vec::new();
        while let Some(ev) = decode_line(&mut cursor).unwrap() {
            back.push(ev);
        }
        assert_eq!(back, written);
    }

    #[test]
    fn dangling_turn_is_closed_as_interrupted() {
        let sid = SessionId::new();
        let turn_id = TurnId::new();
        let start = EventBuilder::new(1, 10, sid)
            .scope(ScopeId::default_local())
            .build(turn_start(turn_id));
        let all = vec![start];
        let repairs = find_dangling_turns(&all);
        assert_eq!(repairs.len(), 2);
        assert!(matches!(
            repairs[0].payload,
            EventPayload::AssistantAttempt(_)
        ));
        let EventPayload::TurnEnd(end) = &repairs[1].payload else {
            panic!("expected turn/end@1");
        };
        assert_eq!(end.turn_id, turn_id);
        assert_eq!(end.status, TurnStatus::Interrupted);
        assert_eq!(repairs[0].seq, 2);
        assert_eq!(repairs[1].seq, 3);
    }

    #[test]
    fn committed_turn_needs_no_repair() {
        let sid = SessionId::new();
        let turn_id = TurnId::new();
        let start = EventBuilder::new(1, 10, sid)
            .scope(ScopeId::default_local())
            .build(turn_start(turn_id));
        let end = EventBuilder::new(2, 11, sid)
            .scope(ScopeId::default_local())
            .build(EventPayload::TurnEnd(TurnEndPayload {
                turn_id,
                status: TurnStatus::Completed,
                steps: 1,
                error: None,
            }));
        assert!(find_dangling_turns(&[start, end]).is_empty());
    }

    #[tokio::test]
    async fn backend_mints_event_id_and_draft_fields_land_in_the_envelope() {
        let s = store();
        let sid = SessionId::new();
        let root = s
            .append(
                sid,
                &ScopeId::default_local(),
                turn_start(TurnId::new()),
                &plain(),
            )
            .await
            .unwrap();
        let root_id = root.event_id.expect("appended events carry an identity");
        let task = TaskId::new();
        let intent = (
            crate::ids::IntentId::new(),
            crate::ids::IntentVersion::new(3),
        );
        let child = s
            .append(
                sid,
                &ScopeId::default_local(),
                turn_start(TurnId::new()),
                &EventDraft {
                    parent: Some(root_id),
                    branch: Some(BranchId::new("experiment")),
                    task_id: Some(task),
                    intent: Some(intent),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(child.parent_event_id, Some(root_id));
        assert_eq!(child.branch, BranchId::new("experiment"));
        assert_eq!(child.task_id, Some(task));
        assert_eq!(child.intent_version, Some(intent));
        assert_ne!(child.event_id, Some(root_id), "ids are unique");
        assert_eq!(
            s.resolve_event(sid, child.event_id.unwrap()).await.unwrap(),
            Some(child.seq)
        );
        assert_eq!(
            s.resolve_event(sid, EventId::new()).await.unwrap(),
            None,
            "an unknown id resolves to nothing"
        );
    }

    #[test]
    fn from_event_and_or_keep_the_envelope_across_a_replay() {
        let sid = SessionId::new();
        let id = EventId::new();
        let ev = EventBuilder::new(4, 10, sid)
            .scope(ScopeId::default_local())
            .event_id(id)
            .parent(EventId::new())
            .branch(BranchId::new("tip"))
            .build(turn_start(TurnId::new()));
        let draft = EventDraft::from_event(&ev);
        assert_eq!(draft.event_id, Some(id));
        assert_eq!(draft.parent, ev.parent_event_id);
        assert_eq!(draft.branch, Some(BranchId::new("tip")));
        // A session-level attribution slot fills only what the event left open.
        let slot = EventDraft {
            task_id: Some(TaskId::new()),
            branch: Some(BranchId::new("ignored")),
            ..Default::default()
        };
        let merged = draft.or(&slot);
        assert_eq!(merged.branch, Some(BranchId::new("tip")));
        assert_eq!(merged.task_id, slot.task_id);
        // A main-branch event round-trips as no branch, so the default draft
        // stays byte-compatible with the pre-§17.1 writer.
        let plain_ev = EventBuilder::new(1, 10, sid)
            .scope(ScopeId::default_local())
            .build(turn_start(TurnId::new()));
        assert_eq!(EventDraft::from_event(&plain_ev), EventDraft::default());
    }
}
