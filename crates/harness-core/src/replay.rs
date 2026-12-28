//! §34 branch replay engine + §15.3 replay snapshots.
//!
//! Two jobs that look like one and are not. **Replay** answers "what if the user had
//! said something else at that point": continue the conversation from an event with a
//! different instruction, on a branch, without touching the trunk. **Snapshots** are the
//! §15.3 optimization that makes the first one cheap: the derived history at a given seq,
//! so a replay starts from a materialized point instead of folding the whole log.
//!
//! Three rules shape the module:
//!
//! * **The log stays the truth.** A branch is a value of the §17.1 envelope's `branch`
//!   column, not a copy of the events and not a second session row. Nothing here writes
//!   an `UPDATE` to `events` (§17: append-only), and `promote` is an *event*
//!   (`session/branch_promoted@1`), not a mutation of the branch's rows — which is what
//!   lets a promoted trajectory still be replayed on its own branch afterwards.
//! * **Determinism comes from the injected model, not from luck.** §34's contract is that
//!   the caller hands in a deterministic [`LlmAdapter`](crate::llm::LlmAdapter) (scripted
//!   mock or recorded replay); the engine adds no randomness of its own, and it never
//!   re-executes a tool that the trunk already answered (§34 "工具输出记为事实" is
//!   enforced by the caller's [`ReplayRunner`], which the engine hands a *branch* session
//!   whose visible history is the trunk up to the fork).
//! * **A branch is read-only until it is promoted** (§34). Every write path on a branch
//!   handle refuses with [`CoreError::ReplayReadonly`] (RPC 1010) except the engine's own
//!   continuation, which writes through a handle it built itself.

use std::sync::Arc;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::chat::{context_hash, ChatMessage};
use crate::config::ReplayConfig;
use crate::context::estimate_history_tokens;
use crate::error::{CoreError, Result};
use crate::event::payload::EventPayload;
use crate::event::SessionEvent;
use crate::ids::{BranchId, EventId, ModelId, ReplayId, ScopeId, SessionId};
use crate::persist::now_ms;
use crate::session::Session;

/// §34: the trunk every branch forks from, and the name `Session` defaults to.
pub const MAIN_BRANCH: &str = "main";

/// §15.3 `ReplaySnapshot`: the derived history at one seq on one branch.
///
/// `state` is what a cold reader would have produced at `seq` — the message list plus the
/// token count — so restoring a snapshot and folding the log to the same point agree
/// bit-for-bit (§19's snapshot consistency test is exactly that equality). `checksum` is
/// the §17.1 envelope hash of the serialized state: a half-written row from a crash in the
/// middle of a save fails to verify, and §15.2 step 2's answer to a bad snapshot is to
/// throw it away and replay, not to trust it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ReplaySnapshot {
    pub session_id: SessionId,
    pub branch: BranchId,
    /// The last event seq folded into `state`.
    pub seq: u64,
    /// The §17.1 identity of that event, which is what `ReplayRequest::from_event_id`
    /// resolves to. Kept so a reader can prove the row belongs to the address it is under.
    pub event_id: EventId,
    pub state: SnapshotState,
    pub checksum: Vec<u8>,
    pub created_at: i64,
}

/// The part of a snapshot a replayer needs (§15.3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct SnapshotState {
    pub messages: Vec<ChatMessage>,
    pub token_count: u64,
    /// §17.1's `context_hash` of `messages`, so verification does not require the caller
    /// to recompute it with the same function.
    pub context_hash: String,
}

impl SnapshotState {
    pub fn new(messages: Vec<ChatMessage>, token_count: u64) -> Self {
        let context_hash = context_hash(&messages);
        Self {
            messages,
            token_count,
            context_hash,
        }
    }

    /// §15.3: a snapshot is only usable if its own hash still matches its content and the
    /// recorded context hash still matches the messages it claims.
    pub fn verifies(&self) -> bool {
        self.context_hash == context_hash(&self.messages)
    }
}

impl ReplaySnapshot {
    /// Mint a snapshot row, computing the checksum from the encoded state.
    pub fn build(
        session_id: SessionId,
        branch: BranchId,
        event_id: EventId,
        seq: u64,
        state: SnapshotState,
    ) -> Self {
        let blob = encode_state(&state);
        Self {
            session_id,
            branch,
            seq,
            event_id,
            state,
            checksum: checksum(&blob),
            created_at: now_ms(),
        }
    }

    /// §15.3 / §15.2 step 2: the row still describes the fold it claims. Both halves matter —
    /// the envelope-style checksum catches a body torn by a crash mid-write, `verifies` catches
    /// a state whose recorded `context_hash` no longer matches its own messages.
    pub fn is_consistent(&self) -> bool {
        self.checksum == checksum(&encode_state(&self.state)) && self.state.verifies()
    }
}

pub(crate) fn encode_state(state: &SnapshotState) -> Vec<u8> {
    // Sorted-key JSON via serde_json is deterministic for these types (no maps with
    // non-sorted keys), which is what makes the checksum stable across processes.
    serde_json::to_vec(state).unwrap_or_default()
}

/// §17.1 / §15.3: the integrity hash of a snapshot body.
///
/// The same function the event envelope uses for its frame checksum (§17.1 is
/// `[len][crc32][json][\n]`), which is what §15.3 asks for: a row half-written by a crash in
/// the middle of a `save` must not read back as a snapshot. It is *not* a tamper-proof chain —
/// that job belongs to §18's audit log, which chains sha-256 over rows on purpose. Reusing
/// the envelope hash also keeps `harness-core` free of a second hashing crate for a check
/// whose whole contract is "detect a torn write".
pub fn checksum(blob: &[u8]) -> Vec<u8> {
    crc32fast::hash(blob).to_be_bytes().to_vec()
}

/// §15.3 `SnapshotStore`: the durable snapshot table.
///
/// Deliberately narrow: a replayer asks for the newest snapshot at-or-before a seq and
/// otherwise replays. There is no `update`, because a snapshot is a fact about a past fold
/// and editing one would make §15.2 step 2's "discard and replay" rule unreachable.
#[async_trait]
pub trait SnapshotStore: Send + Sync {
    async fn save(&self, snapshot: &ReplaySnapshot) -> Result<()>;

    /// The newest snapshot on `branch` at or before `seq` (§15.3 `load_at`).
    async fn load_at(
        &self,
        session: SessionId,
        branch: &BranchId,
        seq: u64,
    ) -> Result<Option<ReplaySnapshot>>;

    async fn load_latest(
        &self,
        session: SessionId,
        branch: &BranchId,
    ) -> Result<Option<ReplaySnapshot>>;

    /// Drop everything older than `seq` on the branch, returning the rows removed.
    async fn gc_before(&self, session: SessionId, branch: &BranchId, seq: u64) -> Result<usize>;

    /// Keep the newest `keep` rows per branch (§15.3's LRU bound). Used when a branch is
    /// archived so its history cannot outlive its usefulness.
    async fn keep_last(&self, session: SessionId, branch: &BranchId, keep: usize) -> Result<usize>;

    async fn count(&self, session: SessionId, branch: &BranchId) -> Result<u64> {
        Ok(self
            .load_latest(session, branch)
            .await?
            .map(|_| 1_u64)
            .unwrap_or(0))
    }
}

/// §34: one replay's durable record. `replay/status` reads this, and it is the only place
/// a branch's fork point is stated as a fact rather than inferred from the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReplayStatus {
    /// The continuation is running (a crash leaves a record here; §15.2 treats it as
    /// unfinished, not as a branch that exists).
    Running,
    Completed,
    Failed,
    /// Promoted to the trunk by [`ReplayEngine::promote`] — after this the branch is
    /// writable (§34: 「提升后才可写」).
    Promoted,
}

impl ReplayStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            ReplayStatus::Running => "running",
            ReplayStatus::Completed => "completed",
            ReplayStatus::Failed => "failed",
            ReplayStatus::Promoted => "promoted",
        }
    }

    /// Inverse of [`ReplayStatus::as_str`], for the text column the store keeps. An
    /// unrecognised value is corruption rather than a status, so it is reported by the
    /// reader instead of being defaulted.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "running" => Some(ReplayStatus::Running),
            "completed" => Some(ReplayStatus::Completed),
            "failed" => Some(ReplayStatus::Failed),
            "promoted" => Some(ReplayStatus::Promoted),
            _ => None,
        }
    }
}

impl std::fmt::Display for ReplayStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// §34 `ReplayRequest`. The branch name is allocated by the engine (`branch_1`,
/// `branch_2`, …) rather than supplied: two callers asking for the same branch would
/// silently interleave their events in one column value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ReplayRequest {
    pub from_event_id: EventId,
    pub new_instruction: String,
    /// §34's optional model override: a replay often wants a cheaper or scripted model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelId>,
}

/// §34's one record per replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ReplayRecord {
    pub replay_id: ReplayId,
    pub session_id: SessionId,
    pub scope: ScopeId,
    pub branch: BranchId,
    pub from_event_id: EventId,
    pub from_seq: u64,
    pub new_instruction: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelId>,
    pub status: ReplayStatus,
    /// Events the continuation appended, in seq order (§34 `ReplayResult::events`).
    pub events: Vec<EventId>,
    /// Snapshot seqs written for this branch, newest last (§15.3).
    pub snapshots: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    /// §34: a promoted record stops refusing writes on its branch.
    pub readonly: bool,
}

impl ReplayRecord {
    pub fn is_open(&self) -> bool {
        matches!(self.status, ReplayStatus::Running)
    }
}

/// §34 `ReplayResult`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ReplayResult {
    pub record: ReplayRecord,
    pub diff: BranchDiff,
}

/// §34's per-step reading of one trajectory: what happened, and what it cost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct BranchStep {
    pub seq: u64,
    pub event_id: Option<EventId>,
    /// The §17.2 kind tag, e.g. `assistant/message@1`.
    pub kind: String,
    /// A bounded, deterministic digest of the payload — the thing a reader compares.
    pub summary: String,
    pub tokens: u64,
}

/// §34 `BranchDiff`: the two trajectories side by side plus the deltas.
///
/// The comparison is positional after the fork (step *i* of the trunk against step *i* of
/// the branch), which is what "哪些步骤结果变了、成本差多少" asks for. Divergence is
/// reported even where the kinds match, because a same-kind step with a different digest
/// is the interesting case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct BranchDiff {
    pub branch: BranchId,
    pub from_seq: u64,
    pub trunk: Vec<BranchStep>,
    pub replay: Vec<BranchStep>,
    /// 0-based positions after the fork where the two trajectories differ.
    pub diverged_at: Vec<usize>,
    pub trunk_tokens: u64,
    pub replay_tokens: u64,
    pub promoted: bool,
}

impl BranchDiff {
    pub fn token_delta(&self) -> i64 {
        self.replay_tokens as i64 - self.trunk_tokens as i64
    }

    pub fn is_identical(&self) -> bool {
        self.diverged_at.is_empty() && self.trunk.len() == self.replay.len()
    }
}

/// §34: the durable side of the replay registry. `replay/status` and `replay/promote` both
/// need to find a branch by an id that came back from an earlier request, possibly from an
/// earlier process.
#[async_trait]
pub trait ReplayStore: Send + Sync {
    async fn insert(&self, record: &ReplayRecord) -> Result<()>;
    async fn update(&self, record: &ReplayRecord) -> Result<()>;
    async fn get(&self, session: SessionId, replay_id: ReplayId) -> Result<Option<ReplayRecord>>;
    async fn list(&self, session: SessionId, limit: usize) -> Result<Vec<ReplayRecord>>;
    /// The highest branch number already used in this session, so `branch_N` is never
    /// reused even after the earlier branch was promoted.
    async fn highest_branch_index(&self, _session: SessionId) -> Result<u64> {
        Ok(0)
    }

    /// §34: the record for a branch name, which is what `session/send` needs to know before
    /// it refuses with 1010 or accepts the write. Default scans the recent list; a store with
    /// an index on `branch` should override it.
    async fn find_branch(
        &self,
        session: SessionId,
        branch: &BranchId,
    ) -> Result<Option<ReplayRecord>> {
        Ok(self
            .list(session, usize::MAX)
            .await?
            .into_iter()
            .find(|r| &r.branch == branch))
    }
}

/// Reference implementation of [`ReplayStore`], and the answer for a backend without the
/// `replays` table (§34's records are small; the events stay in the log either way).
#[derive(Debug, Default)]
pub struct InMemoryReplayStore {
    inner: std::sync::Mutex<Vec<ReplayRecord>>,
}

impl InMemoryReplayStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn branches(&self) -> Vec<BranchId> {
        self.inner
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.branch.clone())
            .collect()
    }
}

#[async_trait]
impl ReplayStore for InMemoryReplayStore {
    async fn insert(&self, record: &ReplayRecord) -> Result<()> {
        self.inner.lock().unwrap().push(record.clone());
        Ok(())
    }

    async fn update(&self, record: &ReplayRecord) -> Result<()> {
        let mut rows = self.inner.lock().unwrap();
        match rows
            .iter_mut()
            .find(|r| r.replay_id == record.replay_id && r.session_id == record.session_id)
        {
            Some(slot) => {
                *slot = record.clone();
                Ok(())
            }
            None => Err(CoreError::Replay(format!(
                "no replay {} to update",
                record.replay_id
            ))),
        }
    }

    async fn get(&self, session: SessionId, replay_id: ReplayId) -> Result<Option<ReplayRecord>> {
        Ok(self
            .inner
            .lock()
            .unwrap()
            .iter()
            .find(|r| r.session_id == session && r.replay_id == replay_id)
            .cloned())
    }

    async fn list(&self, session: SessionId, limit: usize) -> Result<Vec<ReplayRecord>> {
        let rows: Vec<ReplayRecord> = self
            .inner
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.session_id == session)
            .rev()
            .take(limit.max(1))
            .cloned()
            .collect();
        Ok(rows)
    }

    async fn highest_branch_index(&self, session: SessionId) -> Result<u64> {
        Ok(self
            .inner
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.session_id == session)
            .filter_map(|r| BranchId::replay_number(&r.branch))
            .max()
            .unwrap_or(0))
    }
}

/// Reference [`SnapshotStore`] for hosts without a database (§15.3), kept on the same
/// contract as the SQLite one so a test written against one is meaningful for the other.
#[derive(Debug, Default)]
pub struct InMemorySnapshotStore {
    rows: std::sync::Mutex<Vec<ReplaySnapshot>>,
}

impl InMemorySnapshotStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.rows.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, Vec<ReplaySnapshot>> {
        self.rows.lock().unwrap()
    }
}

#[async_trait]
impl SnapshotStore for InMemorySnapshotStore {
    async fn save(&self, snapshot: &ReplaySnapshot) -> Result<()> {
        if !snapshot.is_consistent() {
            return Err(CoreError::Replay(
                "refusing to save a snapshot whose checksum does not match its state".into(),
            ));
        }
        let mut rows = self.guard();
        rows.retain(|r| {
            !(r.session_id == snapshot.session_id
                && r.branch == snapshot.branch
                && r.seq == snapshot.seq)
        });
        rows.push(snapshot.clone());
        Ok(())
    }

    async fn load_at(
        &self,
        session: SessionId,
        branch: &BranchId,
        seq: u64,
    ) -> Result<Option<ReplaySnapshot>> {
        Ok(self
            .guard()
            .iter()
            .filter(|r| r.session_id == session && &r.branch == branch && r.seq <= seq)
            .max_by_key(|r| r.seq)
            .cloned())
    }

    async fn load_latest(
        &self,
        session: SessionId,
        branch: &BranchId,
    ) -> Result<Option<ReplaySnapshot>> {
        self.load_at(session, branch, u64::MAX).await
    }

    async fn gc_before(&self, session: SessionId, branch: &BranchId, seq: u64) -> Result<usize> {
        let mut rows = self.guard();
        let before = rows.len();
        rows.retain(|r| !(r.session_id == session && &r.branch == branch && r.seq < seq));
        Ok(before - rows.len())
    }

    async fn keep_last(&self, session: SessionId, branch: &BranchId, keep: usize) -> Result<usize> {
        let mut rows = self.guard();
        let mut mine: Vec<(usize, u64)> = rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r.session_id == session && &r.branch == branch)
            .map(|(i, r)| (i, r.seq))
            .collect();
        mine.sort_by_key(|(_, seq)| *seq);
        let drop = mine.len().saturating_sub(keep);
        let doomed: Vec<usize> = mine.into_iter().take(drop).map(|(i, _)| i).collect();
        for idx in doomed.iter().rev() {
            rows.remove(*idx);
        }
        Ok(drop)
    }

    async fn count(&self, session: SessionId, branch: &BranchId) -> Result<u64> {
        Ok(self
            .guard()
            .iter()
            .filter(|r| r.session_id == session && &r.branch == branch)
            .count() as u64)
    }
}

/// §34: whoever actually continues the conversation.
///
/// Kept as a trait so `harness-core` can carry the replay *semantics* (fork points,
/// snapshots, diffing, read-only, promotion) without the engine owning an LLM client or a
/// tool pipeline — the host builds those once and reuses them for both trunk turns and
/// replay turns, which is why a replay's events are shaped exactly like a live turn's.
#[async_trait]
pub trait ReplayRunner: Send + Sync {
    /// Run the continuation on `session`, which is already a branch handle: whatever the
    /// implementation appends lands on the branch (§34).
    async fn run(&self, session: &Session, instruction: &str) -> Result<(), CoreError>;

    /// How many events the last run appended, newest-last seq included. Hosts that cannot
    /// say return `None` and the engine reads the log instead.
    fn last_run_events(&self) -> Option<Vec<EventId>> {
        None
    }
}

/// The §34 engine. Cheap to clone: everything it owns is an `Arc`.
#[derive(Clone)]
pub struct ReplayEngine {
    cfg: ReplayConfig,
    snapshots: Arc<dyn SnapshotStore>,
    records: Arc<dyn ReplayStore>,
    runner: Arc<dyn ReplayRunner>,
}

impl std::fmt::Debug for ReplayEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplayEngine")
            .field("cfg", &self.cfg)
            .field("snapshots", &"...")
            .field("records", &"...")
            .field("runner", &"...")
            .finish()
    }
}

impl ReplayEngine {
    pub fn new(
        cfg: ReplayConfig,
        snapshots: Arc<dyn SnapshotStore>,
        records: Arc<dyn ReplayStore>,
        runner: Arc<dyn ReplayRunner>,
    ) -> Self {
        Self {
            cfg,
            snapshots,
            records,
            runner,
        }
    }

    pub fn config(&self) -> &ReplayConfig {
        &self.cfg
    }

    pub fn snapshots(&self) -> &Arc<dyn SnapshotStore> {
        &self.snapshots
    }

    pub fn records(&self) -> &Arc<dyn ReplayStore> {
        &self.records
    }

    /// §15.3 + §15.2 step 2: the history `handle` sees at `up_to`, preferring a snapshot and
    /// falling back to a full fold of the log.
    ///
    /// A snapshot only answers an exact `seq`. Folding a snapshot plus the rows after it
    /// cannot be proven equal to a cold fold, because a `compaction/apply@1` (§12) may cover a
    /// range that straddles the snapshot's own seq — the §15.2 step 2 shortcut would then
    /// silently disagree with the log, which is the one thing a cache may not do. §15.3's
    /// cheapness therefore comes from *where* snapshots are written: at each branch's fork
    /// point and every `snapshot_every_n_events`, so `replay/start` hits instead of near-misses.
    ///
    /// A snapshot failing its checksum or its own context hash is deleted rather than trusted
    /// or worked around: leaving the row would make the next reader pay for the same torn
    /// write twice.
    pub async fn materialize(&self, handle: &Session, up_to: u64) -> Result<SnapshotState> {
        let branch = handle.branch();
        if self.cfg.snapshots_enabled() {
            if let Some(snap) = self.snapshots.load_at(handle.id(), &branch, up_to).await? {
                if !snap.is_consistent() {
                    self.snapshots
                        .gc_before(handle.id(), &branch, snap.seq + 1)
                        .await?;
                } else if snap.seq == up_to {
                    return Ok(snap.state);
                }
            }
        }
        handle.snapshot_state_at(up_to).await
    }

    /// §34: run one branch replay to completion.
    pub async fn replay(&self, trunk: &Session, req: ReplayRequest) -> Result<ReplayResult> {
        if req.new_instruction.trim().is_empty() {
            return Err(CoreError::Replay(
                "a replay needs the instruction to continue with".into(),
            ));
        }
        let all = trunk.store().read(trunk.id(), 0, None).await?;
        let anchor = match all
            .iter()
            .find(|ev| ev.event_id.as_ref() == Some(&req.from_event_id))
        {
            Some(ev) => ev,
            None => {
                return Err(CoreError::EventNotFound(format!(
                    "event {} is not in session {}",
                    req.from_event_id,
                    trunk.id()
                )))
            }
        };
        // §34's anchor is a point on the trunk's own story. Forking off a branch nobody
        // promoted would let one private what-if become another caller's prefix, and the
        // fork's seq would mean two different things in the same session.
        let promoted = promoted_branches(&all);
        if !anchor.branch.is_main() && !promoted.contains(&anchor.branch) {
            return Err(CoreError::Replay(format!(
                "event {} sits on branch {}, which the trunk has not absorbed; a replay anchors \
                 on trunk history",
                req.from_event_id, anchor.branch
            )));
        }
        let fork_seq = anchor.seq;
        let branch = self.allocate_branch(trunk, &all).await?;

        // The engine's own handle, deliberately writable: a continuation has to append. Every
        // other path gets its branch handle from [`ReplayEngine::branch_of`], which applies
        // §34's read-only rule, so "only the engine writes a branch" is structural rather than
        // a convention callers have to remember.
        let branch_session = trunk.for_branch(branch.clone(), fork_seq, false);
        let start = self.materialize(&branch_session, fork_seq).await?;

        let mut record = ReplayRecord {
            replay_id: ReplayId::new(),
            session_id: trunk.id(),
            scope: trunk.scope(),
            branch: branch.clone(),
            from_event_id: req.from_event_id,
            from_seq: fork_seq,
            new_instruction: req.new_instruction.clone(),
            model: req.model.clone(),
            status: ReplayStatus::Running,
            events: Vec::new(),
            snapshots: Vec::new(),
            error: None,
            created_at: now_ms(),
            finished_at: None,
            readonly: self.cfg.readonly_by_default,
        };
        self.records.insert(&record).await?;

        // §15.3: the fork point is the branch's first own state, filed under the branch name so
        // the per-branch LRU bound isolates it from the trunk's rows.
        if self.cfg.snapshots_enabled() {
            let snap = ReplaySnapshot::build(
                trunk.id(),
                branch.clone(),
                req.from_event_id,
                fork_seq,
                start,
            );
            self.snapshots.save(&snap).await?;
            record.snapshots.push(snap.seq);
        }

        let outcome = self.runner.run(&branch_session, &req.new_instruction).await;
        record.events = self.events_of(&branch_session).await?;
        record.finished_at = Some(now_ms());
        if let Err(e) = outcome {
            record.status = ReplayStatus::Failed;
            record.error = Some(e.to_string());
            self.records.update(&record).await?;
            let diff = self.diff_of(trunk, &record).await?;
            return Ok(ReplayResult { record, diff });
        }
        record.status = ReplayStatus::Completed;
        self.record_progress(trunk, &mut record, &branch_session, &branch)
            .await?;
        self.records.update(&record).await?;
        let diff = self.diff_of(trunk, &record).await?;
        Ok(ReplayResult { record, diff })
    }

    /// `branch_N`, one past the highest number this session has used on either side of the
    /// log — the records table (survivor of a promotion) and the events (survivor of a
    /// deleted record row).
    async fn allocate_branch(&self, trunk: &Session, all: &[SessionEvent]) -> Result<BranchId> {
        let from_rows = all
            .iter()
            .filter(|ev| ev.branch != BranchId::main())
            .filter_map(|ev| BranchId::replay_number(&ev.branch))
            .max()
            .unwrap_or(0);
        let from_store = self.records.highest_branch_index(trunk.id()).await?;
        Ok(BranchId::replay(from_rows.max(from_store) + 1))
    }

    async fn events_of(&self, branch_session: &Session) -> Result<Vec<EventId>> {
        Ok(branch_session
            .branch_events()
            .await?
            .iter()
            .filter_map(|ev| ev.event_id)
            .collect())
    }

    /// Write the branch's snapshots after the continuation (§15.1's cadence: one per
    /// `snapshot_every_n_events`), then cap the branch's retention (§15.3). Mutates `record`;
    /// the caller persists it.
    async fn record_progress(
        &self,
        trunk: &Session,
        record: &mut ReplayRecord,
        branch_session: &Session,
        branch: &BranchId,
    ) -> Result<()> {
        let events = branch_session.branch_events().await?;
        if events.len() as u64 > self.cfg.max_branch_events {
            // §34: an unbounded branch is a storage leak dressed as a what-if. The replay is
            // recorded as failed rather than silently truncated, because a truncated
            // trajectory that answers `replay/diff` as if it were complete is worse.
            record.status = ReplayStatus::Failed;
            record.error = Some(format!(
                "branch {} produced {} events, over [replay].max_branch_events = {}",
                branch,
                events.len(),
                self.cfg.max_branch_events
            ));
            return Ok(());
        }
        if !self.cfg.snapshots_enabled() {
            return Ok(());
        }
        let every = self.cfg.snapshot_every_n_events.max(1) as usize;
        for chunk in events.chunks(every) {
            let last = match chunk.last() {
                Some(ev) => ev,
                None => continue,
            };
            let event_id = match last.event_id {
                Some(id) => id,
                None => continue,
            };
            // Folded through the same handle the branch writes with, so a stored snapshot and a
            // cold reader give the same answer — which is exactly §19's snapshot-consistency
            // contract, and it only holds while there is one fold function on both sides.
            let state = branch_session.snapshot_state_at(last.seq).await?;
            let snap = ReplaySnapshot::build(trunk.id(), branch.clone(), event_id, last.seq, state);
            if !snap.is_consistent() {
                return Err(CoreError::Replay(
                    "snapshot failed its own checksum before it could be stored".into(),
                ));
            }
            self.snapshots.save(&snap).await?;
            record.snapshots.push(snap.seq);
        }
        self.snapshots
            .keep_last(
                trunk.id(),
                branch,
                self.cfg.snapshot_keep_per_branch as usize,
            )
            .await
            .map(|_| ())
    }

    /// §34 `BranchDiff` for one record: the trunk's steps after the fork against the
    /// branch's, both read out of the same log.
    pub async fn diff_of(&self, trunk: &Session, record: &ReplayRecord) -> Result<BranchDiff> {
        let all = trunk.store().read(trunk.id(), 0, None).await?;
        let promoted = promoted_branches(&all);
        let trunk_steps: Vec<BranchStep> = all
            .iter()
            .filter(|ev| {
                visible_to(&BranchId::main(), u64::MAX, &promoted, ev) && ev.seq > record.from_seq
            })
            .map(BranchStep::from_event)
            .collect();
        let replay_steps: Vec<BranchStep> = all
            .iter()
            .filter(|ev| ev.branch == record.branch)
            .map(BranchStep::from_event)
            .collect();
        Ok(build_diff(
            record.branch.clone(),
            record.from_seq,
            trunk_steps,
            replay_steps,
            promoted.contains(&record.branch),
        ))
    }

    /// §34: the side-by-side reading of a branch by name, without needing the replay id.
    ///
    /// The fork point is read from the replay record rather than inferred from a parent link:
    /// §34's branches record their anchor when they start, while `parent_event_id` is empty for
    /// every continuation whose first event was appended without a DAG parent — inferring would
    /// quietly answer `from_seq = 0` and compare the whole session against two events.
    pub async fn diff(&self, trunk: &Session, branch: &BranchId) -> Result<BranchDiff> {
        match self.records.find_branch(trunk.id(), branch).await? {
            Some(record) => self.diff_of(trunk, &record).await,
            None => Err(CoreError::Replay(format!(
                "no replay on branch {} in session {}",
                branch,
                trunk.id()
            ))),
        }
    }

    pub async fn status(&self, session: SessionId, replay_id: ReplayId) -> Result<ReplayRecord> {
        match self.records.get(session, replay_id).await? {
            Some(r) => Ok(r),
            None => Err(CoreError::Replay(format!(
                "no replay {replay_id} in session {session}"
            ))),
        }
    }

    pub async fn list(&self, session: SessionId, limit: usize) -> Result<Vec<ReplayRecord>> {
        self.records.list(session, limit).await
    }

    /// §34: the handle a caller gets for a branch, with §34's read-only rule applied:
    /// unwritten-and-configured-readonly branches refuse writes (RPC 1010), a promoted one is
    /// writable again. One function computes it so `replay/status`, `replay/diff` and a
    /// `session/send` naming a branch cannot disagree about whether the branch takes writes.
    pub fn branch_of(&self, trunk: &Session, record: &ReplayRecord) -> Session {
        let readonly = self.cfg.readonly_by_default && record.status != ReplayStatus::Promoted;
        trunk.for_branch(record.branch.clone(), record.from_seq, readonly)
    }

    /// §34: promote = append a `session/branch_promoted@1` event on the trunk and archive
    /// the branch's snapshots. Not an `UPDATE` on the branch's rows: the log is append-only
    /// (§17), and the old trajectory has to stay replayable on its own branch afterwards.
    pub async fn promote(&self, trunk: &Session, replay_id: ReplayId) -> Result<ReplayRecord> {
        let mut record = self.status(trunk.id(), replay_id).await?;
        if record.status == ReplayStatus::Promoted {
            return Err(CoreError::Replay(format!(
                "replay {} is already promoted",
                record.replay_id
            )));
        }
        if record.status != ReplayStatus::Completed {
            return Err(CoreError::Replay(format!(
                "only a completed replay can be promoted, and {} is {}",
                record.replay_id,
                record.status.as_str()
            )));
        }
        let superseded: Vec<BranchId> = trunk
            .promoted_branches()
            .await?
            .into_iter()
            .filter(|b| b != &record.branch)
            .collect();
        let branch_session = self.branch_of(trunk, &record);
        let through = self.events_of(&branch_session).await?;
        let last_seq = branch_session
            .branch_events()
            .await?
            .last()
            .map(|ev| ev.seq)
            .unwrap_or(record.from_seq);

        // The promotion is written *by the trunk*: a branch handle — writable or not — cannot
        // announce its own promotion, which is why this goes through
        // [`Session::append_branch_promoted`] instead of `append`.
        trunk
            .append_branch_promoted(crate::event::payload::BranchPromotedPayload {
                replay_id: record.replay_id,
                branch: record.branch.clone(),
                from_event_id: record.from_event_id,
                fork_seq: record.from_seq,
                through_seq: last_seq,
                branch_events: through.len() as u32,
                superseded,
            })
            .await?;

        record.status = ReplayStatus::Promoted;
        record.readonly = false;
        self.records.update(&record).await?;
        // §15.3 GC: the branch's intermediate snapshots are no longer the price of an
        // answer, since a promoted branch reads as trunk. Keep the newest one so the
        // branch can still be diffed cheaply.
        self.snapshots
            .keep_last(trunk.id(), &record.branch, 1)
            .await?;
        Ok(record)
    }
}

impl BranchStep {
    pub fn from_event(ev: &SessionEvent) -> Self {
        Self {
            seq: ev.seq,
            event_id: ev.event_id,
            kind: ev.payload.kind().to_string(),
            summary: digest(&ev.payload),
            tokens: step_tokens(ev),
        }
    }
}

/// A bounded digest of one payload. Deterministic by construction: serde_json writes the
/// struct's fields in declaration order, and the digest only ever takes the prefix.
fn digest(payload: &EventPayload) -> String {
    let raw = serde_json::to_string(payload).unwrap_or_default();
    const CAP: usize = 180;
    if raw.len() <= CAP {
        return raw;
    }
    let mut head: String = raw.chars().take(CAP).collect();
    head.push('…');
    head
}

/// §34's per-step cost, in one unit: the tokens the event adds to the derived history, by the
/// same estimator the context budget runs on (§12).
///
/// Not the provider's billed count. No event payload carries one — usage lands on
/// `session_meta` for the whole session (§12) — and a replay does not re-bill the trunk's
/// already-answered steps, so billed numbers would price the trunk and leave the branch at
/// zero, which is not a comparison. Context actually consumed is the cost §34's 双轨迹对照 is
/// asking about, and it is the one quantity both sides of the fork can be measured in.
fn step_tokens(ev: &SessionEvent) -> u64 {
    u64::from(estimate_history_tokens(&crate::session::events_to_history(
        std::slice::from_ref(ev),
    )))
}

/// §15.3 / §34: the branches the trunk has already absorbed, read off the log. This is the
/// only source of promotion truth — a branch becomes part of the trunk's visible history
/// exactly when its `session/branch_promoted@1` event exists.
pub fn promoted_branches(all: &[SessionEvent]) -> Vec<BranchId> {
    let mut out: Vec<BranchId> = Vec::new();
    for ev in all {
        if let EventPayload::BranchPromoted(p) = &ev.payload {
            if !out.iter().any(|b| b == &p.branch) {
                out.push(p.branch.clone());
            }
            for old in &p.superseded {
                if !out.iter().any(|b| b == old) {
                    out.push(old.clone());
                }
            }
        }
    }
    out
}

/// The visibility rule (§34): a branch sees its own events plus its parent's up to the
/// fork; the trunk sees its own plus whatever has been promoted.
pub fn visible_to(
    branch: &BranchId,
    fork_seq: u64,
    promoted: &[BranchId],
    ev: &SessionEvent,
) -> bool {
    if &ev.branch == branch {
        return true;
    }
    if *branch == BranchId::main() {
        return ev.branch == BranchId::main() || promoted.contains(&ev.branch);
    }
    ev.branch == BranchId::main() && ev.seq <= fork_seq
}

pub(crate) fn build_diff(
    branch: BranchId,
    from_seq: u64,
    trunk: Vec<BranchStep>,
    replay: Vec<BranchStep>,
    promoted: bool,
) -> BranchDiff {
    let diverged_at: Vec<usize> = (0..trunk.len().max(replay.len()))
        .filter(|i| {
            let a = trunk.get(*i);
            let b = replay.get(*i);
            match (a, b) {
                (Some(x), Some(y)) => x.kind != y.kind || x.summary != y.summary,
                _ => true,
            }
        })
        .collect();
    BranchDiff {
        branch,
        from_seq,
        trunk_tokens: trunk.iter().map(|s| s.tokens).sum(),
        replay_tokens: replay.iter().map(|s| s.tokens).sum(),
        trunk,
        replay,
        diverged_at,
        promoted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::payload::{
        AssistantMessagePayload, Content, FinishReason, UserMessagePayload,
    };
    use crate::event::EventBuilder;
    use crate::ids::MessageId;

    /// A memory-backed session is enough: the engine only ever asks the store for the log it
    /// already holds, and §15.3's table is supplied separately (that is the point of the trait).
    async fn session() -> Session {
        let store = Arc::new(crate::persist::InMemoryPersistence::new());
        Session::open(store, SessionId::new(), ScopeId::new("t/p/replay"))
            .await
            .unwrap()
    }

    /// One `user/message@1` on the trunk — the anchor a replay forks from.
    async fn ask(trunk: &Session, text: &str) -> SessionEvent {
        trunk
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(text),
                attachments: vec![],
            }))
            .await
            .unwrap()
    }

    async fn answer(trunk: &Session, text: &str) -> SessionEvent {
        trunk
            .append(EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(text),
                finish_reason: FinishReason::Stop,
                tool_calls: vec![],
            }))
            .await
            .unwrap()
    }

    #[test]
    fn snapshot_checksum_pins_its_own_state() {
        let state = SnapshotState::new(vec![ChatMessage::user("keep the ledger")], 12);
        let snap = ReplaySnapshot::build(
            SessionId::new(),
            BranchId::replay(1),
            EventId::new(),
            7,
            state,
        );
        assert!(snap.is_consistent());

        // Half a row: the bytes say one thing, the checksum another. §15.2 step 2's only
        // safe answer is "not a snapshot".
        let mut torn = snap.clone();
        torn.checksum = checksum(b"something else entirely");
        assert!(!torn.is_consistent());
        let mut drifted = snap.clone();
        drifted
            .state
            .messages
            .push(ChatMessage::assistant("late addition"));
        assert!(!drifted.is_consistent());
    }

    #[tokio::test]
    async fn an_in_memory_snapshot_store_keeps_one_row_per_seq() {
        let store = InMemorySnapshotStore::new();
        let session = SessionId::new();
        let branch = BranchId::replay(1);
        let at = |seq: u64, text: &str| {
            ReplaySnapshot::build(
                session,
                branch.clone(),
                EventId::new(),
                seq,
                SnapshotState::new(vec![ChatMessage::user(text)], seq),
            )
        };
        store.save(&at(1, "first")).await.unwrap();
        store.save(&at(2, "second")).await.unwrap();
        store.save(&at(2, "second again")).await.unwrap();
        assert_eq!(
            store.len(),
            2,
            "a snapshot at one seq is a fact, and facts upsert"
        );
        let got = store.load_at(session, &branch, 9).await.unwrap().unwrap();
        assert_eq!(got.seq, 2);
        assert_eq!(
            got.state.messages[0].content.as_text().unwrap(),
            "second again"
        );
        assert_eq!(store.gc_before(session, &branch, 2).await.unwrap(), 1);
        assert_eq!(store.count(session, &branch).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn keep_last_is_the_lru_bound_and_nothing_more() {
        let store = InMemorySnapshotStore::new();
        let session = SessionId::new();
        let branch = BranchId::replay(3);
        for seq in 1..=25 {
            store
                .save(&ReplaySnapshot::build(
                    session,
                    branch.clone(),
                    EventId::new(),
                    seq,
                    SnapshotState::new(vec![], seq),
                ))
                .await
                .unwrap();
        }
        assert_eq!(store.count(session, &branch).await.unwrap(), 25);
        assert_eq!(store.keep_last(session, &branch, 20).await.unwrap(), 5);
        assert_eq!(store.count(session, &branch).await.unwrap(), 20);
        assert_eq!(
            store
                .load_at(session, &branch, u64::MAX)
                .await
                .unwrap()
                .unwrap()
                .seq,
            25,
            "retention drops the oldest, never the newest — the newest is what a replay uses"
        );
        assert_eq!(store.keep_last(session, &branch, 20).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_torn_snapshot_is_discarded_and_the_answer_comes_from_the_log() {
        struct Torn(Arc<InMemorySnapshotStore>);
        #[async_trait]
        impl SnapshotStore for Torn {
            async fn save(&self, s: &ReplaySnapshot) -> Result<()> {
                self.0.save(s).await
            }
            async fn load_at(
                &self,
                session: SessionId,
                branch: &BranchId,
                seq: u64,
            ) -> Result<Option<ReplaySnapshot>> {
                // A row that reads back with another body's checksum is what a crash in the
                // middle of `save` looks like from the reader's side (§15.3's stated purpose).
                Ok(self.0.load_at(session, branch, seq).await?.map(|mut row| {
                    row.checksum = checksum(b"tampered");
                    row
                }))
            }
            async fn load_latest(
                &self,
                session: SessionId,
                branch: &BranchId,
            ) -> Result<Option<ReplaySnapshot>> {
                self.load_at(session, branch, u64::MAX).await
            }
            async fn gc_before(&self, s: SessionId, b: &BranchId, seq: u64) -> Result<usize> {
                self.0.gc_before(s, b, seq).await
            }
            async fn keep_last(&self, s: SessionId, b: &BranchId, keep: usize) -> Result<usize> {
                self.0.keep_last(s, b, keep).await
            }
        }

        let trunk = session().await;
        let user = ask(&trunk, "original ask").await;
        answer(&trunk, "original answer").await;

        let inner = Arc::new(InMemorySnapshotStore::new());
        // A real snapshot of the trunk up to `user.seq`, written before the reader started
        // tampering — otherwise there would be nothing to discard and the fallback would prove
        // nothing.
        inner
            .save(&ReplaySnapshot::build(
                trunk.id(),
                BranchId::main(),
                user.event_id.unwrap(),
                user.seq,
                SnapshotState::new(vec![ChatMessage::user("stale answer from the snapshot")], 4),
            ))
            .await
            .unwrap();
        let engine = ReplayEngine::new(
            ReplayConfig::default(),
            Arc::new(Torn(inner.clone())),
            Arc::new(InMemoryReplayStore::new()),
            Arc::new(NoopRunner),
        );
        let state = engine.materialize(&trunk, user.seq).await.unwrap();
        assert!(
            !state.messages.is_empty(),
            "a discarded snapshot must fall back to a real replay, not to an empty history"
        );
        assert_eq!(state.context_hash, context_hash(&state.messages));
        assert_ne!(
            state.messages[0].content.as_text().unwrap(),
            "stale answer from the snapshot",
            "reading through a torn row has to answer from the log, not from the row"
        );
        assert_eq!(
            inner.count(trunk.id(), &BranchId::main()).await.unwrap(),
            0,
            "the unusable row is deleted, so the next reader does not trip over it again"
        );
    }

    #[tokio::test]
    async fn a_branch_sees_its_fork_and_its_own_steps_only() {
        let trunk = session().await;
        let shared = ask(&trunk, "asked before the fork").await;
        let after = answer(&trunk, "answered after the fork").await;

        let branch = trunk.for_branch(BranchId::replay(1), shared.seq, true);
        let visible = branch.visible_events().await.unwrap();
        assert!(visible.iter().any(|ev| ev.seq == shared.seq));
        assert!(
            !visible.iter().any(|ev| ev.seq == after.seq),
            "the trunk's later answer is not part of a branch that stopped before it (§34)"
        );
    }

    #[tokio::test]
    async fn a_readonly_branch_refuses_writes_and_the_trunk_does_not() {
        let trunk = session().await;
        let anchor = ask(&trunk, "anchor").await;
        let parked = trunk.for_branch(BranchId::replay(2), anchor.seq, true);
        assert!(parked.is_readonly());
        let refused = parked
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: crate::ids::MessageId::new(),
                content: Content::text("sneak in"),
                attachments: vec![],
            }))
            .await
            .unwrap_err();
        assert!(
            matches!(refused, CoreError::ReplayReadonly(_)),
            "§34's read-only rule has to be a refusal, not a quiet success: {refused:?}"
        );
        assert_eq!(
            crate::error::codes::REPLAY_READONLY,
            1010,
            "and it has to reach the wire as 1010"
        );
        assert!(!trunk.is_readonly());
        assert!(trunk.branch().is_main());
    }

    #[tokio::test]
    async fn two_instructions_from_one_fork_yield_two_deterministic_branches() {
        // §19's branch-contrast requirement, at the level core owns: same start, two
        // instructions, and each branch's event set is fully determined by its own writes —
        // the fork's prefix is shared, the tails never mix.
        let trunk = session().await;
        let fork = ask(&trunk, "shared prefix").await;
        answer(&trunk, "trunk went one way").await;

        let store = Arc::new(InMemoryReplayStore::new());
        let snapshots = Arc::new(InMemorySnapshotStore::new());
        let engine = ReplayEngine::new(
            ReplayConfig::default(),
            snapshots.clone(),
            store.clone(),
            Arc::new(ScriptedRunner),
        );
        let first = engine
            .replay(
                &trunk,
                ReplayRequest {
                    from_event_id: fork.event_id.unwrap(),
                    new_instruction: "go left".into(),
                    model: None,
                },
            )
            .await
            .unwrap();
        let second = engine
            .replay(
                &trunk,
                ReplayRequest {
                    from_event_id: fork.event_id.unwrap(),
                    new_instruction: "go right".into(),
                    model: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(first.record.branch, BranchId::replay(1));
        assert_eq!(
            second.record.branch,
            BranchId::replay(2),
            "branch_N never repeats"
        );
        assert_eq!(first.record.events.len(), 2);
        assert_eq!(second.record.events.len(), 2);
        assert_ne!(first.record.events, second.record.events);
        assert!(
            first.record.readonly && second.record.readonly,
            "default is read-only (§34)"
        );
        assert!(
            !first.diff.is_identical(),
            "two different instructions must not diff as identical: {:?}",
            first.diff
        );
        // Re-asking the same question returns the same answer: the diff is derived from the
        // log, not from whatever the engine happened to keep in memory.
        let again = engine.diff(&trunk, &first.record.branch).await.unwrap();
        assert_eq!(again, first.diff);

        let visible = trunk.visible_events().await.unwrap();
        for ev in &visible {
            assert_eq!(
                ev.branch,
                BranchId::main(),
                "an unpromoted branch cannot leak into the trunk's derived history"
            );
        }
    }

    #[tokio::test]
    async fn promotion_is_an_event_and_then_the_branch_reads_as_trunk() {
        let trunk = session().await;
        let fork = ask(&trunk, "decide again").await;
        let store = Arc::new(InMemoryReplayStore::new());
        let engine = ReplayEngine::new(
            ReplayConfig::default(),
            Arc::new(InMemorySnapshotStore::new()),
            store.clone(),
            Arc::new(ScriptedRunner),
        );
        let done = engine
            .replay(
                &trunk,
                ReplayRequest {
                    from_event_id: fork.event_id.unwrap(),
                    new_instruction: "go left".into(),
                    model: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(done.record.status, ReplayStatus::Completed);

        let promoted = engine.promote(&trunk, done.record.replay_id).await.unwrap();
        assert_eq!(promoted.status, ReplayStatus::Promoted);
        assert!(!promoted.readonly, "§34: a promoted branch is writable");

        let visible = trunk.visible_events().await.unwrap();
        let branch_seqs: Vec<u64> = visible
            .iter()
            .filter(|ev| ev.branch == promoted.branch)
            .map(|ev| ev.seq)
            .collect();
        assert_eq!(
            branch_seqs.len(),
            2,
            "the promoted steps joined the trunk's view"
        );
        assert!(visible
            .iter()
            .any(|ev| matches!(ev.payload, EventPayload::BranchPromoted(_))));

        let twice = engine.promote(&trunk, promoted.replay_id).await;
        assert!(
            matches!(twice, Err(CoreError::Replay(_))),
            "promoting twice would write a second promotion event for one decision"
        );

        // §34「提升后才可写」, and it is the same handle the read-only refusal came from: the
        // rule is a property of the record's status, not of who is holding the session.
        let after = engine.branch_of(&trunk, &promoted);
        assert!(!after.is_readonly());
        after
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text("a commit on the merged branch"),
                attachments: vec![],
            }))
            .await
            .expect("a promoted branch takes writes");
        assert_eq!(
            trunk.visible_events().await.unwrap().len(),
            trunk
                .store()
                .read(trunk.id(), 0, None)
                .await
                .unwrap()
                .into_iter()
                .filter(|ev| ev.branch.is_main() || ev.branch == promoted.branch)
                .count(),
            "everything the trunk now sees is trunk history plus this one promoted branch"
        );
    }

    #[tokio::test]
    async fn a_branch_over_the_event_budget_fails_instead_of_truncating() {
        let trunk = session().await;
        let fork = ask(&trunk, "too far").await;
        let cfg = ReplayConfig {
            max_branch_events: 1,
            ..Default::default()
        };
        let engine = ReplayEngine::new(
            cfg,
            Arc::new(InMemorySnapshotStore::new()),
            Arc::new(InMemoryReplayStore::new()),
            Arc::new(ScriptedRunner),
        );
        let out = engine
            .replay(
                &trunk,
                ReplayRequest {
                    from_event_id: fork.event_id.unwrap(),
                    new_instruction: "spray events".into(),
                    model: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(out.record.status, ReplayStatus::Failed);
        let why = out.record.error.clone().unwrap();
        assert!(why.contains("max_branch_events"), "{why}");
        let promoted = engine.promote(&trunk, out.record.replay_id).await;
        assert!(
            promoted.is_err(),
            "a failed replay cannot be promoted — §34's promote is for a finished what-if"
        );
    }

    #[tokio::test]
    async fn an_unknown_anchor_and_an_empty_instruction_are_refused_before_anything_is_written() {
        let trunk = session().await;
        let engine = ReplayEngine::new(
            ReplayConfig::default(),
            Arc::new(InMemorySnapshotStore::new()),
            Arc::new(InMemoryReplayStore::new()),
            Arc::new(ScriptedRunner),
        );
        let missing = engine
            .replay(
                &trunk,
                ReplayRequest {
                    from_event_id: EventId::new(),
                    new_instruction: "anything".into(),
                    model: None,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(missing, CoreError::EventNotFound(_)),
            "§34's anchor is an event identity, so a wrong one is a miss: {missing:?}"
        );
        let real = ask(&trunk, "there").await;
        let empty = engine
            .replay(
                &trunk,
                ReplayRequest {
                    from_event_id: real.event_id.unwrap(),
                    new_instruction: "   ".into(),
                    model: None,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(empty, CoreError::Replay(_)), "{empty:?}");
        assert!(engine.list(trunk.id(), 10).await.unwrap().is_empty());
    }

    #[test]
    fn the_diff_compares_positionally_and_reports_the_cost_delta() {
        let step = |seq: u64, kind: &str, summary: &str, tokens: u64| BranchStep {
            seq,
            event_id: None,
            kind: kind.into(),
            summary: summary.into(),
            tokens,
        };
        let diff = build_diff(
            BranchId::replay(1),
            3,
            vec![
                step(4, "assistant/message@1", "same", 10),
                step(5, "tool/result@1", "trunk output", 40),
            ],
            vec![step(4, "assistant/message@1", "same", 10)],
            false,
        );
        assert_eq!(
            diff.diverged_at,
            vec![1],
            "identical step 0, then the trunk has an extra step"
        );
        assert_eq!(diff.token_delta(), -40);
        assert!(!diff.is_identical());

        let same = build_diff(
            BranchId::replay(2),
            0,
            vec![step(1, "turn/end@1", "a", 5)],
            vec![step(1, "turn/end@1", "a", 5)],
            true,
        );
        assert!(same.is_identical());
        assert!(same.promoted);
    }

    #[test]
    fn promotion_truth_lives_in_the_log_not_in_a_column() {
        let sid = SessionId::new();
        let mk = |seq: u64, branch: &str| {
            EventBuilder::new(seq, now_ms(), sid)
                .branch(BranchId::new(branch))
                .build(EventPayload::UserMessage(UserMessagePayload {
                    message_id: MessageId::new(),
                    content: Content::text("step"),
                    attachments: vec![],
                }))
        };
        assert!(promoted_branches(&[mk(1, "main"), mk(2, "branch_1")]).is_empty());
        let mut promotion = mk(3, "main");
        promotion.payload =
            EventPayload::BranchPromoted(crate::event::payload::BranchPromotedPayload {
                replay_id: ReplayId::new(),
                branch: BranchId::replay(1),
                from_event_id: EventId::new(),
                fork_seq: 3,
                through_seq: 9,
                branch_events: 4,
                superseded: vec![BranchId::new("branch_0")],
            });
        let got = promoted_branches(&[mk(1, "main"), mk(2, "branch_1"), promotion.clone()]);
        assert_eq!(
            got.len(),
            2,
            "the promoted branch plus the one it superseded"
        );
        assert!(visible_to(
            &BranchId::main(),
            u64::MAX,
            &got,
            &mk(2, "branch_1")
        ));
        // …and only after the promotion event exists. Without it, the same row is invisible to
        // the trunk and visible to its own branch, which is §34's isolation in one assertion.
        assert!(!visible_to(
            &BranchId::main(),
            u64::MAX,
            &promoted_branches(&[mk(1, "main"), mk(2, "branch_1")]),
            &mk(2, "branch_1")
        ));
        assert!(visible_to(&BranchId::replay(1), 1, &[], &mk(2, "branch_1")));
        assert!(
            !visible_to(&BranchId::replay(1), 1, &[], &mk(4, "main")),
            "the trunk's answer to a question asked before the fork is not this branch's past"
        );
    }

    #[tokio::test]
    async fn the_records_table_finds_a_branch_written_by_an_earlier_request() {
        let store = InMemoryReplayStore::new();
        let session = SessionId::new();
        let record = ReplayRecord {
            replay_id: ReplayId::new(),
            session_id: session,
            scope: ScopeId::new("t/p/r"),
            branch: BranchId::replay(7),
            from_event_id: EventId::new(),
            from_seq: 2,
            new_instruction: "x".into(),
            model: None,
            status: ReplayStatus::Completed,
            events: vec![],
            snapshots: vec![],
            error: None,
            created_at: now_ms(),
            finished_at: Some(now_ms()),
            readonly: true,
        };
        store.insert(&record).await.unwrap();
        assert_eq!(store.highest_branch_index(session).await.unwrap(), 7);
        let found = store.get(session, record.replay_id).await.unwrap();
        assert_eq!(found.unwrap().branch, BranchId::replay(7));
        assert_eq!(store.list(session, 10).await.unwrap().len(), 1);
        let mut other = record.clone();
        other.session_id = SessionId::new();
        assert!(store
            .get(other.session_id, record.replay_id)
            .await
            .unwrap()
            .is_none());
        assert!(store.update(&record).await.is_ok());
    }

    /// Appends the two events a continuation would write, through the branch handle it is
    /// given — the shape a real `AgentLoop` runner has, minus the LLM.
    struct ScriptedRunner;
    #[async_trait]
    impl ReplayRunner for ScriptedRunner {
        async fn run(&self, session: &Session, instruction: &str) -> Result<(), CoreError> {
            session
                .append(EventPayload::UserMessage(UserMessagePayload {
                    message_id: crate::ids::MessageId::new(),
                    content: Content::text(instruction),
                    attachments: vec![],
                }))
                .await?;
            session
                .append(EventPayload::AssistantMessage(AssistantMessagePayload {
                    message_id: crate::ids::MessageId::new(),
                    content: Content::text(format!("replayed: {instruction}")),
                    finish_reason: FinishReason::Stop,
                    tool_calls: vec![],
                }))
                .await?;
            Ok(())
        }
    }

    struct NoopRunner;
    #[async_trait]
    impl ReplayRunner for NoopRunner {
        async fn run(&self, _session: &Session, _instruction: &str) -> Result<(), CoreError> {
            Ok(())
        }
    }
}
