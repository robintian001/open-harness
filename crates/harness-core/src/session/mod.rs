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

use std::path::Path;
use std::sync::Arc;

use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::attribution::{AttributionIndex, AttributionRecorder, ChangeBlock, ChangeHunk};
use crate::chat::{context_hash, ChatMessage};
use crate::config::{AttributionConfig, GateConfig};
use crate::context::{estimate_history_tokens, UsageTracker};
use crate::error::{CoreError, Result};
use crate::event::payload::{
    AssistantMessagePayload, CompactionApplyPayload, Content, EndSeedPayload, EndSeedReason,
    EventPayload, FileChangePayload, IntentVersionRef, SeedRef, SystemMessagePayload,
    SystemMessageReason, ToolResultPayload, UserMessagePayload,
};
use crate::event::{frame, SessionEvent};
use crate::event_bus::EventBus;
use crate::gate::{
    run_batch, GateKind, GateLevel, GateOutcome, GateRecorder, GateReport, GateRunner, TestFailure,
    VerificationRun, VerificationStatus,
};
use crate::ids::{
    BranchId, ContentRef, EventId, MessageId, ScopeId, SessionId, TaskId, VerificationId,
};
use crate::persist::{now_ms, EventDraft, Projection, SessionPersistence, SessionStatus};

/// A session bound to a persistence backend.
pub struct Session {
    id: SessionId,
    scope: ScopeId,
    store: Arc<dyn SessionPersistence>,
    compaction: Option<Arc<dyn CompactionResolver>>,
    /// Held for the duration of one turn; a failed `try_lock` is the BUSY
    /// signal (§24.2 1007) rather than a queue.
    turn_lock: Arc<tokio::sync::Mutex<()>>,
    /// Token of the turn that currently holds the slot, so another task — or
    /// the CLI's `session cancel` — can ask it to stop (§22 cancel edge).
    active_cancel: Arc<std::sync::Mutex<Option<CancellationToken>>>,
    /// Live fan-out channel, decoupled from the durable log (§5.1). Shared
    /// across sessions by the [`SessionManager`](manager::SessionManager) so a
    /// server has a single broadcast point; a standalone session owns one.
    bus: Arc<EventBus>,
    /// Session-level attribution context (§14.1 / §14.2): the task and intent
    /// version an event belongs to when the caller does not name one. Kept on
    /// the handle rather than on `TurnOptions` because the manager caches
    /// `Arc<Session>`, so every connection to a session shares one context.
    attribution: std::sync::Mutex<Option<(Option<TaskId>, Option<IntentVersionRef>)>>,
    /// §32: the change blocks this session's tools produced, indexed live so a
    /// `(file, line)` query costs no disk and answers 1012 honestly when nothing
    /// owns the line. Mirrored into the store when the backend has the table.
    changes: AttributionRecorder,
    /// §33: this session's verification runs and the DAG bars registered against them,
    /// so a task cannot enter `running` while an upstream level is red (§33's
    /// precondition reading) and a `gate/run` has one place to land its verdicts.
    gates: GateRecorder,
    /// §34: the branch this handle writes to and reads as. `main` for an ordinary session;
    /// a replay handle names its `branch_N`, and that value is what lands in the §17.1
    /// envelope's `branch` column for everything the handle appends.
    branch: BranchId,
    /// §34: the seq the branch forked at. `u64::MAX` for the trunk, which sees every
    /// unpromoted-but-promoted branch it absorbed and nothing else.
    fork_seq: u64,
    /// §34: a replay branch is read-only until it is promoted, so a write through such a
    /// handle is refused with [`CoreError::ReplayReadonly`] (RPC 1010) rather than silently
    /// joining the trunk.
    readonly: bool,
}

impl Session {
    /// Bind `id` / `scope` to `store`, registering the session if new.
    pub async fn open(
        store: Arc<dyn SessionPersistence>,
        id: SessionId,
        scope: ScopeId,
    ) -> Result<Self> {
        store.ensure_session(id, scope.clone()).await?;
        let changes = Self::bind_attribution(id, &scope, &store);
        let gates = Self::bind_gates(id, &scope, &store);
        Ok(Self {
            id,
            scope,
            store,
            compaction: None,
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
            active_cancel: Arc::new(std::sync::Mutex::new(None)),
            bus: Arc::new(EventBus::with_default_capacity()),
            attribution: std::sync::Mutex::new(None),
            changes,
            gates,
            branch: BranchId::main(),
            fork_seq: u64::MAX,
            readonly: false,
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
        let changes = Self::bind_attribution(id, &scope, &store);
        let gates = Self::bind_gates(id, &scope, &store);
        Ok(Self {
            id,
            scope,
            store,
            compaction: None,
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
            active_cancel: Arc::new(std::sync::Mutex::new(None)),
            bus,
            attribution: std::sync::Mutex::new(None),
            changes,
            gates,
            branch: BranchId::main(),
            fork_seq: u64::MAX,
            readonly: false,
        })
    }

    /// §32: wire the attribution recorder to whatever change table the backend also
    /// holds, so one store is the whole truth for a session. A backend without the
    /// table keeps a process-local index, which is still correct: the event log can
    /// rebuild it (§15.2 step 3), and the rows are a projection of that log.
    fn bind_attribution(
        id: SessionId,
        scope: &ScopeId,
        store: &Arc<dyn SessionPersistence>,
    ) -> AttributionRecorder {
        let cfg = AttributionConfig::default();
        match store.attribution_store() {
            Some(table) => AttributionRecorder::with_store(cfg, id, scope.clone(), table),
            None => AttributionRecorder::new(cfg, id, scope.clone()),
        }
    }

    /// §33: same arrangement for the gate ledger — the run rows are a projection of the
    /// `gate/result@1` events, so a backend without the table still answers from the
    /// log (§33's replay path) and from the live ledger.
    fn bind_gates(
        id: SessionId,
        scope: &ScopeId,
        store: &Arc<dyn SessionPersistence>,
    ) -> GateRecorder {
        let cfg = GateConfig::default();
        match store.gate_store() {
            Some(table) => GateRecorder::with_store(cfg, id, scope.clone(), table),
            None => GateRecorder::new(cfg, id, scope.clone()),
        }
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
        // §34: a read-only branch cannot be written through, no matter which entry point
        // the caller came from — one check here is what keeps `tools/call`, `session/send`
        // and a stray `append` from each inventing their own answer to 1010.
        self.ensure_writable()?;
        let mut effective = draft.or(&self.attribution_draft());
        if effective.branch.is_none() && self.branch != BranchId::main() {
            effective.branch = Some(self.branch.clone());
        }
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

    /// §32: the live attribution recorder — the change blocks this session's tools
    /// produced, plus the budgets `[attribution]` gives it.
    pub fn changes(&self) -> &AttributionRecorder {
        &self.changes
    }

    /// Replace the attribution budgets on a freshly opened session (§29
    /// `[attribution]`). Blocks recorded before the call are re-indexed under the new
    /// per-file cap, so an embedder that narrows it does not keep stale rows.
    pub fn with_attribution_config(mut self, cfg: AttributionConfig) -> Self {
        self.changes = self.changes.with_config(cfg);
        self
    }

    /// §23 `post_process` → §32: the `file/change@1` payloads for the hunks a tool
    /// produced, with each `change_id` minted and each `supersedes` link resolved
    /// against the index as it stands. Nothing is written: the caller appends, and the
    /// loop hands the landed event back to [`Session::record_file_change`].
    pub fn plan_changes(&self, hunks: &[ChangeHunk]) -> Vec<FileChangePayload> {
        self.changes.plan_changes(hunks)
    }

    /// Index and persist a `file/change@1` that has landed (§32). Any other kind
    /// returns `None`, so a caller can feed it every event of a turn.
    pub async fn record_file_change(&self, ev: &SessionEvent) -> Result<Option<ChangeBlock>> {
        self.changes.record_event(ev).await
    }

    /// `(file, line)` → the change chain, current → original (§32).
    ///
    /// The live index answers first. When it has nothing — a session reopened after a
    /// restart, or a caller querying a file another process wrote — the persisted
    /// rows are replayed into a throwaway index and asked again, so the answer depends
    /// on the recorded history rather than on which process happens to hold the
    /// session. A line nobody owns is [`CoreError::AttributionMiss`] (1012, §24.2),
    /// spelled by exactly one function (`AttributionRecorder::lookup_or_miss`) so the
    /// two rounds cannot drift into two different 1012 messages.
    pub async fn attribution_lookup(&self, file: &Path, line: u32) -> Result<Vec<ChangeBlock>> {
        let chain = self.changes.lookup(file, line);
        if !chain.is_empty() {
            return Ok(chain);
        }
        if let Some(store) = self.changes.store_handle() {
            let rows = store.blocks_for_file(self.id, file).await?;
            let rebuilt = AttributionIndex::from_blocks(rows, None);
            let chain: Vec<ChangeBlock> = rebuilt.lookup(file, line).into_iter().cloned().collect();
            if !chain.is_empty() {
                return Ok(chain);
            }
        }
        self.changes.lookup_or_miss(file, line)
    }

    /// Change blocks for a task or an event, newest first (§24 `attribution/history`).
    ///
    /// A task filter prefers the durable rows, since asking "what did this task
    /// touch" across a restart is exactly the case the live index cannot see; an event
    /// filter stays in memory, where the chain walk belongs.
    pub async fn attribution_history(
        &self,
        task: Option<TaskId>,
        event: Option<EventId>,
        limit: usize,
    ) -> Result<Vec<ChangeBlock>> {
        let live = self.changes.history(task, event, limit);
        if !live.is_empty() || event.is_some() {
            return Ok(live);
        }
        match self.changes.store_handle() {
            Some(store) => Ok(store.history(self.id, task, None, limit as u32).await?),
            None => Ok(live),
        }
    }

    /// Rebuild this session's index from its log (§15.2 step 3). Called at open by
    /// [`SessionManager::open_in`] for a session that already existed, and available to
    /// an embedder that wants `attribution/lookup` answered from the live index rather
    /// than from the persisted rows.
    ///
    /// Reads only the events past the watermark: the rows below it are loaded by
    /// [`AttributionRecorder::hydrate`] from the table, which is what keeps a reopen
    /// proportional to what changed since the last flush rather than to the session's
    /// total history.
    pub async fn rebuild_attribution(&self) -> Result<usize> {
        let from = self.changes.watermark_seq().await?;
        let events = self.store.read(self.id, from, None).await?;
        self.changes.hydrate(&events).await
    }

    /// §33: the live gate ledger — this session's verification runs and the bars
    /// registered against them, plus the `[gate]` config that decides what a level runs.
    pub fn gates(&self) -> &GateRecorder {
        &self.gates
    }

    /// Replace the `[gate]` budgets/commands on a freshly opened session (§29). Runs
    /// recorded before the call stay in the ledger — history is not rewritten by a
    /// config change — but a level that drops out of `[gate].levels` stops clearing its
    /// bars until it is run again, which is the honest reading of §33.
    pub fn with_gate_config(mut self, cfg: GateConfig) -> Self {
        self.gates = self.gates.with_config(cfg);
        self
    }

    /// The event a verification of `task` anchors to (§33 `trace_event_id`), and the
    /// branch the result is filed under.
    ///
    /// The attribution chain first — a gate exists to check a change, so a run should
    /// point at the `file/change@1` it verifies — then the task's newest event, then the
    /// session's newest. A session with no event at all cannot be verified: 1005.
    pub async fn gate_trace_event(&self, task: TaskId) -> Result<(EventId, BranchId)> {
        const TAIL: u64 = 1024;
        let head = self.store.latest_seq(self.id).await?;
        let events = self
            .store
            .read(self.id, head.saturating_sub(TAIL), None)
            .await?;
        let found = events
            .iter()
            .rev()
            .find(|ev| {
                ev.task_id == Some(task) && matches!(ev.payload, EventPayload::FileChange(_))
            })
            .or_else(|| events.iter().rev().find(|ev| ev.task_id == Some(task)))
            .or_else(|| events.last());
        let ev = found.ok_or_else(|| {
            CoreError::EventNotFound(format!(
                "session {} has no event to anchor task {task}'s verification to",
                self.id
            ))
        })?;
        let id = ev.event_id.ok_or_else(|| {
            CoreError::EventNotFound(format!("event seq {} carries no identity (§17.1)", ev.seq))
        })?;
        Ok((id, ev.branch.clone()))
    }

    /// §33: run one level for one task and land one `gate/result@1` per command.
    ///
    /// Three §33 rules decide the shape. The level must be advertised, or the call is a
    /// config mistake rather than a verdict ([`CoreError::Gate`], not 1009 — the gate was
    /// asked about, not a task gated out of starting). An advertised level with no
    /// command reports `skipped`, which is neither green nor red. And the events land in
    /// **plan order** even when the runner finished out of order, so a replay of the log
    /// sees the same seq ordering (§19).
    ///
    /// A red run also opens its regression follow-up (§33 喂回) when
    /// `[gate].failure_generates_regression`; the follow-up is a pending row, never an
    /// event, because §17.3 has no `pending` verdict.
    pub async fn run_gate(
        &self,
        task: TaskId,
        level: GateLevel,
        kinds: Option<&[GateKind]>,
        runner: &dyn GateRunner,
    ) -> Result<GateReport> {
        if !self.gates.advertises(level) {
            return Err(CoreError::Gate(format!(
                "level {level} is not in [gate].levels, so there is nothing to run for task {task}"
            )));
        }
        let (trace, branch) = self.gate_trace_event(task).await?;
        let cfg = self.gates.config();
        let planned = self.gates.plan(level, kinds);
        let mut report = GateReport::default();

        if planned.is_empty() {
            let run = VerificationRun::skipped(
                self.id,
                self.scope.clone(),
                branch.as_str(),
                task,
                trace,
                level,
                GateKind::Manual,
                "[gate].per_level_commands has no entry for this level",
            );
            self.append_gate_result(&run).await?;
            self.gates.record_closed(&run).await?;
            report.runs.push(run);
            return Ok(report);
        }

        let branch = branch.as_str().to_string();
        let mut opens = Vec::with_capacity(planned.len());
        for plan in planned {
            let run = VerificationRun::open(
                self.id,
                self.scope.clone(),
                branch.clone(),
                task,
                trace,
                level,
                plan.kind,
                plan.command,
            );
            // The open row is durable before the command runs: a process killed
            // mid-verification leaves a `running` row rather than no row at all.
            self.gates.record_open(&run)?;
            self.gates.persist(&run).await?;
            opens.push(run);
        }

        for (mut run, outcome) in run_batch(opens, runner, cfg.parallelism).await {
            let finished = now_ms();
            match outcome {
                Ok(o) => run.apply(&o, finished),
                // A runner that could not answer is a red run with the reason written
                // down: §33 has no fourth verdict, and silently dropping the command
                // would let a level look green.
                Err(e) => {
                    let elapsed = run
                        .started_at
                        .map(|s| (finished - s).max(0) as u32)
                        .unwrap_or(0);
                    run.apply(
                        &GateOutcome::failed(
                            vec![TestFailure::new("runner", e.to_string())],
                            None,
                            elapsed,
                        ),
                        finished,
                    );
                }
            }
            self.append_gate_result(&run).await?;
            self.gates.record_closed(&run).await?;
            if run.status == VerificationStatus::Failed {
                if let Some(regression) = self.gates.record_regression(&run) {
                    self.gates.persist(&regression).await?;
                    report.regressions.push(regression);
                }
            }
            report.runs.push(run);
        }
        Ok(report)
    }

    /// The one place a `gate/result@1` is appended: the envelope states the anchor
    /// (§17.1's parent), the owning task (§17.1's `task_id`, required by gate events) and
    /// the branch the run was taken on.
    async fn append_gate_result(&self, run: &VerificationRun) -> Result<SessionEvent> {
        self.append_draft(
            EventPayload::GateResult(run.to_payload()),
            &EventDraft {
                parent: Some(run.trace_event_id),
                branch: Some(BranchId::new(run.branch.clone())),
                task_id: Some(run.task_id),
                ..Default::default()
            },
        )
        .await
    }

    /// One run by id: the live ledger first, then the rows (§24 `gate/status`).
    pub async fn gate_status(&self, id: VerificationId) -> Result<VerificationRun> {
        if let Some(run) = self.gates.get(id) {
            return Ok(run);
        }
        if let Some(store) = self.gates.store_handle() {
            if let Some(run) = store.get_run(self.id, id).await? {
                return Ok(run);
            }
        }
        self.gates.lookup_or_missing(id)
    }

    /// Runs for a task / level, newest first (§24 `gate/list`). Rows win over the live
    /// ledger for a task filter, the same reading `attribution/history` uses: asking
    /// across a restart is exactly what the in-memory table cannot see.
    pub async fn gate_history(
        &self,
        task: Option<TaskId>,
        level: Option<GateLevel>,
        limit: u32,
    ) -> Result<Vec<VerificationRun>> {
        if let Some(store) = self.gates.store_handle() {
            let rows = store.list_runs(self.id, task, level, limit).await?;
            if !rows.is_empty() {
                return Ok(rows);
            }
        }
        let mut live = match task {
            Some(task) => self.gates.runs_for(task),
            None => self.gates.runs(),
        };
        if let Some(level) = level {
            live.retain(|r| r.level == level);
        }
        live.reverse();
        live.truncate(limit.max(1) as usize);
        Ok(live)
    }

    /// Rebuild the ledger from its rows after a restart (§15.2), then from the log past
    /// the rows: a session imported from JSONL has no `verification_runs` at all, and
    /// §33's adjudication must still refuse a task whose bar is red.
    pub async fn rebuild_gates(&self) -> Result<usize> {
        let mut loaded = 0usize;
        if let Some(store) = self.gates.store_handle() {
            let rows = store.list_runs(self.id, None, None, u32::MAX).await?;
            loaded = rows.len();
            self.gates.hydrate(rows).await;
        }
        let events = self.store.read(self.id, 0, None).await?;
        Ok(loaded + self.gates.hydrate_from_log(&events))
    }

    /// Every persisted event, oldest first — the raw log, branches included.
    pub async fn read_all(&self) -> Result<Vec<SessionEvent>> {
        self.store.read(self.id, 0, None).await
    }

    /// §34: the branch this handle speaks for (`main` unless it is a replay handle).
    pub fn branch(&self) -> BranchId {
        self.branch.clone()
    }

    /// §34: whether this handle is the trunk.
    pub fn is_main(&self) -> bool {
        self.branch == BranchId::main()
    }

    /// §34: the seq this branch forked at (`u64::MAX` on the trunk).
    pub fn fork_seq(&self) -> u64 {
        self.fork_seq
    }

    /// §34: a branch handle that has not been promoted refuses writes (RPC 1010).
    pub fn is_readonly(&self) -> bool {
        self.readonly
    }

    /// The single sentence behind 1010 (§24.2), so no caller paraphrases it.
    pub fn ensure_writable(&self) -> Result<()> {
        if self.readonly {
            return Err(CoreError::ReplayReadonly(format!(
                "session {} is on branch {} and a replay branch is read-only until it is \
                 promoted (§34)",
                self.id, self.branch
            )));
        }
        Ok(())
    }

    /// §34: a second handle over the same session bound to `branch`.
    ///
    /// Deliberately shares the store, the bus and — the part that matters — the turn slot,
    /// so a replay running on a branch still occupies the session's single turn (§7-2) and
    /// cannot interleave with a live turn on the trunk. The attribution / gate recorders are
    /// re-bound to the same tables rather than cloned, because both read the branch off the
    /// rows they were given (§32/§33's `branch` column).
    pub fn for_branch(&self, branch: BranchId, fork_seq: u64, readonly: bool) -> Session {
        Session {
            id: self.id,
            scope: self.scope.clone(),
            store: Arc::clone(&self.store),
            compaction: self.compaction.clone(),
            turn_lock: Arc::clone(&self.turn_lock),
            active_cancel: Arc::clone(&self.active_cancel),
            bus: Arc::clone(&self.bus),
            attribution: std::sync::Mutex::new(
                *self.attribution.lock().unwrap_or_else(|e| e.into_inner()),
            ),
            changes: Self::bind_attribution(self.id, &self.scope, &self.store),
            gates: Self::bind_gates(self.id, &self.scope, &self.store),
            branch,
            fork_seq,
            readonly,
        }
    }

    /// §34: the branches the trunk has already absorbed, straight off the log — a promotion
    /// is an event, so there is no second place for the answer to disagree with.
    pub async fn promoted_branches(&self) -> Result<Vec<BranchId>> {
        Ok(crate::replay::promoted_branches(
            &self.store.read(self.id, 0, None).await?,
        ))
    }

    /// §34: this handle's view of the log — its own events plus the fork prefix (a branch)
    /// or the trunk plus everything promoted into it. Every derived reading of a session
    /// goes through here, which is what keeps a replay's steps out of the trunk's history.
    pub async fn visible_events(&self) -> Result<Vec<SessionEvent>> {
        let all = self.store.read(self.id, 0, None).await?;
        let promoted = if self.is_main() {
            crate::replay::promoted_branches(&all)
        } else {
            Vec::new()
        };
        Ok(all
            .into_iter()
            .filter(|ev| crate::replay::visible_to(&self.branch, self.fork_seq, &promoted, ev))
            .collect())
    }

    /// §34: only what this handle itself wrote, which is what a branch's step list is.
    pub async fn branch_events(&self) -> Result<Vec<SessionEvent>> {
        Ok(self
            .store
            .read(self.id, 0, None)
            .await?
            .into_iter()
            .filter(|ev| ev.branch == self.branch)
            .collect())
    }

    /// §15.3: the snapshot body for this handle's view up to `seq` — the same fold a cold
    /// reader performs, which is the equality §19's snapshot consistency test asserts.
    pub async fn snapshot_state_at(&self, up_to: u64) -> Result<crate::replay::SnapshotState> {
        let rows: Vec<SessionEvent> = self
            .visible_events()
            .await?
            .into_iter()
            .filter(|ev| ev.seq <= up_to)
            .collect();
        let history = events_to_history_with(&rows, self.compaction.as_deref());
        Ok(crate::replay::SnapshotState::new(
            history.clone(),
            u64::from(estimate_history_tokens(&history)),
        ))
    }

    /// §34: append the promotion decision on the trunk. Kept separate from `append_draft`
    /// because the promotion of a branch is written *by the trunk*, and a branch handle —
    /// writable or not — must not be able to announce its own promotion.
    pub async fn append_branch_promoted(
        &self,
        payload: crate::event::payload::BranchPromotedPayload,
    ) -> Result<SessionEvent> {
        if !self.is_main() {
            return Err(CoreError::Replay(format!(
                "a promotion is written by the trunk, not by branch {}",
                self.branch
            )));
        }
        self.append(EventPayload::BranchPromoted(payload)).await
    }

    /// Events with `seq > after_seq`.
    pub async fn read_after(&self, after_seq: u64) -> Result<Vec<SessionEvent>> {
        self.store.read(self.id, after_seq, None).await
    }

    pub async fn latest_seq(&self) -> Result<u64> {
        self.store.latest_seq(self.id).await
    }

    /// §17.2 `system/message@1`: put a message on the system channel.
    ///
    /// The three real producers are the harness talking to the model about the
    /// conversation rather than inside it — a recovered crash, a budget warning, a
    /// compaction note — and all three belong in the derived history, which is why
    /// [`message_from`] folds this kind in as [`Role::System`]
    /// ([`crate::chat::Role`]).
    pub async fn append_system(
        &self,
        content: Content,
        reason: SystemMessageReason,
    ) -> Result<SessionEvent> {
        self.append(EventPayload::SystemMessage(SystemMessagePayload {
            message_id: MessageId::new(),
            content,
            reason,
        }))
        .await
    }

    /// §17.2 `session/end-seed@1`: the boundary a derived history stops at.
    ///
    /// `last_seq` / `context_hash` are read *before* the seed is appended, so the
    /// seed describes the history the log held up to that point and not one that
    /// includes its own marker.
    pub async fn append_end_seed(&self, reason: EndSeedReason) -> Result<SessionEvent> {
        let seed = self.build_end_seed(reason).await?;
        self.append(seed).await
    }

    /// The seed payload for the log as it stands now, without writing it.
    pub async fn build_end_seed(&self, reason: EndSeedReason) -> Result<EventPayload> {
        let last_seq = self.latest_seq().await?;
        let history = self.derive_history().await?;
        Ok(EventPayload::SessionEndSeed(EndSeedPayload {
            seed_ref: SeedRef {
                last_seq,
                reason,
                context_hash: Some(history_hash(&history)),
            },
        }))
    }

    /// Close the session (§17.2): write the end seed that terminates the derived
    /// fold, so later appends stay durable but are no longer part of the history.
    ///
    /// Idempotent — closing twice reports the seed that is already there rather than
    /// appending a second boundary. `session_meta.status` is deliberately untouched:
    /// §24 exposes three statuses and `closed` is not one of them, so closure lives in
    /// the log, which is the truth (§5.1).
    pub async fn close(&self) -> Result<SessionEvent> {
        if let Some(existing) = self.find_end_seed().await? {
            return Ok(existing);
        }
        self.append_end_seed(EndSeedReason::Closed).await
    }

    /// Whether the log carries a closing end seed.
    pub async fn is_closed(&self) -> Result<bool> {
        Ok(self.find_end_seed().await?.is_some())
    }

    /// The last `session/end-seed@1` in the log, if any.
    async fn find_end_seed(&self) -> Result<Option<SessionEvent>> {
        Ok(self
            .read_all()
            .await?
            .into_iter()
            .rev()
            .find(|ev| matches!(ev.payload, EventPayload::SessionEndSeed(_))))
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
        // §34: a read-only branch does not get a turn at all — reporting `None` keeps the
        // shape this function already has ("somebody else is talking"), and the RPC path
        // uses [`Session::begin_turn`] where the caller needs the 1010 sentence.
        if self.readonly {
            return None;
        }
        self.turn_lock.try_lock().ok().map(|guard| TurnGuard {
            _guard: guard,
            session: self,
        })
    }

    /// Same as [`Session::try_begin_turn`] but reports
    /// [`CoreError::Busy`] instead of `None`.
    pub async fn begin_turn(&self) -> Result<TurnGuard<'_>> {
        self.ensure_writable()?;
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
    ///
    /// The stream is sealed with a trailing `session/end-seed@1` frame (§17.2), so a
    /// reader can tell a complete export from a partial one and can check the derived
    /// history it is supposed to reproduce. The seed goes into the *export*, not into
    /// the log: exporting a live session must not close it, and
    /// [`import_events`](crate::persist) skips an `exported` seed for that reason.
    pub async fn export_jsonl(&self) -> Result<Vec<u8>> {
        self.export_jsonl_sealed(EndSeedReason::Exported).await
    }

    /// Export sealed with a seed of the caller's choosing.
    ///
    /// Encoded from the log rather than handed to the backend's exporter, because the
    /// seed has to state what *this file* derives: `last_seq` is the last frame
    /// written and `context_hash` is the history the stream folds to
    /// ([`events_to_history`]). A reader can therefore check completeness and
    /// reproduce the conversation without a database (§19 snapshot consistency).
    pub async fn export_jsonl_sealed(&self, reason: EndSeedReason) -> Result<Vec<u8>> {
        // §34: an archive is a derived reading of the session, so it goes through the same
        // visible-set rule as the history — a trunk export carries the trunk's story plus the
        // branches that were promoted into it, and never somebody's private what-if. The seal
        // below therefore hashes exactly what the frames in this file fold to.
        let events = self.visible_events().await?;
        let mut bytes = Vec::new();
        for ev in &events {
            bytes.extend(frame::encode_line(ev).map_err(CoreError::Frame)?);
        }
        let last_seq = events.last().map(|e| e.seq).unwrap_or(0);
        let seed = EventPayload::SessionEndSeed(EndSeedPayload {
            seed_ref: SeedRef {
                last_seq,
                reason,
                context_hash: Some(history_hash(&events_to_history(&events))),
            },
        });
        // A hand-built frame: the export is not an append, so the backend never
        // assigns it a seq. It takes the address just past the log it seals, which is
        // what makes re-importing an export land one event after the last real one.
        let frame_event = crate::event::EventBuilder::new(last_seq + 1, now_ms(), self.id)
            .scope(self.scope.clone())
            .event_id(EventId::new())
            .build(seed);
        bytes.extend(frame::encode_line(&frame_event).map_err(CoreError::Frame)?);
        Ok(bytes)
    }

    /// Derive the LLM-facing history (§5.1: the log is the truth, the history
    /// is a view). Reads the cached projection and folds only the tail when the
    /// watermark is usable; otherwise replays from seq 0 and refreshes the
    /// cache.
    pub async fn derive_history(&self) -> Result<Vec<ChatMessage>> {
        if !self.is_main() {
            // §34: a branch's history is its fork prefix plus its own steps, and the cached
            // projection belongs to the trunk (`session_projection` is keyed by session, not
            // by branch). So a branch is always a cold fold, and never writes the cache.
            return Ok(self.replay(&self.visible_events().await?));
        }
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

        let raw_tail = self.store.read(self.id, watermark, None).await?;
        // §34: anything in the tail that is not the trunk's own — a replay branch's step, or
        // a promotion that just moved a branch into the trunk's view — changes which rows the
        // cache folded, so an incremental fold would be folding a different stream. Cold path.
        if raw_tail.iter().any(|ev| {
            ev.branch != BranchId::main() || matches!(ev.payload, EventPayload::BranchPromoted(_))
        }) {
            return self.rebuild_projection().await;
        }
        let tail = raw_tail;
        // A compaction sitting past the watermark has not been folded in yet,
        // and applying it needs per-message provenance an incremental fold
        // cannot carry — so it takes the full-replay path. An end seed does too:
        // it terminates the history, and an incremental fold has no way to say
        // "and nothing after this" to a cache that keeps climbing (§17.2).
        if tail
            .iter()
            .any(|ev| matches!(ev.payload, EventPayload::CompactionApply(_)) || is_end_seed(ev))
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
        let events = self.visible_events().await?;
        let (history, seqs) = events_to_history_provenance(&events, self.compaction.as_deref());
        let latest = events.last().map(|e| e.seq).unwrap_or(0);
        // A closed log caches the boundary, not the end: keeping the watermark at the
        // seed is what makes the next incremental read see the seed again and replay
        // from scratch, so a cached projection can never fold in conversation that
        // happened after the session ended (§19 cache/replay agreement).
        let watermark = events
            .iter()
            .find(|ev| is_end_seed(ev))
            .map(|ev| ev.seq)
            .unwrap_or(latest);
        let projection = Projection::of(watermark, history.clone());
        if self.is_main() {
            self.store.save_projection(self.id, &projection).await?;
        }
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
/// path instead. `session/end-seed@1` ends the fold: the seed is the boundary a
/// derived history stops at (§17.2), so anything after it stays durable but is
/// no longer conversation.
pub fn fold_into_history(history: &mut Vec<ChatMessage>, events: &[SessionEvent]) {
    for ev in events {
        if is_end_seed(ev) {
            break;
        }
        if let Some(m) = message_from(ev) {
            history.push(m);
        }
    }
}

/// Whether an event is the §17.2 history boundary.
pub fn is_end_seed(ev: &SessionEvent) -> bool {
    matches!(ev.payload, EventPayload::SessionEndSeed(_))
}

/// Split an exported stream into its events and the §17.2 seal frame, if the exporter
/// wrote one. A reader comparing an export against a log wants the events, not the
/// trailer that describes them — which is why the CLI counts frames through here.
pub fn split_end_seed(events: Vec<SessionEvent>) -> (Vec<SessionEvent>, Option<SessionEvent>) {
    let mut events = events;
    let seal = match events.last() {
        Some(ev) if is_end_seed(ev) => events.pop(),
        _ => None,
    };
    (events, seal)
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
        // §17.2: the system channel is part of the conversation the model sees —
        // a recovered crash, a budget warning and a compaction note all change what
        // the next request says.
        EventPayload::SystemMessage(SystemMessagePayload { content, .. }) => Some(ChatMessage {
            role: crate::chat::Role::System,
            content: content.clone(),
            tool_calls: Vec::new(),
            tool_call_id: None,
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
        // §17.2: the end seed terminates the derived history, both for a closed
        // session and for a sealed export being re-imported.
        if is_end_seed(ev) {
            break;
        }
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
    use crate::config::GateCommand;
    use crate::event::payload::{
        Content, EndSeedReason, FinishReason, SystemMessagePayload, SystemMessageReason,
        ToolCallRef, ToolResultStatus, TurnCause, TurnEndPayload, TurnStartPayload, TurnStatus,
    };
    use crate::event::EventBuilder;
    use crate::gate::StubGateRunner;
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

    /// §17.2 `system/message@1`: the harness's own statement belongs to the derived
    /// history — as a system turn, which is the only way a replay can tell it apart
    /// from something the model said.
    #[tokio::test]
    async fn a_system_message_folds_into_the_history_as_a_system_turn() {
        let s = session().await;
        s.append(EventPayload::UserMessage(UserMessagePayload {
            message_id: MessageId::new(),
            content: Content::text("go"),
            attachments: Vec::new(),
        }))
        .await
        .unwrap();
        let note = s
            .append_system(
                Content::text("budget nearly spent"),
                SystemMessageReason::Policy,
            )
            .await
            .unwrap();
        assert_eq!(note.payload.kind(), "system/message@1");
        let back = s.read_all().await.unwrap();
        assert!(matches!(
            &back[1].payload,
            EventPayload::SystemMessage(SystemMessagePayload {
                reason: SystemMessageReason::Policy,
                ..
            })
        ));
        let history = s.derive_history().await.unwrap();
        assert_eq!(history.len(), 2, "a system note is conversation context");
        assert_eq!(history[1].role, crate::chat::Role::System);
        assert_eq!(history[1].content.as_text(), Some("budget nearly spent"));
        // And the cached fold agrees with a cold replay of the same log (§19).
        assert_eq!(s.rebuild_projection().await.unwrap(), history);
    }

    /// §17.2 `session/end-seed@1`: the boundary a derived history stops at. Closing
    /// is idempotent, the log keeps accepting writes, and neither path may fold in
    /// text that arrived after the boundary.
    #[tokio::test]
    async fn closing_a_session_stops_the_history_but_not_the_log() {
        let s = session().await;
        for text in ["first", "second"] {
            s.append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(text),
                attachments: Vec::new(),
            }))
            .await
            .unwrap();
        }
        assert!(!s.is_closed().await.unwrap());
        let seed = s.close().await.unwrap();
        assert_eq!(seed.seq, 3);
        assert_eq!(seed.payload.kind(), "session/end-seed@1");
        assert!(s.is_closed().await.unwrap());

        // The seed describes the log it closes, not itself.
        let EventPayload::SessionEndSeed(end) = &seed.payload else {
            panic!("close must write an end seed")
        };
        assert_eq!(end.seed_ref.last_seq, 2);
        assert_eq!(end.seed_ref.reason, EndSeedReason::Closed);
        assert_eq!(
            end.seed_ref.context_hash.as_deref(),
            Some(history_hash(&s.replay(&s.read_all().await.unwrap()[..2])).as_str())
        );

        // Closing twice reports the boundary that exists instead of writing another.
        let again = s.close().await.unwrap();
        assert_eq!(again.event_id, seed.event_id);
        assert_eq!(
            s.read_all()
                .await
                .unwrap()
                .iter()
                .filter(|ev| is_end_seed(ev))
                .count(),
            1
        );

        // A closed session is still durable — it is just no longer a conversation.
        s.append(EventPayload::UserMessage(UserMessagePayload {
            message_id: MessageId::new(),
            content: Content::text("after the boundary"),
            attachments: Vec::new(),
        }))
        .await
        .unwrap();
        assert_eq!(s.read_all().await.unwrap().len(), 4);
        let incremental = s.derive_history().await.unwrap();
        assert_eq!(incremental.len(), 2, "the seed ends the derived history");
        assert_eq!(
            s.rebuild_projection().await.unwrap(),
            incremental,
            "and a cached projection must not fold in what came after it (§19)"
        );
        // Nothing above changed the boundary: the session is closed, and stays closed.
        assert!(s.is_closed().await.unwrap());
    }

    /// §33: append the one event a verification needs to exist — a task-stated message
    /// standing in for the change the gate is going to check.
    async fn seeded(task: TaskId) -> (Session, EventId) {
        let s = session().await;
        let ev = s
            .append_draft(
                EventPayload::UserMessage(UserMessagePayload {
                    message_id: MessageId::new(),
                    content: Content::text("change the code"),
                    attachments: Vec::new(),
                }),
                &EventDraft {
                    task_id: Some(task),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        (s, ev.event_id.expect("appended events carry an identity"))
    }

    fn l1_cfg() -> GateConfig {
        GateConfig {
            levels: vec![GateLevel::L1],
            per_level_commands: vec![
                GateCommand::new(GateLevel::L1, GateKind::Unit, &["cargo", "test"]),
                GateCommand::new(GateLevel::L1, GateKind::Lint, &["cargo", "clippy"]),
            ],
            ..GateConfig::default()
        }
    }

    #[tokio::test]
    async fn run_gate_lands_one_event_per_command_and_mirrors_the_rows() {
        let task = TaskId::new();
        let (s, anchor) = seeded(task).await;
        let s = s.with_gate_config(l1_cfg());
        let runner = StubGateRunner::scripted(vec![GateOutcome::passed(3), GateOutcome::passed(4)]);
        let report = s
            .run_gate(task, GateLevel::L1, None, &runner)
            .await
            .unwrap();

        assert_eq!(report.runs.len(), 2, "both L1 entries ran");
        assert!(report.passed());
        assert_eq!(
            runner.calls(),
            vec![
                (
                    task,
                    GateLevel::L1,
                    GateKind::Unit,
                    "cargo test".to_string()
                ),
                (
                    task,
                    GateLevel::L1,
                    GateKind::Lint,
                    "cargo clippy".to_string()
                ),
            ],
            "the gate runs the configured CI argv, in plan order (§33)"
        );

        let events = s.read_all().await.unwrap();
        let results: Vec<_> = events
            .iter()
            .filter(|ev| matches!(ev.payload, EventPayload::GateResult(_)))
            .collect();
        assert_eq!(results.len(), 2);
        assert_eq!(
            results[0].parent_event_id,
            Some(anchor),
            "a verdict hangs off the event it verifies (§17.1)"
        );
        assert_eq!(
            results[0].task_id,
            Some(task),
            "gate events name their task"
        );
        assert!(
            results[0].seq < results[1].seq,
            "the log keeps the plan order"
        );
        assert_eq!(
            results[1].seq,
            results[0].seq + 1,
            "nothing is interleaved between two commands of one level"
        );

        // The rows follow the events, so a restart can still answer (§15.2).
        let status = s.gate_status(report.runs[0].id).await.unwrap();
        assert_eq!(status.status, VerificationStatus::Passed);
        assert_eq!(status.id, report.runs[0].id);
        let history = s
            .gate_history(Some(task), Some(GateLevel::L1), 10)
            .await
            .unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(
            history[0].id, report.runs[1].id,
            "gate/list is newest first (§24)"
        );
    }

    #[tokio::test]
    async fn an_unadvertised_level_is_a_config_error_and_an_unconfigured_one_is_a_skip() {
        let task = TaskId::new();
        let (s, _anchor) = seeded(task).await;
        // L3 is not in the stock `[gate].levels`: asking for it is an operator mistake,
        // not a verdict — and not 1009, which is about a task's bars.
        let err = s
            .run_gate(task, GateLevel::L3, None, &StubGateRunner::passing())
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Gate(_)), "got {err:?}");

        // An advertised level with no command answers `skipped`, once, honestly.
        let s = s.with_gate_config(GateConfig {
            levels: vec![GateLevel::L2],
            per_level_commands: Vec::new(),
            ..GateConfig::default()
        });
        let report = s
            .run_gate(task, GateLevel::L2, None, &StubGateRunner::passing())
            .await
            .unwrap();
        assert_eq!(report.runs.len(), 1);
        assert_eq!(
            report.verdict(),
            crate::event::payload::GateVerdict::Skipped
        );
        assert!(!report.passed(), "a skip is not a green light (§33)");
        assert_eq!(
            s.read_all()
                .await
                .unwrap()
                .iter()
                .filter(|ev| matches!(ev.payload, EventPayload::GateResult(_)))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn a_red_run_feeds_a_regression_row_and_the_verdict_survives_a_restart() {
        use crate::gate::TaskDependency;

        let task = TaskId::new();
        let dependent = TaskId::new();
        let (s, _anchor) = seeded(task).await;
        let s = s.with_gate_config(l1_cfg());
        let runner = StubGateRunner::scripted(vec![
            GateOutcome::failed(vec![TestFailure::new("types", "mismatch")], Some(101), 4),
            GateOutcome::passed(5),
        ]);
        let report = s
            .run_gate(
                task,
                GateLevel::L1,
                Some(&[GateKind::Unit, GateKind::Lint]),
                &runner,
            )
            .await
            .unwrap();

        assert_eq!(report.verdict(), crate::event::payload::GateVerdict::Failed);
        assert_eq!(report.regressions.len(), 1, "§33's loop opened a follow-up");
        let regression = &report.regressions[0];
        assert_eq!(regression.status, VerificationStatus::Pending);
        assert_eq!(
            s.read_all()
                .await
                .unwrap()
                .iter()
                .filter(|ev| matches!(ev.payload, EventPayload::GateResult(_)))
                .count(),
            2,
            "the pending regression is a work item, never an event (§17.3)"
        );

        s.gates()
            .depend(TaskDependency::new(dependent, task, GateLevel::L1));
        assert!(
            s.gates().require_can_start(dependent).is_err(),
            "a red L1 keeps its dependent out of running"
        );

        // A second process over the same store: the *verdicts* come back from the rows,
        // the bars come back from whoever drives the DAG (§33's design note).
        let store = s.store().clone();
        let reopened = Session::open(store, s.id(), s.scope()).await.unwrap();
        reopened.rebuild_gates().await.unwrap();
        assert_eq!(
            reopened.gates().status_of(task, GateLevel::L1),
            Some(VerificationStatus::Failed)
        );
        assert!(
            reopened.gates().require_can_start(dependent).is_ok(),
            "edges are not runs: nobody has re-registered the bar yet"
        );
        reopened
            .gates()
            .depend(TaskDependency::new(dependent, task, GateLevel::L1));
        assert!(reopened.gates().require_can_start(dependent).is_err());
    }
}
