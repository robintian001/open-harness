//! §32 attribution index: the `(file, line) → change_id → event_id → task_id →
//! intent_version` inverse table behind "who changed this line".
//!
//! Two halves live here:
//!
//!   * [`AttributionIndex`] — the in-memory table, held by the live
//!     [`Session`](crate::session::Session) so a query never touches the disk. It
//!     stores *change blocks*, not bare line numbers: a block carries both the
//!     pre-change (`old_range`) and post-change (`new_range`) line span, and
//!     `supersedes` names the block the edit was based on. That chain is what
//!     survives line drift — later insertions and deletions move lines, but the
//!     change that produced a line stays reachable by walking backwards (§32,
//!     git-blame style segmented mapping).
//!   * [`AttributionStore`] — the durable projection of the same blocks,
//!     implemented in `harness-persist`. It is written from the same place the
//!     `file/change@1` event is appended, so the log stays the source of truth and
//!     the table stays rebuildable: [`AttributionRecorder::hydrate`] replays it from
//!     the `attribution_checkpoint` watermark (§15.2 step 3).
//!
//! The maintenance point is §23's `post_process` stage: the pipeline computes the
//! hunks a tool produced (diff by `similar`, in `harness-tools`) and hands them to
//! the loop, which appends one `file/change@1` per hunk and records the block.
//! Nothing here reads the workspace — an event stream is what makes attribution
//! survive a deleted file and replay on a branch (§34).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::config::AttributionConfig;
use crate::error::{CoreError, Result};
use crate::event::payload::{EventPayload, FileChangePayload};
use crate::event::SessionEvent;
use crate::ids::{ChangeId, EventId, IntentVersion, ScopeId, SessionId, TaskId};

/// A 1-based, inclusive span of lines in one view of a file (§32).
///
/// `start == end + 1` is the *empty* range and means "no lines were here": a pure
/// insertion's `old_range`, or a pure deletion's `new_range`. It is a legitimate
/// value rather than an error because a hunk really can add or remove without
/// touching existing lines, and encoding it as a range keeps the type a plain pair
/// instead of an `Option`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
pub struct LineRange {
    pub start: u32,
    pub end: u32,
}

impl LineRange {
    /// The span `start..=end`, normalised so an obviously inverted pair becomes a
    /// range rather than a broken one.
    pub fn new(start: u32, end: u32) -> Self {
        if end < start && start - end > 1 {
            Self {
                start: end,
                end: start,
            }
        } else {
            Self { start, end }
        }
    }

    /// A single line.
    pub fn point(line: u32) -> Self {
        let line = line.max(1);
        Self {
            start: line,
            end: line,
        }
    }

    /// The empty range sitting just before line `pos` — where an insertion lands
    /// when the old file had nothing there.
    pub fn empty_at(pos: u32) -> Self {
        let pos = pos.max(1);
        Self {
            start: pos,
            end: pos - 1,
        }
    }

    pub fn covers(&self, line: u32) -> bool {
        !self.is_empty() && line >= self.start && line <= self.end
    }

    /// The insertion / deletion marker form: `start > end`.
    pub fn is_empty(&self) -> bool {
        self.end < self.start
    }

    /// Number of lines spanned (0 for an empty range).
    pub fn len(&self) -> usize {
        if self.is_empty() {
            0
        } else {
            (self.end - self.start + 1) as usize
        }
    }

    /// Every line in the span; nothing for a marker range.
    pub fn lines(&self) -> impl Iterator<Item = u32> + Clone {
        if self.is_empty() {
            0..0
        } else {
            self.start..self.end + 1
        }
    }

    /// Move the whole span by `delta` lines, floored at line 1: an insertion above
    /// a block pushes everything below it down (§32 drift).
    pub fn shift_by(&self, delta: i64) -> Self {
        let moved = |l: u32| (i64::from(l) + delta).max(1) as u32;
        Self {
            start: moved(self.start),
            end: moved(self.end),
        }
    }

    /// A range is placeable when it starts on a real line and at most one line
    /// past its end (the empty form).
    pub fn is_valid(&self) -> bool {
        self.start >= 1 && self.start <= self.end + 1
    }
}

impl Default for LineRange {
    fn default() -> Self {
        Self { start: 1, end: 0 }
    }
}

/// One attributed change to a file (§32). An index-side object, never an event: the
/// event is `file/change@1`, and `event_id` is how the two agree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeBlock {
    pub change_id: ChangeId,
    pub file: PathBuf,
    /// Line span before the change (old-file view).
    pub old_range: LineRange,
    /// Line span after the change (new-file view).
    pub new_range: LineRange,
    /// The `file/change@1` that carries this change (§17.3).
    pub event_id: EventId,
    pub task_id: Option<TaskId>,
    pub intent_version: Option<IntentVersion>,
    /// The change this one was based on — the drift chain (§32).
    pub supersedes: Option<ChangeId>,
}

impl ChangeBlock {
    /// The block a `file/change@1` event states, given the envelope's identity and
    /// attribution context. `None` for any other kind, so the rebuild loop can feed
    /// this the whole log.
    pub fn from_event(ev: &SessionEvent) -> Option<Self> {
        let EventPayload::FileChange(p) = &ev.payload else {
            return None;
        };
        let event_id = ev.event_id?;
        Some(Self {
            change_id: p.change_id,
            file: p.file.clone().into_path_buf(),
            old_range: p.old_range,
            new_range: p.new_range,
            event_id,
            task_id: ev.task_id.or(p.task_id),
            intent_version: ev.intent_version.map(|(_, v)| v).or(p.intent_version),
            supersedes: p.supersedes,
        })
    }

    /// The wire payload this block states (§17.3).
    pub fn to_payload(&self) -> FileChangePayload {
        FileChangePayload {
            change_id: self.change_id,
            file: ChangeFile::from_path_buf(self.file.clone()),
            old_range: self.old_range,
            new_range: self.new_range,
            task_id: self.task_id,
            intent_version: self.intent_version,
            supersedes: self.supersedes,
            // A block is rebuilt from a landed event; the skill link is not a
            // `change_blocks` column, so the index-side copy stays silent and the
            // event JSON remains the source of truth (§11 / M7 B3).
            skill_id: None,
        }
    }
}

/// A change a tool produced, before it has an identity (§23 `post_process`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeHunk {
    pub file: PathBuf,
    pub old_range: LineRange,
    pub new_range: LineRange,
}

/// Why an attribution operation failed (§32).
#[derive(Debug, Error)]
pub enum AttributionError {
    /// A range the index cannot place: line 0, or a gap wider than one line
    /// between `start` and `end`.
    #[error("invalid line range {start}..{end} for {file}")]
    InvalidRange { file: String, start: u32, end: u32 },
    /// Nothing covers that line. This is the §24.2 code 1012 case: an honest "no
    /// recorded change owns this line", not a storage failure.
    #[error("no change block covers {file}:{line}")]
    Miss { file: String, line: u32 },
}

impl From<AttributionError> for CoreError {
    fn from(e: AttributionError) -> Self {
        match e {
            // The wire message is the `#[error]` sentence, not a bare `file:line`: an
            // RPC consumer sees 1012 plus text, and the text should read as an answer.
            AttributionError::Miss { .. } => CoreError::AttributionMiss(e.to_string()),
            other => CoreError::Attribution(other.to_string()),
        }
    }
}

/// The per-session inverse table (§32).
///
/// `blocks` is the §32 shape — file → its change blocks, ordered by
/// `new_range.start`. `index` is the line → change map that turns a point lookup
/// into a `BTreeMap` search rather than a scan of every block for the file, which
/// is what the §20 `< 5 ms at 10⁵ blocks` budget needs; the scan stays as the
/// fallback so a narrowed or evicted span cannot report the wrong owner. `order`
/// remembers the record sequence, so `history` needs no timestamp of its own.
#[derive(Debug, Default)]
pub struct AttributionIndex {
    blocks: HashMap<PathBuf, Vec<ChangeBlock>>,
    index: HashMap<PathBuf, BTreeMap<u32, ChangeId>>,
    by_event: HashMap<EventId, ChangeId>,
    by_change: HashMap<ChangeId, PathBuf>,
    /// Record order, oldest first. Evicted ids are skipped lazily.
    order: Vec<ChangeId>,
    /// Ids some other block names as its base: never evict those, or the drift
    /// chain would break mid-walk (§32).
    referenced: HashSet<ChangeId>,
    cap: Option<usize>,
}

impl AttributionIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// An index holding at most `cap` blocks per file (§29 `max_blocks_per_file`),
    /// dropping the oldest unreferenced ones.
    pub fn with_cap(cap: usize) -> Self {
        Self {
            cap: Some(cap),
            ..Default::default()
        }
    }

    /// §23 `post_process` calls this: register one change block.
    ///
    /// A block whose span covers a line takes ownership of that line — later
    /// records win, which is the "who changed this line" answer — and the file's
    /// block list stays sorted by `new_range.start`.
    pub fn record_change(&mut self, block: ChangeBlock) -> Result<(), AttributionError> {
        if !block.new_range.is_valid() || !block.old_range.is_valid() {
            return Err(AttributionError::InvalidRange {
                file: block.file.display().to_string(),
                start: block.new_range.start,
                end: block.new_range.end,
            });
        }
        let file = block.file.clone();
        let change_id = block.change_id;
        let event_id = block.event_id;
        let start = block.new_range.start;
        let lines: Vec<u32> = block.new_range.lines().collect();
        if let Some(base) = block.supersedes {
            self.referenced.insert(base);
        }
        let list = self.blocks.entry(file.clone()).or_default();
        // `Ok(i) + 1` puts a same-start block *after* the one already there, so two
        // changes anchored at the same line read oldest-first and the newest wins a
        // lookup.
        let pos = match list.binary_search_by(|b| b.new_range.start.cmp(&start)) {
            Ok(i) => i + 1,
            Err(i) => i,
        };
        list.insert(pos, block);
        self.by_change.insert(change_id, file.clone());
        self.by_event.insert(event_id, change_id);
        self.order.push(change_id);
        let map = self.index.entry(file.clone()).or_default();
        for line in lines {
            map.insert(line, change_id);
        }
        if let Some(cap) = self.cap {
            self.evict_to_cap(&file, cap);
        }
        Ok(())
    }

    /// The chain for one line, current → original (§32 lookup semantics).
    ///
    /// Every block on the drift chain comes back, so a caller can take the head
    /// (who owns the line now) or the tail (where the content came from).
    pub fn lookup(&self, file: &Path, line: u32) -> Vec<&ChangeBlock> {
        self.latest(file, line)
            .map(|b| self.chain(b.change_id))
            .unwrap_or_default()
    }

    /// The block that currently owns `(file, line)`, if any.
    pub fn latest(&self, file: &Path, line: u32) -> Option<&ChangeBlock> {
        if let Some(block) = self
            .index
            .get(file)
            .and_then(|m| m.get(&line))
            .and_then(|id| self.change(*id))
        {
            // A stale map entry (the block's span moved under it) must not be
            // reported as the owner of a line it no longer covers.
            if block.new_range.covers(line) {
                return Some(block);
            }
        }
        self.blocks
            .get(file)?
            .iter()
            .rev()
            .find(|b| b.new_range.covers(line))
    }

    /// Walk the `supersedes` chain from a block to the original change. Cycle-safe
    /// (a malformed chain stops at the repeat instead of spinning) and tolerant of a
    /// link whose block is absent — a partial watermark reads as a short chain.
    pub fn chain(&self, id: ChangeId) -> Vec<&ChangeBlock> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut cursor = Some(id);
        while let Some(cur) = cursor {
            if !seen.insert(cur) {
                break;
            }
            let Some(block) = self.change(cur) else {
                break;
            };
            cursor = block.supersedes;
            out.push(block);
        }
        out
    }

    /// The block a change id names.
    pub fn change(&self, id: ChangeId) -> Option<&ChangeBlock> {
        let file = self.by_change.get(&id)?;
        self.blocks.get(file)?.iter().find(|b| b.change_id == id)
    }

    /// The change a `file/change@1` event carried (§19's jump contract: event →
    /// change).
    pub fn change_for_event(&self, event: EventId) -> Option<&ChangeBlock> {
        self.by_event.get(&event).and_then(|id| self.change(*id))
    }

    /// Blocks matching a task or an event, newest first (§24
    /// `attribution/history`). Naming an event answers with that change and its
    /// chain, since "where did this come from" is the useful follow-up.
    pub fn history(
        &self,
        task: Option<TaskId>,
        event: Option<EventId>,
        limit: usize,
    ) -> Vec<ChangeBlock> {
        if let Some(id) = event.and_then(|e| self.by_event.get(&e).copied()) {
            return self.chain(id).iter().map(|b| (*b).clone()).collect();
        }
        let mut out: Vec<ChangeBlock> = Vec::new();
        for id in self.order.iter().rev() {
            if out.len() >= limit {
                break;
            }
            let Some(block) = self.change(*id) else {
                continue;
            };
            if task.is_some() && block.task_id != task {
                continue;
            }
            out.push(block.clone());
        }
        out
    }

    pub fn len(&self) -> usize {
        self.by_change.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_change.is_empty()
    }

    /// Files the index knows about, sorted so a report is deterministic.
    pub fn files(&self) -> Vec<PathBuf> {
        let mut files: Vec<PathBuf> = self.blocks.keys().cloned().collect();
        files.sort();
        files
    }

    /// Every block for one file, in `new_range.start` order.
    pub fn blocks_for(&self, file: &Path) -> &[ChangeBlock] {
        self.blocks.get(file).map(Vec::as_slice).unwrap_or(&[])
    }

    /// All blocks, oldest record first: what a persistence write or a debug dump
    /// needs, and what a rebuild is compared against.
    pub fn all_blocks(&self) -> Vec<ChangeBlock> {
        let mut out = Vec::with_capacity(self.order.len());
        for id in &self.order {
            if let Some(b) = self.change(*id) {
                out.push(b.clone());
            }
        }
        out
    }

    /// Rebuild an index from persisted blocks, in the order they were written.
    /// A `supersedes` link to something absent is kept as stated rather than
    /// dropped: the walk stops there, which is the honest reading of a partial
    /// watermark (§32 recovery).
    pub fn from_blocks<I: IntoIterator<Item = ChangeBlock>>(iter: I, cap: Option<usize>) -> Self {
        let mut idx = match cap {
            Some(c) => Self::with_cap(c),
            None => Self::new(),
        };
        for block in iter {
            // `record_change` only rejects a range the writer would never have
            // produced, so a rebuild of stored rows is infallible in practice; a
            // rejected row is skipped loudly rather than aborting the load.
            if let Err(e) = idx.record_change(block) {
                tracing::debug!(error = %e, "attribution rebuild skipped a block");
            }
        }
        idx
    }

    /// Drop the oldest unreferenced blocks for `file` until it holds `cap`, handing
    /// each dropped line to the next-newest block that covers it rather than leaving
    /// a hole.
    fn evict_to_cap(&mut self, file: &Path, cap: usize) {
        let Some(list) = self.blocks.get_mut(file) else {
            return;
        };
        if list.len() <= cap {
            return;
        }
        let mut doomed: Vec<ChangeId> = Vec::new();
        // Oldest first, and never the newest block: an index whose current state is
        // missing would answer 1012 for lines that are on disk.
        for block in list.iter().take(list.len() - 1) {
            if list.len() - doomed.len() <= cap {
                break;
            }
            if !self.referenced.contains(&block.change_id) {
                doomed.push(block.change_id);
            }
        }
        if doomed.is_empty() {
            return;
        }
        list.retain(|b| !doomed.contains(&b.change_id));
        let kept: Vec<ChangeBlock> = list.clone();
        let map = self.index.entry(file.to_path_buf()).or_default();
        for id in &doomed {
            if let Some(evicted) = self.by_change.remove(id) {
                let _ = evicted;
            }
            self.by_event.retain(|_, v| v != id);
        }
        // Re-point every line of the file from scratch: cheaper and less subtle than
        // patching only the lines the doomed blocks owned.
        map.clear();
        for block in kept.iter().rev() {
            for line in block.new_range.lines() {
                map.entry(line).or_insert(block.change_id);
            }
        }
    }
}

/// The live attribution state for one session: the index, the config budgets and
/// the durable store the blocks are mirrored into (§32).
///
/// Safe to share and to call from a tool pipeline: the index sits behind an
/// ordinary mutex, held only for in-memory work and never across an `.await`.
pub struct AttributionRecorder {
    index: Mutex<AttributionIndex>,
    cfg: AttributionConfig,
    session: SessionId,
    scope: ScopeId,
    store: Option<Arc<dyn AttributionStore>>,
    /// Blocks written since the last `attribution_checkpoint` row (§32 recovery
    /// watermark).
    since_checkpoint: Mutex<usize>,
}

impl Default for AttributionRecorder {
    fn default() -> Self {
        Self::new(
            AttributionConfig::default(),
            SessionId::new(),
            ScopeId::default_local(),
        )
    }
}

impl std::fmt::Debug for AttributionRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttributionRecorder")
            .field("session", &self.session)
            .field("scope", &self.scope)
            .field("enabled", &self.cfg.enabled)
            .field("blocks", &self.len())
            .finish()
    }
}

impl AttributionRecorder {
    pub fn new(cfg: AttributionConfig, session: SessionId, scope: ScopeId) -> Self {
        Self {
            index: Mutex::new(AttributionIndex::with_cap(cfg.max_blocks_per_file as usize)),
            cfg,
            session,
            scope,
            store: None,
            since_checkpoint: Mutex::new(0),
        }
    }

    /// A recorder that also writes its blocks to `store`. Without one the index is
    /// process-local and a restart rebuilds it from the log (§15.2).
    pub fn with_store(
        cfg: AttributionConfig,
        session: SessionId,
        scope: ScopeId,
        store: Arc<dyn AttributionStore>,
    ) -> Self {
        Self {
            store: Some(store),
            ..Self::new(cfg, session, scope)
        }
    }

    /// Swap the budgets on a recorder while keeping what it already knows, which is
    /// how `[attribution]` reaches a session that opened with the defaults. The blocks
    /// are re-indexed under the new per-file cap rather than carried over verbatim, so
    /// narrowing the cap actually narrows the answer.
    pub fn with_config(&self, cfg: AttributionConfig) -> Self {
        Self {
            index: Mutex::new(AttributionIndex::from_blocks(
                self.guard().all_blocks(),
                Some(cfg.max_blocks_per_file as usize),
            )),
            cfg,
            session: self.session,
            scope: self.scope.clone(),
            store: self.store.clone(),
            since_checkpoint: Mutex::new(0),
        }
    }

    /// The change table this recorder mirrors to, if any (§32).
    pub fn store_handle(&self) -> Option<Arc<dyn AttributionStore>> {
        self.store.clone()
    }

    pub fn config(&self) -> &AttributionConfig {
        &self.cfg
    }

    pub fn session(&self) -> SessionId {
        self.session
    }

    pub fn scope(&self) -> &ScopeId {
        &self.scope
    }

    pub fn is_enabled(&self) -> bool {
        self.cfg.enabled
    }

    /// Is anything indexed?
    pub fn has_blocks(&self) -> bool {
        !self.is_empty()
    }

    /// The §23 `post_process` entry: turn the hunks a tool produced into the
    /// `file/change@1` payloads to append, minting each `change_id` and resolving
    /// each `supersedes` link against the index as it stands.
    ///
    /// Nothing is written here — an event that fails to append must not leave a
    /// block behind, since the log is what a rebuild reads (§17). Two hunks of one
    /// call chain to each other on purpose: the second is based on the state the
    /// first left, so the drift chain is per-change rather than per-call.
    pub fn plan_changes(&self, hunks: &[ChangeHunk]) -> Vec<FileChangePayload> {
        if !self.cfg.enabled {
            return Vec::new();
        }
        let idx = self.guard();
        let mut staged: HashMap<PathBuf, ChangeId> = HashMap::new();
        let mut out = Vec::with_capacity(hunks.len());
        for hunk in hunks {
            if !hunk.new_range.is_valid() || !hunk.old_range.is_valid() {
                tracing::debug!(
                    file = %hunk.file.display(),
                    "attribution skipped a hunk with an unplaceable range"
                );
                continue;
            }
            let supersedes = staged
                .get(&hunk.file)
                .copied()
                .or_else(|| base_of(&idx, hunk));
            let change_id = ChangeId::new();
            out.push(FileChangePayload {
                change_id,
                file: ChangeFile::from_path_buf(hunk.file.clone()),
                old_range: hunk.old_range,
                new_range: hunk.new_range,
                // The envelope carries the authoritative task / intent (§17.1);
                // stating them here would let a caller disagree with the DAG.
                task_id: None,
                intent_version: None,
                supersedes,
                // The loop stamps a skill only when it can attribute one (§11 / M7 B3);
                // a bare diff has none.
                skill_id: None,
            });
            staged.insert(hunk.file.clone(), change_id);
        }
        out
    }

    /// Index a `file/change@1` that has landed, and mirror it to the store.
    ///
    /// `None` for any other kind. Idempotent on `change_id`, so a retried write
    /// cannot fork a chain. An attribution failure is returned but never unwrites the
    /// event: the table is a projection of the log, not its precondition (§17).
    pub async fn record_event(&self, ev: &SessionEvent) -> Result<Option<ChangeBlock>> {
        if !self.cfg.enabled {
            return Ok(None);
        }
        let Some(block) = ChangeBlock::from_event(ev) else {
            return Ok(None);
        };
        let fresh = {
            let mut idx = self.guard();
            if idx.change(block.change_id).is_some() {
                None
            } else {
                idx.record_change(block.clone())?;
                Some(block.clone())
            }
        };
        let Some(block) = fresh else {
            return Ok(None);
        };
        let Some(store) = &self.store else {
            return Ok(Some(block));
        };
        store
            .insert_blocks(self.session, &self.scope, std::slice::from_ref(&block))
            .await?;
        let due = {
            let mut c = self
                .since_checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *c += 1;
            if *c >= self.cfg.checkpoint_every_n_records.max(1) as usize {
                *c = 0;
                true
            } else {
                false
            }
        };
        // §32: the watermark names the last event folded in, so a restart replays
        // only what came after it.
        if due {
            store.save_checkpoint(self.session, &block.event_id).await?;
        }
        Ok(Some(block))
    }

    /// `(file, line)` → the change chain, current → original (§32).
    ///
    /// Bounded by `[attribution].lookup_budget_ms` when set: the walk stops at a
    /// block boundary once the budget is spent and says so in the log, which keeps
    /// the §20 latency promise instead of silently returning a longer chain.
    pub fn lookup(&self, file: &Path, line: u32) -> Vec<ChangeBlock> {
        let budget = (self.cfg.lookup_budget_ms > 0)
            .then(|| Duration::from_millis(self.cfg.lookup_budget_ms));
        let started = Instant::now();
        let head = {
            let idx = self.guard();
            idx.latest(file, line).map(|b| b.change_id)
        };
        let Some(head) = head else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut cursor = Some(head);
        while let Some(cur) = cursor {
            if !seen.insert(cur) {
                break;
            }
            let Some(block) = self.guard().change(cur).cloned() else {
                break;
            };
            cursor = block.supersedes;
            out.push(block);
            if budget.is_some_and(|b| started.elapsed() > b) {
                tracing::warn!(
                    file = %file.display(),
                    line,
                    depth = out.len(),
                    "attribution lookup hit its budget (§20)"
                );
                break;
            }
        }
        out
    }

    /// A miss stated as the §24.2 error rather than an empty list, for the RPC.
    ///
    /// This is the only place that spells 1012 for "nobody owns this line", so the
    /// live-index round and the cold-table round of `Session::attribution_lookup`
    /// cannot drift into two different messages for the same answer.
    pub fn lookup_or_miss(&self, file: &Path, line: u32) -> Result<Vec<ChangeBlock>> {
        let chain = self.lookup(file, line);
        if chain.is_empty() {
            return Err(AttributionError::Miss {
                file: file.display().to_string(),
                line,
            }
            .into());
        }
        Ok(chain)
    }

    /// Change blocks matching a task or an event, newest first.
    pub fn history(
        &self,
        task: Option<TaskId>,
        event: Option<EventId>,
        limit: usize,
    ) -> Vec<ChangeBlock> {
        self.guard().history(task, event, limit)
    }

    /// The seq the index was last flushed at, `0` when there is no watermark
    /// (§15.2 step 3). Lets a caller read only the tail of the log rather than all of
    /// it before handing the events to [`Self::hydrate`].
    pub async fn watermark_seq(&self) -> Result<u64> {
        match &self.store {
            Some(store) => Ok(store
                .load_checkpoint(self.session)
                .await?
                .map(|c| c.last_seq)
                .unwrap_or(0)),
            None => Ok(0),
        }
    }

    /// Load the persisted blocks, then replay any `file/change@1` past the stored
    /// watermark on top (§32 recovery, §15.2 step 3).
    ///
    /// Returns how many blocks the index now holds. Rows and events describe the
    /// same changes with the same ids, so the overlap is absorbed by
    /// `record_change`'s idempotence rather than a second bookkeeping set.
    pub async fn hydrate(&self, events: &[SessionEvent]) -> Result<usize> {
        if !self.cfg.enabled {
            return Ok(0);
        }
        let watermark = match &self.store {
            Some(store) => store
                .load_checkpoint(self.session)
                .await?
                .map(|c| c.last_seq)
                .unwrap_or(0),
            None => 0,
        };
        if let Some(store) = &self.store {
            let rows = store.blocks(self.session).await?;
            let mut idx = self.guard();
            for block in rows {
                if idx.change(block.change_id).is_none() {
                    let _ = idx.record_change(block);
                }
            }
        }
        for ev in events {
            if ev.seq <= watermark {
                continue;
            }
            let Some(block) = ChangeBlock::from_event(ev) else {
                continue;
            };
            let mut idx = self.guard();
            if idx.change(block.change_id).is_none() {
                let _ = idx.record_change(block);
            }
        }
        Ok(self.len())
    }

    /// Rebuild an index for a session purely from its event log — no store rows
    /// involved. Used by a cold start on a backend with no attribution table, and by
    /// the §20 cold-rebuild budget.
    pub fn rebuild_from_events(
        cfg: AttributionConfig,
        session: SessionId,
        scope: ScopeId,
        events: &[SessionEvent],
    ) -> Self {
        let rec = Self::new(cfg, session, scope);
        for ev in events {
            if let Some(block) = ChangeBlock::from_event(ev) {
                let _ = rec.guard().record_change(block);
            }
        }
        rec
    }

    pub fn len(&self) -> usize {
        self.guard().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn files(&self) -> Vec<PathBuf> {
        self.guard().files()
    }

    pub fn all_blocks(&self) -> Vec<ChangeBlock> {
        self.guard().all_blocks()
    }

    /// The index, without panicking on a poisoned mutex: an attribution failure must
    /// not take the session's log down with it.
    fn guard(&self) -> std::sync::MutexGuard<'_, AttributionIndex> {
        self.index.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Which change a hunk is based on: the block that owned the first line the hunk
/// reads from. An insertion into untouched space has no base and roots a new chain.
fn base_of(idx: &AttributionIndex, hunk: &ChangeHunk) -> Option<ChangeId> {
    let anchor = if hunk.old_range.is_empty() {
        hunk.old_range.start.max(1)
    } else {
        hunk.old_range.start
    };
    idx.latest(&hunk.file, anchor)
        .or_else(|| idx.latest(&hunk.file, anchor.saturating_sub(1).max(1)))
        .map(|b| b.change_id)
}

/// `file/change@1`'s file field, a workspace-relative path on the wire (§17.3).
///
/// A newtype over `String` rather than a `PathBuf` because the wire form has to be
/// portable: a `PathBuf` would serialise a host-specific separator into a session
/// log replayed elsewhere, which would break §17.4's replay-equals-replay promise.
/// [`ChangeFile::as_str`] keeps the `/` separators as written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct ChangeFile(String);

impl ChangeFile {
    pub fn new(s: impl Into<String>) -> Self {
        Self(normalise_relative(&s.into()))
    }

    pub fn from_path_buf(p: PathBuf) -> Self {
        Self(normalise_relative(&p.to_string_lossy()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_path_buf(self) -> PathBuf {
        PathBuf::from(self.0)
    }
}

/// Strip a `./` prefix and any trailing slash, so one file has one index key and
/// one spelling in the log.
fn normalise_relative(raw: &str) -> String {
    let mut s = raw.trim().replace('\\', "/");
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    while s.ends_with('/') && s.len() > 1 {
        s.pop();
    }
    s
}

/// One `attribution_checkpoint` row: the watermark §32 replays from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributionCheckpoint {
    pub session_id: SessionId,
    pub last_event_id: EventId,
    /// The `seq` that event was written at, resolved on read: the table stores the
    /// identity alone, so a watermark cannot disagree with the log.
    pub last_seq: u64,
    pub rebuilt_at: i64,
}

/// The durable change-block table (§32, implemented in `harness-persist`).
///
/// Every read is per session and each row carries its `scope`, so the §27 tenant
/// filter is a `WHERE` clause rather than a convention.
#[async_trait]
pub trait AttributionStore: Send + Sync {
    /// Insert blocks for a session. Idempotent on `change_id`: retrying a
    /// partially-applied tool call must not create a second chain.
    async fn insert_blocks(
        &self,
        session: SessionId,
        scope: &ScopeId,
        blocks: &[ChangeBlock],
    ) -> Result<()>;

    /// Every block for a file, oldest record first.
    async fn blocks_for_file(&self, session: SessionId, file: &Path) -> Result<Vec<ChangeBlock>>;

    /// Every block for a session, oldest record first.
    async fn blocks(&self, session: SessionId) -> Result<Vec<ChangeBlock>>;

    /// Blocks matching a task or an event, newest first.
    async fn history(
        &self,
        session: SessionId,
        task: Option<TaskId>,
        event: Option<EventId>,
        limit: u32,
    ) -> Result<Vec<ChangeBlock>>;

    /// Record the replay watermark (§32 recovery).
    async fn save_checkpoint(&self, session: SessionId, last_event_id: &EventId) -> Result<()>;

    /// The stored watermark, if any.
    async fn load_checkpoint(&self, session: SessionId) -> Result<Option<AttributionCheckpoint>>;

    /// A file was deleted: stop blaming a change for lines that no longer exist
    /// (§32). Backends without the rows keep the default no-op.
    async fn forget_file(&self, session: SessionId, file: &Path) -> Result<u64> {
        let _ = (session, file);
        Ok(0)
    }
}

/// The reference store on plain vectors, mirroring
/// [`InMemoryPersistence`](crate::persist::InMemoryPersistence): the same
/// idempotency and ordering contract, no disk.
#[derive(Debug, Default)]
pub struct InMemoryAttributionStore {
    inner: Mutex<MemoryAttribution>,
}

#[derive(Debug, Default)]
struct MemoryAttribution {
    /// `(session, block)` pairs in insert order.
    rows: Vec<(SessionId, ChangeBlock)>,
    checkpoints: HashMap<SessionId, (EventId, u64, i64)>,
}

impl InMemoryAttributionStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.guard().rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn checkpoints_written(&self, session: SessionId) -> Option<EventId> {
        self.guard().checkpoints.get(&session).map(|c| c.0)
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, MemoryAttribution> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[async_trait]
impl AttributionStore for InMemoryAttributionStore {
    async fn insert_blocks(
        &self,
        session: SessionId,
        _scope: &ScopeId,
        blocks: &[ChangeBlock],
    ) -> Result<()> {
        let mut m = self.guard();
        for block in blocks {
            if m.rows
                .iter()
                .any(|(s, b)| *s == session && b.change_id == block.change_id)
            {
                continue;
            }
            m.rows.push((session, block.clone()));
        }
        Ok(())
    }

    async fn blocks_for_file(&self, session: SessionId, file: &Path) -> Result<Vec<ChangeBlock>> {
        Ok(self
            .guard()
            .rows
            .iter()
            .filter(|(s, b)| *s == session && b.file == file)
            .map(|(_, b)| b.clone())
            .collect())
    }

    async fn blocks(&self, session: SessionId) -> Result<Vec<ChangeBlock>> {
        Ok(self
            .guard()
            .rows
            .iter()
            .filter(|(s, _)| *s == session)
            .map(|(_, b)| b.clone())
            .collect())
    }

    async fn history(
        &self,
        session: SessionId,
        task: Option<TaskId>,
        event: Option<EventId>,
        limit: u32,
    ) -> Result<Vec<ChangeBlock>> {
        let rows: Vec<ChangeBlock> = self
            .guard()
            .rows
            .iter()
            .filter(|(s, b)| {
                *s == session
                    && event.is_none_or(|e| b.event_id == e)
                    && task.is_none_or(|t| b.task_id == Some(t))
            })
            .map(|(_, b)| b.clone())
            .collect();
        Ok(rows.into_iter().rev().take(limit.max(1) as usize).collect())
    }

    async fn save_checkpoint(&self, session: SessionId, last_event_id: &EventId) -> Result<()> {
        // The reference store has no seq column, so its watermark counts the rows it
        // has seen; the SQLite store joins the real `events.seq` instead (§32).
        let seq = self.guard().rows.len() as u64 + 1;
        self.guard()
            .checkpoints
            .insert(session, (*last_event_id, seq, crate::persist::now_ms()));
        Ok(())
    }

    async fn load_checkpoint(&self, session: SessionId) -> Result<Option<AttributionCheckpoint>> {
        Ok(self
            .guard()
            .checkpoints
            .get(&session)
            .map(|(id, seq, at)| AttributionCheckpoint {
                session_id: session,
                last_event_id: *id,
                last_seq: *seq,
                rebuilt_at: *at,
            }))
    }

    async fn forget_file(&self, session: SessionId, file: &Path) -> Result<u64> {
        let mut m = self.guard();
        let before = m.rows.len();
        m.rows.retain(|(s, b)| !(*s == session && b.file == file));
        Ok((before - m.rows.len()) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::EventBuilder;
    use crate::ids::{IntentId, SessionId};

    fn block(
        file: &str,
        old: (u32, u32),
        new: (u32, u32),
        supersedes: Option<ChangeId>,
    ) -> ChangeBlock {
        ChangeBlock {
            change_id: ChangeId::new(),
            file: PathBuf::from(file),
            old_range: LineRange::new(old.0, old.1),
            new_range: LineRange::new(new.0, new.1),
            event_id: EventId::new(),
            task_id: None,
            intent_version: None,
            supersedes,
        }
    }

    fn change_event(session: SessionId, seq: u64, payload: FileChangePayload) -> SessionEvent {
        EventBuilder::new(seq, 0, session)
            .event_id(EventId::new())
            .build(EventPayload::FileChange(payload))
    }

    fn payload(file: &str, old: (u32, u32), new: (u32, u32)) -> FileChangePayload {
        FileChangePayload {
            change_id: ChangeId::new(),
            file: ChangeFile::new(file),
            old_range: LineRange::new(old.0, old.1),
            new_range: LineRange::new(new.0, new.1),
            task_id: None,
            intent_version: None,
            supersedes: None,
            skill_id: None,
        }
    }

    /// §11 / M7 B3: a skill link is durable in the append-only `file/change@1`
    /// JSON rather than a `change_blocks` column, so `SCHEMA_VERSION` stays 14 and
    /// an unattributed change stays byte-identical to a pre-B3 payload (the key is
    /// omitted, never written null).
    #[test]
    fn a_file_change_carries_its_skill_through_the_event_json() {
        let skill = crate::ids::SkillId::new();
        let p = FileChangePayload {
            skill_id: Some(skill),
            ..payload("s.rs", (1, 1), (1, 2))
        };
        let json = serde_json::to_string(&EventPayload::FileChange(p)).unwrap();
        let back: EventPayload = serde_json::from_str(&json).unwrap();
        match back {
            EventPayload::FileChange(q) => assert_eq!(q.skill_id, Some(skill)),
            other => panic!("kind drifted on the wire: {other:?}"),
        }
        let bare =
            serde_json::to_string(&EventPayload::FileChange(payload("s.rs", (1, 1), (1, 2))))
                .unwrap();
        assert!(
            !bare.contains("skill_id"),
            "an unattributed change omits the key"
        );
    }

    #[test]
    fn a_recorded_block_owns_the_lines_it_changed() {
        let mut idx = AttributionIndex::new();
        let b = block("src/main.rs", (10, 12), (10, 14), None);
        let id = b.change_id;
        idx.record_change(b).unwrap();
        assert_eq!(idx.len(), 1);
        for line in 10..=14 {
            assert_eq!(
                idx.latest(Path::new("src/main.rs"), line)
                    .map(|x| x.change_id),
                Some(id),
                "line {line}"
            );
        }
        assert!(idx.latest(Path::new("src/main.rs"), 15).is_none());
        assert!(idx.latest(Path::new("src/other.rs"), 10).is_none());
    }

    #[test]
    fn a_later_change_takes_the_line_and_chains_to_the_first() {
        let mut idx = AttributionIndex::new();
        let first = block("a.txt", (1, 3), (1, 3), None);
        let first_id = first.change_id;
        idx.record_change(first).unwrap();
        let second = block("a.txt", (1, 3), (1, 5), Some(first_id));
        let second_id = second.change_id;
        idx.record_change(second).unwrap();
        let chain = idx.lookup(Path::new("a.txt"), 2);
        assert_eq!(chain.len(), 2);
        assert_eq!(chain[0].change_id, second_id);
        assert_eq!(
            chain[1].change_id, first_id,
            "chain runs current → original"
        );
    }

    #[test]
    fn drift_walks_back_from_the_new_line_to_the_original_owner() {
        // §32's reason for storing ranges: change A wrote line 4, then B inserted
        // above it so A's content now sits further down.
        let mut idx = AttributionIndex::new();
        let a = block("f.rs", (4, 4), (4, 4), None);
        let a_id = a.change_id;
        idx.record_change(a).unwrap();
        let b = block("f.rs", (1, 0), (1, 5), Some(a_id));
        let b_id = b.change_id;
        idx.record_change(b).unwrap();
        // B spans line 4 as well, so it owns it and A sits behind it on the chain.
        assert_eq!(
            idx.lookup(Path::new("f.rs"), 4)
                .iter()
                .map(|c| c.change_id)
                .collect::<Vec<_>>(),
            vec![b_id, a_id]
        );
        // Line 3 is inside B but outside A's span. The chain still names A, because
        // supersession is per change rather than per line: B's content is based on the
        // file state A left, and that is the answer a reader wants for "where did this
        // come from". A line neither block spans answers nothing at all.
        assert_eq!(
            idx.lookup(Path::new("f.rs"), 3)
                .iter()
                .map(|c| c.change_id)
                .collect::<Vec<_>>(),
            vec![b_id, a_id]
        );
        assert!(idx.lookup(Path::new("f.rs"), 9).is_empty());
        assert_eq!(
            idx.latest(Path::new("f.rs"), 3).map(|c| c.change_id),
            Some(b_id)
        );
    }

    #[test]
    fn an_insertion_range_is_empty_but_still_records_its_new_lines() {
        let mut idx = AttributionIndex::new();
        let b = ChangeBlock {
            file: PathBuf::from("gap.txt"),
            old_range: LineRange::empty_at(2),
            new_range: LineRange::new(2, 4),
            ..block("gap.txt", (1, 1), (1, 1), None)
        };
        assert!(b.old_range.is_empty());
        assert_eq!(b.old_range.len(), 0);
        assert!(!b.old_range.covers(2));
        idx.record_change(b).unwrap();
        assert!(idx.latest(Path::new("gap.txt"), 1).is_none());
        assert!(idx.latest(Path::new("gap.txt"), 3).is_some());
    }

    #[test]
    fn a_broken_supersedes_link_stops_the_walk_instead_of_failing() {
        let mut idx = AttributionIndex::new();
        let orphan = block("x.txt", (1, 1), (1, 1), Some(ChangeId::new()));
        let id = orphan.change_id;
        idx.record_change(orphan).unwrap();
        let chain = idx.lookup(Path::new("x.txt"), 1);
        assert_eq!(chain.len(), 1);
        assert_eq!(chain[0].change_id, id);
    }

    #[test]
    fn a_cycle_in_the_chain_terminates() {
        let mut idx = AttributionIndex::new();
        let a = block("c.txt", (1, 1), (1, 1), None);
        let a_id = a.change_id;
        idx.record_change(a).unwrap();
        let b = block("c.txt", (1, 1), (2, 2), Some(a_id));
        let b_id = b.change_id;
        idx.record_change(b).unwrap();
        // Rewire the older block to point back at the newer one: a two-node cycle.
        idx.blocks
            .get_mut(&PathBuf::from("c.txt"))
            .unwrap()
            .iter_mut()
            .find(|x| x.change_id == a_id)
            .unwrap()
            .supersedes = Some(b_id);
        let chain = idx.chain(a_id);
        assert_eq!(chain.len(), 2, "each block appears once: {chain:?}");
    }

    #[test]
    fn the_cap_drops_oldest_blocks_and_keeps_the_line_map_honest() {
        let mut idx = AttributionIndex::with_cap(2);
        let mut ids = Vec::new();
        for i in 0..5u32 {
            let b = ChangeBlock {
                old_range: LineRange::point(i + 1),
                new_range: LineRange::point(i + 1),
                ..block("big.txt", (1, 1), (1, 1), None)
            };
            ids.push(b.change_id);
            idx.record_change(b).unwrap();
        }
        assert!(idx.len() <= 2, "capped: {}", idx.len());
        // The newest block still answers for its line.
        assert_eq!(
            idx.latest(Path::new("big.txt"), 5).map(|b| b.change_id),
            Some(ids[4])
        );
        // And an evicted line reports nobody rather than a stale change.
        assert!(idx.latest(Path::new("big.txt"), 1).is_none());
    }

    #[test]
    fn an_evictable_block_is_kept_while_a_chain_references_it() {
        let mut idx = AttributionIndex::with_cap(1);
        let root = block("keep.txt", (1, 1), (1, 1), None);
        let root_id = root.change_id;
        idx.record_change(root).unwrap();
        let head = block("keep.txt", (1, 1), (2, 2), Some(root_id));
        let head_id = head.change_id;
        idx.record_change(head).unwrap();
        assert_eq!(
            idx.lookup(Path::new("keep.txt"), 2)
                .iter()
                .map(|b| b.change_id)
                .collect::<Vec<_>>(),
            vec![head_id, root_id],
            "the chain's base survived the cap"
        );
    }

    #[test]
    fn an_invalid_range_is_refused_rather_than_indexed() {
        let mut idx = AttributionIndex::new();
        let bad = ChangeBlock {
            new_range: LineRange { start: 5, end: 2 },
            ..block("bad.txt", (1, 1), (1, 1), None)
        };
        assert!(matches!(
            idx.record_change(bad),
            Err(AttributionError::InvalidRange { .. })
        ));
        assert!(idx.is_empty());
    }

    #[test]
    fn history_is_newest_first_and_filters_by_task() {
        let mut idx = AttributionIndex::new();
        let t1 = TaskId::new();
        let t2 = TaskId::new();
        let a = ChangeBlock {
            task_id: Some(t1),
            ..block("h.txt", (1, 1), (1, 1), None)
        };
        let b = ChangeBlock {
            task_id: Some(t2),
            ..block("h.txt", (2, 2), (2, 2), None)
        };
        let (a_id, b_id) = (a.change_id, b.change_id);
        idx.record_change(a).unwrap();
        idx.record_change(b).unwrap();
        assert_eq!(
            idx.history(None, None, 10)
                .iter()
                .map(|x| x.change_id)
                .collect::<Vec<_>>(),
            vec![b_id, a_id]
        );
        assert_eq!(idx.history(Some(t1), None, 10).len(), 1);
        assert_eq!(idx.history(Some(t1), None, 10)[0].change_id, a_id);
        assert_eq!(idx.history(Some(TaskId::new()), None, 10).len(), 0);
        assert_eq!(idx.history(None, None, 1).len(), 1);
    }

    #[test]
    fn a_change_is_findable_by_the_event_that_carried_it() {
        let mut idx = AttributionIndex::new();
        let b = block("ev.txt", (1, 1), (1, 2), None);
        let ev = b.event_id;
        let id = b.change_id;
        idx.record_change(b).unwrap();
        assert_eq!(idx.change_for_event(ev).map(|x| x.change_id), Some(id));
        assert_eq!(
            idx.history(None, Some(ev), 10)
                .iter()
                .map(|x| x.change_id)
                .collect::<Vec<_>>(),
            vec![id]
        );
    }

    #[test]
    fn plan_changes_mints_ids_and_chains_hunks_of_one_call() {
        let rec = AttributionRecorder::new(
            AttributionConfig::default(),
            SessionId::new(),
            ScopeId::default_local(),
        );
        let first = ChangeHunk {
            file: PathBuf::from("p.rs"),
            old_range: LineRange::new(1, 2),
            new_range: LineRange::new(1, 4),
        };
        let second = ChangeHunk {
            file: PathBuf::from("p.rs"),
            old_range: LineRange::new(9, 9),
            new_range: LineRange::new(11, 11),
        };
        let planned = rec.plan_changes(&[first, second]);
        assert_eq!(planned.len(), 2);
        assert_ne!(planned[0].change_id, planned[1].change_id);
        // The second hunk of the same call is based on the first.
        assert_eq!(planned[1].supersedes, Some(planned[0].change_id));
        // Planning writes nothing: the log decides what the index holds (§17).
        assert!(rec.is_empty());
    }

    #[tokio::test]
    async fn a_later_call_chains_onto_the_recorded_head() {
        let session = SessionId::new();
        let rec = AttributionRecorder::new(
            AttributionConfig::default(),
            session,
            ScopeId::default_local(),
        );
        let first_hunk = ChangeHunk {
            file: PathBuf::from("q.rs"),
            old_range: LineRange::new(1, 4),
            new_range: LineRange::new(1, 4),
        };
        let planned = rec.plan_changes(std::slice::from_ref(&first_hunk));
        let ev = change_event(session, 1, planned[0].clone());
        let first_id = planned[0].change_id;
        rec.record_event(&ev).await.unwrap();
        let again = rec.plan_changes(&[ChangeHunk {
            file: PathBuf::from("q.rs"),
            old_range: LineRange::new(2, 2),
            new_range: LineRange::new(2, 3),
        }]);
        assert_eq!(again[0].supersedes, Some(first_id));
    }

    #[test]
    fn a_disabled_recorder_answers_nothing() {
        let cfg = AttributionConfig {
            enabled: false,
            ..AttributionConfig::default()
        };
        let rec = AttributionRecorder::new(cfg, SessionId::new(), ScopeId::default_local());
        let planned = rec.plan_changes(&[ChangeHunk {
            file: PathBuf::from("q.rs"),
            old_range: LineRange::new(1, 1),
            new_range: LineRange::new(1, 1),
        }]);
        assert!(planned.is_empty());
    }

    #[test]
    fn file_paths_have_one_wire_spelling() {
        assert_eq!(ChangeFile::new("./a/b.txt").as_str(), "a/b.txt");
        assert_eq!(ChangeFile::new("a\\b.txt").as_str(), "a/b.txt");
        assert_eq!(
            ChangeFile::from_path_buf(PathBuf::from("deep/")).as_str(),
            "deep"
        );
        assert_eq!(
            ChangeFile::new("x/y.rs").into_path_buf(),
            PathBuf::from("x/y.rs")
        );
    }

    #[tokio::test]
    async fn blocks_survive_a_round_trip_through_the_store() {
        let session = SessionId::new();
        let scope = ScopeId::default_local();
        let store = Arc::new(InMemoryAttributionStore::new());
        let rec = AttributionRecorder::with_store(
            AttributionConfig::default(),
            session,
            scope.clone(),
            store.clone(),
        );
        let mut p = payload("r.txt", (1, 1), (1, 3));
        p.task_id = Some(TaskId::new());
        p.intent_version = Some(IntentVersion::new(4));
        let ev = EventBuilder::new(1, 0, session)
            .scope(scope.clone())
            .event_id(EventId::new())
            .task(p.task_id.unwrap())
            .intent(IntentId::new(), p.intent_version.unwrap())
            .build(EventPayload::FileChange(p.clone()));
        let recorded = rec.record_event(&ev).await.unwrap().unwrap();
        assert_eq!(recorded.change_id, p.change_id);
        assert_eq!(recorded.task_id, p.task_id);
        assert_eq!(recorded.intent_version, Some(p.intent_version.unwrap()));
        // Re-recording the same event is idempotent in both the index and the rows.
        assert!(rec.record_event(&ev).await.unwrap().is_none());
        assert_eq!(rec.len(), 1);
        assert_eq!(store.len(), 1);
        let rows = store.blocks(session).await.unwrap();
        assert_eq!(rows, vec![recorded.clone()]);
        // A cold index built from the rows answers the same line the same way.
        let rebuilt = AttributionIndex::from_blocks(rows, None);
        assert_eq!(
            rebuilt
                .lookup(Path::new("r.txt"), 2)
                .iter()
                .map(|b| b.change_id)
                .collect::<Vec<_>>(),
            rec.lookup(Path::new("r.txt"), 2)
                .iter()
                .map(|b| b.change_id)
                .collect::<Vec<_>>()
        );
        // And the change is reachable from its event, which is the §19 jump.
        assert_eq!(
            rebuilt
                .change_for_event(recorded.event_id)
                .map(|b| b.change_id),
            Some(p.change_id)
        );
    }

    #[tokio::test]
    async fn hydrate_indexes_each_change_once() {
        let session = SessionId::new();
        let scope = ScopeId::default_local();
        let store = Arc::new(InMemoryAttributionStore::new());
        let rec = AttributionRecorder::with_store(
            AttributionConfig::default(),
            session,
            scope.clone(),
            store.clone(),
        );
        let mut events = Vec::new();
        for seq in 1..=3u64 {
            let ev = change_event(session, seq, payload("w.txt", (1, 1), (1, 1)));
            rec.record_event(&ev).await.unwrap();
            events.push(ev);
        }
        assert_eq!(rec.len(), 3);
        // A cold recorder over the same rows and events must index all three exactly
        // once: the §32 "rebuild == full rebuild" property.
        let cold = AttributionRecorder::with_store(
            AttributionConfig::default(),
            session,
            scope.clone(),
            store.clone(),
        );
        assert_eq!(cold.hydrate(&events).await.unwrap(), 3);
        assert_eq!(
            cold.all_blocks()
                .iter()
                .map(|b| b.change_id)
                .collect::<Vec<_>>(),
            rec.all_blocks()
                .iter()
                .map(|b| b.change_id)
                .collect::<Vec<_>>()
        );
        // With no store at all, the log alone rebuilds the same index.
        let from_log = AttributionRecorder::rebuild_from_events(
            AttributionConfig::default(),
            session,
            scope,
            &events,
        );
        assert_eq!(from_log.len(), 3);
    }

    #[tokio::test]
    async fn a_checkpoint_lands_every_n_records() {
        let cfg = AttributionConfig {
            checkpoint_every_n_records: 2,
            ..AttributionConfig::default()
        };
        let session = SessionId::new();
        let store = Arc::new(InMemoryAttributionStore::new());
        let rec =
            AttributionRecorder::with_store(cfg, session, ScopeId::default_local(), store.clone());
        assert!(store.checkpoints_written(session).is_none());
        let mut last = None;
        for seq in 1..=2u64 {
            let ev = change_event(session, seq, payload("c.txt", (1, 1), (1, 1)));
            last = ev.event_id;
            rec.record_event(&ev).await.unwrap();
        }
        assert_eq!(store.checkpoints_written(session), last);
        assert_eq!(
            store
                .load_checkpoint(session)
                .await
                .unwrap()
                .unwrap()
                .last_event_id,
            last.unwrap()
        );
    }

    #[tokio::test]
    async fn a_deleted_file_stops_answering() {
        let session = SessionId::new();
        let store = Arc::new(InMemoryAttributionStore::new());
        let rec = AttributionRecorder::with_store(
            AttributionConfig::default(),
            session,
            ScopeId::default_local(),
            store.clone(),
        );
        let ev = change_event(session, 1, payload("gone.txt", (1, 1), (1, 2)));
        rec.record_event(&ev).await.unwrap();
        assert_eq!(
            store
                .forget_file(session, Path::new("gone.txt"))
                .await
                .unwrap(),
            1
        );
        assert!(store.blocks(session).await.unwrap().is_empty());
    }

    #[test]
    fn a_lookup_miss_is_the_1012_case() {
        let rec = AttributionRecorder::new(
            AttributionConfig::default(),
            SessionId::new(),
            ScopeId::default_local(),
        );
        assert!(rec.lookup(Path::new("nowhere.txt"), 1).is_empty());
        let err = rec.lookup_or_miss(Path::new("nowhere.txt"), 3).unwrap_err();
        assert!(
            matches!(&err, CoreError::AttributionMiss(m) if m == "no change block covers nowhere.txt:3"),
            "{err:?}"
        );
        assert_eq!(crate::error::codes::ATTRIBUTION_MISS, 1012);
    }

    #[test]
    fn shifting_a_range_models_an_insertion_above_it() {
        let r = LineRange::new(10, 12);
        assert_eq!(r.shift_by(3), LineRange::new(13, 15));
        assert_eq!(r.shift_by(-20), LineRange::new(1, 1), "floored at line 1");
    }

    #[test]
    fn a_range_serialises_as_the_wire_shape() {
        let p = payload("s.txt", (2, 4), (2, 9));
        let v = serde_json::to_value(&p).unwrap();
        assert_eq!(v["old_range"]["start"], 2);
        assert_eq!(v["new_range"]["end"], 9);
        assert!(
            v.get("supersedes").is_none(),
            "an absent base is not stated"
        );
        assert_eq!(v["file"], "s.txt");
    }
}
