//! SQLite (WAL) event store — the primary session backend (§5.4, §15, §17.1).
//!
//! Two properties drive the design:
//!
//!   * **One transaction per append.** `BEGIN IMMEDIATE` is taken before the
//!     next `seq` is read, so seq allocation and the write of the event (plus
//!     the `session_meta.last_flush_seq` watermark) commit atomically. Two
//!     concurrent turns cannot observe the same seq or leave a gap, and the
//!     log needs no application-level counter (§17.1).
//!   * **Crash consistency is SQLite's job.** WAL makes a half-written commit
//!     unobservable, which replaces M1's length-prefix/CRC torn-tail repair as
//!     the recovery mechanism; the frame codec survives only in the JSONL
//!     export / import path (`crate::jsonl`).
//!
//! The projection cache lives in its own table and is written only by
//! `harness-core`'s derivation logic, so a stale row can never disagree with
//! the log — `Session::derive_history` re-checks the watermark on every read.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteConnection, SqliteJournalMode, SqlitePool, SqlitePoolOptions,
    SqliteSynchronous,
};
use sqlx::Row;

use harness_core::chat::ChatMessage;
use harness_core::checkpoint::{Checkpoint, CheckpointStatus, CheckpointStore};
use harness_core::error::{CoreError, Result};
use harness_core::event::payload::{
    Content, EventPayload, SystemMessagePayload, SystemMessageReason,
};
use harness_core::event::{frame, EventBuilder, SessionEvent};
use harness_core::ids::{BranchId, CheckpointId, EventId, IntentId, MessageId, ScopeId, SessionId};
use harness_core::persist::{
    find_dangling_turns, now_ms, EventDraft, Projection, RecoveryReport, SessionMeta,
    SessionPersistence, SessionStatus,
};

use crate::schema::{db_err, migrate};

/// How to open a store.
#[derive(Debug, Clone)]
pub struct SqliteOptions {
    pub path: PathBuf,
    /// Pool size; every writer serializes on `BEGIN IMMEDIATE` anyway, so a
    /// handful of readers is all the headroom worth paying for.
    pub max_connections: u32,
}

impl SqliteOptions {
    /// Open (creating if needed) a database at `path`.
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
            max_connections: 8,
        }
    }

    pub fn in_memory() -> Self {
        Self {
            path: PathBuf::from(":memory:"),
            max_connections: 1,
        }
    }

    pub fn with_max_connections(mut self, n: u32) -> Self {
        self.max_connections = n.max(1);
        self
    }

    fn connect(&self) -> SqliteConnectOptions {
        let mut opts = SqliteConnectOptions::new()
            .create_if_missing(true)
            // §5.4 / §20: WAL keeps readers non-blocking while a turn writes.
            .journal_mode(if self.path.as_path() == Path::new(":memory:") {
                SqliteJournalMode::Memory
            } else {
                SqliteJournalMode::Wal
            })
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        if self.path.as_path() == Path::new(":memory:") {
            opts = opts.in_memory(true);
        } else {
            opts = opts.filename(&self.path);
        }
        opts
    }
}

/// `SessionPersistence` on SQLite.
pub struct SqlitePersistence {
    pool: SqlitePool,
    location: String,
}

impl SqlitePersistence {
    /// Open the database and bring the schema up to date.
    pub async fn connect(opts: SqliteOptions) -> Result<Self> {
        if let Some(parent) = opts.path.parent() {
            if !parent.as_os_str().is_empty() && opts.path != Path::new(":memory:") {
                std::fs::create_dir_all(parent).map_err(CoreError::Io)?;
            }
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(opts.max_connections)
            .acquire_timeout(Duration::from_secs(10))
            .connect_with(opts.connect())
            .await
            .map_err(db_err)?;
        migrate(&pool).await?;
        let location = if opts.path.as_path() == Path::new(":memory:") {
            "sqlite:memory".to_string()
        } else {
            format!("sqlite:{}", opts.path.display())
        };
        Ok(Self { pool, location })
    }

    /// Convenience for the common `SqlitePersistence::connect(SqliteOptions::new(p))`.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::connect(SqliteOptions::new(path)).await
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    async fn insert_event(&self, conn: &mut SqliteConnection, ev: &SessionEvent) -> Result<()> {
        let (kind, data) = split_payload(&ev.payload)?;
        sqlx::query(
            "INSERT INTO events(session_id, seq, ts, kind, payload, branch, parent_event_id, task_id, scope,
                                 event_id, intent_id, intent_version)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(ev.session_id.to_string())
        .bind(ev.seq as i64)
        .bind(ev.ts)
        .bind(kind)
        .bind(data)
        .bind(ev.branch.as_str())
        .bind(ev.parent_event_id.map(|id| id.to_string()))
        .bind(ev.task_id.map(|id| id.to_string()))
        .bind(ev.scope.as_str())
        .bind(ev.event_id.map(|id| id.to_string()))
        .bind(ev.intent_version.map(|(id, _)| id.to_string()))
        .bind(ev.intent_version.map(|(_, v)| v.get() as i64))
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(())
    }
}

/// Column values back to an envelope. Every §17.1 field the writer stores has to
/// come back out, or a non-`main` branch reads as `main` and an event identity
/// disappears on the round trip.
fn rows_to_events(rows: &[sqlx::sqlite::SqliteRow]) -> Result<Vec<SessionEvent>> {
    rows.iter().map(event_from_row).collect()
}

/// `{"kind": ..., "data": ...}` is how the tagged payload union serializes
/// (§17.1); the two columns keep it queryable without re-parsing JSON.
fn split_payload(payload: &EventPayload) -> Result<(String, String)> {
    let v = serde_json::to_value(payload).map_err(|e| CoreError::Persistence(e.to_string()))?;
    let kind = v
        .get("kind")
        .and_then(|k| k.as_str())
        .ok_or_else(|| CoreError::Persistence("payload missing kind tag".into()))?
        .to_string();
    let data = v
        .get("data")
        .cloned()
        .unwrap_or_else(|| serde_json::Value::Object(serde_json::Map::new()));
    Ok((
        kind,
        serde_json::to_string(&data).unwrap_or_else(|_| "{}".into()),
    ))
}

fn event_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<SessionEvent> {
    let seq: i64 = row.try_get("seq").map_err(db_err)?;
    let ts: i64 = row.try_get("ts").map_err(db_err)?;
    let session_id: String = row.try_get("session_id").map_err(db_err)?;
    let session_id = session_id
        .parse::<SessionId>()
        .map_err(|e| CoreError::Persistence(format!("bad session id: {e}")))?;
    let scope: String = row.try_get("scope").map_err(db_err)?;
    let kind: String = row.try_get("kind").map_err(db_err)?;
    let data: String = row.try_get("payload").map_err(db_err)?;
    let branch: String = row.try_get("branch").map_err(db_err)?;
    let event_id: Option<String> = row.try_get("event_id").map_err(db_err)?;
    let parent: Option<String> = row.try_get("parent_event_id").map_err(db_err)?;
    let task: Option<String> = row.try_get("task_id").map_err(db_err)?;
    let intent_id: Option<String> = row.try_get("intent_id").map_err(db_err)?;
    let intent_version: Option<i64> = row.try_get("intent_version").map_err(db_err)?;
    let payload: EventPayload = serde_json::from_value(serde_json::json!({"kind": kind, "data": serde_json::from_str::<serde_json::Value>(&data).unwrap_or(serde_json::Value::Null)}))
        .map_err(|e| CoreError::Persistence(format!("bad payload for seq {seq}: {e}")))?;
    let mut builder = EventBuilder::new(seq as u64, ts, session_id)
        .scope(ScopeId::new(scope))
        .branch(BranchId::new(branch));
    if let Some(id) = event_id {
        builder = builder.event_id(
            id.parse()
                .map_err(|e| CoreError::Persistence(format!("bad event_id: {e}")))?,
        );
    }
    if let Some(p) = parent {
        builder = builder.parent(
            EventId::from_str(&p)
                .map_err(|e| CoreError::Persistence(format!("bad parent_event_id: {e}")))?,
        );
    }
    if let Some(t) = task {
        builder = builder.task(
            t.parse()
                .map_err(|e| CoreError::Persistence(format!("bad task_id: {e}")))?,
        );
    }
    // A row written before §14.1 had columns has one half of the pair at most;
    // the envelope only carries a complete reference.
    if let (Some(id), Some(v)) = (intent_id, intent_version) {
        builder = builder.intent(
            id.parse::<IntentId>()
                .map_err(|e| CoreError::Persistence(format!("bad intent_id: {e}")))?,
            harness_core::ids::IntentVersion::new(v.max(0) as u32),
        );
    }
    Ok(builder.build(payload))
}

#[async_trait]
impl SessionPersistence for SqlitePersistence {
    /// §P0-2: prove the pool answers before `/readyz` reports ready. A `SELECT 1`
    /// checks out a connection and runs one statement, so an exhausted pool or a
    /// database that stopped responding shows up as not-ready instead of a turn that
    /// is accepted and then fails to persist.
    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1")
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn ensure_session(&self, session: SessionId, scope: ScopeId) -> Result<()> {
        sqlx::query(
            "INSERT INTO session_meta(session_id, scope, created_at, last_flush_seq, status, input_tokens, output_tokens)
             VALUES (?, ?, ?, 0, 'idle', 0, 0)
             ON CONFLICT(session_id) DO NOTHING",
        )
        .bind(session.to_string())
        .bind(scope.as_str())
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn append(
        &self,
        session: SessionId,
        scope: &ScopeId,
        payload: EventPayload,
        draft: &EventDraft,
    ) -> Result<SessionEvent> {
        // `BEGIN IMMEDIATE` reserves the write lock up front: reading MAX(seq)
        // and inserting then happen with no chance of another writer slipping a
        // row in between (§17.1 dense, unique seq).
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;

        let current: i64 =
            sqlx::query("SELECT COALESCE(MAX(seq), 0) AS seq FROM events WHERE session_id = ?")
                .bind(session.to_string())
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?
                .try_get::<i64, _>("seq")
                .map_err(db_err)?;
        let seq = current as u64 + 1;

        let mut builder = EventBuilder::new(seq, now_ms(), session).scope(scope.clone());
        // The identity is minted here, next to seq / ts, so every persisted event
        // can be pointed at (§17.1). A draft names one only when it is carrying a
        // decoded event through the import path.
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
        self.insert_event(&mut tx, &ev).await?;

        // Registration and watermark advance in the same transaction.
        sqlx::query(
            "INSERT INTO session_meta(session_id, scope, created_at, last_flush_seq, status, input_tokens, output_tokens)
             VALUES (?, ?, ?, ?, 'idle', 0, 0)
             ON CONFLICT(session_id) DO UPDATE SET last_flush_seq = excluded.last_flush_seq",
        )
        .bind(session.to_string())
        .bind(scope.as_str())
        .bind(now_ms())
        .bind(seq as i64)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        Ok(ev)
    }

    async fn read(
        &self,
        session: SessionId,
        after_seq: u64,
        limit: Option<u64>,
    ) -> Result<Vec<SessionEvent>> {
        let sql = match limit {
            Some(_) => {
                "SELECT session_id, seq, ts, kind, payload, branch, parent_event_id, task_id, scope,
                        event_id, intent_id, intent_version
                 FROM events WHERE session_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?"
            }
            None => {
                "SELECT session_id, seq, ts, kind, payload, branch, parent_event_id, task_id, scope,
                        event_id, intent_id, intent_version
                 FROM events WHERE session_id = ? AND seq > ? ORDER BY seq ASC"
            }
        };
        let mut query = sqlx::query(sql)
            .bind(session.to_string())
            .bind(after_seq as i64);
        if let Some(n) = limit {
            query = query.bind(n as i64);
        }
        let rows = query.fetch_all(&self.pool).await.map_err(db_err)?;
        rows_to_events(&rows)
    }

    async fn latest_seq(&self, session: SessionId) -> Result<u64> {
        let v: i64 =
            sqlx::query("SELECT COALESCE(MAX(seq), 0) AS seq FROM events WHERE session_id = ?")
                .bind(session.to_string())
                .fetch_one(&self.pool)
                .await
                .map_err(db_err)?
                .try_get::<i64, _>("seq")
                .map_err(db_err)?;
        Ok(v as u64)
    }

    /// The trait's default scans the whole log; `idx_events_event_id` (§17.1
    /// migration) makes this a single indexed lookup instead.
    async fn resolve_event(&self, session: SessionId, event: EventId) -> Result<Option<u64>> {
        let row = sqlx::query("SELECT seq FROM events WHERE session_id = ? AND event_id = ?")
            .bind(session.to_string())
            .bind(event.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(row
            .map(|r| r.try_get::<i64, _>("seq"))
            .transpose()
            .map_err(db_err)?
            .map(|s| s.max(0) as u64))
    }

    async fn list_sessions(&self) -> Result<Vec<SessionMeta>> {
        let rows = sqlx::query(
            "SELECT session_id, scope, created_at, last_flush_seq, status, input_tokens, output_tokens
             FROM session_meta ORDER BY created_at ASC, session_id ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(meta_from_row).collect()
    }

    /// §16: the trait's default filter pulls every row first, which a shared
    /// deployment cannot afford once `session_meta` grows. Same visibility rule,
    /// evaluated by SQLite — equality for the strict mode, plus a *segment* prefix
    /// test for the tree mode.
    ///
    /// The prefix is expressed with `substr`/`length`, not `LIKE` or `GLOB`, for
    /// two reasons. `LIKE` folds ASCII case, so an ancestor query for `org/teama`
    /// would also reach a stored `org/TeamA` partition while the `scope = ?` half
    /// stayed byte-exact — §27 treats those as different tenants, and a filter that
    /// disagrees with itself is worse than no filter. And SQLite `GLOB` has no
    /// escape character, so a `*`/`?`/`[` left in a legacy row (the §27 parsers were
    /// not enforced at every boundary before PR-2) would widen that row's own
    /// match. `substr`/`length` compare bytes only, and `+ 1` plus the `'/'` suffix
    /// keep the test on a segment boundary: `acme/api` reaches `acme/api/bot`, never
    /// `acme/apix` and never a bare `acme/api/`.
    async fn list_sessions_visible(&self, scope: &ScopeId, tree: bool) -> Result<Vec<SessionMeta>> {
        let sql = if tree {
            "SELECT session_id, scope, created_at, last_flush_seq, status, input_tokens, output_tokens
             FROM session_meta
             WHERE scope = ? OR (length(scope) > length(?) + 1 AND substr(scope, 1, length(?) + 1) = ?)
             ORDER BY created_at ASC, session_id ASC"
        } else {
            "SELECT session_id, scope, created_at, last_flush_seq, status, input_tokens, output_tokens
             FROM session_meta
             WHERE scope = ?
             ORDER BY created_at ASC, session_id ASC"
        };
        let owned = scope.to_string();
        let mut q = sqlx::query(sql).bind(owned.clone());
        if tree {
            // Own partition, then the ancestor bounds, then `<scope>/`.
            q = q
                .bind(owned.clone())
                .bind(owned.clone())
                .bind(format!("{owned}/"));
        }
        let rows = q.fetch_all(&self.pool).await.map_err(db_err)?;
        rows.iter().map(meta_from_row).collect()
    }

    async fn meta(&self, session: SessionId) -> Result<Option<SessionMeta>> {
        let row = sqlx::query(
            "SELECT session_id, scope, created_at, last_flush_seq, status, input_tokens, output_tokens
             FROM session_meta WHERE session_id = ?",
        )
        .bind(session.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        match row {
            Some(r) => meta_from_row(&r).map(Some),
            None => Ok(None),
        }
    }

    async fn set_status(&self, session: SessionId, status: SessionStatus) -> Result<()> {
        let n = sqlx::query("UPDATE session_meta SET status = ? WHERE session_id = ?")
            .bind(status.as_str())
            .bind(session.to_string())
            .execute(&self.pool)
            .await
            .map_err(db_err)?
            .rows_affected();
        if n == 0 {
            return Err(CoreError::SessionNotFound(session.to_string()));
        }
        Ok(())
    }

    async fn record_usage(&self, session: SessionId, input: u64, output: u64) -> Result<()> {
        let n = sqlx::query(
            "UPDATE session_meta SET input_tokens = input_tokens + ?, output_tokens = output_tokens + ?
             WHERE session_id = ?",
        )
        .bind(input as i64)
        .bind(output as i64)
        .bind(session.to_string())
        .execute(&self.pool)
        .await
        .map_err(db_err)?
        .rows_affected();
        if n == 0 {
            return Err(CoreError::SessionNotFound(session.to_string()));
        }
        Ok(())
    }

    async fn projection(&self, session: SessionId) -> Result<Option<Projection>> {
        let row = sqlx::query(
            "SELECT up_to_seq, messages, token_count, context_hash FROM session_projection WHERE session_id = ?",
        )
        .bind(session.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        let Some(row) = row else { return Ok(None) };
        let up_to_seq: i64 = row.try_get("up_to_seq").map_err(db_err)?;
        let messages: String = row.try_get("messages").map_err(db_err)?;
        let token_count: i64 = row.try_get("token_count").map_err(db_err)?;
        let context_hash: String = row.try_get("context_hash").map_err(db_err)?;
        let messages: Vec<ChatMessage> = serde_json::from_str(&messages)
            .map_err(|e| CoreError::Persistence(format!("bad projection cache: {e}")))?;
        Ok(Some(Projection {
            up_to_seq: up_to_seq as u64,
            messages,
            token_count: token_count as u32,
            context_hash,
        }))
    }

    async fn save_projection(&self, session: SessionId, projection: &Projection) -> Result<()> {
        let messages = serde_json::to_string(&projection.messages)
            .map_err(|e| CoreError::Persistence(e.to_string()))?;
        sqlx::query(
            "INSERT INTO session_projection(session_id, up_to_seq, messages, token_count, context_hash, updated_at)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT(session_id) DO UPDATE SET
               up_to_seq = excluded.up_to_seq,
               messages = excluded.messages,
               token_count = excluded.token_count,
               context_hash = excluded.context_hash,
               updated_at = excluded.updated_at",
        )
        .bind(session.to_string())
        .bind(projection.up_to_seq as i64)
        .bind(messages)
        .bind(projection.token_count as i64)
        .bind(&projection.context_hash)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// §15.2 steps 1-2-4.
    async fn recover(&self) -> Result<RecoveryReport> {
        let mut report = RecoveryReport::default();
        for meta in self.list_sessions().await? {
            let session = meta.session_id;
            // Step 1: anything past the committed watermark is a write that
            // never made it into a commit; drop it before reasoning about turns.
            let truncated = sqlx::query("DELETE FROM events WHERE session_id = ? AND seq > ?")
                .bind(session.to_string())
                .bind(meta.last_flush_seq as i64)
                .execute(&self.pool)
                .await
                .map_err(db_err)?
                .rows_affected();
            report.truncated_events += truncated;

            // Step 4: close turns that were still open when the process died.
            let events = self.read(session, 0, None).await?;
            let repairs = find_dangling_turns(&events);
            if repairs.is_empty() {
                continue;
            }
            report.interrupted_turns += 1;
            // One patch per dangling turn carries an `assistant/attempt@1` and a
            // `turn/end@1`, so the turns closed are the ends, not the rows.
            let closed_turns = repairs
                .iter()
                .filter(|e| matches!(e.payload, EventPayload::TurnEnd(_)))
                .count();
            for repair in repairs {
                let payload = repair.payload.clone();
                let draft = EventDraft::from_event(&repair);
                // Re-append so seq / ts are assigned by the store, not trusted
                // from the in-memory computation.
                self.append(session, &repair.scope, payload, &draft).await?;
            }
            self.set_status(session, SessionStatus::Interrupted).await?;
            // §17.2: the repair is also stated on the system channel. A reader of this
            // log cannot tell an interrupted turn from one the model stopped on its
            // own, so without this line the gap in the conversation is unexplainable
            // to the next request — and §15.2 step 4 would be a silent edit of the
            // history rather than a durable, visible one.
            self.append(
                session,
                &meta.scope,
                EventPayload::SystemMessage(SystemMessagePayload {
                    message_id: MessageId::new(),
                    content: Content::text(format!(
                        "Recovered from an unclean shutdown: {} turn(s) closed as interrupted. \
                         Work in progress may be incomplete; verify before continuing.",
                        closed_turns
                    )),
                    reason: SystemMessageReason::Policy,
                }),
                &EventDraft::default(),
            )
            .await?;
        }
        // Step 2: the projection cache is only trustworthy against an intact
        // log, so every cached view is dropped and rebuilt on next read.
        sqlx::query("DELETE FROM session_projection")
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(report)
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
        self.location.clone()
    }

    /// The §14.3 registry on this same pool: one database holds the log and the
    /// anchors into it, so `checkpoint/set` can be checked against real events and
    /// §15.2 step 5 can re-arm them at startup.
    fn checkpoint_store(&self) -> Option<Arc<dyn CheckpointStore>> {
        Some(Arc::new(self.checkpoint_registry()))
    }

    /// §18: the audit chain lives in the same database, so an operator holding
    /// the file can verify it without this crate.
    fn audit_sink(&self) -> Option<Arc<dyn harness_core::audit::AuditSink>> {
        Some(Arc::new(self.audit_log()))
    }

    /// §18 / M7 C1: the same chain's read half, so `audit/list` / `audit/verify`
    /// reach it through a core trait rather than naming SQLite.
    fn audit_reader(&self) -> Option<Arc<dyn harness_core::audit::AuditReader>> {
        Some(Arc::new(self.audit_log()))
    }

    /// §32: the change-block table is in the same database as the `file/change@1`
    /// events it projects, so a watermark and the events past it are always read from
    /// one consistent snapshot (§15.2 step 3).
    fn attribution_store(&self) -> Option<Arc<dyn harness_core::attribution::AttributionStore>> {
        Some(Arc::new(self.attribution_index()))
    }

    /// §33: the run table shares the log's database for the same reason — a gate verdict
    /// is only meaningful next to the `gate/result@1` event that recorded it, and 1009
    /// must survive a restart.
    fn gate_store(&self) -> Option<Arc<dyn harness_core::gate::GateStore>> {
        Some(Arc::new(self.gate_index()))
    }

    /// §15.3: the snapshot cache lives next to the log it is a fold of, so §15.2 step 2 can
    /// discard a row that no longer verifies and rebuild it from the same connection.
    fn snapshot_store(&self) -> Option<Arc<dyn harness_core::replay::SnapshotStore>> {
        Some(Arc::new(self.snapshot_cache()))
    }

    /// §34: a replay record is the addressing of a branch, and a branch is a set of `events`
    /// rows — splitting the two across databases would make `replay/promote` a distributed
    /// transaction for no benefit.
    fn replay_store(&self) -> Option<Arc<dyn harness_core::replay::ReplayStore>> {
        Some(Arc::new(self.replay_registry()))
    }

    /// §11 / M7 A3: the manifest queue shares the log's database, so a pending apply
    /// survives the restart that would otherwise strand it — §15.2 resumes from these
    /// rows rather than re-fetching.
    fn update_store(&self) -> Option<Arc<dyn harness_core::update::UpdateManifestStore>> {
        Some(Arc::new(self.update_index()))
    }

    /// §11 / M7 B4: the plugin-shipped skill table shares the log's database, so a
    /// skill installed alongside its plugin survives a restart and re-seeds the live
    /// `SkillRegistry` from these rows rather than depending on the plugin re-mounting
    /// first. Filesystem skills stay out of the table (they are re-scanned each start).
    fn skill_store(&self) -> Option<Arc<dyn harness_core::skill::SkillStore>> {
        Some(Arc::new(self.skill_index()))
    }
}

/// §14.3 / §22.1: armed checkpoints live in the same database as the log they
/// anchor into, so a restart can re-arm them (§15.2 step 5) and an anchor can
/// never point at an event this store has never seen.
///
/// A handle over the shared [`SqlitePool`], which is what lets a server hold the
/// registry without holding an `Arc` of the whole event store.
#[derive(Clone)]
pub struct SqliteCheckpointStore {
    pool: SqlitePool,
}

#[async_trait]
impl CheckpointStore for SqliteCheckpointStore {
    async fn arm(&self, checkpoint: &Checkpoint) -> Result<()> {
        // Idempotent on `id`: re-arming the same checkpoint (a retry after a
        // partial failure) must not fail the caller or leave two rows.
        sqlx::query(
            "INSERT INTO checkpoints(id, session_id, at_event_id, created_by, status, created_at)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET
               session_id = excluded.session_id,
               at_event_id = excluded.at_event_id,
               created_by = excluded.created_by,
               status = excluded.status",
        )
        .bind(checkpoint.id.to_string())
        .bind(checkpoint.session_id.to_string())
        .bind(checkpoint.at_event_id.to_string())
        .bind(checkpoint.created_by.to_string())
        .bind(checkpoint.status.as_str())
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn get(&self, id: CheckpointId) -> Result<Option<Checkpoint>> {
        let row = sqlx::query(
            "SELECT id, session_id, at_event_id, created_by, status FROM checkpoints WHERE id = ?",
        )
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        match row {
            Some(r) => checkpoint_from_row(&r).map(Some),
            None => Ok(None),
        }
    }

    async fn set_checkpoint_status(
        &self,
        id: CheckpointId,
        status: CheckpointStatus,
    ) -> Result<()> {
        let n = sqlx::query("UPDATE checkpoints SET status = ? WHERE id = ?")
            .bind(status.as_str())
            .bind(id.to_string())
            .execute(&self.pool)
            .await
            .map_err(db_err)?
            .rows_affected();
        if n == 0 {
            return Err(CoreError::CheckpointNotFound(id.to_string()));
        }
        Ok(())
    }

    async fn list_armed(&self, session: Option<SessionId>) -> Result<Vec<Checkpoint>> {
        let sql = if session.is_some() {
            "SELECT id, session_id, at_event_id, created_by, status FROM checkpoints
             WHERE status = 'armed' AND session_id = ? ORDER BY created_at ASC, id ASC"
        } else {
            "SELECT id, session_id, at_event_id, created_by, status FROM checkpoints
             WHERE status = 'armed' ORDER BY created_at ASC, id ASC"
        };
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql));
        if let Some(s) = session {
            q = q.bind(s.to_string());
        }
        let rows = q.fetch_all(&self.pool).await.map_err(db_err)?;
        rows.iter().map(checkpoint_from_row).collect()
    }
}

impl SqlitePersistence {
    /// The checkpoint registry sharing this store's pool.
    pub fn checkpoint_registry(&self) -> SqliteCheckpointStore {
        SqliteCheckpointStore {
            pool: self.pool.clone(),
        }
    }

    /// §18: the append-only audit channel over the same database, so an audit
    /// row and the event it describes commit in one WAL and a leaked file still
    /// verifies on its own.
    pub fn audit_log(&self) -> crate::audit::AuditLog {
        crate::audit::AuditLog::new(self.pool.clone())
    }

    /// §32: the change-block table over the same database.
    pub fn attribution_index(&self) -> crate::attribution::SqliteAttributionStore {
        crate::attribution::SqliteAttributionStore::from_pool(self.pool.clone())
    }

    /// §33: the verification-run table over the same database.
    pub fn gate_index(&self) -> crate::gate::SqliteGateStore {
        crate::gate::SqliteGateStore::from_pool(self.pool.clone())
    }

    /// §15.3: the `replay_snapshots` table over the same database.
    pub fn snapshot_cache(&self) -> crate::replay::SqliteSnapshotStore {
        crate::replay::SqliteSnapshotStore::from_pool(self.pool.clone())
    }

    /// §34: the `replays` registry over the same database.
    pub fn replay_registry(&self) -> crate::replay::SqliteReplayStore {
        crate::replay::SqliteReplayStore::from_pool(self.pool.clone())
    }

    /// §11 / M7 A3: the `update_manifests` queue over the same database.
    pub fn update_index(&self) -> crate::update::SqliteUpdateStore {
        crate::update::SqliteUpdateStore::from_pool(self.pool.clone())
    }

    /// §11 / M7 B4: the `skills` table over the same database.
    pub fn skill_index(&self) -> crate::skill::SqliteSkillStore {
        crate::skill::SqliteSkillStore::from_pool(self.pool.clone())
    }
}

/// The same registry reached through the event store itself, so an `Arc<SqlitePersistence>`
/// is all a caller needs to arm and release checkpoints.
#[async_trait]
impl CheckpointStore for SqlitePersistence {
    async fn arm(&self, checkpoint: &Checkpoint) -> Result<()> {
        self.checkpoint_registry().arm(checkpoint).await
    }

    async fn get(&self, id: CheckpointId) -> Result<Option<Checkpoint>> {
        self.checkpoint_registry().get(id).await
    }

    async fn set_checkpoint_status(
        &self,
        id: CheckpointId,
        status: CheckpointStatus,
    ) -> Result<()> {
        self.checkpoint_registry()
            .set_checkpoint_status(id, status)
            .await
    }

    async fn list_armed(&self, session: Option<SessionId>) -> Result<Vec<Checkpoint>> {
        self.checkpoint_registry().list_armed(session).await
    }
}

fn checkpoint_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<Checkpoint> {
    let id: String = row.try_get("id").map_err(db_err)?;
    let session_id: String = row.try_get("session_id").map_err(db_err)?;
    let at_event_id: String = row.try_get("at_event_id").map_err(db_err)?;
    let created_by: String = row.try_get("created_by").map_err(db_err)?;
    let status: String = row.try_get("status").map_err(db_err)?;
    Ok(Checkpoint {
        id: id
            .parse()
            .map_err(|e| CoreError::Persistence(format!("bad checkpoints.id: {e}")))?,
        session_id: session_id
            .parse()
            .map_err(|e| CoreError::Persistence(format!("bad checkpoints.session_id: {e}")))?,
        at_event_id: at_event_id
            .parse()
            .map_err(|e| CoreError::Persistence(format!("bad checkpoints.at_event_id: {e}")))?,
        created_by: created_by
            .parse()
            .map_err(|e| CoreError::Persistence(format!("bad checkpoints.created_by: {e}")))?,
        // An unrecognised state is treated as spent rather than armed: a row no
        // one can interpret must not park a turn forever (§22.1).
        status: CheckpointStatus::parse(&status).unwrap_or(CheckpointStatus::Cleared),
    })
}

fn meta_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<SessionMeta> {
    let session_id: String = row.try_get("session_id").map_err(db_err)?;
    let session_id = session_id
        .parse::<SessionId>()
        .map_err(|e| CoreError::Persistence(format!("bad session id: {e}")))?;
    let scope: String = row.try_get("scope").map_err(db_err)?;
    let created_at: i64 = row.try_get("created_at").map_err(db_err)?;
    let last_flush_seq: i64 = row.try_get("last_flush_seq").map_err(db_err)?;
    let status: String = row.try_get("status").map_err(db_err)?;
    let input_tokens: i64 = row.try_get("input_tokens").map_err(db_err)?;
    let output_tokens: i64 = row.try_get("output_tokens").map_err(db_err)?;
    Ok(SessionMeta {
        session_id,
        scope: ScopeId::new(scope),
        created_at,
        last_flush_seq: last_flush_seq as u64,
        status: SessionStatus::parse(&status).unwrap_or(SessionStatus::Idle),
        input_tokens: input_tokens.max(0) as u64,
        output_tokens: output_tokens.max(0) as u64,
    })
}
