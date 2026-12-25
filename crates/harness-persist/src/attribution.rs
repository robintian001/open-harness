//! §32 attribution index on SQLite: the durable projection of `file/change@1`.
//!
//! The event log stays the source of truth and this table stays a rebuild of it, so
//! every read filters `deleted = 0` and every write is idempotent on `change_id`:
//! a retried tool call must not fork a `supersedes` chain, and a lost write is
//! repaired by the next replay rather than being catastrophic.
//!
//! Two details are load-bearing for the §32 recovery contract:
//!
//!   * `branch` is never taken from the caller. It is read off the `events` row the
//!     block names, so a replay branch's changes (§34) cannot answer a query about
//!     `main` even if a caller asks the wrong store.
//!   * the checkpoint stores an *event identity*, not a line number, and resolves its
//!     `seq` through `events` on read. A watermark that disagreed with the log could
//!     silently skip events during hydrate, which is the one failure mode a rebuild
//!     must not have.

use std::path::Path;

use async_trait::async_trait;
use sqlx::sqlite::SqlitePool;
use sqlx::Row;

use harness_core::attribution::{
    AttributionCheckpoint, AttributionStore, ChangeBlock, ChangeFile, LineRange,
};
use harness_core::error::{CoreError, Result};
use harness_core::ids::{EventId, IntentVersion, ScopeId, SessionId, TaskId};
use harness_core::persist::now_ms;

use crate::schema::db_err;

/// The change table over the shared pool, reached through
/// [`SqlitePersistence::attribution_index`](crate::sqlite::SqlitePersistence::attribution_index).
#[derive(Clone)]
pub struct SqliteAttributionStore {
    pool: SqlitePool,
}

impl std::fmt::Debug for SqliteAttributionStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteAttributionStore")
            .finish_non_exhaustive()
    }
}

impl SqliteAttributionStore {
    /// A handle over an existing pool: the store is never the owner of the
    /// connection, since the events a block points at live in the same database.
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Blocks a scope owns, oldest first — the §32 "queries carry a scope predicate"
    /// rule as an actual `WHERE` clause rather than a caller convention.
    pub async fn blocks_in_scope(
        &self,
        session: SessionId,
        scope: &ScopeId,
    ) -> Result<Vec<ChangeBlock>> {
        let rows = sqlx::query(
            "SELECT change_id, file, old_start, old_end, new_start, new_end, event_id, task_id,
                    intent_version, supersedes
             FROM change_blocks
             WHERE session_id = ? AND scope = ? AND deleted = 0
             ORDER BY recorded_at ASC, rowid ASC",
        )
        .bind(session.to_string())
        .bind(scope.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(block_from_row).collect()
    }

    /// Rows currently held for a session, tombstones included: what a rebuild sees
    /// before it filters.
    pub async fn row_count(&self, session: SessionId) -> Result<u64> {
        let n: i64 = sqlx::query("SELECT COUNT(*) AS c FROM change_blocks WHERE session_id = ?")
            .bind(session.to_string())
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?
            .try_get::<i64, _>("c")
            .map_err(db_err)?;
        Ok(n.max(0) as u64)
    }

    /// The branches the named events were written on, in one read.
    ///
    /// Batched because `insert_blocks` runs per tool call *and* per rebuild chunk, and
    /// a per-block round trip is what would make the §20 cold-rebuild budget depend on
    /// SQLite latency rather than on the index work being budgeted.
    async fn branches_of(
        &self,
        session: SessionId,
        event_ids: &[EventId],
    ) -> Result<std::collections::HashMap<String, String>> {
        if event_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let marks = vec!["?"; event_ids.len()].join(", ");
        let sql = format!(
            "SELECT event_id, branch FROM events WHERE session_id = ? AND event_id IN ({marks})"
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(session.to_string());
        for id in event_ids {
            q = q.bind(id.to_string());
        }
        let rows = q.fetch_all(&self.pool).await.map_err(db_err)?;
        let mut out = std::collections::HashMap::with_capacity(rows.len());
        for row in rows {
            let event_id: String = row.try_get("event_id").map_err(db_err)?;
            let branch: String = row.try_get("branch").map_err(db_err)?;
            out.insert(event_id, branch);
        }
        Ok(out)
    }
}

#[async_trait]
impl AttributionStore for SqliteAttributionStore {
    async fn insert_blocks(
        &self,
        session: SessionId,
        scope: &ScopeId,
        blocks: &[ChangeBlock],
    ) -> Result<()> {
        if blocks.is_empty() {
            return Ok(());
        }
        // §27: the scope a block is filed under has to be the scope the session was
        // created with. A mismatch means a caller handed one tenant's recorder
        // another tenant's store, which is exactly what must not be papered over.
        let row = sqlx::query("SELECT scope FROM session_meta WHERE session_id = ?")
            .bind(session.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        if let Some(row) = row {
            let declared: String = row.try_get("scope").map_err(db_err)?;
            if declared != scope.as_str() {
                return Err(CoreError::ScopeDenied(format!(
                    "attribution write for scope {} against session scoped {}",
                    scope.as_str(),
                    declared
                )));
            }
        }
        // Rows are filed under the branch of their own event, resolved before the
        // write transaction opens: a single-connection (in-memory) pool would
        // otherwise deadlock on itself mid-append.
        const CHUNK: usize = 1_000;
        let now = now_ms();
        let session_id = session.to_string();
        let scope_str = scope.as_str().to_owned();
        let mut batches = Vec::with_capacity(blocks.len().div_ceil(CHUNK));
        for chunk in blocks.chunks(CHUNK) {
            let branches = self
                .branches_of(
                    session,
                    &chunk.iter().map(|b| b.event_id).collect::<Vec<_>>(),
                )
                .await?;
            batches.push((chunk, branches));
        }
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        for (chunk, branches) in batches {
            // One statement per chunk rather than one per row: `sqlx::query` prepares on
            // every call, so a per-row loop would make the §20 rebuild cost measure
            // prepare churn instead of the index.
            let mut builder: sqlx::QueryBuilder<sqlx::sqlite::Sqlite> =
                // The header stops before `VALUES`: `push_values` writes that keyword
                // itself, and repeating it is a syntax error SQLite reports late.
                sqlx::QueryBuilder::new(
                    "INSERT INTO change_blocks(
                         change_id, session_id, branch, scope, file,
                         old_start, old_end, new_start, new_end,
                         event_id, task_id, intent_version, supersedes, deleted, recorded_at)
                     ",
                );
            builder.push_values(chunk, |mut b, block| {
                // An event that is not (yet) in this store is filed under `main`, which
                // is what `EventDraft` defaults to; inventing some other branch would
                // hide a mis-wired store instead of reporting it.
                let branch = branches
                    .get(&block.event_id.to_string())
                    .cloned()
                    .unwrap_or_else(|| "main".to_string());
                b.push_bind(block.change_id.to_string())
                    .push_bind(session_id.clone())
                    .push_bind(branch)
                    .push_bind(scope_str.clone())
                    .push_bind(
                        ChangeFile::from_path_buf(block.file.clone())
                            .as_str()
                            .to_owned(),
                    )
                    .push_bind(i64::from(block.old_range.start))
                    .push_bind(i64::from(block.old_range.end))
                    .push_bind(i64::from(block.new_range.start))
                    .push_bind(i64::from(block.new_range.end))
                    .push_bind(block.event_id.to_string())
                    .push_bind(block.task_id.map(|t| t.to_string()))
                    .push_bind(block.intent_version.map(|v| i64::from(v.get())))
                    .push_bind(block.supersedes.map(|c| c.to_string()))
                    // `ON CONFLICT DO NOTHING` is the idempotence the trait promises: a
                    // retry of a half-applied call adds nothing, so a `supersedes` chain
                    // can never fork.
                    .push("0")
                    .push_bind(now);
            });
            builder
                .push(" ON CONFLICT(change_id) DO NOTHING")
                .build()
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn blocks_for_file(&self, session: SessionId, file: &Path) -> Result<Vec<ChangeBlock>> {
        let rows = sqlx::query(
            "SELECT change_id, file, old_start, old_end, new_start, new_end, event_id, task_id,
                    intent_version, supersedes
             FROM change_blocks
             WHERE session_id = ? AND file = ? AND deleted = 0
             ORDER BY recorded_at ASC, rowid ASC",
        )
        .bind(session.to_string())
        .bind(
            ChangeFile::from_path_buf(file.to_path_buf())
                .as_str()
                .to_owned(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(block_from_row).collect()
    }

    async fn blocks(&self, session: SessionId) -> Result<Vec<ChangeBlock>> {
        let rows = sqlx::query(
            "SELECT change_id, file, old_start, old_end, new_start, new_end, event_id, task_id,
                    intent_version, supersedes
             FROM change_blocks
             WHERE session_id = ? AND deleted = 0
             ORDER BY recorded_at ASC, rowid ASC",
        )
        .bind(session.to_string())
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(block_from_row).collect()
    }

    async fn history(
        &self,
        session: SessionId,
        task: Option<TaskId>,
        event: Option<EventId>,
        limit: u32,
    ) -> Result<Vec<ChangeBlock>> {
        // Newest first, as the trait and `attribution/history` both promise.
        let mut sql = String::from(
            "SELECT change_id, file, old_start, old_end, new_start, new_end, event_id, task_id,
                    intent_version, supersedes
             FROM change_blocks
             WHERE session_id = ? AND deleted = 0",
        );
        if task.is_some() {
            sql.push_str(" AND task_id = ?");
        }
        if event.is_some() {
            sql.push_str(" AND event_id = ?");
        }
        sql.push_str(" ORDER BY recorded_at DESC, rowid DESC LIMIT ?");
        // Every condition is pushed only when its filter is present, so the bind
        // order below has to follow the same test rather than bind two dead NULLs.
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(session.to_string());
        if let Some(t) = task {
            q = q.bind(t.to_string());
        }
        if let Some(e) = event {
            q = q.bind(e.to_string());
        }
        let rows = q
            .bind(i64::from(limit.max(1)))
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        rows.iter().map(block_from_row).collect()
    }

    async fn save_checkpoint(&self, session: SessionId, last_event_id: &EventId) -> Result<()> {
        sqlx::query(
            "INSERT INTO attribution_checkpoint(session_id, last_event_id, rebuilt_at)
             VALUES (?, ?, ?)
             ON CONFLICT(session_id) DO UPDATE SET
               last_event_id = excluded.last_event_id,
               rebuilt_at = excluded.rebuilt_at",
        )
        .bind(session.to_string())
        .bind(last_event_id.to_string())
        // The `seq` a hydrate skips to is resolved on read from this same join, so the
        // row records only which event was the watermark at this moment: there is no
        // second copy of the number that could drift out of step with the log.
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn load_checkpoint(&self, session: SessionId) -> Result<Option<AttributionCheckpoint>> {
        let row = sqlx::query(
            "SELECT ac.last_event_id AS event_id, ac.rebuilt_at AS rebuilt_at,
                    COALESCE(e.seq, 0) AS seq
             FROM attribution_checkpoint ac
             LEFT JOIN events e ON e.session_id = ac.session_id AND e.event_id = ac.last_event_id
             WHERE ac.session_id = ?",
        )
        .bind(session.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        let Some(row) = row else { return Ok(None) };
        let event_id: String = row.try_get("event_id").map_err(db_err)?;
        let rebuilt_at: i64 = row.try_get("rebuilt_at").map_err(db_err)?;
        let last_seq: i64 = row.try_get("seq").map_err(db_err)?;
        let Ok(last_event_id) = event_id.parse::<EventId>() else {
            // An unreadable watermark cannot be trusted to skip anything: report no
            // checkpoint so hydrate replays the whole log.
            tracing::warn!(session_id = %session, "attribution checkpoint unreadable, ignoring");
            return Ok(None);
        };
        Ok(Some(AttributionCheckpoint {
            session_id: session,
            last_event_id,
            last_seq: last_seq.max(0) as u64,
            rebuilt_at,
        }))
    }

    async fn forget_file(&self, session: SessionId, file: &Path) -> Result<u64> {
        // Mark, do not erase: later blocks still name these rows through
        // `supersedes`, and a chain that resolves to nothing is a worse answer than
        // a chain that resolves to a tombstone.
        let n = sqlx::query(
            "UPDATE change_blocks SET deleted = 1
             WHERE session_id = ? AND file = ? AND deleted = 0",
        )
        .bind(session.to_string())
        .bind(
            ChangeFile::from_path_buf(file.to_path_buf())
                .as_str()
                .to_owned(),
        )
        .execute(&self.pool)
        .await
        .map_err(db_err)?
        .rows_affected();
        Ok(n as u64)
    }
}

fn block_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<ChangeBlock> {
    let change_id: String = row.try_get("change_id").map_err(db_err)?;
    let file: String = row.try_get("file").map_err(db_err)?;
    let event_id: String = row.try_get("event_id").map_err(db_err)?;
    let task_id: Option<String> = row.try_get("task_id").map_err(db_err)?;
    let intent_version: Option<i64> = row.try_get("intent_version").map_err(db_err)?;
    let supersedes: Option<String> = row.try_get("supersedes").map_err(db_err)?;
    let int = |c: &str, v: Option<i64>| -> Result<u32> {
        let v = v.ok_or_else(|| CoreError::Persistence(format!("change_blocks.{c} is null")))?;
        u32::try_from(v.max(0))
            .map_err(|_| CoreError::Persistence(format!("change_blocks.{c} out of range: {v}")))
    };
    let range = |a: &str, b: &str| -> Result<LineRange> {
        Ok(LineRange::new(
            int(a, row.try_get(a).ok())?,
            int(b, row.try_get(b).ok())?,
        ))
    };
    Ok(ChangeBlock {
        change_id: parse(&change_id, "change_id")?,
        file: ChangeFile::new(file).into_path_buf(),
        old_range: range("old_start", "old_end")?,
        new_range: range("new_start", "new_end")?,
        event_id: parse(&event_id, "event_id")?,
        task_id: task_id.map(|t| parse(&t, "task_id")).transpose()?,
        intent_version: intent_version
            .map(|v| {
                u32::try_from(v.max(0))
                    .map(IntentVersion::new)
                    .map_err(|_| CoreError::Persistence(format!("bad intent_version: {v}")))
            })
            .transpose()?,
        supersedes: supersedes.map(|s| parse(&s, "supersedes")).transpose()?,
    })
}

fn parse<T: std::str::FromStr>(raw: &str, column: &str) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    raw.parse::<T>()
        .map_err(|e| CoreError::Persistence(format!("bad change_blocks.{column}: {e}")))
}
