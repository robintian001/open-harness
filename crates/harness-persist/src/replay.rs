//! §15.3 `replay_snapshots` and §34 `replays` on SQLite.
//!
//! Two tables, two different promises, and the difference is the reason both exist:
//!
//!   * **`replay_snapshots` is a cache with a checksum.** The event log stays the truth
//!     (§5.1, §17), so a snapshot that cannot verify itself is *deleted* rather than trusted:
//!     §15.2 step 2's answer to a bad snapshot is "discard and replay from the log", which is
//!     correct and merely slower. `save` refuses to write a row whose own bytes disagree with
//!     its `checksum`, and every read re-checks — that pairing is what makes a crash in the
//!     middle of a `save` unreachable from a caller's side.
//!   * **`replays` is a registry of addresses.** It does not hold the branch's events (those
//!     are `events` rows carrying §17.1's `branch` column), and it is not what makes a
//!     promotion true (that is the `session/branch_promoted@1` event). What it holds is the
//!     fact that a `replay_id` exists, so `replay/status` can answer a client that came back
//!     after a restart and `replay/promote` cannot be handed a branch this session never
//!     registered.
//!
//! Writes are idempotent on the snapshot's `(session_id, branch, seq)` position — a snapshot
//! at one seq is one fact about one fold — while a replay record is mutable only through
//! `update`, which is the engine moving its own row along `status`.

use async_trait::async_trait;
use sqlx::sqlite::{SqlitePool, SqliteRow};
use sqlx::Row;

use harness_core::error::{CoreError, Result};
use harness_core::ids::{BranchId, EventId, ModelId, ReplayId, ScopeId, SessionId};
use harness_core::replay::{
    checksum, ReplayRecord, ReplaySnapshot, ReplayStatus, ReplayStore, SnapshotState, SnapshotStore,
};

use crate::schema::db_err;

/// §15.3: the snapshot table over the shared pool.
#[derive(Clone)]
pub struct SqliteSnapshotStore {
    pool: SqlitePool,
}

impl std::fmt::Debug for SqliteSnapshotStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteSnapshotStore")
            .finish_non_exhaustive()
    }
}

impl SqliteSnapshotStore {
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Rows for one branch, newest first — what a retention test counts against.
    pub async fn rows(&self, session: SessionId, branch: &BranchId) -> Result<Vec<u64>> {
        let rows = sqlx::query(
            "SELECT seq FROM replay_snapshots WHERE session_id = ? AND branch = ? ORDER BY seq DESC",
        )
        .bind(session.to_string())
        .bind(branch.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter()
            .map(|r| {
                r.try_get::<i64, _>("seq")
                    .map(|s| s.max(0) as u64)
                    .map_err(db_err)
            })
            .collect()
    }

    /// §15.2 step 2's storage half: a row that no longer verifies is removed and reported, so
    /// a torn snapshot cannot be read twice. Returns how many rows went.
    pub async fn prune_unverifiable(&self, session: Option<SessionId>) -> Result<usize> {
        let sql = match session {
            Some(_) => format!("{SNAPSHOT_SELECT} AND session_id = ?"),
            None => SNAPSHOT_SELECT.to_string(),
        };
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        if let Some(id) = session {
            query = query.bind(id.to_string());
        }
        let rows = query.fetch_all(&self.pool).await.map_err(db_err)?;
        let mut doomed: Vec<(SessionId, BranchId, u64)> = Vec::new();
        for row in &rows {
            if snapshot_from_row(row)?.is_none() {
                let (session, branch, seq) = key_from_row(row)?;
                doomed.push((session, branch, seq));
            }
        }
        let count = doomed.len();
        for (session, branch, seq) in doomed {
            sqlx::query(
                "DELETE FROM replay_snapshots WHERE session_id = ? AND branch = ? AND seq = ?",
            )
            .bind(session.to_string())
            .bind(branch.as_str())
            .bind(seq as i64)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        }
        Ok(count)
    }
}

#[async_trait]
impl SnapshotStore for SqliteSnapshotStore {
    async fn save(&self, snapshot: &ReplaySnapshot) -> Result<()> {
        // The engine checks this already; repeating it here is what keeps a second writer (a
        // future importer, a repaired copy) from filing a row the reader would have to reject.
        if !snapshot.is_consistent() {
            return Err(CoreError::Persistence(
                "refusing to store a replay snapshot whose checksum does not match its state"
                    .into(),
            ));
        }
        let blob = encode_blob(&snapshot.state)?;
        let seq = stored_seq(snapshot.seq)?;
        sqlx::query(
            "INSERT INTO replay_snapshots(
                 session_id, branch, seq, event_id, state_blob, checksum, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(session_id, branch, seq) DO UPDATE SET
                 event_id = excluded.event_id,
                 state_blob = excluded.state_blob,
                 checksum = excluded.checksum,
                 created_at = excluded.created_at",
        )
        .bind(snapshot.session_id.to_string())
        .bind(snapshot.branch.as_str())
        .bind(seq)
        .bind(snapshot.event_id.to_string())
        .bind(blob)
        .bind(snapshot.checksum.clone())
        .bind(snapshot.created_at)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn load_at(
        &self,
        session: SessionId,
        branch: &BranchId,
        seq: u64,
    ) -> Result<Option<ReplaySnapshot>> {
        let row = sqlx::query(
            "SELECT session_id, branch, seq, event_id, state_blob, checksum, created_at
               FROM replay_snapshots
              WHERE session_id = ? AND branch = ? AND seq <= ?
              ORDER BY seq DESC LIMIT 1",
        )
        .bind(session.to_string())
        .bind(branch.as_str())
        .bind(db_seq(seq))
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        let Some(row) = row else { return Ok(None) };
        match snapshot_from_row(&row)? {
            Some(snapshot) => Ok(Some(snapshot)),
            None => {
                // §15.2 step 2: unreadable means unusable, and an unusable row that stays in
                // the table is a trap for the next reader.
                self.delete(
                    session,
                    branch,
                    row.try_get::<i64, _>("seq").map_err(db_err)?,
                )
                .await?;
                Ok(None)
            }
        }
    }

    async fn load_latest(
        &self,
        session: SessionId,
        branch: &BranchId,
    ) -> Result<Option<ReplaySnapshot>> {
        self.load_at(session, branch, u64::MAX).await
    }

    async fn gc_before(&self, session: SessionId, branch: &BranchId, seq: u64) -> Result<usize> {
        let res = sqlx::query(
            "DELETE FROM replay_snapshots WHERE session_id = ? AND branch = ? AND seq < ?",
        )
        .bind(session.to_string())
        .bind(branch.as_str())
        .bind(db_seq(seq))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() as usize)
    }

    async fn keep_last(&self, session: SessionId, branch: &BranchId, keep: usize) -> Result<usize> {
        let rows = sqlx::query(
            "SELECT seq FROM replay_snapshots WHERE session_id = ? AND branch = ? ORDER BY seq ASC",
        )
        .bind(session.to_string())
        .bind(branch.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let drop = rows.len().saturating_sub(keep);
        for row in rows.iter().take(drop) {
            let seq: i64 = row.try_get("seq").map_err(db_err)?;
            sqlx::query(
                "DELETE FROM replay_snapshots WHERE session_id = ? AND branch = ? AND seq = ?",
            )
            .bind(session.to_string())
            .bind(branch.as_str())
            .bind(seq)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        }
        Ok(drop)
    }

    async fn count(&self, session: SessionId, branch: &BranchId) -> Result<u64> {
        let n: i64 = sqlx::query(
            "SELECT COUNT(*) AS c FROM replay_snapshots WHERE session_id = ? AND branch = ?",
        )
        .bind(session.to_string())
        .bind(branch.as_str())
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?
        .try_get::<i64, _>("c")
        .map_err(db_err)?;
        Ok(n.max(0) as u64)
    }
}

impl SqliteSnapshotStore {
    async fn delete(&self, session: SessionId, branch: &BranchId, seq: i64) -> Result<()> {
        sqlx::query("DELETE FROM replay_snapshots WHERE session_id = ? AND branch = ? AND seq = ?")
            .bind(session.to_string())
            .bind(branch.as_str())
            .bind(seq)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }
}

/// §34: the replay registry over the shared pool.
#[derive(Clone)]
pub struct SqliteReplayStore {
    pool: SqlitePool,
}

impl std::fmt::Debug for SqliteReplayStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteReplayStore").finish_non_exhaustive()
    }
}

impl SqliteReplayStore {
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    pub async fn row_count(&self, session: SessionId) -> Result<u64> {
        let n: i64 = sqlx::query("SELECT COUNT(*) AS c FROM replays WHERE session_id = ?")
            .bind(session.to_string())
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?
            .try_get::<i64, _>("c")
            .map_err(db_err)?;
        Ok(n.max(0) as u64)
    }
}

#[async_trait]
impl ReplayStore for SqliteReplayStore {
    async fn insert(&self, record: &ReplayRecord) -> Result<()> {
        // Idempotent on the id: a retry of a write the client never saw must not become a
        // second branch, and it must not lose the record either.
        sqlx::query(
            "INSERT INTO replays(
                 replay_id, session_id, scope, branch, from_event_id, from_seq, new_instruction,
                 model, status, events_json, snapshots_json, error, created_at, finished_at,
                 readonly)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(replay_id) DO UPDATE SET
                 status = excluded.status,
                 events_json = excluded.events_json,
                 snapshots_json = excluded.snapshots_json,
                 error = excluded.error,
                 finished_at = excluded.finished_at,
                 readonly = excluded.readonly",
        )
        .bind(record.replay_id.to_string())
        .bind(record.session_id.to_string())
        .bind(record.scope.as_str())
        .bind(record.branch.as_str())
        .bind(record.from_event_id.to_string())
        .bind(record.from_seq as i64)
        .bind(record.new_instruction.clone())
        .bind(record.model.as_ref().map(|m| m.as_str()))
        .bind(record.status.as_str())
        .bind(json(&record.events)?)
        .bind(json(&record.snapshots)?)
        .bind(record.error.clone())
        .bind(record.created_at)
        .bind(record.finished_at)
        .bind(i64::from(record.readonly))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn update(&self, record: &ReplayRecord) -> Result<()> {
        let res = sqlx::query(
            "UPDATE replays SET
                 status = ?, events_json = ?, snapshots_json = ?, error = ?, finished_at = ?,
                 readonly = ?
             WHERE replay_id = ? AND session_id = ?",
        )
        .bind(record.status.as_str())
        .bind(json(&record.events)?)
        .bind(json(&record.snapshots)?)
        .bind(record.error.clone())
        .bind(record.finished_at)
        .bind(i64::from(record.readonly))
        .bind(record.replay_id.to_string())
        .bind(record.session_id.to_string())
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(CoreError::Replay(format!(
                "no replay {} in session {} to update",
                record.replay_id, record.session_id
            )));
        }
        Ok(())
    }

    async fn get(&self, session: SessionId, replay_id: ReplayId) -> Result<Option<ReplayRecord>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{REPLAY_SELECT} AND session_id = ? AND replay_id = ?"
        )))
        .bind(session.to_string())
        .bind(replay_id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.as_ref().map(record_from_row).transpose()
    }

    async fn list(&self, session: SessionId, limit: usize) -> Result<Vec<ReplayRecord>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{REPLAY_SELECT} AND session_id = ? ORDER BY created_at DESC LIMIT ?"
        )))
        .bind(session.to_string())
        .bind(from_limit(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(record_from_row).collect()
    }

    async fn highest_branch_index(&self, session: SessionId) -> Result<u64> {
        Ok(self
            .list(session, usize::MAX)
            .await?
            .iter()
            .filter_map(|r| BranchId::replay_number(&r.branch))
            .max()
            .unwrap_or(0))
    }

    async fn find_branch(
        &self,
        session: SessionId,
        branch: &BranchId,
    ) -> Result<Option<ReplayRecord>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{REPLAY_SELECT} AND session_id = ? AND branch = ?"
        )))
        .bind(session.to_string())
        .bind(branch.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.as_ref().map(record_from_row).transpose()
    }
}

const SNAPSHOT_SELECT: &str = "SELECT session_id, branch, seq, event_id, state_blob, checksum, \
                               created_at FROM replay_snapshots WHERE 1=1";

const REPLAY_SELECT: &str =
    "SELECT replay_id, session_id, scope, branch, from_event_id, from_seq, \
                             new_instruction, model, status, events_json, snapshots_json, error, \
                             created_at, finished_at, readonly FROM replays WHERE 1=1";

fn encode_blob(state: &SnapshotState) -> Result<Vec<u8>> {
    serde_json::to_vec(state).map_err(json_err)
}

fn json<T: serde::Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(json_err)
}

/// `Ok(None)` = the row is not a snapshot anyone can use: unreadable JSON, a body that
/// disagrees with its checksum, or a `context_hash` that no longer matches its own messages.
/// The reader that gets `None` deletes the row (§15.2 step 2's storage half).
fn snapshot_from_row(row: &SqliteRow) -> Result<Option<ReplaySnapshot>> {
    let session_id: String = row.try_get("session_id").map_err(db_err)?;
    let branch: String = row.try_get("branch").map_err(db_err)?;
    let seq: i64 = row.try_get("seq").map_err(db_err)?;
    let event_id: String = row.try_get("event_id").map_err(db_err)?;
    let blob: Vec<u8> = row.try_get("state_blob").map_err(db_err)?;
    let stored: Vec<u8> = row.try_get("checksum").map_err(db_err)?;
    let created_at: i64 = row.try_get("created_at").map_err(db_err)?;
    let state: SnapshotState = serde_json::from_slice(&blob).map_err(json_err)?;
    if checksum(&blob) != stored || !state.verifies() {
        return Ok(None);
    }
    Ok(Some(ReplaySnapshot {
        session_id: parse_id(&session_id, "session")?,
        branch: BranchId::new(branch),
        seq: seq.max(0) as u64,
        event_id: parse_id(&event_id, "event")?,
        state,
        checksum: stored,
        created_at,
    }))
}

fn key_from_row(row: &SqliteRow) -> Result<(SessionId, BranchId, u64)> {
    let session: String = row.try_get("session_id").map_err(db_err)?;
    let branch: String = row.try_get("branch").map_err(db_err)?;
    let seq: i64 = row.try_get("seq").map_err(db_err)?;
    Ok((
        parse_id(&session, "session")?,
        BranchId::new(branch),
        seq.max(0) as u64,
    ))
}

fn record_from_row(row: &SqliteRow) -> Result<ReplayRecord> {
    let replay_id: String = row.try_get("replay_id").map_err(db_err)?;
    let session_id: String = row.try_get("session_id").map_err(db_err)?;
    let scope: String = row.try_get("scope").map_err(db_err)?;
    let branch: String = row.try_get("branch").map_err(db_err)?;
    let from_event_id: String = row.try_get("from_event_id").map_err(db_err)?;
    let from_seq: i64 = row.try_get("from_seq").map_err(db_err)?;
    let status: String = row.try_get("status").map_err(db_err)?;
    let events_json: String = row.try_get("events_json").map_err(db_err)?;
    let snapshots_json: String = row.try_get("snapshots_json").map_err(db_err)?;
    let readonly: i64 = row.try_get("readonly").map_err(db_err)?;
    let events: Vec<EventId> = serde_json::from_str(&events_json).map_err(json_err)?;
    let snapshots: Vec<u64> = serde_json::from_str(&snapshots_json).map_err(json_err)?;
    Ok(ReplayRecord {
        replay_id: parse_id(&replay_id, "replay")?,
        session_id: parse_id(&session_id, "session")?,
        scope: ScopeId::new(scope),
        branch: BranchId::new(branch),
        from_event_id: parse_id(&from_event_id, "event")?,
        from_seq: from_seq.max(0) as u64,
        new_instruction: row.try_get("new_instruction").map_err(db_err)?,
        model: row
            .try_get::<Option<String>, _>("model")
            .map_err(db_err)?
            .map(ModelId::new),
        status: ReplayStatus::parse(&status)
            .ok_or_else(|| CoreError::Persistence(format!("unknown replay status {status}")))?,
        events,
        snapshots,
        error: row.try_get("error").map_err(db_err)?,
        created_at: row.try_get("created_at").map_err(db_err)?,
        finished_at: row.try_get("finished_at").map_err(db_err)?,
        readonly: readonly != 0,
    })
}

/// Typed ids come back as prefixed strings; a row that does not parse is corruption rather
/// than a miss, so it says so instead of answering `None`.
fn parse_id<T: std::str::FromStr>(raw: &str, what: &str) -> Result<T> {
    raw.parse::<T>().map_err(|_| {
        CoreError::Persistence(format!(
            "unreadable {what} identifier in the replay tables: {raw}"
        ))
    })
}

fn json_err(e: serde_json::Error) -> CoreError {
    CoreError::Persistence(e.to_string())
}

fn from_limit(limit: usize) -> i64 {
    i64::try_from(limit.max(1)).unwrap_or(i64::MAX)
}

/// SQLite has no unsigned 64-bit column, and `u64::MAX` is the sentinel `load_latest` and
/// [`SnapshotStore::load_at`] receive for "no upper bound". A plain `as i64` cast turns that into
/// `-1`, which matches no row — a cache that quietly answers "empty" for every lookup, which is
/// slower and invisible. Clamping keeps the bound maximal instead, and it cannot be wrong: a real
/// seq that large does not exist in this log.
fn db_seq(seq: u64) -> i64 {
    i64::try_from(seq).unwrap_or(i64::MAX)
}

/// The write side cannot clamp: two distinct seqs would land on one row, and a snapshot filed
/// under the wrong position is a wrong answer rather than a missing one.
fn stored_seq(seq: u64) -> Result<i64> {
    i64::try_from(seq).map_err(|_| {
        CoreError::Persistence(format!(
            "replay snapshot seq {seq} is out of range for storage"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_selects_carry_every_column_the_row_builders_read() {
        // A `SELECT` list that drifts from `record_from_row` fails at runtime, per query, so
        // the two are pinned here instead.
        for column in [
            "replay_id",
            "session_id",
            "scope",
            "branch",
            "from_event_id",
            "from_seq",
            "new_instruction",
            "model",
            "status",
            "events_json",
            "snapshots_json",
            "error",
            "created_at",
            "finished_at",
            "readonly",
        ] {
            assert!(
                REPLAY_SELECT.contains(column),
                "REPLAY_SELECT dropped {column}"
            );
        }
        for column in [
            "session_id",
            "branch",
            "seq",
            "event_id",
            "state_blob",
            "checksum",
            "created_at",
        ] {
            assert!(
                SNAPSHOT_SELECT.contains(column),
                "SNAPSHOT_SELECT dropped {column}"
            );
        }
    }

    #[test]
    fn a_limit_that_does_not_fit_i64_still_bounds_the_query() {
        assert_eq!(from_limit(0), 1);
        assert_eq!(from_limit(usize::MAX), i64::MAX);
    }

    #[test]
    fn the_sentinel_bound_reads_every_row_instead_of_none() {
        // `load_latest` asks for `u64::MAX`. Cast naively, that is `-1` in an `INTEGER` column
        // and the store answers "no snapshot" to a table full of them.
        assert_eq!(db_seq(u64::MAX), i64::MAX);
        assert_eq!(db_seq(0), 0);
        assert_eq!(db_seq(i64::MAX as u64 + 1), i64::MAX);
        assert_eq!(stored_seq(40).unwrap(), 40);
        assert!(
            stored_seq(u64::MAX).is_err(),
            "a write must not collapse two seqs into one row"
        );
    }
}
