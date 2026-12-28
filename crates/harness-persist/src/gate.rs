//! §33 `verification_runs` on SQLite: the durable projection of `gate/result@1`.
//!
//! Same contract as §32's change table and for the same reason — the event log is the
//! source of truth, this table is a rebuild of it, so:
//!
//!   * writes are idempotent on `verification_id` and **terminal-once**: a row that has
//!     reported a verdict keeps it. A retried `gate/run` mints a new id (§33's history
//!     is append-only), and a lost write is repaired by the next replay rather than
//!     silently rewriting what a task was gated on.
//!   * every read carries a `session_id` predicate and the table denormalises `scope`,
//!     so §27's tenant rule is a `WHERE` clause and not a caller convention.
//!   * `command` is stored as the JSON of the whole [`CommandSpec`] — argv, cwd and the
//!     budget. §33's "门禁 = CI 微化" only holds if what the table shows is what was
//!     executed; a joined string would be a different program under a different shell, and
//!     a dropped timeout would report a run that could not have taken as long as it did.
//!
//! `branch` comes from the run row the producer wrote (§33 records it when the run
//! opens), so a replay branch's verdicts (§34) cannot answer a query about `main`.

use async_trait::async_trait;
use sqlx::sqlite::{SqlitePool, SqliteRow};
use sqlx::Row;

use harness_core::error::{CoreError, Result};
use harness_core::gate::{
    CommandSpec, GateKind, GateLevel, GateStore, TestFailure, VerificationRun, VerificationStatus,
};
use harness_core::ids::{EventId, ScopeId, SessionId, TaskId, VerificationId};
use harness_core::persist::now_ms;

use crate::schema::db_err;

/// The gate table over the shared pool, reached through
/// [`SqlitePersistence::gate_index`](crate::sqlite::SqlitePersistence::gate_index).
#[derive(Clone)]
pub struct SqliteGateStore {
    pool: SqlitePool,
}

impl std::fmt::Debug for SqliteGateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteGateStore").finish_non_exhaustive()
    }
}

impl SqliteGateStore {
    /// A handle over an existing pool: the runs live in the same database as the
    /// `gate/result@1` events they project.
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Rows currently held for a session — what a rebuild counted against.
    pub async fn row_count(&self, session: SessionId) -> Result<u64> {
        let n: i64 =
            sqlx::query("SELECT COUNT(*) AS c FROM verification_runs WHERE session_id = ?")
                .bind(session.to_string())
                .fetch_one(&self.pool)
                .await
                .map_err(db_err)?
                .try_get::<i64, _>("c")
                .map_err(db_err)?;
        Ok(n.max(0) as u64)
    }

    /// Runs a scope owns, newest first — the §27 read as a `WHERE` clause.
    pub async fn runs_in_scope(
        &self,
        session: SessionId,
        scope: &ScopeId,
        limit: u32,
    ) -> Result<Vec<VerificationRun>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{RUN_SELECT} AND session_id = ? AND scope = ? ORDER BY rowid DESC LIMIT ?"
        )))
        .bind(session.to_string())
        .bind(scope.as_str())
        .bind(i64::from(limit.max(1)))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(run_from_row).collect()
    }
}

#[async_trait]
impl GateStore for SqliteGateStore {
    async fn put_run(&self, run: &VerificationRun) -> Result<()> {
        // Terminal-once, in DDL: the `WHERE` on the update arm is what stops a late
        // write from reopening a row that already reported a verdict.
        sqlx::query(
            "INSERT INTO verification_runs(
                 verification_id, session_id, scope, branch, task_id, trace_event_id, level,
                 kind, command, status, failures_json, regression_of, exit_code, started_at,
                 finished_at, duration_ms, recorded_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(verification_id) DO UPDATE SET
                 status = excluded.status,
                 failures_json = excluded.failures_json,
                 exit_code = excluded.exit_code,
                 started_at = excluded.started_at,
                 finished_at = excluded.finished_at,
                 duration_ms = excluded.duration_ms,
                 recorded_at = excluded.recorded_at
             WHERE verification_runs.status IN ('pending', 'running')",
        )
        .bind(run.id.to_string())
        .bind(run.session_id.to_string())
        .bind(run.scope.as_str())
        .bind(run.branch.as_str())
        .bind(run.task_id.to_string())
        .bind(run.trace_event_id.to_string())
        .bind(run.level.as_str())
        .bind(run.kind.as_str())
        .bind(serde_json::to_string(&run.command).map_err(json_err)?)
        .bind(run.status.as_str())
        .bind(serde_json::to_string(&run.failures).map_err(json_err)?)
        .bind(run.regression_of.map(|id| id.to_string()))
        .bind(run.exit_code)
        .bind(run.started_at)
        .bind(run.finished_at)
        .bind(i64::from(run.duration_ms))
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn get_run(
        &self,
        session: SessionId,
        id: VerificationId,
    ) -> Result<Option<VerificationRun>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{RUN_SELECT} AND session_id = ? AND verification_id = ?"
        )))
        .bind(session.to_string())
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.as_ref().map(run_from_row).transpose()
    }

    async fn list_runs(
        &self,
        session: SessionId,
        task: Option<TaskId>,
        level: Option<GateLevel>,
        limit: u32,
    ) -> Result<Vec<VerificationRun>> {
        // Filter clauses are appended from a fixed vocabulary and every value is bound,
        // so nothing a caller sends reaches SQLite as SQL.
        let mut sql = String::from(RUN_SELECT);
        sql.push_str(" AND session_id = ?");
        if task.is_some() {
            sql.push_str(" AND task_id = ?");
        }
        if level.is_some() {
            sql.push_str(" AND level = ?");
        }
        sql.push_str(" ORDER BY rowid DESC LIMIT ?");
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(session.to_string());
        if let Some(task) = task {
            q = q.bind(task.to_string());
        }
        if let Some(level) = level {
            q = q.bind(level.as_str());
        }
        let rows = q
            .bind(i64::from(limit.max(1)))
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        rows.iter().map(run_from_row).collect()
    }

    async fn latest(
        &self,
        session: SessionId,
        task: TaskId,
        level: GateLevel,
    ) -> Result<Option<VerificationRun>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{RUN_SELECT} AND session_id = ? AND task_id = ? AND level = ? ORDER BY rowid DESC LIMIT 1"
        )))
        .bind(session.to_string())
        .bind(task.to_string())
        .bind(level.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.as_ref().map(run_from_row).transpose()
    }
}

const RUN_SELECT: &str = "SELECT verification_id, task_id, trace_event_id, level, kind, command,
                          status, failures_json, regression_of, started_at, finished_at,
                          duration_ms, exit_code, branch, session_id, scope
                          FROM verification_runs WHERE 1=1";

fn run_from_row(row: &SqliteRow) -> Result<VerificationRun> {
    let level: String = row.try_get("level").map_err(db_err)?;
    let kind: String = row.try_get("kind").map_err(db_err)?;
    let status: String = row.try_get("status").map_err(db_err)?;
    let command_json: String = row.try_get("command").map_err(db_err)?;
    let failures_json: String = row.try_get("failures_json").map_err(db_err)?;
    let command: CommandSpec = serde_json::from_str(&command_json).map_err(json_err)?;
    let failures: Vec<TestFailure> = serde_json::from_str(&failures_json).map_err(json_err)?;
    let duration: i64 = row.try_get("duration_ms").map_err(db_err)?;
    Ok(VerificationRun {
        id: parse_id(
            row.try_get("verification_id").map_err(db_err)?,
            "verification",
        )?,
        session_id: parse_id(row.try_get("session_id").map_err(db_err)?, "session")?,
        scope: ScopeId::new(row.try_get::<String, _>("scope").map_err(db_err)?),
        task_id: parse_id(row.try_get("task_id").map_err(db_err)?, "task")?,
        trace_event_id: parse_id(row.try_get("trace_event_id").map_err(db_err)?, "event")?,
        level: GateLevel::parse(&level)
            .ok_or_else(|| CoreError::Gate(format!("unknown gate level {level}")))?,
        kind: GateKind::parse(&kind)
            .ok_or_else(|| CoreError::Gate(format!("unknown gate kind {kind}")))?,
        // The row carries the spec the producer ran with; `gate/status` answers with the
        // budget as well as the verdict, which is what makes a timeout red readable.
        command,
        status: VerificationStatus::parse(&status)
            .ok_or_else(|| CoreError::Gate(format!("unknown run status {status}")))?,
        failures,
        regression_of: row
            .try_get::<Option<String>, _>("regression_of")
            .map_err(db_err)?
            .and_then(|s| s.parse::<EventId>().ok()),
        started_at: row.try_get("started_at").map_err(db_err)?,
        finished_at: row.try_get("finished_at").map_err(db_err)?,
        duration_ms: duration.max(0) as u32,
        exit_code: row.try_get("exit_code").map_err(db_err)?,
        branch: row.try_get("branch").map_err(db_err)?,
    })
}

/// Typed ids come back as prefixed strings; a row that does not parse is corruption
/// rather than a miss, so it says so instead of answering `None`.
fn parse_id<T: std::str::FromStr>(raw: String, what: &str) -> Result<T> {
    raw.parse::<T>().map_err(|_| {
        CoreError::Gate(format!(
            "unreadable {what} identifier in verification_runs: {raw}"
        ))
    })
}

/// A JSON column that does not decode is a broken table, not a bad query, so it reports
/// through `Persistence` like every other storage failure rather than as a gate verdict.
fn json_err(e: serde_json::Error) -> CoreError {
    CoreError::Persistence(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_select_carries_every_column_the_row_builder_reads() {
        // A `SELECT` list that drifts from `run_from_row` fails at runtime, per query,
        // so the two are pinned here instead.
        for column in [
            "verification_id",
            "task_id",
            "trace_event_id",
            "level",
            "kind",
            "command",
            "status",
            "failures_json",
            "regression_of",
            "started_at",
            "finished_at",
            "duration_ms",
            "exit_code",
            "branch",
            "session_id",
            "scope",
        ] {
            assert!(RUN_SELECT.contains(column), "RUN_SELECT dropped {column}");
        }
    }
}
