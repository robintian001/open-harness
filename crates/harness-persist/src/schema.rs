//! Versioned schema for the SQLite event store (§5.4, §15, §17.1).
//!
//! Migrations are hand-written SQL applied in order and tracked in
//! `schema_version`, deliberately not `sqlx::migrate!`: the macro bakes the
//! on-disk migrations directory into the binary, which would tie builds and
//! CI to a specific file layout.

use sqlx::sqlite::SqlitePool;
use sqlx::Row;

use harness_core::error::{CoreError, Result};

/// Version 1: the four M2 tables (§5.4). `replay_snapshots` is created now but
/// only written from M7/M8 (§15.1) — having the table exist keeps the schema
/// stable across those milestones.
const V1_EVENTS: &str = r#"
CREATE TABLE IF NOT EXISTS events(
  session_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  branch TEXT NOT NULL DEFAULT 'main',
  parent_event_id TEXT,
  task_id TEXT,
  scope TEXT NOT NULL,
  PRIMARY KEY(session_id, seq)
);
"#;

const V1_EVENTS_KIND_INDEX: &str =
    "CREATE INDEX IF NOT EXISTS idx_events_kind ON events(session_id, kind);";

const V1_SESSION_META: &str = r#"
CREATE TABLE IF NOT EXISTS session_meta(
  session_id TEXT PRIMARY KEY,
  scope TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  last_flush_seq INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'idle',
  input_tokens INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0
);
"#;

const V1_SESSION_PROJECTION: &str = r#"
CREATE TABLE IF NOT EXISTS session_projection(
  session_id TEXT PRIMARY KEY,
  up_to_seq INTEGER NOT NULL,
  messages TEXT NOT NULL,
  token_count INTEGER NOT NULL,
  context_hash TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);
"#;

const V1_REPLAY_SNAPSHOTS: &str = r#"
CREATE TABLE IF NOT EXISTS replay_snapshots(
  session_id TEXT NOT NULL,
  branch TEXT NOT NULL,
  seq INTEGER NOT NULL,
  event_id TEXT NOT NULL,
  state_blob BLOB NOT NULL,
  checksum BLOB NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY(session_id, branch, seq)
);
"#;

/// Every migration, newest last. Adding a statement here is the whole cost of
/// a schema change; `migrate` applies only what a database has not seen.
pub const MIGRATIONS: &[&str] = &[
    V1_EVENTS,
    V1_EVENTS_KIND_INDEX,
    V1_SESSION_META,
    V1_SESSION_PROJECTION,
    V1_REPLAY_SNAPSHOTS,
];

/// Latest schema version this binary knows about.
pub const SCHEMA_VERSION: u32 = MIGRATIONS.len() as u32;

const CREATE_VERSION_TABLE: &str = r#"
CREATE TABLE IF NOT EXISTS schema_version(
  version INTEGER PRIMARY KEY,
  applied_at INTEGER NOT NULL
);
"#;

/// Apply pending migrations and return the resulting schema version.
///
/// Each statement runs in its own transaction so a partially applied upgrade
/// either is fully visible or fully absent, and re-running `migrate` on an
/// up-to-date database is a no-op (idempotency is asserted in tests).
pub async fn migrate(pool: &SqlitePool) -> Result<u32> {
    sqlx::query(CREATE_VERSION_TABLE)
        .execute(pool)
        .await
        .map_err(db_err)?;

    let applied: i64 = sqlx::query("SELECT COALESCE(MAX(version), 0) AS v FROM schema_version")
        .fetch_one(pool)
        .await
        .map_err(db_err)?
        .try_get::<i64, _>("v")
        .map_err(db_err)?;

    for (idx, statement) in MIGRATIONS.iter().enumerate() {
        let version = idx as i64 + 1;
        if version <= applied {
            continue;
        }
        let mut tx = pool.begin().await.map_err(db_err)?;
        // Statements are split on `;` at the end of a line so one migration
        // step may carry several DDL statements.
        for stmt in split_statements(statement) {
            // `AssertSqlSafe` is sqlx 0.9's audit marker for non-literal SQL: the
            // text comes from the `MIGRATIONS` const above, never from caller input,
            // and it carries no bind parameters.
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }
        sqlx::query("INSERT INTO schema_version(version, applied_at) VALUES (?, ?)")
            .bind(version)
            .bind(crate::now_ms())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
    }
    Ok(SCHEMA_VERSION)
}

fn split_statements(script: &str) -> Vec<String> {
    script
        .split(';')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

pub(crate) fn db_err(e: sqlx::Error) -> CoreError {
    CoreError::Persistence(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn pool() -> SqlitePool {
        // An in-memory database is per-connection, so the pool must stay at one
        // connection for `migrate` and the assertions to see the same database.
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .in_memory(true)
            .create_if_missing(true);
        sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(opts)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn migrate_creates_every_table() {
        let p = pool().await;
        assert_eq!(migrate(&p).await.unwrap(), SCHEMA_VERSION);
        for table in [
            "events",
            "session_meta",
            "session_projection",
            "replay_snapshots",
            "schema_version",
        ] {
            let exists: i64 = sqlx::query(
                "SELECT COUNT(*) AS c FROM sqlite_master WHERE type='table' AND name = ?",
            )
            .bind(table)
            .fetch_one(&p)
            .await
            .unwrap()
            .try_get::<i64, _>("c")
            .unwrap();
            assert_eq!(exists, 1, "missing table {table}");
        }
    }

    #[tokio::test]
    async fn migrate_is_idempotent() {
        let p = pool().await;
        migrate(&p).await.unwrap();
        migrate(&p).await.unwrap();
        let rows: i64 = sqlx::query("SELECT COUNT(*) AS c FROM schema_version")
            .fetch_one(&p)
            .await
            .unwrap()
            .try_get::<i64, _>("c")
            .unwrap();
        assert_eq!(rows as u32, SCHEMA_VERSION);
    }
}
