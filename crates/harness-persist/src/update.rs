//! §11 / M7 A3: `update_manifests` on SQLite — the durable pending/applied queue.
//!
//! The table (migration V13) is what makes an interrupted apply resume after a
//! restart (§15.2): a `check` parks verified manifests as `pending` rows, and an
//! `apply` — in this process or a later one — drains them. Like the §33 gate table,
//! `harness-persist` treats the manifest body as an opaque JSON blob it round-trips
//! verbatim, so it stays free of any dependency on `harness-update` (the crate that
//! knows how to *verify* a manifest). Only the indexed scalars are read here.

use async_trait::async_trait;
use sqlx::sqlite::{SqlitePool, SqliteRow};
use sqlx::Row;

use harness_core::error::{CoreError, Result};
use harness_core::update::{ManifestStatus, UpdateManifestRecord, UpdateManifestStore};

use crate::schema::db_err;

/// The manifest queue over the shared pool, reached through
/// [`SqlitePersistence::update_index`](crate::sqlite::SqlitePersistence::update_index).
#[derive(Clone)]
pub struct SqliteUpdateStore {
    pool: SqlitePool,
}

impl std::fmt::Debug for SqliteUpdateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteUpdateStore").finish_non_exhaustive()
    }
}

impl SqliteUpdateStore {
    /// A handle over an existing pool: the manifests live in the same database as the
    /// `update/*` events and the session log they describe.
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl UpdateManifestStore for SqliteUpdateStore {
    async fn insert(&self, record: &UpdateManifestRecord) -> Result<()> {
        // Idempotent on `manifest_id`, and terminal-once in DDL: the `WHERE` on the
        // update arm keeps a settled row (`applied` / `aborted`) from being resurrected
        // to `pending` by a re-fetch, which is what stops a restart replaying work that
        // already happened. A fresh insert takes the caller's `created_at`; a re-stated
        // pending row keeps the original one.
        sqlx::query(
            "INSERT INTO update_manifests(manifest_id, target, version, channel, status, manifest_json, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(manifest_id) DO UPDATE SET
               status = excluded.status
             WHERE update_manifests.status = 'pending'",
        )
        .bind(&record.manifest_id)
        .bind(&record.target)
        .bind(&record.version)
        .bind(&record.channel)
        .bind(record.status.as_str())
        .bind(&record.manifest_json)
        .bind(record.created_at)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn list_pending(&self) -> Result<Vec<UpdateManifestRecord>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{SELECT} AND status = 'pending' ORDER BY created_at ASC, manifest_id ASC"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(record_from_row).collect()
    }

    async fn list_all(&self) -> Result<Vec<UpdateManifestRecord>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{SELECT} ORDER BY created_at DESC, manifest_id DESC"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(record_from_row).collect()
    }

    async fn set_status(&self, manifest_id: &str, status: ManifestStatus) -> Result<bool> {
        let n = sqlx::query("UPDATE update_manifests SET status = ? WHERE manifest_id = ?")
            .bind(status.as_str())
            .bind(manifest_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?
            .rows_affected();
        Ok(n > 0)
    }
}

const SELECT: &str =
    "SELECT manifest_id, target, version, channel, status, manifest_json, created_at
                      FROM update_manifests WHERE 1=1";

fn record_from_row(row: &SqliteRow) -> Result<UpdateManifestRecord> {
    let status: String = row.try_get("status").map_err(db_err)?;
    let created: i64 = row.try_get("created_at").map_err(db_err)?;
    Ok(UpdateManifestRecord {
        manifest_id: row.try_get("manifest_id").map_err(db_err)?,
        target: row.try_get("target").map_err(db_err)?,
        version: row.try_get("version").map_err(db_err)?,
        channel: row.try_get("channel").map_err(db_err)?,
        status: ManifestStatus::parse(&status)
            .ok_or_else(|| CoreError::Persistence(format!("unknown manifest status {status}")))?,
        manifest_json: row.try_get("manifest_json").map_err(db_err)?,
        created_at: created,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_select_carries_every_column_the_row_builder_reads() {
        for column in [
            "manifest_id",
            "target",
            "version",
            "channel",
            "status",
            "manifest_json",
            "created_at",
        ] {
            assert!(SELECT.contains(column), "SELECT dropped {column}");
        }
    }
}
