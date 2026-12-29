//! §11 / M7 B4: `skills` on SQLite — the durable set of plugin-shipped skills.
//!
//! The table (migration V14) is the seam the `skill/install` channel rides on: a
//! plugin's skills are recorded here when it ships them, and a restart (or a
//! `skill/install` for that plugin) re-seeds the live [`SkillRegistry`] from these
//! rows. Filesystem skills are deliberately *not* stored — they are re-scanned each
//! start (`harness-core::skill::fs`) so the file stays authoritative. Only the plugin
//! source round-trips here; there is no path column, so a reconstructed skill is
//! always `SkillSource::Plugin`.

use std::path::PathBuf;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use sqlx::sqlite::{SqlitePool, SqliteRow};
use sqlx::Row;

use harness_core::error::{CoreError, Result};
use harness_core::ids::{PluginId, ScopeId, SkillId};
use harness_core::skill::{Skill, SkillMeta, SkillSource, SkillStore};

use crate::schema::db_err;

/// The plugin-shipped skill table over the shared pool, reached through
/// [`SqlitePersistence::skill_index`](crate::sqlite::SqlitePersistence::skill_index).
#[derive(Clone)]
pub struct SqliteSkillStore {
    pool: SqlitePool,
}

impl std::fmt::Debug for SqliteSkillStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteSkillStore").finish_non_exhaustive()
    }
}

impl SqliteSkillStore {
    /// A handle over an existing pool: the skills live in the same database as the
    /// `skill/*@1` events and the session log they describe.
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl SkillStore for SqliteSkillStore {
    async fn insert(&self, skill: &Skill) -> Result<()> {
        // Upsert on `skill_id`: a re-install of an identical plugin skill refreshes
        // the columns rather than erroring, so `skill/install` is idempotent. A fresh
        // row takes the caller's `enabled` and a now-stamp; a re-stated row keeps its
        // original `created_at` so list order is stable across re-installs.
        let frontmatter = serde_json::to_string(&skill.frontmatter)
            .map_err(|e| CoreError::Persistence(format!("bad skill frontmatter: {e}")))?;
        let plugin_id = match &skill.source {
            SkillSource::Plugin(p) => p.to_string(),
            // Filesystem skills are never persisted through this path; store an empty
            // marker so a stray insert round-trips back as `Filesystem` (see `skill_from_row`).
            SkillSource::Filesystem(_) => String::new(),
        };
        sqlx::query(
            "INSERT INTO skills(skill_id, plugin_id, name, description, body, frontmatter_json, scope, enabled, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(skill_id) DO UPDATE SET
               plugin_id = excluded.plugin_id,
               name = excluded.name,
               description = excluded.description,
               body = excluded.body,
               frontmatter_json = excluded.frontmatter_json,
               scope = excluded.scope,
               enabled = excluded.enabled",
        )
        .bind(skill.id.to_string())
        .bind(plugin_id)
        .bind(&skill.name)
        .bind(&skill.description)
        .bind(&skill.body)
        .bind(frontmatter)
        .bind(skill.scope.as_str())
        .bind(skill.enabled as i64)
        .bind(now_ms())
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn remove(&self, id: SkillId) -> Result<()> {
        sqlx::query("DELETE FROM skills WHERE skill_id = ?")
            .bind(id.to_string())
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn list_by_plugin(&self, plugin: &PluginId) -> Result<Vec<Skill>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{SELECT} AND plugin_id = ? ORDER BY skill_id ASC"
        )))
        .bind(plugin.to_string())
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(skill_from_row).collect()
    }

    async fn list_all(&self) -> Result<Vec<Skill>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{SELECT} ORDER BY skill_id ASC"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(skill_from_row).collect()
    }

    async fn set_enabled(&self, id: SkillId, enabled: bool) -> Result<()> {
        sqlx::query("UPDATE skills SET enabled = ? WHERE skill_id = ?")
            .bind(enabled as i64)
            .bind(id.to_string())
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }
}

const SELECT: &str = "SELECT skill_id, plugin_id, name, description, body, frontmatter_json, scope, enabled, created_at \
                      FROM skills WHERE 1=1";

fn skill_from_row(row: &SqliteRow) -> Result<Skill> {
    let skill_id: String = row.try_get("skill_id").map_err(db_err)?;
    let plugin_id: String = row.try_get("plugin_id").map_err(db_err)?;
    let frontmatter_json: String = row.try_get("frontmatter_json").map_err(db_err)?;
    let enabled: i64 = row.try_get("enabled").map_err(db_err)?;
    let source = if plugin_id.is_empty() {
        SkillSource::Filesystem(PathBuf::new())
    } else {
        let plugin = PluginId::from_str(&plugin_id)
            .map_err(|e| CoreError::Persistence(format!("bad plugin id {plugin_id}: {e}")))?;
        SkillSource::Plugin(plugin)
    };
    Ok(Skill {
        id: SkillId::from_str(&skill_id)
            .map_err(|e| CoreError::Persistence(format!("bad skill id {skill_id}: {e}")))?,
        name: row.try_get("name").map_err(db_err)?,
        description: row.try_get("description").map_err(db_err)?,
        body: row.try_get("body").map_err(db_err)?,
        frontmatter: serde_json::from_str::<SkillMeta>(&frontmatter_json)
            .map_err(|e| CoreError::Persistence(format!("bad skill frontmatter: {e}")))?,
        scope: ScopeId::new(row.try_get::<String, _>("scope").map_err(db_err)?),
        enabled: enabled != 0,
        source,
    })
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_select_carries_every_column_the_row_builder_reads() {
        for column in [
            "skill_id",
            "plugin_id",
            "name",
            "description",
            "body",
            "frontmatter_json",
            "scope",
            "enabled",
            "created_at",
        ] {
            assert!(SELECT.contains(column), "SELECT dropped {column}");
        }
    }
}
