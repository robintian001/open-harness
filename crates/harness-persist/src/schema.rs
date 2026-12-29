//! Versioned schema for the SQLite event store (§5.4, §15, §17.1).
//!
//! Migrations are hand-written SQL applied in order and tracked in
//! `schema_version`, deliberately not `sqlx::migrate!`: the macro bakes the
//! on-disk migrations directory into the binary, which would tie builds and
//! CI to a specific file layout.

use sqlx::sqlite::SqlitePool;
use sqlx::Row;

use harness_core::error::{CoreError, Result};

/// Version 1: the four M2 tables (§5.4). `replay_snapshots` is created here and written
/// from M6 PR-F (§15.1 / §15.3) — having the table exist keeps the schema stable across
/// those milestones; `crate::replay::SqliteSnapshotStore` is the writer that waited for the
/// engine to have a fork point to snapshot.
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

/// Version 6: the §17.1 envelope becomes a real column set.
///
/// * `event_id` — the identity other events point at (`parent_event_id`, §14.3
///   `at_event_id`, §15.3 `ReplaySnapshot`). Rows written before this version
///   are backfilled by [`POST_MIGRATIONS`], which is why the column is nullable
///   rather than `NOT NULL DEFAULT ''`.
/// * `intent_id` / `intent_version` — §14.1 attribution. Before this step the
///   envelope's `intent_version` had nowhere to live and was dropped on write.
///
/// Every new column is nullable so an older binary can still insert.
const V2_EVENTS_ENVELOPE: &str = r#"
ALTER TABLE events ADD COLUMN event_id TEXT;
ALTER TABLE events ADD COLUMN intent_id TEXT;
ALTER TABLE events ADD COLUMN intent_version INTEGER;
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_event_id ON events(session_id, event_id) WHERE event_id IS NOT NULL;
"#;

/// Version 7: armed checkpoints (§14.3, §22.1). The table is what makes a
/// suspension point survive a restart — §15.2 step 5 re-arms it at startup.
const V3_CHECKPOINTS: &str = r#"
CREATE TABLE IF NOT EXISTS checkpoints(
  id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  at_event_id TEXT NOT NULL,
  created_by TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'armed',
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_checkpoints_session ON checkpoints(session_id, status);
"#;

/// §18 audit channel: an append-only, hash-chained record of the actions a
/// tenant or operator took, isolated per scope.
///
/// Two triggers, not a convention, make it append-only: any `UPDATE` or `DELETE`
/// aborts inside SQLite, so a client that skips `harness-persist`'s API still
/// cannot rewrite history. `prev_hash` / `hash` chain rows *within a scope*, so
/// verifying one tenant never needs the other's rows (§16).
const V8_AUDIT: &str = r#"
CREATE TABLE IF NOT EXISTS audit(
  audit_id TEXT PRIMARY KEY,
  ts INTEGER NOT NULL,
  scope TEXT NOT NULL,
  actor TEXT NOT NULL,
  kind TEXT NOT NULL,
  target TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  prev_hash TEXT NOT NULL,
  hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_scope ON audit(scope, ts);
CREATE INDEX IF NOT EXISTS idx_audit_kind ON audit(kind, ts);
CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON audit
BEGIN SELECT RAISE(ABORT, 'audit rows are append-only (18)'); END;
CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON audit
BEGIN SELECT RAISE(ABORT, 'audit rows are append-only (18)'); END;
"#;

/// §32 attribution index: the durable projection of every `file/change@1`.
///
/// One row per change block, keyed on `change_id` rather than on
/// `(session_id, file, new_range_start)` as §32 first sketched it: two blocks that
/// both start at line 10 are the whole point of the `supersedes` chain — a rewrite
/// of the same region — and a range key would delete the earlier owner out of the
/// table, leaving a chain the rebuild cannot reproduce from the log. The range stays
/// indexed instead (`idx_change_file`), which is what `attribution/lookup` filters on.
///
/// `scope` is denormalised from the session so a tenant read is a `WHERE` clause and
/// not a join (§27); `branch` is written so a replay branch's blocks (§34) can never
/// answer a query about `main`. A deletion is *marked*, not erased: `supersedes`
/// links of later blocks still name these rows, and a rebuild reads them back.
const V9_ATTRIBUTION: &str = r#"
CREATE TABLE IF NOT EXISTS change_blocks(
  change_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  branch TEXT NOT NULL DEFAULT 'main',
  scope TEXT NOT NULL,
  file TEXT NOT NULL,
  old_start INTEGER NOT NULL,
  old_end INTEGER NOT NULL,
  new_start INTEGER NOT NULL,
  new_end INTEGER NOT NULL,
  event_id TEXT NOT NULL,
  task_id TEXT,
  intent_version INTEGER,
  supersedes TEXT,
  deleted INTEGER NOT NULL DEFAULT 0,
  recorded_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_change_file ON change_blocks(session_id, file, new_start);
CREATE INDEX IF NOT EXISTS idx_change_event ON change_blocks(session_id, event_id);
CREATE INDEX IF NOT EXISTS idx_change_task ON change_blocks(session_id, task_id);
"#;

/// §32 recovery watermark: the last event the index had folded in when it was last
/// flushed, so a restart replays the tail of the log instead of all of it
/// (§15.2 step 3). Rebuilding from here must land on the same index a full replay
/// builds, which is asserted in `tests/attribution.rs`.
const V10_ATTRIBUTION_CHECKPOINT: &str = r#"
CREATE TABLE IF NOT EXISTS attribution_checkpoint(
  session_id TEXT PRIMARY KEY,
  last_event_id TEXT NOT NULL,
  rebuilt_at INTEGER NOT NULL
);
"#;

/// §33 `verification_runs`: one row per gate run, the durable projection of
/// `gate/result@1`.
///
/// Keyed on `verification_id` rather than on `(session, task, level)`: §33's history is
/// append-only — a re-run of a red L1 is a new attempt with its own verdict, which is
/// what lets `gate/list` show the ladder a task climbed rather than only its last rung.
/// `command` is a JSON argv array, not a shell string, because §33's "门禁 = CI 微化"
/// promise only holds if the table shows the program that ran. `scope` is denormalised
/// from the session (§27) and `branch` off the run, so a replay branch's verdicts (§34)
/// cannot answer a query about `main`.
const V11_VERIFICATION_RUNS: &str = r#"
CREATE TABLE IF NOT EXISTS verification_runs(
  verification_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  scope TEXT NOT NULL,
  branch TEXT NOT NULL DEFAULT 'main',
  task_id TEXT NOT NULL,
  trace_event_id TEXT NOT NULL,
  level TEXT NOT NULL,
  kind TEXT NOT NULL,
  command TEXT NOT NULL,
  status TEXT NOT NULL,
  failures_json TEXT NOT NULL DEFAULT '[]',
  regression_of TEXT,
  exit_code INTEGER,
  started_at INTEGER,
  finished_at INTEGER,
  duration_ms INTEGER NOT NULL DEFAULT 0,
  recorded_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_verification_task ON verification_runs(session_id, task_id, level);
CREATE INDEX IF NOT EXISTS idx_verification_trace ON verification_runs(session_id, trace_event_id);
"#;

/// §34 `replays`: one row per branch replay, the durable record of a what-if.
///
/// The events themselves need no new table — a branch is a value of §17.1's `branch` column,
/// which is what keeps the log append-only (§17) and lets a promoted trajectory still be
/// replayed on its own branch. What has to outlive the process is the *addressing*: a client
/// holding a `replay_id` from before a restart must still be able to ask `replay/status`,
/// `replay/diff` and `replay/promote`, and `replay/promote` in particular must not be able to
/// promote a branch this session never registered. `events_json` / `snapshots_json` are the
/// record's own lists (§34's `ReplayResult::events`, §15.3's per-branch seqs); both are
/// re-derivable from the log, so they are convenience rather than truth.
const V12_REPLAYS: &str = r#"
CREATE TABLE IF NOT EXISTS replays(
  replay_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  scope TEXT NOT NULL,
  branch TEXT NOT NULL,
  from_event_id TEXT NOT NULL,
  from_seq INTEGER NOT NULL,
  new_instruction TEXT NOT NULL,
  model TEXT,
  status TEXT NOT NULL,
  events_json TEXT NOT NULL DEFAULT '[]',
  snapshots_json TEXT NOT NULL DEFAULT '[]',
  error TEXT,
  created_at INTEGER NOT NULL,
  finished_at INTEGER,
  readonly INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_replays_session ON replays(session_id, created_at);
CREATE INDEX IF NOT EXISTS idx_replays_branch ON replays(session_id, branch);
"#;

/// §11 / M7 A1: `update_manifests` — the durable record of signed manifests that have been
/// fetched but not yet applied, so a restart resumes the apply (§15.2). The row stores the
/// whole manifest as JSON (`manifest_json`) plus a few indexed columns so a reader can find
/// the pending set without deserializing every row; `harness-persist` stays independent of
/// `harness-update` by treating the body as an opaque blob it round-trips verbatim.
/// `status` moves `pending` → `applied` / `aborted` as the applier consumes it.
const V13_UPDATE_MANIFESTS: &str = r#"
CREATE TABLE IF NOT EXISTS update_manifests(
  manifest_id TEXT PRIMARY KEY,
  target TEXT NOT NULL,
  version TEXT NOT NULL,
  channel TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  manifest_json TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_update_manifests_status ON update_manifests(status, created_at);
"#;

/// §11 / M7 B1: `skills` — the durable record of *plugin-sourced* skills only. A
/// filesystem skill is re-scanned from its `SKILL.md` on every start (so on-disk
/// edits stay authoritative and never go stale against a cached row), which is why
/// only skills that arrive as part of a plugin install need a table. The row keeps
/// enough to rebuild a `Skill::from_plugin` (its stable `skill_id`, the parsed
/// `frontmatter_json`, the `body`) plus the owning `plugin_id` so uninstalling a
/// plugin can withdraw the skills it shipped. `scope` is denormalised (§27) and
/// `enabled` persists the operator's toggle across a restart.
const V14_SKILLS: &str = r#"
CREATE TABLE IF NOT EXISTS skills(
  skill_id TEXT PRIMARY KEY,
  plugin_id TEXT NOT NULL,
  name TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  body TEXT NOT NULL DEFAULT '',
  frontmatter_json TEXT NOT NULL,
  scope TEXT NOT NULL,
  enabled INTEGER NOT NULL DEFAULT 1,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_skills_plugin ON skills(plugin_id);
CREATE INDEX IF NOT EXISTS idx_skills_scope ON skills(scope, name);
"#;

/// Every migration, newest last. Adding a statement here is the whole cost of
/// a schema change; `migrate` applies only what a database has not seen.
pub const MIGRATIONS: &[&str] = &[
    V1_EVENTS,
    V1_EVENTS_KIND_INDEX,
    V1_SESSION_META,
    V1_SESSION_PROJECTION,
    V1_REPLAY_SNAPSHOTS,
    V2_EVENTS_ENVELOPE,
    V3_CHECKPOINTS,
    V8_AUDIT,
    V9_ATTRIBUTION,
    V10_ATTRIBUTION_CHECKPOINT,
    V11_VERIFICATION_RUNS,
    V12_REPLAYS,
    V13_UPDATE_MANIFESTS,
    V14_SKILLS,
];

/// The step that adds `events.event_id`, i.e. the one [`PostMigration`] backfills
/// after.
const V_ENVELOPE: u32 = 6;

/// Rust-side work that must run once a migration step has committed.
///
/// The `event_id` backfill cannot be expressed in SQL: it is a uuid v5 over the
/// row's address, and the hash lives next to the id type in
/// `harness_core::ids::EventId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostMigration {
    /// Give every pre-§17.1 row a deterministic identity (`EventId::derive_for`).
    BackfillEventIds,
}

/// Version → actions, in the order they must run. `migrate` calls the hook after
/// the matching DDL transaction commits, and only for a step it actually applied.
pub const POST_MIGRATIONS: &[(u32, PostMigration)] =
    &[(V_ENVELOPE, PostMigration::BackfillEventIds)];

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
        // DDL is committed, so a Rust-side hook sees the new columns. Running it
        // after the commit (not inside the transaction) keeps a backfill failure
        // from leaving a half-applied schema, and the hooks are written to be
        // re-entrant so a retry is a no-op.
        for (step_version, action) in POST_MIGRATIONS {
            if *step_version != version as u32 {
                continue;
            }
            run_post(pool, *action).await?;
        }
    }
    Ok(SCHEMA_VERSION)
}

async fn run_post(pool: &SqlitePool, action: PostMigration) -> Result<()> {
    match action {
        PostMigration::BackfillEventIds => backfill_event_ids(pool).await,
    }
}

/// Assign an identity derived from `(session_id, seq)` to every row that has no
/// identity yet. Scoped to `event_id IS NULL` so a second run changes nothing
/// (asserted in tests) — a migrated database that later gains random v4 ids must
/// not have them rewritten out from under its own `parent_event_id` links.
///
/// Public because `migrate` only ever runs it as the hook of the step that adds
/// the column: an operator who restores a partial pre-§17.1 dump into an already
/// migrated database (§15.2) needs the same re-entrant pass on its own.
pub async fn backfill_event_ids(pool: &SqlitePool) -> Result<()> {
    let rows = sqlx::query(
        "SELECT session_id, seq FROM events
         WHERE event_id IS NULL OR event_id = ''
         ORDER BY session_id, seq",
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let mut filled = 0u64;
    for row in rows {
        let session_id: String = row.try_get("session_id").map_err(db_err)?;
        let seq: i64 = row.try_get("seq").map_err(db_err)?;
        let Ok(session) = session_id.parse::<harness_core::ids::SessionId>() else {
            // A row whose session id is unreadable cannot be given an identity
            // that anyone could resolve; leave it alone and say so.
            tracing::warn!(session_id, "schema backfill: unparseable session id");
            continue;
        };
        let id = harness_core::ids::EventId::derive_for(session, seq.max(0) as u64);
        sqlx::query("UPDATE events SET event_id = ? WHERE session_id = ? AND seq = ?")
            .bind(id.to_string())
            .bind(&session_id)
            .bind(seq)
            .execute(pool)
            .await
            .map_err(db_err)?;
        filled += 1;
    }
    if filled > 0 {
        tracing::info!(filled, "schema backfill: assigned event_id to legacy rows");
    }
    Ok(())
}

fn split_statements(script: &str) -> Vec<String> {
    // A `CREATE TRIGGER` body carries its own `;` (`BEGIN SELECT ...; END;`), so a
    // naive split hands SQLite half a statement and it answers "incomplete input".
    // A `;` only ends a statement while no `BEGIN` body is open; string literals
    // are skipped so a semicolon or the word `END` inside one cannot steer this.
    let chars: Vec<char> = script.chars().collect();
    let mut out = Vec::new();
    let mut current = String::new();
    let mut open_bodies: usize = 0;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\'' {
            current.push(c);
            i += 1;
            while i < chars.len() {
                let q = chars[i];
                current.push(q);
                i += 1;
                if q != '\'' {
                    continue;
                }
                // `''` is an escaped quote, not the end of the literal.
                if i < chars.len() && chars[i] == '\'' {
                    current.push('\'');
                    i += 1;
                    continue;
                }
                break;
            }
            continue;
        }
        if c == ';' && open_bodies > 0 {
            current.push(c);
            i += 1;
            continue;
        }
        if c == ';' {
            push_statement(&mut out, &mut current);
            i += 1;
            continue;
        }
        if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            match word.to_ascii_uppercase().as_str() {
                "BEGIN" => open_bodies += 1,
                "END" => open_bodies = open_bodies.saturating_sub(1),
                _ => {}
            }
            current.push_str(&word);
            continue;
        }
        current.push(c);
        i += 1;
    }
    push_statement(&mut out, &mut current);
    out
}

fn push_statement(out: &mut Vec<String>, current: &mut String) {
    let stmt = current.trim().trim_end_matches(';').trim().to_string();
    if !stmt.is_empty() {
        out.push(stmt);
    }
    current.clear();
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
            "checkpoints",
            "audit",
            "change_blocks",
            "attribution_checkpoint",
            "verification_runs",
            "update_manifests",
            "skills",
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

    /// §18: the append-only guarantee is DDL, not a convention, so the triggers
    /// have to exist after a fresh migrate — and a `CREATE TRIGGER` is exactly
    /// the statement shape the splitter must not cut in half.
    #[tokio::test]
    async fn migrate_installs_the_audit_triggers() {
        let p = pool().await;
        migrate(&p).await.unwrap();
        for trigger in ["audit_no_update", "audit_no_delete"] {
            let exists: i64 = sqlx::query(
                "SELECT COUNT(*) AS c FROM sqlite_master WHERE type='trigger' AND name = ?",
            )
            .bind(trigger)
            .fetch_one(&p)
            .await
            .unwrap()
            .try_get::<i64, _>("c")
            .unwrap();
            assert_eq!(exists, 1, "missing trigger {trigger}");
        }
    }

    /// §32: the rebuild watermark is what lets a restart replay the tail instead of
    /// the whole log, so its table has to exist before any recorder writes one.
    #[tokio::test]
    async fn migrate_creates_the_attribution_tables() {
        let p = pool().await;
        migrate(&p).await.unwrap();
        for table in ["change_blocks", "attribution_checkpoint"] {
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
            // `PRAGMA index_list` is the only way to see the auto-index behind a
            // `PRIMARY KEY`, which is what makes a watermark one row per session.
            let indexed: i64 = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT COUNT(*) AS c FROM pragma_index_list('{table}')"
            )))
            .fetch_one(&p)
            .await
            .unwrap()
            .try_get::<i64, _>("c")
            .unwrap();
            assert!(indexed >= 1, "{table} has no index");
        }
        for index in ["idx_change_file", "idx_change_event", "idx_change_task"] {
            let exists: i64 = sqlx::query(
                "SELECT COUNT(*) AS c FROM sqlite_master WHERE type='index' AND name = ?",
            )
            .bind(index)
            .fetch_one(&p)
            .await
            .unwrap()
            .try_get::<i64, _>("c")
            .unwrap();
            assert_eq!(exists, 1, "missing index {index}");
        }
    }

    #[test]
    fn split_statements_keeps_trigger_bodies_whole() {
        let parts = split_statements(V8_AUDIT);
        // table + 2 indexes + 2 triggers, and each trigger is one statement.
        assert_eq!(parts.len(), 5, "{parts:#?}");
        assert!(parts[3].starts_with("CREATE TRIGGER") && parts[3].ends_with("END"));
        assert!(parts[4].starts_with("CREATE TRIGGER") && parts[4].ends_with("END"));
        assert!(parts
            .iter()
            .all(|p| !p.contains(';') || p.contains("BEGIN")));
    }

    #[test]
    fn split_statements_ignores_punctuation_inside_literals() {
        let parts = split_statements(
            "INSERT INTO t(v) VALUES ('a;b');\nINSERT INTO t(v) VALUES ('it''s END');",
        );
        assert_eq!(parts.len(), 2, "{parts:#?}");
        assert!(parts[0].contains("'a;b'"));
        assert!(parts[1].contains("'it''s END'"));
    }
}
