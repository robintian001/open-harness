//! §18 audit channel: an append-only, tamper-evident record of the actions an
//! operator or tenant took against the harness.
//!
//! Three properties, each enforced by a different layer:
//!
//!   * **Append-only at the engine, not by convention.** `schema::V8_AUDIT`
//!     installs `BEFORE UPDATE` / `BEFORE DELETE` triggers that `RAISE(ABORT)`,
//!     so a client that opens the same database file with another tool cannot
//!     rewrite or drop a row either. This module therefore only ever issues
//!     `INSERT` and `SELECT`.
//!   * **Tamper-evident.** Each row stores `hash = sha256(prev_hash || canonical_row)`,
//!     where `canonical_row` length-prefixes every field so no two distinct row
//!     shapes can concatenate to the same byte string. Deleting or editing a
//!     row in the middle of a chain breaks it twice over — the edited row's own
//!     hash stops matching, and the next row's `prev_hash` does too — which is
//!     what [`AuditLog::verify_chain`] reports.
//!   * **Scoped.** The chain is per `scope` (§16 tenant isolation): verifying
//!     one tenant reads only that tenant's rows, and appending under scope A
//!     never advances B's head. `scope` is therefore part of the hash input as
//!     well, so relabelling a row's owner breaks the chain too.

use std::str::FromStr;

use async_trait::async_trait;
use sqlx::sqlite::SqlitePool;
use sqlx::Row;

use harness_core::audit::{AuditEntry, AuditReader, AuditRow, AuditSink, AuditVerifyReport};
use harness_core::error::{CoreError, Result};
use harness_core::ids::{AuditId, ScopeId};
use harness_core::persist::now_ms;

use crate::schema::db_err;

/// The `prev_hash` of the first row in every scope: 64 zeros, i.e. the SHA-256
/// chain's empty prefix. Chosen so a genesis row is recognisable without any
/// lookup and so no scope can claim a shorter history than it has.
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// One row as stored. `payload_json` is kept verbatim because it is hashed
/// byte-for-byte — re-serialising on read would change the digest.
#[derive(Debug, Clone)]
pub struct AuditRecord {
    pub audit_id: AuditId,
    pub ts: i64,
    pub scope: String,
    pub actor: String,
    pub kind: String,
    pub target: String,
    pub payload_json: String,
    pub prev_hash: String,
    pub hash: String,
}

/// Outcome of [`AuditLog::verify_chain`]: `ok` iff every row in the scope
/// re-hashes to its stored digest and links to its predecessor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditChainStatus {
    pub scope: String,
    pub rows: u64,
    pub ok: bool,
    /// Index (0-based, chain order) of the first row that did not verify.
    pub broken_at: Option<u64>,
    pub reason: Option<String>,
}

/// `sha256(prev_hash || canonical_row)`, hex.
///
/// `canonical_row` is `len:bytes` for each field in table order, with `ts`
/// spelled in decimal. The length prefix is what makes the encoding
/// unambiguous: without it, `(actor="a", kind="bc")` and `(actor="ab",
/// kind="c")` would hash alike and a forged row could be spliced in.
fn row_hash(
    prev_hash: &str,
    ts: i64,
    scope: &str,
    actor: &str,
    kind: &str,
    target: &str,
    payload_json: &str,
) -> String {
    let mut buf = Vec::with_capacity(prev_hash.len() + 64);
    buf.extend_from_slice(prev_hash.as_bytes());
    for field in [
        ts.to_string().as_str(),
        scope,
        actor,
        kind,
        target,
        payload_json,
    ] {
        buf.extend_from_slice((field.len() as u64).to_le_bytes().as_slice());
        buf.extend_from_slice(field.as_bytes());
    }
    let digest = ring::digest::digest(&ring::digest::SHA256, &buf);
    digest.as_ref().iter().fold(String::new(), |mut s, b| {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// Append-only audit log over the `audit` table (§18).
#[derive(Clone)]
pub struct AuditLog {
    pool: SqlitePool,
}

impl AuditLog {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Append one entry, returning the stored row (id + hashes included, so a
    /// caller can log where the record landed).
    ///
    /// The head read and the insert share a `BEGIN IMMEDIATE` transaction:
    /// two concurrent appends in the same scope cannot both take the same
    /// `prev_hash`, which would silently fork the chain.
    pub async fn append(&self, entry: &AuditEntry) -> Result<AuditRecord> {
        let scope = entry.scope.as_str().to_string();
        // `BEGIN IMMEDIATE` (not a deferred `BEGIN`) reserves the write lock up
        // front. A deferred transaction reads `head_hash` under a shared lock and
        // only promotes to a write on the INSERT; SQLite returns SQLITE_BUSY
        // *immediately* on that promotion conflict and skips the busy handler, so
        // the pool's `busy_timeout` never applies and concurrent writers racing a
        // live turn would drop audit rows. Taking the lock here makes them wait
        // (and, per the note above, serializes the head read against a fork).
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let prev_hash = head_hash(&mut *tx, &scope).await?;
        let audit_id = AuditId::new();
        let ts = now_ms();
        let payload_json = serde_json::to_string(&entry.payload)
            .map_err(|e| CoreError::Persistence(format!("audit payload not JSON: {e}")))?;
        let hash = row_hash(
            &prev_hash,
            ts,
            &scope,
            &entry.actor,
            &entry.kind,
            &entry.target,
            &payload_json,
        );
        sqlx::query(
            "INSERT INTO audit(audit_id, ts, scope, actor, kind, target, payload_json, prev_hash, hash)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(audit_id.to_string())
        .bind(ts)
        .bind(&scope)
        .bind(&entry.actor)
        .bind(&entry.kind)
        .bind(&entry.target)
        .bind(&payload_json)
        .bind(&prev_hash)
        .bind(&hash)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(AuditRecord {
            audit_id,
            ts,
            scope,
            actor: entry.actor.clone(),
            kind: entry.kind.clone(),
            target: entry.target.clone(),
            payload_json,
            prev_hash,
            hash,
        })
    }

    /// Hash-chain check for one scope. Reads the whole scope; §18 accepts that
    /// cost because verification is an operator action, not a per-request one.
    pub async fn verify_chain(&self, scope: &ScopeId) -> Result<AuditChainStatus> {
        let rows = self.rows_for(scope.as_str()).await?;
        self.verify_rows(scope.as_str(), rows).await
    }

    /// Same check for every scope present in the table.
    pub async fn verify_all(&self) -> Result<Vec<AuditChainStatus>> {
        let scopes: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT scope FROM audit ORDER BY scope")
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;
        let mut out = Vec::with_capacity(scopes.len());
        for scope in scopes {
            let rows = self.rows_for(&scope).await?;
            out.push(self.verify_rows(&scope, rows).await?);
        }
        Ok(out)
    }

    /// Newest-first listing, optionally filtered. `limit` is clamped to 1..=1000.
    pub async fn list(
        &self,
        scope: Option<&ScopeId>,
        kind: Option<&str>,
        limit: u32,
    ) -> Result<Vec<AuditRecord>> {
        let limit = i64::from(limit.clamp(1, 1000));
        // One static statement with nullable predicates: `?1 IS NULL` short-circuits
        // the filter, so a listing needs no SQL built at runtime (sqlx 0.9 rejects
        // that unless the string is asserted injection-safe).
        let rows = sqlx::query(
            "SELECT audit_id, ts, scope, actor, kind, target, payload_json, prev_hash, hash
             FROM audit
             WHERE (?1 IS NULL OR scope = ?1) AND (?2 IS NULL OR kind = ?2)
             ORDER BY ts DESC, rowid DESC LIMIT ?3",
        )
        .bind(scope.map(|s| s.as_str().to_string()))
        .bind(kind.map(|k| k.to_string()))
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(from_row).collect()
    }

    /// Current chain head for a scope, or [`GENESIS_HASH`] when it has no rows.
    pub async fn head(&self, scope: &ScopeId) -> Result<String> {
        let mut conn = self.pool.acquire().await.map_err(db_err)?;
        head_hash(&mut *conn, scope.as_str()).await
    }

    async fn rows_for(&self, scope: &str) -> Result<Vec<AuditRecord>> {
        let rows = sqlx::query(
            "SELECT audit_id, ts, scope, actor, kind, target, payload_json, prev_hash, hash
             FROM audit WHERE scope = ? ORDER BY ts ASC, rowid ASC",
        )
        .bind(scope)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(from_row).collect()
    }

    async fn verify_rows(&self, scope: &str, rows: Vec<AuditRecord>) -> Result<AuditChainStatus> {
        let mut status = AuditChainStatus {
            scope: scope.to_string(),
            rows: rows.len() as u64,
            ok: true,
            broken_at: None,
            reason: None,
        };
        let mut prev = GENESIS_HASH.to_string();
        for (idx, row) in rows.iter().enumerate() {
            if row.scope != scope {
                return Ok(broken(&mut status, idx, "row belongs to another scope"));
            }
            if row.prev_hash != prev {
                return Ok(broken(
                    &mut status,
                    idx,
                    "prev_hash does not match the predecessor (rows inserted or removed)",
                ));
            }
            let expected = row_hash(
                &row.prev_hash,
                row.ts,
                &row.scope,
                &row.actor,
                &row.kind,
                &row.target,
                &row.payload_json,
            );
            if expected != row.hash {
                return Ok(broken(&mut status, idx, "row digest mismatch (edited)"));
            }
            prev = row.hash.clone();
        }
        Ok(status)
    }
}

fn broken(status: &mut AuditChainStatus, idx: usize, reason: &str) -> AuditChainStatus {
    status.ok = false;
    status.broken_at = Some(idx as u64);
    status.reason = Some(reason.to_string());
    status.clone()
}

async fn head_hash<'c, E>(conn: E, scope: &str) -> Result<String>
where
    E: sqlx::Executor<'c, Database = sqlx::Sqlite>,
{
    let last: Option<String> = sqlx::query_scalar(
        "SELECT hash FROM audit WHERE scope = ? ORDER BY ts DESC, rowid DESC LIMIT 1",
    )
    .bind(scope)
    .fetch_optional(conn)
    .await
    .map_err(db_err)?;
    Ok(last.unwrap_or_else(|| GENESIS_HASH.to_string()))
}

/// The sink the rest of the workspace uses: `harness-server` reaches it through
/// `SessionPersistence::audit_sink`, so the RPC handlers never name SQLite.
#[async_trait]
impl AuditSink for AuditLog {
    async fn record(&self, entry: &AuditEntry) -> Result<()> {
        self.append(entry).await.map(|_: AuditRecord| ())
    }
}

/// The read half (§18, M7 C1), reached through `SessionPersistence::audit_reader`
/// so `audit/list` / `audit/verify` never name SQLite either. A corrupt
/// `payload_json` degrades to a string cell rather than failing the whole listing —
/// the digest columns are what verification trusts, and those still come through.
#[async_trait]
impl AuditReader for AuditLog {
    async fn list(&self, scope: &ScopeId, kind: Option<&str>, limit: u32) -> Result<Vec<AuditRow>> {
        let records = AuditLog::list(self, Some(scope), kind, limit).await?;
        Ok(records.into_iter().map(to_row).collect())
    }

    async fn verify(&self, scope: &ScopeId) -> Result<AuditVerifyReport> {
        let s = self.verify_chain(scope).await?;
        Ok(AuditVerifyReport {
            scope: s.scope,
            rows: s.rows,
            ok: s.ok,
            broken_at: s.broken_at,
            reason: s.reason,
        })
    }
}

fn to_row(r: AuditRecord) -> AuditRow {
    let payload = serde_json::from_str(&r.payload_json)
        .unwrap_or_else(|_| serde_json::Value::from(r.payload_json.clone()));
    AuditRow {
        audit_id: r.audit_id.to_string(),
        ts: r.ts,
        scope: r.scope,
        actor: r.actor,
        kind: r.kind,
        target: r.target,
        payload,
        prev_hash: r.prev_hash,
        hash: r.hash,
    }
}

fn from_row(row: &sqlx::sqlite::SqliteRow) -> Result<AuditRecord> {
    let raw: String = row.try_get("audit_id").map_err(db_err)?;
    Ok(AuditRecord {
        audit_id: FromStr::from_str(&raw)
            .map_err(|e| CoreError::Persistence(format!("corrupt audit_id: {e}")))?,
        ts: row.try_get("ts").map_err(db_err)?,
        scope: row.try_get("scope").map_err(db_err)?,
        actor: row.try_get("actor").map_err(db_err)?,
        kind: row.try_get("kind").map_err(db_err)?,
        target: row.try_get("target").map_err(db_err)?,
        payload_json: row.try_get("payload_json").map_err(db_err)?,
        prev_hash: row.try_get("prev_hash").map_err(db_err)?,
        hash: row.try_get("hash").map_err(db_err)?,
    })
}
