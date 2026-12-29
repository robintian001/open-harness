//! §18 audit channel: the record of who did what to which session, kept apart
//! from the event log.
//!
//! The event log is the session's own history and is what replay reads; the
//! audit channel is the operator's history and is what an incident review
//! reads. They deliberately do not share a table: an audit row exists for
//! actions that never produce an event (a cross-tenant refusal, an export), and
//! it must survive a session whose log was trimmed.
//!
//! This module owns only the *contract* — the entry shape, the kind vocabulary
//! and the [`AuditSink`] trait — so `harness-server` can hand an entry to
//! whichever store it was given without knowing that store is SQLite. The
//! tamper-evident implementation (SHA-256 hash chain, append-only triggers)
//! lives in `harness-persist::audit`.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::error::Result;
use crate::ids::ScopeId;

/// §18 audit kinds, i.e. every RPC that changes state or crosses a trust
/// boundary. Plain strings, not an enum: an operator tool that records a new
/// kind should not have to wait for a release.
pub mod kinds {
    pub const SESSION_START: &str = "session/start";
    pub const SESSION_CANCEL: &str = "session/cancel";
    pub const SESSION_EXPORT: &str = "session/export";
    pub const TOOLS_CALL: &str = "tools/call";
    pub const APPROVAL_DECISION: &str = "approval/decision";
    pub const CHECKPOINT_SET: &str = "checkpoint/set";
    pub const CHECKPOINT_CLEAR: &str = "checkpoint/clear";
    pub const CHECKPOINT_RELEASE: &str = "checkpoint/release";
    /// §33: a gate command was executed against the workspace. This is the one RPC
    /// action that runs a program the model chose to ask for, so it belongs beside
    /// `tools/call` in the chain regardless of whether the verdict was green.
    pub const GATE_RUN: &str = "gate/run";
    /// §34: a what-if was run, so the session gained a branch's events. Like `gate/run`
    /// it is an action whatever its outcome — a failed replay still appended steps and
    /// still cost tokens.
    pub const REPLAY_START: &str = "replay/start";
    /// §34: a branch joined the trunk's history. This is the one replay call that changes
    /// what every later reader sees, so it is in the chain even though it moves no rows.
    pub const REPLAY_PROMOTE: &str = "replay/promote";
    /// A request refused because its token's scope does not own the target
    /// (§16). Recorded even though nothing else about the call happened — an
    /// attempted cross-tenant read is the reason the channel exists.
    pub const SCOPE_DENIED: &str = "scope/denied";
}

/// One audit record as its author supplies it. Identity, timestamp and digests
/// belong to the sink, not the caller, so a caller cannot rewind or collide them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEntry {
    pub scope: ScopeId,
    pub actor: String,
    pub kind: String,
    pub target: String,
    pub payload: JsonValue,
}

impl AuditEntry {
    pub fn new(scope: ScopeId, actor: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            scope,
            actor: actor.into(),
            kind: kind.into(),
            target: String::new(),
            payload: JsonValue::Null,
        }
    }

    pub fn target(mut self, target: impl Into<String>) -> Self {
        self.target = target.into();
        self
    }

    pub fn payload(mut self, payload: JsonValue) -> Self {
        self.payload = payload;
        self
    }
}

/// Where audit entries go. Object-safe and infallible-by-design at the call
/// site's discretion: a sink that cannot write returns `Err`, and the RPC that
/// asked for it decides whether an unauditable action is allowed to proceed.
#[async_trait]
pub trait AuditSink: Send + Sync {
    async fn record(&self, entry: &AuditEntry) -> Result<()>;
}

/// The sink used in tests and by embedders that keep their own log: entries are
/// retained in order and can be read back.
#[derive(Debug, Default, Clone)]
pub struct MemoryAuditSink {
    entries: Arc<Mutex<Vec<AuditEntry>>>,
}

impl MemoryAuditSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn entries(&self) -> Vec<AuditEntry> {
        self.entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn of_kind(&self, kind: &str) -> Vec<AuditEntry> {
        self.entries()
            .into_iter()
            .filter(|e| e.kind == kind)
            .collect()
    }

    pub fn len(&self) -> usize {
        self.entries.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl AuditSink for MemoryAuditSink {
    async fn record(&self, entry: &AuditEntry) -> Result<()> {
        self.entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(entry.clone());
        Ok(())
    }
}

/// Discards everything: what `[telemetry].audit_enabled = false` selects, so
/// the call sites stay unconditional and the decision stays in one place.
#[derive(Debug, Default, Clone, Copy)]
pub struct NullAuditSink;

#[async_trait]
impl AuditSink for NullAuditSink {
    async fn record(&self, _entry: &AuditEntry) -> Result<()> {
        Ok(())
    }
}

/// One stored audit row as the read side surfaces it (§18, M7 C1). The write-side
/// [`AuditEntry`] deliberately does not carry the identity / timestamp / digest
/// fields — a caller cannot supply them — but an operator reading the chain must
/// see them, so this is the wire view of a committed row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRow {
    pub audit_id: String,
    pub ts: i64,
    pub scope: String,
    pub actor: String,
    pub kind: String,
    pub target: String,
    pub payload: JsonValue,
    pub prev_hash: String,
    pub hash: String,
}

/// The result of re-hashing one scope's chain (§18, M7 C1). `ok` iff every row
/// re-hashes to its stored digest and links to its predecessor; otherwise the
/// first offending row is named by `broken_at` (0-based, chain order) + `reason`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditVerifyReport {
    pub scope: String,
    pub rows: u64,
    pub ok: bool,
    pub broken_at: Option<u64>,
    pub reason: Option<String>,
}

/// The read half of the audit channel (§18, M7 C1): list a scope's rows and verify
/// its hash chain. Kept separate from [`AuditSink`] (write-only) so an embedder can
/// hand out an append-only sink with no read path, and so `harness-server` reaches
/// the chain through a core trait rather than naming SQLite. Only a durable backend
/// implements it; a store with no audit table reports `None` and the RPC answers
/// `available: false` rather than fabricating a chain.

#[async_trait]
pub trait AuditReader: Send + Sync {
    /// Newest-first listing of one scope's rows, optionally narrowed by `kind`.
    /// The caller has already resolved visibility, so `scope` is concrete (never
    /// "all scopes") — that is what keeps a tenant from reading another's chain.
    async fn list(&self, scope: &ScopeId, kind: Option<&str>, limit: u32) -> Result<Vec<AuditRow>>;

    /// Re-hash one scope's whole chain and report where (if anywhere) it broke.
    async fn verify(&self, scope: &ScopeId) -> Result<AuditVerifyReport>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::ScopeId;

    #[tokio::test]
    async fn memory_sink_keeps_entries_in_order_and_filters_by_kind() {
        let sink = MemoryAuditSink::new();
        sink.record(&AuditEntry::new(
            ScopeId::new("tenant/a"),
            "operator",
            kinds::SESSION_START,
        ))
        .await
        .unwrap();
        sink.record(&AuditEntry::new(
            ScopeId::new("tenant/a"),
            "operator",
            kinds::TOOLS_CALL,
        ))
        .await
        .unwrap();
        assert_eq!(sink.len(), 2);
        assert_eq!(sink.of_kind(kinds::TOOLS_CALL).len(), 1);
        assert_eq!(sink.entries()[0].kind, kinds::SESSION_START);
    }

    #[tokio::test]
    async fn null_sink_accepts_and_forgets() {
        let sink = NullAuditSink;
        sink.record(&AuditEntry::new(
            ScopeId::new("tenant/a"),
            "operator",
            kinds::SCOPE_DENIED,
        ))
        .await
        .unwrap();
    }

    #[test]
    fn entry_round_trips_through_json() {
        let e = AuditEntry::new(ScopeId::new("t/p"), "tok", kinds::CHECKPOINT_SET)
            .target("ses_1")
            .payload(serde_json::json!({"at_event_id": "ev_1"}));
        let v = serde_json::to_value(&e).unwrap();
        assert_eq!(v["scope"], "t/p");
        assert_eq!(v["payload"]["at_event_id"], "ev_1");
        let back: AuditEntry = serde_json::from_value(v).unwrap();
        assert_eq!(back, e);
    }
}
