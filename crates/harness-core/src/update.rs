//! §11 / M7 A3: the durable update-manifest store contract.
//!
//! OTA is a two-phase flow: a `check` fetches and verifies signed manifests and parks
//! them as `pending` rows, and an `apply` — possibly after a restart — consumes them.
//! The durable table (`update_manifests`, migration V13) is what makes that restart
//! safe: an interrupted apply resumes from the pending set instead of re-fetching, so the
//! flow needs a storage seam. Like the §33 gate table, the row treats the manifest body
//! as an opaque JSON blob it round-trips verbatim, which keeps `harness-persist` free of
//! any dependency on `harness-update` (the crate that knows how to *verify* a manifest).
//!
//! This module owns only the contract and an in-memory reference impl; the SQLite
//! backend lives in `harness-persist`.

use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;

use crate::error::Result;

/// Lifecycle of a fetched manifest in the durable queue (§11.4, §15.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestStatus {
    /// Fetched and verified, waiting to be applied (or to resume after a restart).
    Pending,
    /// The target was atomically replaced from this manifest.
    Applied,
    /// The apply was abandoned (a newer manifest superseded it, or the operator
    /// aborted), so a restart will not retry it.
    Aborted,
}

impl ManifestStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            ManifestStatus::Pending => "pending",
            ManifestStatus::Applied => "applied",
            ManifestStatus::Aborted => "aborted",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "pending" => Some(ManifestStatus::Pending),
            "applied" => Some(ManifestStatus::Applied),
            "aborted" => Some(ManifestStatus::Aborted),
            _ => None,
        }
    }
}

/// One `update_manifests` row. `manifest_json` is the whole signed manifest; the
/// scalar columns are the indexed subset a reader filters on without deserializing
/// every body (§11.4). Mirrors the V13 table exactly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateManifestRecord {
    /// Content hash of the manifest's signing bytes — the primary key, so a re-fetch
    /// of an identical manifest dedupes on insert.
    pub manifest_id: String,
    /// `"core"`, `"plugin"` or `"skill"` ([`Target::kind_label`], but this crate does
    /// not know that type, so it stays a string).
    pub target: String,
    pub version: String,
    /// `"stable"`, `"beta"` or `"canary"`.
    pub channel: String,
    pub status: ManifestStatus,
    /// The serialized manifest, round-tripped verbatim.
    pub manifest_json: String,
    /// Ms since the Unix epoch when the row was first written.
    pub created_at: i64,
}

/// The durable pending/applied manifest queue (§11.4, §15.2).
#[async_trait]
pub trait UpdateManifestStore: Send + Sync {
    /// Insert a manifest, idempotent on `manifest_id`. A re-fetch of an identical
    /// manifest refreshes the indexed columns but never resurrects a row that already
    /// left `pending` — an applied or aborted manifest stays settled, so a restart does
    /// not replay work that already happened.
    async fn insert(&self, record: &UpdateManifestRecord) -> Result<()>;

    /// Pending manifests, oldest first — the queue a resume drains (§15.2).
    async fn list_pending(&self) -> Result<Vec<UpdateManifestRecord>>;

    /// Every manifest regardless of status, newest first — what `update status` reports.
    async fn list_all(&self) -> Result<Vec<UpdateManifestRecord>>;

    /// Move a manifest to `status`. Returns `false` when no such row exists, so a
    /// caller can tell "settled" from "was never fetched".
    async fn set_status(&self, manifest_id: &str, status: ManifestStatus) -> Result<bool>;
}

/// The reference store on a map, mirroring [`crate::gate::InMemoryGateStore`]: same
/// idempotency and ordering contract, no disk. Backs `InMemoryPersistence` and lets a
/// `harness-update` unit test drive the full flow without a database.
#[derive(Debug, Default)]
pub struct InMemoryUpdateStore {
    rows: Mutex<BTreeMap<String, UpdateManifestRecord>>,
}

impl InMemoryUpdateStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn snapshot(&self) -> Vec<UpdateManifestRecord> {
        let guard = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        guard.values().cloned().collect()
    }
}

#[async_trait]
impl UpdateManifestStore for InMemoryUpdateStore {
    async fn insert(&self, record: &UpdateManifestRecord) -> Result<()> {
        let mut guard = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get_mut(&record.manifest_id) {
            // Already settled (applied / aborted): keep the terminal status and its
            // created_at, refresh nothing. A pending row may be re-stated idempotently.
            Some(existing) if existing.status != ManifestStatus::Pending => Ok(()),
            Some(existing) => {
                existing.status = record.status;
                Ok(())
            }
            None => {
                guard.insert(record.manifest_id.clone(), record.clone());
                Ok(())
            }
        }
    }

    async fn list_pending(&self) -> Result<Vec<UpdateManifestRecord>> {
        let mut rows = self
            .snapshot()
            .into_iter()
            .filter(|r| r.status == ManifestStatus::Pending)
            .collect::<Vec<_>>();
        // Oldest first: created_at, then id so equal timestamps are stable.
        rows.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.manifest_id.cmp(&b.manifest_id))
        });
        Ok(rows)
    }

    async fn list_all(&self) -> Result<Vec<UpdateManifestRecord>> {
        let mut rows = self.snapshot();
        // Newest first for a status view.
        rows.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.manifest_id.cmp(&a.manifest_id))
        });
        Ok(rows)
    }

    async fn set_status(&self, manifest_id: &str, status: ManifestStatus) -> Result<bool> {
        let mut guard = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get_mut(manifest_id) {
            Some(row) => {
                row.status = status;
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: &str, status: ManifestStatus, created_at: i64) -> UpdateManifestRecord {
        UpdateManifestRecord {
            manifest_id: id.to_string(),
            target: "core".into(),
            version: "0.7.0".into(),
            channel: "stable".into(),
            status,
            manifest_json: "{}".into(),
            created_at,
        }
    }

    #[tokio::test]
    async fn pending_queue_is_fifo_and_settles_on_status_change() {
        let store = InMemoryUpdateStore::new();
        store
            .insert(&record("b", ManifestStatus::Pending, 2))
            .await
            .unwrap();
        store
            .insert(&record("a", ManifestStatus::Pending, 1))
            .await
            .unwrap();
        let pending = store.list_pending().await.unwrap();
        assert_eq!(
            pending
                .iter()
                .map(|r| r.manifest_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"],
            "resume order is oldest-first"
        );
        assert!(store
            .set_status("a", ManifestStatus::Applied)
            .await
            .unwrap());
        let pending = store.list_pending().await.unwrap();
        assert_eq!(
            pending
                .iter()
                .map(|r| r.manifest_id.as_str())
                .collect::<Vec::<_>>(),
            vec!["b"]
        );
    }

    #[tokio::test]
    async fn insert_is_idempotent_and_never_resurrects_a_settled_row() {
        let store = InMemoryUpdateStore::new();
        store
            .insert(&record("x", ManifestStatus::Pending, 1))
            .await
            .unwrap();
        store
            .set_status("x", ManifestStatus::Aborted)
            .await
            .unwrap();
        // A re-fetch of the same manifest must not flip an aborted row back to pending.
        store
            .insert(&record("x", ManifestStatus::Pending, 5))
            .await
            .unwrap();
        assert!(store.list_pending().await.unwrap().is_empty());
        let all = store.list_all().await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].status, ManifestStatus::Aborted);
        assert_eq!(all[0].created_at, 1, "the original created_at survives");
    }

    #[tokio::test]
    async fn set_status_reports_missing_rows() {
        let store = InMemoryUpdateStore::new();
        assert!(!store
            .set_status("nope", ManifestStatus::Applied)
            .await
            .unwrap());
    }

    #[test]
    fn status_round_trips_through_wire_spelling() {
        for s in [
            ManifestStatus::Pending,
            ManifestStatus::Applied,
            ManifestStatus::Aborted,
        ] {
            assert_eq!(ManifestStatus::parse(s.as_str()), Some(s));
        }
        assert_eq!(ManifestStatus::parse("garbage"), None);
    }
}
