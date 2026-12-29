//! §11 / M7 A3: the durable `update_manifests` queue on SQLite.
//!
//! The whole point of the table is a safe restart: a `check` parks verified manifests as
//! `pending`, and an `apply` — now or after a restart — drains them. Three claims are
//! checked here:
//!
//!   * a written manifest reads back identical, and the pending queue is oldest-first
//!     (the resume order §15.2 relies on);
//!   * the row is **terminal-once** in SQL: re-inserting a manifest already settled
//!     (`applied` / `aborted`) cannot resurrect it to `pending`, so a restart never
//!     replays completed work;
//!   * the queue survives a reopen — a fresh handle over the same file sees the rows.

use std::sync::Arc;

use harness_core::persist::SessionPersistence;
use harness_core::update::{ManifestStatus, UpdateManifestRecord};
use harness_persist::SqlitePersistence;

fn record(id: &str, status: ManifestStatus, created_at: i64) -> UpdateManifestRecord {
    UpdateManifestRecord {
        manifest_id: id.to_string(),
        target: "core".into(),
        version: format!("v{id}"),
        channel: "stable".into(),
        status,
        manifest_json: format!("{{\"manifest_id\":\"{id}\"}}"),
        created_at,
    }
}

async fn store(dir: &std::path::Path) -> Arc<SqlitePersistence> {
    Arc::new(
        SqlitePersistence::open(dir.join("sessions.db"))
            .await
            .unwrap(),
    )
}

#[tokio::test]
async fn pending_queue_is_fifo_and_round_trips_fields() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(dir.path()).await;
    let q = s.update_store().expect("sqlite keeps a manifest queue");

    q.insert(&record("newer", ManifestStatus::Pending, 200))
        .await
        .unwrap();
    q.insert(&record("older", ManifestStatus::Pending, 100))
        .await
        .unwrap();

    let pending = q.list_pending().await.unwrap();
    assert_eq!(
        pending
            .iter()
            .map(|r| r.manifest_id.as_str())
            .collect::<Vec<_>>(),
        vec!["older", "newer"],
        "resume order is oldest-first"
    );
    let older = &pending[0];
    assert_eq!(older.target, "core");
    assert_eq!(older.channel, "stable");
    assert_eq!(older.version, "volder");
    assert_eq!(older.created_at, 100);
    assert!(older.manifest_json.contains("older"));
}

#[tokio::test]
async fn settled_rows_are_terminal_once() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(dir.path()).await;
    let q = s.update_store().unwrap();

    q.insert(&record("m", ManifestStatus::Pending, 1))
        .await
        .unwrap();
    assert!(q.set_status("m", ManifestStatus::Applied).await.unwrap());
    // A re-fetch of the same manifest must not flip the applied row back to pending.
    q.insert(&record("m", ManifestStatus::Pending, 5))
        .await
        .unwrap();
    assert!(q.list_pending().await.unwrap().is_empty());
    let all = q.list_all().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].status, ManifestStatus::Applied);
    assert_eq!(
        all[0].created_at, 1,
        "the original created_at survives a re-fetch"
    );
}

#[tokio::test]
async fn set_status_reports_missing_rows() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(dir.path()).await;
    let q = s.update_store().unwrap();
    assert!(!q
        .set_status("ghost", ManifestStatus::Applied)
        .await
        .unwrap());
}

#[tokio::test]
async fn queue_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let s = store(dir.path()).await;
        s.update_store()
            .unwrap()
            .insert(&record("persist", ManifestStatus::Pending, 1))
            .await
            .unwrap();
    }
    // A brand-new handle over the same file: the pending row is what a restart resumes on.
    let s = store(dir.path()).await;
    let pending = s.update_store().unwrap().list_pending().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].manifest_id, "persist");
}
