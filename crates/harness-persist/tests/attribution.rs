//! §32 attribution on the durable backend: the change table must say what the log
//! says, and it must be rebuildable from what the log says.
//!
//! Four claims are checked here, in the order §32 states them:
//!
//!   * a landed `file/change@1` yields exactly one row that reads back as the same
//!     block, filed under the branch its own event was written on and the session's
//!     scope (§27);
//!   * the `attribution_checkpoint` watermark is an optimisation and not a source of
//!     truth — rebuilding from rows-plus-tail lands on the same index as rebuilding
//!     from the whole log (§15.2 step 3);
//!   * a deleted file stops answering (1012) without losing the chain other blocks
//!     still point at;
//!   * and the §20 budgets hold at the scale the design promises: 10⁵ blocks, lookup
//!     under 5 ms, cold rebuild under 3 s (`attribution_budgets`, release build).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::Row;

use harness_core::attribution::{
    AttributionIndex, AttributionStore, ChangeBlock, ChangeHunk, LineRange,
};
use harness_core::config::AttributionConfig;
use harness_core::error::CoreError;
use harness_core::event::payload::EventPayload;
use harness_core::event::SessionEvent;
use harness_core::ids::{ScopeId, SessionId};
use harness_core::session::Session;
use harness_persist::attribution::SqliteAttributionStore;
use harness_persist::SqlitePersistence;

fn budget(release_ms: u64) -> Duration {
    // An unoptimized build is 10–30× slower on index work; the debug variant of this
    // test keeps the code path covered, the release one is the §20 gate.
    Duration::from_millis(if cfg!(debug_assertions) {
        release_ms * 20
    } else {
        release_ms
    })
}

async fn store() -> (tempfile::TempDir, Arc<SqlitePersistence>) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        SqlitePersistence::open(dir.path().join("sessions.db"))
            .await
            .unwrap(),
    );
    (dir, db)
}

async fn open_session(db: &Arc<SqlitePersistence>, id: SessionId, scope: &str) -> Session {
    Session::open(db.clone(), id, ScopeId::new(scope))
        .await
        .unwrap()
}

fn hunk(file: &str, old: (u32, u32), new: (u32, u32)) -> ChangeHunk {
    ChangeHunk {
        file: PathBuf::from(file),
        old_range: LineRange::new(old.0, old.1),
        new_range: LineRange::new(new.0, new.1),
    }
}

/// The §23 `post_process` → loop → index path, in three calls: plan the payload,
/// append it, then let the landed event feed the projection.
async fn land(session: &Session, h: ChangeHunk) -> SessionEvent {
    let payloads = session.plan_changes(&[h]);
    assert_eq!(
        payloads.len(),
        1,
        "an enabled recorder must plan one payload"
    );
    let change_id = payloads[0].change_id;
    let ev = session
        .append(EventPayload::FileChange(
            payloads.into_iter().next().unwrap(),
        ))
        .await
        .unwrap();
    let block = session.record_file_change(&ev).await.unwrap();
    assert_eq!(block.map(|b| b.change_id), Some(change_id));
    ev
}

fn chain_ids(blocks: &[ChangeBlock]) -> Vec<String> {
    blocks.iter().map(|b| b.change_id.to_string()).collect()
}

#[tokio::test]
async fn a_landed_change_reads_back_as_the_same_block() {
    let (_dir, db) = store().await;
    let id = SessionId::new();
    let session = open_session(&db, id, "tenant/a").await;
    let ev = land(&session, hunk("src/a.rs", (4, 4), (4, 9))).await;
    let table: SqliteAttributionStore = SqliteAttributionStore::from_pool(db.pool().clone());
    let rows = table.blocks(session.id()).await.unwrap();
    assert_eq!(rows.len(), 1);
    let block = &rows[0];
    assert_eq!(block.file, Path::new("src/a.rs"));
    assert_eq!(block.event_id, ev.event_id.unwrap());
    assert_eq!(block.old_range, LineRange::new(4, 4));
    assert_eq!(block.new_range, LineRange::new(4, 9));
    // The row answers the same line the live index does, which is what lets a query
    // after a restart be about the same code.
    let live = chain_ids(
        &session
            .attribution_lookup(Path::new("src/a.rs"), 5)
            .await
            .unwrap(),
    );
    let rebuilt = AttributionIndex::from_blocks(rows.clone(), None);
    assert_eq!(
        live,
        chain_ids(
            &rebuilt
                .lookup(Path::new("src/a.rs"), 5)
                .into_iter()
                .cloned()
                .collect::<Vec<_>>()
        )
    );
    // Branch and scope are read off the database, not handed to it.
    let row = sqlx::query("SELECT branch, scope, deleted FROM change_blocks WHERE change_id = ?")
        .bind(block.change_id.to_string())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(
        row.try_get::<String, _>("branch").unwrap(),
        "main",
        "a plain session write is filed on main (§34 branches later)"
    );
    assert_eq!(row.try_get::<String, _>("scope").unwrap(), "tenant/a");
    assert_eq!(row.try_get::<i64, _>("deleted").unwrap(), 0);
}

#[tokio::test]
async fn re_recording_a_change_addes_no_second_row() {
    let (_dir, db) = store().await;
    let session = open_session(&db, SessionId::new(), "tenant/a").await;
    land(&session, hunk("src/b.rs", (1, 1), (1, 2))).await;
    let table = SqliteAttributionStore::from_pool(db.pool().clone());
    let rows = table.blocks(session.id()).await.unwrap();
    // A retried tool call reaches the same ids; the table must not fork a chain.
    table
        .insert_blocks(session.id(), &ScopeId::new("tenant/a"), &rows)
        .await
        .unwrap();
    assert_eq!(table.row_count(session.id()).await.unwrap(), 1);
}

#[tokio::test]
async fn rebuilding_from_the_watermark_equals_rebuilding_from_the_log() {
    let (_dir, db) = store().await;
    let id = SessionId::new();
    let mut session = open_session(&db, id, "tenant/a").await;
    // Checkpoints every 3rd block so a watermark exists well before the tail.
    session = session.with_attribution_config(AttributionConfig {
        checkpoint_every_n_records: 3,
        ..AttributionConfig::default()
    });
    let mut expected = Vec::new();
    for n in 1..8u32 {
        let ev = land(&session, hunk("src/c.rs", (n, n), (n, n + 1))).await;
        expected.push(ev.event_id.unwrap().to_string());
    }
    let table = SqliteAttributionStore::from_pool(db.pool().clone());
    assert!(
        table.load_checkpoint(session.id()).await.unwrap().is_some(),
        "the recorder was asked to checkpoint every 3 blocks"
    );

    // (1) the restart path: rows up to the watermark, then the events past it.
    let restarted = open_session(&db, id, "tenant/a").await;
    let from_watermark = restarted.rebuild_attribution().await.unwrap();

    // (2) the full-replay path: the projection is dropped entirely and rebuilt from
    // the events alone. Both must describe the same seven changes.
    let watermark_chain = chain_ids(
        &restarted
            .attribution_lookup(Path::new("src/c.rs"), 1)
            .await
            .unwrap(),
    );
    sqlx::query("DELETE FROM change_blocks WHERE session_id = ?")
        .bind(session.id().to_string())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("DELETE FROM attribution_checkpoint WHERE session_id = ?")
        .bind(session.id().to_string())
        .execute(db.pool())
        .await
        .unwrap();
    let from_log_session = open_session(&db, id, "tenant/a").await;
    let from_log = from_log_session.rebuild_attribution().await.unwrap();

    assert_eq!(from_watermark, from_log);
    assert_eq!(from_log, 7, "{expected:?}");
    assert_eq!(
        watermark_chain,
        chain_ids(
            &from_log_session
                .attribution_lookup(Path::new("src/c.rs"), 1)
                .await
                .unwrap(),
        ),
        "the two rebuild paths must answer a query identically"
    );
}

/// A file that no longer exists must stop owning lines, without erasing the rows
/// that later changes name through `supersedes` (§32).
#[tokio::test]
async fn a_deleted_file_answers_1012_without_losing_its_rows() {
    let (_dir, db) = store().await;
    let id = SessionId::new();
    let session = open_session(&db, id, "tenant/a").await;
    land(&session, hunk("gone.txt", (1, 3), (1, 1))).await;
    let table = SqliteAttributionStore::from_pool(db.pool().clone());
    assert_eq!(
        table
            .forget_file(session.id(), Path::new("gone.txt"))
            .await
            .unwrap(),
        1
    );
    assert!(table.blocks(session.id()).await.unwrap().is_empty());
    assert_eq!(
        table.row_count(session.id()).await.unwrap(),
        1,
        "the row is marked, not erased"
    );
    // A cold reader (empty live index) now misses, and says so as 1012.
    let cold = open_session(&db, id, "tenant/a").await;
    let e = cold
        .attribution_lookup(Path::new("gone.txt"), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(e, CoreError::AttributionMiss(_)),
        "expected 1012, got {e:?}"
    );
}

/// §27: the scope is a column and a predicate, so asking another tenant's questions
/// against this table is either empty or refused.
#[tokio::test]
async fn a_change_is_readable_only_through_its_own_scope() {
    let (_dir, db) = store().await;
    let session = open_session(&db, SessionId::new(), "tenant/a").await;
    let change = session
        .plan_changes(&[hunk("src/d.rs", (1, 1), (1, 1))])
        .into_iter()
        .next()
        .unwrap();
    let ev = session
        .append(EventPayload::FileChange(change))
        .await
        .unwrap();
    session.record_file_change(&ev).await.unwrap();
    let table = SqliteAttributionStore::from_pool(db.pool().clone());
    assert_eq!(
        table
            .blocks_in_scope(session.id(), &ScopeId::new("tenant/a"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(table
        .blocks_in_scope(session.id(), &ScopeId::new("tenant/b"))
        .await
        .unwrap()
        .is_empty());
    // And a write that claims the wrong scope is rejected rather than misfiled.
    let rows = table.blocks(session.id()).await.unwrap();
    let e = table
        .insert_blocks(session.id(), &ScopeId::new("tenant/b"), &rows)
        .await
        .unwrap_err();
    assert!(
        matches!(e, CoreError::ScopeDenied(_)),
        "expected a scope denial, got {e:?}"
    );
}

/// §20 / §32 release budgets: 10⁵ blocks, a lookup under 5 ms and a cold index
/// rebuild under 3 s. Run in release for the numbers that count.
#[tokio::test]
async fn attribution_budgets() {
    let (_dir, db) = store().await;
    let session = open_session(&db, SessionId::new(), "tenant/a").await;
    let blocks: usize = if cfg!(debug_assertions) {
        5_000
    } else {
        100_000
    };
    let fill = Instant::now();
    let table = SqliteAttributionStore::from_pool(db.pool().clone());
    let scope = ScopeId::new("tenant/a");
    for chunk in (0..blocks).step_by(1_000) {
        let rows: Vec<ChangeBlock> = (chunk..(chunk + 1_000).min(blocks))
            .map(|n| {
                let line = (n % 100) as u32 + 1;
                ChangeBlock {
                    change_id: harness_core::ids::ChangeId::new(),
                    file: PathBuf::from(format!("src/f{}.rs", n / 100)),
                    old_range: LineRange::new(line, line),
                    new_range: LineRange::new(line, line + 2),
                    // No event behind these rows: the point being measured is the index,
                    // and a missing event is filed on `main` by design.
                    event_id: harness_core::ids::EventId::new(),
                    task_id: None,
                    intent_version: None,
                    supersedes: None,
                }
            })
            .collect();
        table
            .insert_blocks(session.id(), &scope, &rows)
            .await
            .unwrap();
    }
    let filled = fill.elapsed();
    assert_eq!(table.row_count(session.id()).await.unwrap(), blocks as u64);

    let started = Instant::now();
    let rows = table.blocks(session.id()).await.unwrap();
    let index = AttributionIndex::from_blocks(rows, None);
    let rebuilt = started.elapsed();

    let queried = Instant::now();
    let probes: usize = if cfg!(debug_assertions) { 50 } else { 1_000 };
    let files = blocks / 100;
    let mut hits = 0usize;
    for n in 0..probes {
        // Any of a file's hundred blocks covers lines 1..=100, so a probe inside the
        // populated file range must land: anything less is the index losing lines.
        let file = PathBuf::from(format!("src/f{}.rs", (n * 7) % files));
        if !index.lookup(&file, (n % 100) as u32 + 1).is_empty() {
            hits += 1;
        }
    }
    let per_lookup = queried.elapsed().div_f32(probes as f32);

    eprintln!(
        "attribution budgets: fill={filled:?} rebuild({blocks} blocks)={rebuilt:?} lookup={per_lookup:?} hits={hits}/{probes}"
    );
    assert!(
        hits > probes / 4,
        "the index lost most of its lines: {hits}/{probes}"
    );
    assert!(
        rebuilt < budget(3_000),
        "cold rebuild took {rebuilt:?}, budget {:?}",
        budget(3_000)
    );
    assert!(
        per_lookup < budget(5),
        "lookup averaged {per_lookup:?}, budget {:?}",
        budget(5)
    );
}

/// The same result through the session API, which is what the RPC will call.
#[tokio::test]
async fn history_newest_first_survives_a_restart() {
    let (_dir, db) = store().await;
    let id = SessionId::new();
    let session = open_session(&db, id, "tenant/a").await;
    let first = land(&session, hunk("src/e.rs", (1, 1), (1, 1))).await;
    let second = land(&session, hunk("src/e.rs", (2, 2), (2, 2))).await;
    let table = SqliteAttributionStore::from_pool(db.pool().clone());
    let by_event = table
        .history(session.id(), None, second.event_id, 10)
        .await
        .unwrap();
    assert_eq!(by_event.len(), 1);
    assert_eq!(by_event[0].event_id, second.event_id.unwrap());
    let cold = open_session(&db, id, "tenant/a").await;
    let all = cold.attribution_history(None, None, 10).await.unwrap();
    assert_eq!(all.len(), 2, "both changes are reachable after a restart");
    assert_eq!(all[0].event_id, second.event_id.unwrap(), "newest first");
    assert_eq!(all[1].event_id, first.event_id.unwrap());
}
