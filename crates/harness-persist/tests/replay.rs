//! §15.3 snapshots and §34 replay records on the durable backend.
//!
//! The event log is still the truth (§17), so these tables are judged as a cache and as an
//! address book rather than as storage of record:
//!
//!   * a snapshot written for one `(session, branch, seq)` reads back byte-identical, and a
//!     second write of the same seq replaces the row instead of adding one — a fold at a seq
//!     is one fact;
//!   * §15.3's LRU bound is per branch: an overflowing `branch_2` cannot evict the trunk's
//!     newest snapshot, which is the one every future `replay/start` pays for;
//!   * a row that no longer verifies is **deleted on read** and the caller falls back to the
//!     log (§15.2 step 2). A cache that keeps a poisoned entry poisons the next reader too;
//!   * a snapshot's state equals what a cold fold of the same log answers (§19's snapshot
//!     consistency contract, at the storage layer rather than through a mock store);
//!   * and a replay record outlives the process that wrote it, because `replay/status` and
//!     `replay/promote` are addressed by an id a client holds across a restart.
//!
//! The three §20 budgets are measured here for the same reason the attribution and gate ones
//! are: this is the crate that owns the tables, and `debug` thresholds would measure debug.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use harness_core::chat::ChatMessage;
use harness_core::config::ReplayConfig;
use harness_core::event::payload::{
    AssistantMessagePayload, Content, EventPayload, FinishReason, UserMessagePayload,
};
use harness_core::ids::{BranchId, EventId, MessageId, ReplayId, ScopeId, SessionId};
use harness_core::persist::{now_ms, SessionPersistence};
use harness_core::replay::{
    checksum, ReplayEngine, ReplayRecord, ReplayRequest, ReplayRunner, ReplaySnapshot,
    ReplayStatus, ReplayStore, SnapshotState, SnapshotStore,
};
use harness_core::session::Session;
use harness_persist::replay::{SqliteReplayStore, SqliteSnapshotStore};
use harness_persist::SqlitePersistence;

fn budget(release_ms: u64) -> Duration {
    // Same arrangement as `attribution_budgets` and `gate_l0_under_100ms`: debug keeps the path
    // covered on every CI run, release is the number §20 promises.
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

fn snap(session: SessionId, branch: BranchId, seq: u64, text: &str) -> ReplaySnapshot {
    ReplaySnapshot::build(
        session,
        branch,
        EventId::new(),
        seq,
        SnapshotState::new(vec![ChatMessage::user(text)], seq),
    )
}

#[tokio::test]
async fn a_snapshot_roundtrips_and_one_seq_stays_one_row() {
    let (_dir, db) = store().await;
    let table = SqliteSnapshotStore::from_pool(db.pool().clone());
    let session = SessionId::new();
    let branch = BranchId::replay(1);

    table
        .save(&snap(session, branch.clone(), 4, "first"))
        .await
        .unwrap();
    table
        .save(&snap(session, branch.clone(), 9, "second"))
        .await
        .unwrap();
    table
        .save(&snap(session, branch.clone(), 9, "second rewritten"))
        .await
        .unwrap();

    let rows = table.rows(session, &branch).await.unwrap();
    assert_eq!(
        rows,
        vec![9, 4],
        "a fold at one seq is a fact about the log, and facts upsert"
    );

    // The body survives the round trip rather than merely the row existing: `replay/start`
    // continues *from these messages*, so a lossy state is a different conversation.
    let got = table.load_at(session, &branch, 9).await.unwrap().unwrap();
    assert_eq!(got.seq, 9);
    assert_eq!(
        got.state.messages[0].content.as_text().unwrap(),
        "second rewritten"
    );
    assert_eq!(got.state.token_count, 9);
    assert!(
        got.is_consistent(),
        "the stored checksum still matches the stored body"
    );
    // The stored checksum is the one §15.3 asks for: the same function, over the same bytes.
    let blob = serde_json::to_vec(&got.state).unwrap();
    assert_eq!(got.checksum, checksum(&blob));

    // `load_at` is at-or-before, which is what makes a fork point cheap to find.
    assert_eq!(
        table
            .load_at(session, &branch, 5)
            .await
            .unwrap()
            .unwrap()
            .seq,
        4
    );
    assert_eq!(
        table
            .load_latest(session, &branch)
            .await
            .unwrap()
            .unwrap()
            .seq,
        9
    );
    assert_eq!(table.count(session, &branch).await.unwrap(), 2);
    assert!(table.load_at(session, &branch, 3).await.unwrap().is_none());
}

#[tokio::test]
async fn retention_is_per_branch_so_a_noisy_branch_cannot_eat_the_trunk() {
    let (_dir, db) = store().await;
    let table = SqliteSnapshotStore::from_pool(db.pool().clone());
    let session = SessionId::new();
    let trunk = BranchId::main();
    let noisy = BranchId::replay(2);

    for seq in 1..=5 {
        table
            .save(&snap(session, trunk.clone(), seq, "trunk"))
            .await
            .unwrap();
    }
    for seq in 1..=25 {
        table
            .save(&snap(session, noisy.clone(), seq, "branch"))
            .await
            .unwrap();
    }

    // §15.3's stated bound, applied by the engine through `keep_last`.
    assert_eq!(table.keep_last(session, &noisy, 20).await.unwrap(), 5);
    let kept = table.rows(session, &noisy).await.unwrap();
    assert_eq!(kept.len(), 20);
    assert_eq!(
        kept.first().copied(),
        Some(25),
        "the newest is what a replay needs"
    );
    assert_eq!(
        kept.last().copied(),
        Some(6),
        "retention drops the oldest prefix"
    );
    assert_eq!(
        table.count(session, &trunk).await.unwrap(),
        5,
        "an overflowing branch's rows are not the trunk's budget to spend"
    );
    assert_eq!(table.keep_last(session, &noisy, 20).await.unwrap(), 0);

    // `gc_before` is the other direction: everything strictly older than a point.
    assert_eq!(table.gc_before(session, &trunk, 4).await.unwrap(), 3);
    assert_eq!(table.rows(session, &trunk).await.unwrap(), vec![5, 4]);
    assert_eq!(table.rows(session, &noisy).await.unwrap().len(), 20);
}

#[tokio::test]
async fn a_torn_row_is_deleted_on_read_and_a_second_reader_sees_nothing() {
    let (_dir, db) = store().await;
    let table = SqliteSnapshotStore::from_pool(db.pool().clone());
    let session = SessionId::new();
    let branch = BranchId::replay(1);
    let good = snap(session, branch.clone(), 7, "the real fold");
    table.save(&good).await.unwrap();

    // A crash mid-write, from the reader's side: the body says one thing, the checksum
    // another. Reaching for the raw pool is deliberate — this is not the API's fault.
    sqlx::query("UPDATE replay_snapshots SET state_blob = ? WHERE session_id = ? AND seq = ?")
        .bind(
            serde_json::to_vec(&SnapshotState::new(
                vec![ChatMessage::user("half a body")],
                1,
            ))
            .unwrap(),
        )
        .bind(session.to_string())
        .bind(7_i64)
        .execute(db.pool())
        .await
        .unwrap();

    let answer = table.load_at(session, &branch, 7).await.unwrap();
    assert!(
        answer.is_none(),
        "a snapshot whose bytes disagree with its checksum is not a snapshot (§15.3)"
    );
    assert!(
        table.rows(session, &branch).await.unwrap().is_empty(),
        "and it does not stay filed under the branch to trip the next reader"
    );

    // A `context_hash` that no longer matches its own messages is the second failure mode,
    // and it is the one the checksum alone cannot catch: re-hash the tampered body and the
    // envelope agrees while the state contradicts itself.
    let mut drifted = snap(session, branch.clone(), 8, "drifted");
    drifted
        .state
        .messages
        .push(ChatMessage::assistant("added after the hash was taken"));
    drifted.checksum = checksum(&serde_json::to_vec(&drifted.state).unwrap());
    assert!(
        !drifted.state.verifies() && !drifted.is_consistent(),
        "the checksum passes, so only the state's own context hash can catch this"
    );
    // `save` is the first line of defence: it refuses to file what it was handed.
    let refused = table.save(&drifted).await;
    assert!(
        refused.is_err(),
        "a bad snapshot never reaches the table: {refused:?}"
    );
    assert!(table
        .rows(session, &branch)
        .await
        .unwrap()
        .iter()
        .all(|seq| *seq != 8));

    // The sweep a host can run at startup for rows written by something else — and it is
    // scoped, so one tenant's torn page does not prune another's usable cache.
    let other = SessionId::new();
    table
        .save(&snap(session, branch.clone(), 9, "fine"))
        .await
        .unwrap();
    table
        .save(&snap(other, branch.clone(), 3, "elsewhere"))
        .await
        .unwrap();
    sqlx::query("UPDATE replay_snapshots SET checksum = ? WHERE seq = 9")
        .bind(checksum(b"tampered"))
        .execute(db.pool())
        .await
        .unwrap();
    assert_eq!(table.prune_unverifiable(Some(other)).await.unwrap(), 0);
    assert_eq!(
        table.rows(other, &branch).await.unwrap(),
        vec![3],
        "§27: a sweep is scoped"
    );
    assert_eq!(table.prune_unverifiable(None).await.unwrap(), 1);
    assert!(
        table.rows(session, &branch).await.unwrap().is_empty(),
        "the sweep takes the row a read would have deleted anyway"
    );
    assert_eq!(table.rows(other, &branch).await.unwrap(), vec![3]);
}

#[tokio::test]
async fn a_replay_record_outlives_the_process_that_wrote_it() {
    let (dir, db) = store().await;
    let session = SessionId::new();
    let scope = ScopeId::new("acme/prod/r");
    let branch = BranchId::replay(3);
    let record = ReplayRecord {
        replay_id: ReplayId::new(),
        session_id: session,
        scope: scope.clone(),
        branch: branch.clone(),
        from_event_id: EventId::new(),
        from_seq: 12,
        new_instruction: "what if we had shipped".into(),
        model: None,
        status: ReplayStatus::Running,
        events: vec![EventId::new(), EventId::new()],
        snapshots: vec![12],
        error: None,
        created_at: now_ms(),
        finished_at: None,
        readonly: true,
    };

    let table = SqliteReplayStore::from_pool(db.pool().clone());
    table.insert(&record).await.unwrap();
    // Idempotent on the id: a retried write must not become a second branch.
    table.insert(&record).await.unwrap();
    assert_eq!(table.row_count(session).await.unwrap(), 1);

    // The whole point of the table: a client holding only a `replay_id` comes back after a
    // restart and is answered from disk, not from the engine that made the branch.
    let reopened = SqlitePersistence::open(dir.path().join("sessions.db"))
        .await
        .unwrap();
    let cold = SqliteReplayStore::from_pool(reopened.pool().clone());
    let got = cold
        .get(session, record.replay_id)
        .await
        .unwrap()
        .expect("a replay id has to survive the process that minted it");
    assert_eq!(
        got, record,
        "every field round-trips, the event list included"
    );
    assert_eq!(got.branch, branch);
    assert_eq!(got.scope, scope);
    assert_eq!(cold.highest_branch_index(session).await.unwrap(), 3);
    assert_eq!(
        cold.find_branch(session, &branch)
            .await
            .unwrap()
            .unwrap()
            .replay_id,
        record.replay_id
    );

    // Status moves, and only through `update`.
    let mut promoted = record.clone();
    promoted.status = ReplayStatus::Promoted;
    promoted.readonly = false;
    promoted.finished_at = Some(now_ms());
    cold.update(&promoted).await.unwrap();
    let back = cold.get(session, record.replay_id).await.unwrap().unwrap();
    assert_eq!(back.status, ReplayStatus::Promoted);
    assert!(
        !back.readonly,
        "§34: a promoted branch stops refusing writes"
    );

    // §27 in a `WHERE` clause: another session cannot read this one's branch back.
    assert!(cold
        .get(SessionId::new(), record.replay_id)
        .await
        .unwrap()
        .is_none());
    let mut stranger = record.clone();
    stranger.session_id = SessionId::new();
    assert!(
        cold.update(&stranger).await.is_err(),
        "updating a record that is not there is a bug in the caller, not a no-op"
    );
}

#[tokio::test]
async fn a_stored_snapshot_answers_what_a_cold_fold_of_the_log_answers() {
    // §19's snapshot-consistency contract, on the real tables: the state a replay starts from
    // and the state a cold reader derives are the same bytes. One fold function on both sides
    // is what makes this hold, and this test is where it would break first.
    let (_dir, db) = store().await;
    let session = SessionId::new();
    seed(&db, session, 300, "main").await;
    let trunk = Session::open(db.clone(), session, ScopeId::default_local())
        .await
        .unwrap();
    let at = 180_u64;

    let cold = trunk.snapshot_state_at(at).await.unwrap();
    let table = SqliteSnapshotStore::from_pool(db.pool().clone());
    let anchor = trunk
        .store()
        .read(session, 0, None)
        .await
        .unwrap()
        .into_iter()
        .find(|ev| ev.seq == at)
        .unwrap();
    table
        .save(&ReplaySnapshot::build(
            session,
            BranchId::main(),
            anchor.event_id.unwrap(),
            at,
            cold.clone(),
        ))
        .await
        .unwrap();

    let engine = ReplayEngine::new(
        ReplayConfig::default(),
        Arc::new(table.clone()),
        Arc::new(SqliteReplayStore::from_pool(db.pool().clone())),
        Arc::new(ScriptedRunner),
    );
    let warm = engine.materialize(&trunk, at).await.unwrap();
    assert_eq!(warm.messages.len(), cold.messages.len());
    assert_eq!(warm.token_count, cold.token_count);
    assert_eq!(
        warm.context_hash, cold.context_hash,
        "the cache and the log disagree"
    );

    // And the fallback is a real answer rather than an empty history: materializing a seq no
    // snapshot covers exactly folds the log, which is §15.2 step 2's "discard and replay".
    let missed = engine.materialize(&trunk, 250).await.unwrap();
    assert_eq!(
        missed.context_hash,
        trunk.snapshot_state_at(250).await.unwrap().context_hash
    );
    assert!(
        missed.messages.len() > warm.messages.len(),
        "a snapshot at 180 is not an answer for 250: a near miss folds the log rather than \
         serving a stale history with a shorter prefix"
    );
}

#[tokio::test]
async fn a_replay_appends_its_branch_events_to_the_same_log_and_stays_off_the_trunk() {
    // The branch producer at the durable layer: §17.1's `branch` column is the only thing
    // separating a what-if from the trunk, so this is where "unpromoted branches leak into
    // derived history" would show up.
    let (_dir, db) = store().await;
    let session = SessionId::new();
    seed(&db, session, 40, "main").await;
    let trunk = Session::open(db.clone(), session, ScopeId::default_local())
        .await
        .unwrap();
    let anchor = {
        let all = trunk.store().read(session, 0, None).await.unwrap();
        all.last().unwrap().event_id.unwrap()
    };
    let engine = ReplayEngine::new(
        ReplayConfig::default(),
        Arc::new(SqliteSnapshotStore::from_pool(db.pool().clone())),
        Arc::new(SqliteReplayStore::from_pool(db.pool().clone())),
        Arc::new(ScriptedRunner),
    );
    let out = engine
        .replay(
            &trunk,
            ReplayRequest {
                from_event_id: anchor,
                new_instruction: "say it differently".into(),
                model: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(out.record.status, ReplayStatus::Completed);
    assert_eq!(out.record.branch, BranchId::replay(1));
    assert_eq!(out.record.events.len(), 2);
    assert!(out.record.readonly, "default is read-only (§34)");

    // Durable, not in-memory: a fresh process reads the branch out of `events`.
    let rows = trunk.store().read(session, 0, None).await.unwrap();
    let on_branch = rows
        .iter()
        .filter(|ev| ev.branch == out.record.branch)
        .count();
    assert_eq!(on_branch, 2);
    assert!(
        trunk
            .visible_events()
            .await
            .unwrap()
            .iter()
            .all(|ev| ev.branch.is_main()),
        "an unpromoted branch cannot reach the trunk's derived history"
    );
    assert!(
        append_user(&engine.branch_of(&trunk, &out.record), "try to write")
            .await
            .is_err(),
        "and the branch it is filed under refuses writes (1010)"
    );

    // Promotion is an event on the trunk, then the branch reads as trunk history.
    let promoted = engine.promote(&trunk, out.record.replay_id).await.unwrap();
    assert_eq!(promoted.status, ReplayStatus::Promoted);
    let visible = trunk.visible_events().await.unwrap();
    assert_eq!(
        visible
            .iter()
            .filter(|ev| ev.branch == promoted.branch)
            .count(),
        2,
        "the promoted steps joined the trunk's view"
    );
    assert!(visible
        .iter()
        .any(|ev| matches!(ev.payload, EventPayload::BranchPromoted(_))));
    let snapshot_rows = SqliteSnapshotStore::from_pool(db.pool().clone())
        .rows(session, &promoted.branch)
        .await
        .unwrap();
    assert_eq!(
        snapshot_rows.len(),
        1,
        "§15.3's GC keeps the newest row so the branch stays cheap to diff"
    );
}

// --------------------------------------------------------------------------- §20 budgets

/// §20: `SnapshotStore::save`（单快照 ≤ 5 MB）< 200 ms. The state is ~1 MB of messages, so
/// what is timed is the encode plus one WAL write, not a toy row.
#[tokio::test]
async fn snapshot_save_under_200ms() {
    let (_dir, db) = store().await;
    let table = SqliteSnapshotStore::from_pool(db.pool().clone());
    let session = SessionId::new();
    let branch = BranchId::replay(1);
    let rounds = if cfg!(debug_assertions) { 3 } else { 20 };

    let mut worst = Duration::ZERO;
    let mut bytes = 0_usize;
    for seq in 1..=rounds as u64 {
        let state = SnapshotState::new(messages(2_000), 2_000 * 8);
        let snapshot = ReplaySnapshot::build(session, branch.clone(), EventId::new(), seq, state);
        bytes = serde_json::to_vec(&snapshot.state).unwrap().len();
        let started = Instant::now();
        table.save(&snapshot).await.unwrap();
        worst = worst.max(started.elapsed());
    }
    let count = table.count(session, &branch).await.unwrap();
    eprintln!("snapshot save: worst {worst:?} over {rounds} saves, {bytes} bytes each");
    assert_eq!(
        count, rounds as u64,
        "every save is durable before the next one"
    );
    assert!(bytes < 5_000_000, "§20 budgets a snapshot of up to 5 MB");
    assert!(
        worst < budget(200),
        "one save cost {worst:?} (§20 budget: 200 ms per snapshot)"
    );
}

/// §20: 重放 `start` → 首个新事件（含快照加载 + 1000 事件重放）< 2 s. Measured the way the
/// row is worded — the moment the branch's first event lands, not the whole call, which also
/// writes the branch's snapshots and computes the diff.
#[tokio::test]
async fn replay_start_under_2s() {
    let (_dir, db) = store().await;
    let session = SessionId::new();
    let events = if cfg!(debug_assertions) { 50 } else { 1_000 };
    seed(&db, session, events, "main").await;
    let trunk = Session::open(db.clone(), session, ScopeId::default_local())
        .await
        .unwrap();
    let anchor = trunk
        .store()
        .read(session, 0, None)
        .await
        .unwrap()
        .last()
        .unwrap()
        .event_id
        .unwrap();

    let recorder = Arc::new(FirstEventRecorder::default());
    let engine = ReplayEngine::new(
        ReplayConfig::default(),
        Arc::new(SqliteSnapshotStore::from_pool(db.pool().clone())),
        Arc::new(SqliteReplayStore::from_pool(db.pool().clone())),
        recorder.clone(),
    );
    let started = Instant::now();
    recorder.arm();
    let out = engine
        .replay(
            &trunk,
            ReplayRequest {
                from_event_id: anchor,
                new_instruction: "one thousand events later".into(),
                model: None,
            },
        )
        .await
        .unwrap();
    let whole = started.elapsed();
    let to_first = recorder
        .elapsed()
        .expect("the runner appended the branch's first event");
    eprintln!(
        "replay start: {to_first:?} to the first event of {events} replayed, {whole:?} for the call"
    );
    assert_eq!(out.record.status, ReplayStatus::Completed);
    assert!(
        to_first < budget(2_000),
        "the branch's first event took {to_first:?} after a {events}-event materialization \
         (§20 budget: 2 s)"
    );
}

/// §20: `replay/diff` 双轨迹对照（各 10⁴ 事件）< 500 ms. The trunk and the branch are both
/// seeded straight into `events`, because the budget is about reading 2×10⁴ rows and building
/// two step lists — not about how fast an LLM can answer.
#[tokio::test]
async fn replay_diff_under_500ms() {
    let (_dir, db) = store().await;
    let session = SessionId::new();
    let each = if cfg!(debug_assertions) { 200 } else { 10_000 };
    seed(&db, session, each, "main").await;
    let branch = BranchId::replay(1);
    seed(&db, session, each, branch.as_str()).await;

    let trunk = Session::open(db.clone(), session, ScopeId::default_local())
        .await
        .unwrap();
    let first_branch = trunk
        .store()
        .read(session, 0, None)
        .await
        .unwrap()
        .into_iter()
        .find(|ev| ev.branch == branch)
        .unwrap();
    let records = SqliteReplayStore::from_pool(db.pool().clone());
    records
        .insert(&ReplayRecord {
            replay_id: ReplayId::new(),
            session_id: session,
            scope: ScopeId::default_local(),
            branch: branch.clone(),
            from_event_id: first_branch.event_id.unwrap(),
            from_seq: 0,
            new_instruction: "the other path".into(),
            model: None,
            status: ReplayStatus::Completed,
            events: vec![],
            snapshots: vec![],
            error: None,
            created_at: now_ms(),
            finished_at: Some(now_ms()),
            readonly: true,
        })
        .await
        .unwrap();
    let engine = ReplayEngine::new(
        ReplayConfig::default(),
        Arc::new(SqliteSnapshotStore::from_pool(db.pool().clone())),
        Arc::new(records),
        Arc::new(ScriptedRunner),
    );

    let started = Instant::now();
    let diff = engine.diff(&trunk, &branch).await.unwrap();
    let elapsed = started.elapsed();
    eprintln!(
        "replay diff: {elapsed:?} over {} trunk + {} branch steps",
        diff.trunk.len(),
        diff.replay.len()
    );
    assert_eq!(diff.trunk.len() as u64, each);
    assert_eq!(diff.replay.len() as u64, each);
    assert!(!diff.promoted);
    assert!(
        elapsed < budget(500),
        "the two-trajectory comparison cost {elapsed:?} at {each} events each side \
         (§20 budget: 500 ms)"
    );
}

// --------------------------------------------------------------------------- fixtures

/// ~1 MB of conversation: 2 000 messages of a few hundred bytes each.
fn messages(n: usize) -> Vec<ChatMessage> {
    (0..n)
        .map(|i| {
            if i % 2 == 0 {
                ChatMessage::user(format!("question {i}: {}", "context ".repeat(30)))
            } else {
                ChatMessage::assistant(format!("answer {i}: {}", "detail ".repeat(30)))
            }
        })
        .collect()
}

/// Bulk load straight through the pool, as `projection.rs` does: `append` would be one
/// transaction per event, and setup time is not what the budgets measure. `event_id` is filled
/// because a replay anchors on one — a row without an identity cannot be named by
/// `replay/start`, which is the API's whole address.
async fn seed(store: &SqlitePersistence, sid: SessionId, count: u64, branch: &str) {
    store
        .ensure_session(sid, ScopeId::default_local())
        .await
        .unwrap();
    let offset = if branch == "main" { 0 } else { 100_000 };
    let mut tx = store.pool().begin().await.unwrap();
    for i in 1..=count {
        let seq = offset + i;
        let event_id = EventId::new().to_string();
        let body = format!("message {seq}: {}", "context ".repeat(12));
        let payload = if seq % 2 == 1 {
            EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::Text { text: body },
                attachments: vec![],
            })
        } else {
            EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: MessageId::new(),
                content: Content::Text { text: body },
                finish_reason: FinishReason::Stop,
                tool_calls: vec![],
            })
        };
        let envelope = serde_json::to_value(&payload).unwrap();
        sqlx::query(
            "INSERT INTO events(session_id, seq, ts, kind, payload, branch, event_id, \
                 parent_event_id, task_id, scope)
             VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?)",
        )
        .bind(sid.to_string())
        .bind(seq as i64)
        .bind(now_ms())
        .bind(envelope["kind"].as_str().unwrap().to_string())
        .bind(serde_json::to_string(&envelope["data"]).unwrap())
        .bind(branch)
        .bind(&event_id)
        .bind(ScopeId::default_local().as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
}

/// Appends the two events a continuation would write, through the branch handle it is handed.
#[derive(Default)]
struct ScriptedRunner;

#[async_trait::async_trait]
impl ReplayRunner for ScriptedRunner {
    async fn run(
        &self,
        session: &Session,
        instruction: &str,
    ) -> Result<(), harness_core::error::CoreError> {
        session
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::Text {
                    text: instruction.to_string(),
                },
                attachments: vec![],
            }))
            .await?;
        session
            .append(EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: MessageId::new(),
                content: Content::Text {
                    text: format!("replayed: {instruction}"),
                },
                finish_reason: FinishReason::Stop,
                tool_calls: vec![],
            }))
            .await?;
        Ok(())
    }
}

/// The same continuation, noting when the branch's first event landed relative to the instant
/// the caller armed it. §20's row measures `start` → 首个新事件 **including** the snapshot load
/// and the fold, so the clock starts before `replay()` and the engine's later work — the
/// branch's snapshot writes and the diff — is outside the number.
#[derive(Default)]
struct FirstEventRecorder {
    start: Mutex<Option<Instant>>,
    landed: Mutex<Option<Duration>>,
}

impl FirstEventRecorder {
    fn arm(&self) {
        *self.start.lock().unwrap() = Some(Instant::now());
    }

    fn elapsed(&self) -> Option<Duration> {
        *self.landed.lock().unwrap()
    }
}

#[async_trait::async_trait]
impl ReplayRunner for FirstEventRecorder {
    async fn run(
        &self,
        session: &Session,
        instruction: &str,
    ) -> Result<(), harness_core::error::CoreError> {
        session
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::Text {
                    text: instruction.to_string(),
                },
                attachments: vec![],
            }))
            .await?;
        // Scoped so no guard is alive across the await below — a `MutexGuard` is not `Send`,
        // and the runner's future has to be.
        {
            let mut slot = self.landed.lock().unwrap();
            if slot.is_none() {
                *slot = self.start.lock().unwrap().map(|at| at.elapsed());
            }
        }
        session
            .append(EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: MessageId::new(),
                content: Content::Text {
                    text: format!("replayed: {instruction}"),
                },
                finish_reason: FinishReason::Stop,
                tool_calls: vec![],
            }))
            .await
            .map(|_| ())
    }
}

/// One user message through a handle, which is the write path 1010 is about. A free function
/// rather than a method: `Session` belongs to `harness-core`, and this test must not be able to
/// relax what the engine's handle does.
async fn append_user(session: &Session, text: &str) -> harness_core::error::Result<()> {
    session
        .append(EventPayload::UserMessage(UserMessagePayload {
            message_id: MessageId::new(),
            content: Content::Text {
                text: text.to_string(),
            },
            attachments: vec![],
        }))
        .await
        .map(|_| ())
}
