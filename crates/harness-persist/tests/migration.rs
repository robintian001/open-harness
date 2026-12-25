//! Upgrading a database written before M6 PR-3 (§5.4, §15.2, §17.1) and importing a
//! payload log written before the current envelope (§17.4).
//!
//! The schema change is additive — `event_id` / `intent_id` / `intent_version`
//! columns plus the `checkpoints` table — but additive changes fail in the quiet
//! direction: an upgrade that loses the identity of rows already in the log makes
//! every `parent_event_id` and §14.3 `at_event_id` anchor meaningless, and an
//! upgrade that *invents* ids on every run makes them worthless. These tests run
//! the real `migrate` path against a file built from the migration list a
//! pre-PR-3 binary left behind, so the backfill is pinned to being deterministic,
//! scoped to rows that genuinely have no identity, and re-entrant.

use std::collections::HashMap;
use std::path::Path;

use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::Row;

use harness_core::checkpoint::{Checkpoint, CheckpointStatus, CheckpointStore};
use harness_core::event::frame::encode_json;
use harness_core::event::payload::{
    AssistantMessagePayload, Content, EndSeedPayload, EndSeedReason, EventPayload, FinishReason,
    SeedRef, TurnCause, TurnStartPayload, UserMessagePayload,
};
use harness_core::event::{EventBuilder, SessionEvent};
use harness_core::ids::{
    ActorId, AgentId, BranchId, EventId, IntentId, IntentVersion, MessageId, ScopeId, SessionId,
    TaskId, TurnId,
};
use harness_core::persist::{EventDraft, SessionPersistence};
use harness_core::session::{events_to_history, is_end_seed};
use harness_persist::schema::{
    backfill_event_ids, migrate, MIGRATIONS, POST_MIGRATIONS, SCHEMA_VERSION,
};
use harness_persist::{
    encode_all, import_jsonl_bytes, import_jsonl_file, now_ms, InMemoryPersistence, SqliteOptions,
    SqlitePersistence,
};

/// The steps a pre-PR-3 database has applied: everything before the migration that
/// adds `events.event_id`. Read off [`POST_MIGRATIONS`] so the fixture cannot drift
/// away from the hook it is meant to trigger.
fn legacy_steps() -> usize {
    POST_MIGRATIONS[0].0 as usize - 1
}

fn statements(script: &str) -> Vec<String> {
    script
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// A pool carrying exactly the schema an older binary would have left on disk.
async fn legacy_pool(path: &Path) -> SqlitePool {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();
    // `schema_version` is created by `migrate` itself; writing it by hand is what
    // lets the fixture claim to be a database already upgraded to the last version
    // before the envelope columns existed.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS schema_version(\
           version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (idx, script) in MIGRATIONS.iter().enumerate().take(legacy_steps()) {
        let mut tx = pool.begin().await.unwrap();
        for stmt in statements(script) {
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        sqlx::query("INSERT INTO schema_version(version, applied_at) VALUES (?, ?)")
            .bind(idx as i64 + 1)
            .bind(now_ms())
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let applied: i64 = sqlx::query("SELECT COALESCE(MAX(version), 0) AS v FROM schema_version")
        .fetch_one(&pool)
        .await
        .unwrap()
        .try_get::<i64, _>("v")
        .unwrap();
    assert_eq!(
        applied as usize,
        legacy_steps(),
        "the fixture must stop exactly before the envelope migration"
    );
    pool
}

/// Write one row the way the old binary did: only the v1 columns, so `event_id`
/// lands as `NULL` and the backfill has something honest to do.
async fn insert_legacy(
    pool: &SqlitePool,
    session: SessionId,
    seq: i64,
    branch: &str,
    parent: Option<EventId>,
    task: Option<TaskId>,
    payload: &EventPayload,
) {
    // `{"kind": ..., "data": ...}` split the way the writer splits it, so the row is
    // byte-identical to what a pre-PR-3 binary stored.
    let v = serde_json::to_value(payload).unwrap();
    let kind = v["kind"].as_str().unwrap().to_string();
    let data = serde_json::to_string(&v["data"]).unwrap();
    sqlx::query(
        "INSERT INTO events(session_id, seq, ts, kind, payload, branch, parent_event_id, task_id, scope)\
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(session.to_string())
    .bind(seq)
    .bind(now_ms())
    .bind(kind)
    .bind(data)
    .bind(branch)
    .bind(parent.map(|id| id.to_string()))
    .bind(task.map(|id| id.to_string()))
    .bind(ScopeId::default_local().as_str())
    .execute(pool)
    .await
    .unwrap();
}

fn user(text: &str) -> EventPayload {
    EventPayload::UserMessage(UserMessagePayload {
        message_id: MessageId::new(),
        content: Content::text(text),
        attachments: Vec::new(),
    })
}

fn turn_start() -> EventPayload {
    EventPayload::TurnStart(TurnStartPayload {
        turn_id: TurnId::new(),
        agent_id: AgentId::new(),
        cause: TurnCause::UserInput,
        input: None,
    })
}

fn assistant(text: &str) -> EventPayload {
    EventPayload::AssistantMessage(AssistantMessagePayload {
        message_id: MessageId::new(),
        content: Content::text(text),
        finish_reason: FinishReason::Stop,
        tool_calls: Vec::new(),
    })
}

/// `seq -> event_id`, for asserting a pass over the table rewrote nothing.
async fn ids(pool: &SqlitePool) -> HashMap<i64, Option<String>> {
    let rows = sqlx::query("SELECT seq, event_id FROM events ORDER BY seq")
        .fetch_all(pool)
        .await
        .unwrap();
    rows.iter()
        .map(|r| {
            (
                r.try_get::<i64, _>("seq").unwrap(),
                r.try_get::<Option<String>, _>("event_id").unwrap(),
            )
        })
        .collect()
}

/// A v5 database comes forward intact: rows written without an identity get one that
/// resolves, the branches and parents already stored still read back, and the log
/// keeps accepting dense writes afterwards (§17.1, §5.4).
#[tokio::test]
async fn a_pre_envelope_database_upgrades_and_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let sid = SessionId::new();
    let branch = BranchId::new("side");
    let task = TaskId::new();
    let scope = ScopeId::default_local();

    let legacy = legacy_pool(&path).await;
    let p1 = EventId::new();
    insert_legacy(&legacy, sid, 1, "main", None, None, &user("go")).await;
    insert_legacy(
        &legacy,
        sid,
        2,
        branch.as_str(),
        Some(p1),
        Some(task),
        &turn_start(),
    )
    .await;
    insert_legacy(
        &legacy,
        sid,
        3,
        branch.as_str(),
        Some(p1),
        None,
        &assistant("ok"),
    )
    .await;
    legacy.close().await;

    let store = SqlitePersistence::open(&path).await.unwrap();
    let applied: i64 = sqlx::query("SELECT COUNT(*) AS c FROM schema_version")
        .fetch_one(store.pool())
        .await
        .unwrap()
        .try_get::<i64, _>("c")
        .unwrap();
    assert_eq!(
        applied as u32, SCHEMA_VERSION,
        "every step is recorded once"
    );

    let back = store.read(sid, 0, None).await.unwrap();
    assert_eq!(back.len(), 3);
    for ev in &back {
        assert_eq!(
            ev.event_id,
            Some(EventId::derive_for(sid, ev.seq)),
            "a legacy row is given the id its own address implies"
        );
        assert_eq!(
            store
                .resolve_event(sid, ev.event_id.unwrap())
                .await
                .unwrap(),
            Some(ev.seq),
            "the backfilled identity is resolvable, which is the point of it"
        );
    }
    assert_eq!(back[0].branch.as_str(), "main");
    assert_eq!(
        back[1].branch.as_str(),
        "side",
        "an upgrade must not flatten the branches already on disk"
    );
    assert_eq!(back[1].parent_event_id, Some(p1));
    assert_eq!(back[1].task_id, Some(task));
    assert_eq!(
        back[0].intent_version, None,
        "the old schema had nowhere to put intent, so nothing is invented"
    );

    // Live writes after the upgrade mint fresh identities rather than reusing the
    // derived form, so a renumbered imported log cannot collide (§17.1).
    let fresh = store
        .append(sid, &scope, assistant("after"), &EventDraft::default())
        .await
        .unwrap();
    assert_eq!(fresh.seq, 4, "the upgrade does not disturb seq allocation");
    assert_ne!(fresh.event_id, Some(EventId::derive_for(sid, 4)));

    let intent = IntentId::new();
    store
        .append(
            sid,
            &scope,
            user("next"),
            &EventDraft {
                parent: fresh.event_id,
                task_id: Some(task),
                intent: Some((intent, IntentVersion::new(3))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let back = store.read(sid, 0, None).await.unwrap();
    assert_eq!(back.len(), 5);
    assert_eq!(
        back[4].intent_version,
        Some((intent, IntentVersion::new(3))),
        "the column the old schema lacked now carries the envelope field"
    );
    assert_eq!(back[4].task_id, Some(task));
    assert_eq!(back[4].parent_event_id, fresh.event_id);

    // V3 landed with it: §14.3's armed checkpoints have a table to live in.
    let cp = Checkpoint::armed(sid, fresh.event_id.unwrap(), ActorId::new());
    store.arm(&cp).await.unwrap();
    assert_eq!(
        store.get(cp.id).await.unwrap().unwrap().status,
        CheckpointStatus::Armed
    );
    assert_eq!(store.list_armed(Some(sid)).await.unwrap().len(), 1);
}

/// Running `migrate` twice changes nothing — the property §15.2 relies on, since
/// every restart calls it on a database that is already current.
#[tokio::test]
async fn re_running_migrate_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("twice.db");
    let sid = SessionId::new();
    let scope = ScopeId::default_local();

    let legacy = legacy_pool(&path).await;
    for (seq, payload) in [(1, user("a")), (2, turn_start()), (3, assistant("b"))] {
        insert_legacy(&legacy, sid, seq, "main", None, None, &payload).await;
    }
    legacy.close().await;

    let store = SqlitePersistence::open(&path).await.unwrap();
    store
        .append(sid, &scope, assistant("c"), &EventDraft::default())
        .await
        .unwrap();
    let cp = Checkpoint::armed(sid, EventId::new(), ActorId::new());
    store.arm(&cp).await.unwrap();

    let before = ids(store.pool()).await;
    assert_eq!(migrate(store.pool()).await.unwrap(), SCHEMA_VERSION);
    assert_eq!(migrate(store.pool()).await.unwrap(), SCHEMA_VERSION);
    let after = ids(store.pool()).await;

    assert_eq!(before, after, "a second pass rewrites no identity");
    let rows: i64 = sqlx::query("SELECT COUNT(*) AS c FROM schema_version")
        .fetch_one(store.pool())
        .await
        .unwrap()
        .try_get::<i64, _>("c")
        .unwrap();
    assert_eq!(rows as u32, SCHEMA_VERSION, "no duplicate version rows");
    assert_eq!(
        store.get(cp.id).await.unwrap().unwrap().status,
        CheckpointStatus::Armed,
        "an upgrade must not drop the suspensions a restart is supposed to re-arm"
    );
    let back = store.read(sid, 0, None).await.unwrap();
    assert_eq!(
        back.iter().map(|e| e.seq).collect::<Vec<u64>>(),
        vec![1, 2, 3, 4],
        "the upgraded log is still dense and readable"
    );
}

/// The backfill is scoped to rows that have no identity: an already-addressable
/// event never has its id replaced, which is what keeps existing
/// `parent_event_id` links valid when a partial dump is restored (§15.2).
#[tokio::test]
async fn the_backfill_only_touches_rows_without_an_identity() {
    let store = SqlitePersistence::connect(SqliteOptions::in_memory())
        .await
        .unwrap();
    let sid = SessionId::new();
    let scope = ScopeId::default_local();

    let kept = store
        .append(sid, &scope, user("written by me"), &EventDraft::default())
        .await
        .unwrap();
    let child = store
        .append(
            sid,
            &scope,
            assistant("child"),
            &EventDraft::with_parent(kept.event_id.unwrap()),
        )
        .await
        .unwrap();

    // A row restored from a pre-§17.1 dump into an already-migrated database: the
    // columns exist, the identity does not — and an empty string counts the same way.
    insert_legacy(store.pool(), sid, 9, "main", None, None, &user("restored")).await;
    sqlx::query("UPDATE events SET event_id = '' WHERE seq = 9")
        .execute(store.pool())
        .await
        .unwrap();

    backfill_event_ids(store.pool()).await.unwrap();

    let by_seq: HashMap<u64, SessionEvent> = store
        .read(sid, 0, None)
        .await
        .unwrap()
        .into_iter()
        .map(|e| (e.seq, e))
        .collect();
    assert_eq!(
        by_seq[&1].event_id, kept.event_id,
        "an event that already has an identity keeps it"
    );
    assert_eq!(
        by_seq[&2].parent_event_id,
        Some(kept.event_id.unwrap()),
        "and the links pointing at it stay true"
    );
    assert_eq!(
        by_seq[&9].event_id,
        Some(EventId::derive_for(sid, 9)),
        "an empty string counts as no identity"
    );

    // Re-entrant: the pass that finds nothing to do leaves the table alone.
    let before = ids(store.pool()).await;
    backfill_event_ids(store.pool()).await.unwrap();
    assert_eq!(before, ids(store.pool()).await);
    assert_eq!(child.seq, 2);
}

/// A restored row whose identity clashes with another is an error, not a silently
/// duplicated anchor — the unique index over `(session_id, event_id)` is the only
/// thing that keeps §14.3 / §34 lookups single-valued.
#[tokio::test]
async fn a_colliding_identity_is_reported_not_absorbed() {
    let store = SqlitePersistence::connect(SqliteOptions::in_memory())
        .await
        .unwrap();
    let sid = SessionId::new();
    let scope = ScopeId::default_local();
    store
        .append(sid, &scope, user("first"), &EventDraft::default())
        .await
        .unwrap();

    // Give the existing row the identity the backfill is about to hand to seq 9,
    // then leave seq 9 without one: the two cannot answer to the same id.
    let clash = EventId::derive_for(sid, 9);
    sqlx::query("UPDATE events SET event_id = ? WHERE seq = 1")
        .bind(clash.to_string())
        .execute(store.pool())
        .await
        .unwrap();
    insert_legacy(store.pool(), sid, 9, "main", None, None, &user("restored")).await;

    assert!(
        backfill_event_ids(store.pool()).await.is_err(),
        "two rows cannot answer to one event id"
    );
    assert_eq!(
        store.resolve_event(sid, clash).await.unwrap(),
        Some(1),
        "the row that owned the id is untouched"
    );
}

/// One frame of a pre-§17.1 export: no `@n` on the kind, no `branch`, no `scope`, no
/// `event_id`. Built as JSON because no current binary can construct this shape — a
/// `SessionEvent` only exists at the version its deserializer accepts, which is the
/// gap §17.4's chain is for.
fn v0_frame(seq: u64, sid: SessionId, kind: &str, data: serde_json::Value) -> Vec<u8> {
    let body = serde_json::json!({
        "seq": seq,
        "ts": 1_700_000_000_000i64 + seq as i64,
        "session_id": sid.as_uuid().to_string(),
        "kind": kind,
        "data": data,
    });
    encode_json(&serde_json::to_vec(&body).unwrap()).unwrap()
}

/// The acceptance condition for §17.4 stated as a test: an old log read into a new
/// database derives the same conversation as the same session written natively. The
/// chain has to be a real read path, not a helper only unit tests call.
#[tokio::test]
async fn a_v0_jsonl_import_lifts_every_frame_and_derives_the_same_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v0.jsonl");
    let sid = SessionId::new();
    let mut bytes = Vec::new();
    bytes.extend(v0_frame(
        1,
        sid,
        "user/message",
        serde_json::json!({
            "message_id": MessageId::new().as_uuid().to_string(),
            "content": { "type": "text", "text": "read README.md" },
        }),
    ));
    bytes.extend(v0_frame(
        2,
        sid,
        "turn/start",
        serde_json::json!({
            "turn_id": TurnId::new().as_uuid().to_string(),
            "agent_id": AgentId::new().as_uuid().to_string(),
            "cause": "user_input",
        }),
    ));
    bytes.extend(v0_frame(
        3,
        sid,
        "assistant/message",
        serde_json::json!({
            "message_id": MessageId::new().as_uuid().to_string(),
            "content": { "type": "text", "text": "hi" },
            "finish_reason": "stop",
        }),
    ));
    std::fs::write(&path, &bytes).unwrap();

    let store = SqlitePersistence::connect(SqliteOptions::in_memory())
        .await
        .unwrap();
    let report = import_jsonl_file(&store, sid, &path).await.unwrap();
    assert_eq!(report.imported, 3, "the whole v0 log reads in");
    assert_eq!(
        report.migrated, 3,
        "and every frame is reported as lifted, not smuggled into `imported`"
    );
    assert_eq!(report.sealed, 0);
    assert_eq!(report.dropped_bytes, 0, "the file was intact");

    let back = store.read(sid, 0, None).await.unwrap();
    assert_eq!(
        back.iter().map(|e| e.payload.kind()).collect::<Vec<_>>(),
        vec!["user/message@1", "turn/start@1", "assistant/message@1"],
        "the chain rewrites the tag; a bare kind never reaches a reader"
    );
    for ev in &back {
        assert_eq!(ev.branch.as_str(), "main", "@0 had no branch column");
        assert_eq!(ev.scope, ScopeId::default_local());
        assert!(
            ev.event_id.is_some(),
            "the store mints the identity a v0 frame never carried"
        );
    }

    // The same three facts written by this binary, in a store of its own.
    let scope = ScopeId::default_local();
    let native = SqlitePersistence::connect(SqliteOptions::in_memory())
        .await
        .unwrap();
    native.ensure_session(sid, scope.clone()).await.unwrap();
    native
        .append(sid, &scope, user("read README.md"), &EventDraft::default())
        .await
        .unwrap();
    native
        .append(sid, &scope, turn_start(), &EventDraft::default())
        .await
        .unwrap();
    native
        .append(sid, &scope, assistant("hi"), &EventDraft::default())
        .await
        .unwrap();

    let lifted = events_to_history(&store.read(sid, 0, None).await.unwrap());
    let current = events_to_history(&native.read(sid, 0, None).await.unwrap());
    assert_eq!(lifted.len(), 2, "user text and assistant text");
    assert_eq!(
        lifted, current,
        "a migrated log derives the same history as a native one"
    );

    // Replaying the same file again yields the same events: the steps are pure, so a
    // second import cannot drift (§19 replay stability).
    let again = SqlitePersistence::connect(SqliteOptions::in_memory())
        .await
        .unwrap();
    let report2 = import_jsonl_file(&again, sid, &path).await.unwrap();
    assert_eq!(report2.migrated, 3);
    let shape = |ev: &SessionEvent| (ev.seq, ev.branch.as_str().to_string(), ev.payload.clone());
    assert_eq!(
        again
            .read(sid, 0, None)
            .await
            .unwrap()
            .iter()
            .map(shape)
            .collect::<Vec<_>>(),
        back.iter().map(shape).collect::<Vec<_>>()
    );
}

/// A v0 frame naming a kind this binary does not know is refused, not guessed: an
/// import that invented a payload would write facts the log never contained (§17.4
/// "迁移是纯函数重放").
#[tokio::test]
async fn an_unknown_v0_kind_is_refused_rather_than_invented() {
    let sid = SessionId::new();
    let bytes = v0_frame(
        1,
        sid,
        "quantum/state",
        serde_json::json!({ "whatever": true }),
    );
    let store = InMemoryPersistence::new();
    let err = import_jsonl_bytes(&store, sid, &bytes).await.unwrap_err();
    assert!(
        err.to_string().contains("unknown legacy kind"),
        "the refusal must say which half failed: {err}"
    );
    assert_eq!(store.read(sid, 0, None).await.unwrap().len(), 0);
}

/// §17.2 through the importer: the `exported` seal describes the *file* and is dropped,
/// the `closed` seed describes the session and survives — including its power to end the
/// derived history of the target, which is what makes re-importing a closed session
/// unable to resurrect it.
#[tokio::test]
async fn an_import_keeps_a_closed_seed_and_drops_the_export_seal() {
    let sid = SessionId::new();
    let scope = ScopeId::default_local();
    let seed = |last_seq: u64, reason: EndSeedReason| {
        EventPayload::SessionEndSeed(EndSeedPayload {
            seed_ref: SeedRef {
                last_seq,
                reason,
                context_hash: None,
            },
        })
    };
    let frame = |seq: u64, payload: EventPayload| {
        EventBuilder::new(seq, now_ms(), sid)
            .scope(scope.clone())
            .build(payload)
    };
    let frames = vec![
        frame(1, user("a")),
        frame(2, assistant("b")),
        frame(3, seed(2, EndSeedReason::Closed)),
        frame(4, assistant("after the boundary")),
        frame(5, seed(5, EndSeedReason::Exported)),
    ];
    let bytes = encode_all(&frames).unwrap();

    let store = InMemoryPersistence::new();
    let report = import_jsonl_bytes(&store, sid, &bytes).await.unwrap();
    assert_eq!(
        report.imported, 4,
        "three facts plus the session's own seed"
    );
    assert_eq!(report.sealed, 1, "the export trailer is counted apart");
    assert_eq!(
        report.migrated, 0,
        "a current-version file needs no lifting"
    );

    let back = store.read(sid, 0, None).await.unwrap();
    assert_eq!(back.iter().filter(|e| is_end_seed(e)).count(), 1);
    assert_eq!(
        events_to_history(&back).len(),
        2,
        "the closed seed ends the history: what was appended after it stays durable but is not conversation"
    );
}
