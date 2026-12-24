//! §20 non-functional budget: projecting a 10 000-event session log.
//!
//! §5.4 made two different operations out of "derive":
//!
//!   * **cold** — no cached projection, so `derive_history` replays every event
//!     and writes the cache back;
//!   * **warm** — the cache is current, so the same call reads
//!     `session_projection` and folds only the events past `up_to_seq`.
//!
//! Measured on the reference machine, release build, 10 000 × ~170-byte messages
//! (bundled SQLite 3.54 via sqlx 0.9 / libsqlite3-sys 0.40): cold replay ≈ 218 ms,
//! warm derive ≈ 13–21 ms. §20's `< 100 ms` is therefore met by the path a live
//! process actually takes (warm), while the one-time cold replay stays above it —
//! recorded in `docs/consumer-integration.md` §9 as a known gap rather than papered
//! over with a moving threshold.
//!
//! The debug multipliers exist because an unoptimized build is ~2× slower here and
//! 10–30× slower on other workloads; these tests keep the code path covered, they
//! are not the latency gate. Run `cargo test --release -p harness-persist` for the
//! numbers that matter.

use std::sync::Arc;
use std::time::{Duration, Instant};

use harness_core::context::estimate_history_tokens;
use harness_core::event::payload::{
    AssistantMessagePayload, Content, EventPayload, FinishReason, UserMessagePayload,
};
use harness_core::event::{EventBuilder, SessionEvent};
use harness_core::ids::{MessageId, ScopeId, SessionId};
use harness_core::persist::SessionPersistence;
use harness_core::session::Session;
use harness_persist::SqlitePersistence;

/// §20: "1 万事件日志投影（derive） < 100 ms".
const EVENTS: u64 = 10_000;

fn budget(release_ms: u64) -> Duration {
    Duration::from_millis(if cfg!(debug_assertions) {
        release_ms * 8
    } else {
        release_ms
    })
}

fn event(seq: u64, sid: SessionId) -> SessionEvent {
    let body = format!("message {seq}: {}", "context ".repeat(12));
    let payload = if !seq.is_multiple_of(2) {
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
    EventBuilder::new(seq, 1_700_000_000_000 + seq as i64, sid).build(payload)
}

/// Bulk load straight through the pool. `append` would be one transaction per
/// event — seconds of setup that has nothing to do with what is timed here.
async fn seed(store: &SqlitePersistence, sid: SessionId) {
    store
        .ensure_session(sid, ScopeId::default_local())
        .await
        .unwrap();

    let mut tx = store.pool().begin().await.unwrap();
    for seq in 1..=EVENTS {
        let ev = event(seq, sid);
        let envelope = serde_json::to_value(&ev.payload).unwrap();
        let kind = envelope["kind"].as_str().unwrap().to_string();
        let payload = serde_json::to_string(&envelope["data"]).unwrap();
        sqlx::query(
            "INSERT INTO events(session_id, seq, ts, kind, payload, branch, parent_event_id, task_id, scope)
             VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, ?)",
        )
        .bind(sid.to_string())
        .bind(seq as i64)
        .bind(ev.ts)
        .bind(&kind)
        .bind(&payload)
        .bind("main")
        .bind("local/default")
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
}

async fn seeded(dir: &tempfile::TempDir) -> (SessionId, Arc<SqlitePersistence>) {
    let sid = SessionId::new();
    let store = Arc::new(
        SqlitePersistence::open(dir.path().join("sessions.db"))
            .await
            .unwrap(),
    );
    seed(&store, sid).await;
    (sid, store)
}

async fn open(store: Arc<SqlitePersistence>, sid: SessionId) -> Session {
    Session::open(store, sid, ScopeId::default_local())
        .await
        .unwrap()
}

/// One test, three measurements, so the timings never compete for a core.
#[tokio::test]
async fn derive_over_ten_thousand_events_meets_the_projection_budget() {
    let dir = tempfile::tempdir().unwrap();
    let (sid, store) = seeded(&dir).await;
    assert_eq!(store.latest_seq(sid).await.unwrap(), EVENTS);
    let session = open(store.clone(), sid).await;

    // 1) Cold: full replay, then the cache is filled as a side effect.
    let started = Instant::now();
    let cold = session.derive_history().await.unwrap();
    let cold_took = started.elapsed();
    assert_eq!(cold.len(), EVENTS as usize, "every event folds in");
    assert!(
        cold_took < budget(500),
        "cold replay of {EVENTS} events took {cold_took:?} (measured ≈236 ms in release)"
    );
    assert_eq!(
        store.projection(sid).await.unwrap().unwrap().up_to_seq,
        EVENTS,
        "the cold run leaves a current cache behind"
    );

    // 2) Warm, nothing new: the §20 path.
    let started = Instant::now();
    let warm = session.derive_history().await.unwrap();
    let warm_took = started.elapsed();
    assert_eq!(warm, cold, "a warm derive rebuilds the same history");
    assert!(
        warm_took < budget(100),
        "cached derive over {EVENTS} events took {warm_took:?} (§20 budget is 100 ms)"
    );

    // 3) Warm, one event appended: only the tail is replayed.
    session
        .append(EventPayload::UserMessage(UserMessagePayload {
            message_id: MessageId::new(),
            content: Content::Text {
                text: "the newest question".into(),
            },
            attachments: vec![],
        }))
        .await
        .unwrap();
    let started = Instant::now();
    let tail = session.derive_history().await.unwrap();
    let tail_took = started.elapsed();

    assert_eq!(tail.len(), EVENTS as usize + 1);
    assert_eq!(
        tail.last().and_then(|m| m.content.as_text()),
        Some("the newest question"),
        "the appended event folds in"
    );
    assert!(
        tail_took < budget(100),
        "incremental derive over one new event took {tail_took:?} (§20)"
    );

    eprintln!(
        "derive over {EVENTS} events: cold {cold_took:?}, warm {warm_took:?}, warm(+1) {tail_took:?}"
    );
}

/// The budget test above would also pass on a projection that silently rebuilt
/// from scratch, so the cache content is checked independently of any timing.
#[tokio::test]
async fn the_cached_projection_is_the_history_a_replay_would_produce() {
    let dir = tempfile::tempdir().unwrap();
    let (sid, store) = seeded(&dir).await;
    let session = open(store.clone(), sid).await;

    let cached = session.derive_history().await.unwrap();
    let replayed = session.rebuild_projection().await.unwrap();
    assert_eq!(
        cached, replayed,
        "cache and full replay agree event for event"
    );

    // A second process opening the same store reads the cache back, not a rebuild.
    let reopened = open(store.clone(), sid).await;
    assert_eq!(reopened.derive_history().await.unwrap(), cached);

    let projection = store.projection(sid).await.unwrap().unwrap();
    assert_eq!(projection.token_count, estimate_history_tokens(&cached));
    assert!(!projection.context_hash.is_empty());
}
