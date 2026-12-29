//! §17.1 event identity as a live channel, not a dead column.
//!
//! Before M6 PR-3 the envelope carried `parent_event_id` / `branch` / `task_id` /
//! `intent_version` with no producer on one side and no reader on the other: an
//! event had no id of its own to point at, and a non-`main` branch came back out of
//! SQLite as `main`. These tests pin the four fields going *in* and coming back *out*
//! of the reference backend, plus the identity-preserving import path (§34's
//! precondition).

use std::sync::Arc;

use harness_core::checkpoint::{Checkpoint, CheckpointStatus, CheckpointStore};
use harness_core::event::payload::{
    AssistantMessagePayload, Content, EventPayload, FinishReason, TurnCause, TurnStartPayload,
    UserMessagePayload,
};
use harness_core::event::{EventBuilder, SessionEvent};
use harness_core::ids::{
    ActorId, AgentId, BranchId, CheckpointId, EventId, IntentId, IntentVersion, MessageId, ScopeId,
    SessionId, TaskId, TurnId,
};
use harness_core::persist::{EventDraft, SessionPersistence};
use harness_core::session::Session;
use harness_persist::{InMemoryPersistence, SqlitePersistence};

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

fn user(text: &str) -> EventPayload {
    EventPayload::UserMessage(UserMessagePayload {
        message_id: MessageId::new(),
        content: Content::text(text),
        attachments: Vec::new(),
    })
}

async fn sqlite() -> Arc<SqlitePersistence> {
    let dir = tempfile::tempdir().unwrap();
    // Keep the tempdir alive for the whole test by leaking it into the path: the
    // file only has to survive this process.
    let path = dir.path().join("sessions.db");
    let store = SqlitePersistence::open(&path).await.unwrap();
    std::mem::forget(dir);
    Arc::new(store)
}

/// §P0-2: the SQLite `ping` override runs a `SELECT 1` against the pool, so `/readyz`
/// reflects a genuinely reachable database rather than a fixed "ok".
#[tokio::test]
async fn sqlite_ping_proves_the_pool_is_reachable() {
    let store = sqlite().await;
    store
        .ping()
        .await
        .expect("a freshly opened SQLite pool answers ping");
}

/// Every appended event is addressable, ids never repeat, and `resolve_event` turns
/// an id back into the seq the DAG needs (§14.3 `at_event_id`, §15.3 replay anchors).
#[tokio::test]
async fn event_ids_are_unique_and_resolve_to_their_seq() {
    let store = sqlite().await;
    let sid = SessionId::new();
    let scope = ScopeId::default_local();

    let mut ids = Vec::new();
    let mut parent = None;
    for i in 0..5u64 {
        let payload = if i % 2 == 0 {
            turn_start()
        } else {
            assistant("x")
        };
        let ev = store
            .append(
                sid,
                &scope,
                payload,
                &EventDraft {
                    parent,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let id = ev.event_id.expect("the backend mints an identity");
        assert_eq!(ev.seq, i + 1, "parenting must not disturb the dense seq");
        ids.push(id);
        parent = Some(id);
    }

    let distinct: std::collections::HashSet<EventId> = ids.iter().copied().collect();
    assert_eq!(distinct.len(), ids.len(), "ids are unique per event");

    for (idx, id) in ids.iter().enumerate() {
        assert_eq!(
            store.resolve_event(sid, *id).await.unwrap(),
            Some(idx as u64 + 1),
            "an id resolves back to the row that carries it"
        );
    }
    assert_eq!(
        store.resolve_event(sid, EventId::new()).await.unwrap(),
        None,
        "an unknown id is not an error, it is absent (§17.1)"
    );
    // Ids are session-scoped: the same id cannot answer for another session.
    let other = SessionId::new();
    assert_eq!(store.resolve_event(other, ids[0]).await.unwrap(), None);
}

/// `branch` used to be written and never read back, so every non-`main` event came
/// home as `main`. The whole envelope now round-trips (§17.1).
#[tokio::test]
async fn parent_branch_task_and_intent_survive_the_round_trip() {
    let store = sqlite().await;
    let sid = SessionId::new();
    let scope = ScopeId::default_local();
    let parent = EventId::new();
    let task = TaskId::new();
    let intent = IntentId::new();
    let version = IntentVersion::new(3);

    let written = store
        .append(
            sid,
            &scope,
            turn_start(),
            &EventDraft {
                parent: Some(parent),
                branch: Some(BranchId::new("experiment")),
                task_id: Some(task),
                intent: Some((intent, version)),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let back = store.read(sid, 0, None).await.unwrap();
    assert_eq!(back.len(), 1);
    let ev = &back[0];
    assert_eq!(ev.parent_event_id, Some(parent));
    assert_eq!(
        ev.branch.as_str(),
        "experiment",
        "a branch must stay a branch"
    );
    assert_eq!(ev.task_id, Some(task));
    assert_eq!(ev.intent_version, Some((intent, version)));
    assert_eq!(ev.event_id, written.event_id);
    assert_eq!(ev.payload, written.payload);
    // The draft's own id is honoured when it names one, so an import can keep the
    // identity its children refer to.
    let named = EventId::new();
    let kept = store
        .append(
            sid,
            &scope,
            assistant("hi"),
            &EventDraft {
                event_id: Some(named),
                parent: written.event_id,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(kept.event_id, Some(named));
    assert_eq!(
        kept.branch.as_str(),
        "main",
        "an unnamed branch is still main"
    );
    assert_eq!(
        store
            .read(sid, 0, None)
            .await
            .unwrap()
            .into_iter()
            .map(|e| (e.event_id, e.parent_event_id, e.branch.as_str().to_string()))
            .collect::<Vec<_>>(),
        vec![
            (written.event_id, Some(parent), "experiment".to_string()),
            (Some(named), written.event_id, "main".to_string()),
        ]
    );
}

/// A session driven through the public `Session` API has ids on every event, and the
/// two reference backends agree on the envelope they produce for the same draft.
#[tokio::test]
async fn both_backends_carry_the_same_envelope() {
    let task = TaskId::new();
    let intent = (IntentId::new(), IntentVersion::new(1));
    let mut built = Vec::new();
    let backends: Vec<(&str, Arc<dyn SessionPersistence>)> = vec![
        ("memory", Arc::new(InMemoryPersistence::new())),
        ("sqlite", sqlite().await),
    ];
    for (label, store) in backends {
        let sid = SessionId::new();
        let session = Session::open(store.clone(), sid, ScopeId::default_local())
            .await
            .unwrap();
        session.set_attribution(Some(task), Some(intent));
        let first = session.append(user("go")).await.unwrap();
        let second = session
            .append_draft(
                turn_start(),
                &EventDraft {
                    parent: first.event_id,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // `append` is the thin shell over `append_draft`, so the plain path is
        // attributed from the session slot too (§32).
        let third = session.append(assistant("done")).await.unwrap();
        for ev in [&first, &second, &third] {
            assert_eq!(ev.task_id, Some(task), "{label} lost the task");
            assert_eq!(ev.intent_version, Some(intent), "{label} lost the intent");
            assert!(ev.event_id.is_some(), "{label} minted no identity");
        }
        assert_eq!(second.parent_event_id, first.event_id);
        assert_eq!(third.parent_event_id, None, "no draft, no parent");
        let back = session.read_all().await.unwrap();
        assert_eq!(back.len(), 3, "{label}");
        assert_eq!(back[0].task_id, Some(task), "{label} read back no task");
        assert_eq!(
            back[0].intent_version,
            Some(intent),
            "{label} read back no intent"
        );
        built.push(
            back.iter()
                .map(|e| (e.seq, e.payload.kind(), e.task_id == Some(task)))
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(built[0], built[1], "the two backends disagree");
}

/// Import must not renumber identities: seq may change (a non-dense source is
/// renumbered by design), but the ids a child points at have to stay put, or the
/// exported log stops being a DAG when it is read back (§17.1, §34).
#[tokio::test]
async fn jsonl_import_keeps_event_identity_and_envelope() {
    let source = sqlite().await;
    let from = SessionId::new();
    let scope = ScopeId::default_local();
    let task = TaskId::new();
    let intent = (IntentId::new(), IntentVersion::new(2));
    let branch = BranchId::new("side");

    let a = source
        .append(
            from,
            &scope,
            user("first"),
            &EventDraft {
                branch: Some(branch.clone()),
                task_id: Some(task),
                intent: Some(intent),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let b = source
        .append(
            from,
            &scope,
            turn_start(),
            &EventDraft {
                parent: a.event_id,
                branch: Some(branch.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let c = source
        .append(
            from,
            &scope,
            assistant("second"),
            &EventDraft {
                parent: b.event_id,
                branch: Some(branch),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let bytes = source.export_jsonl(from).await.unwrap();
    let (mut events, dropped) = harness_persist::decode_repair(&bytes).unwrap();
    assert_eq!(dropped, 0);
    assert_eq!(events.len(), 3);
    // Drop the middle row: the remaining source seqs are 1 and 3, so the importer
    // has to renumber while keeping both parents resolvable.
    events.remove(1);
    let c_before = c.clone();

    let target: Arc<dyn SessionPersistence> = Arc::new(InMemoryPersistence::new());
    let to = SessionId::new();
    let imported = harness_persist::import_events(target.as_ref(), to, &events)
        .await
        .unwrap();
    assert_eq!(imported, 2);

    let back = target.read(to, 0, None).await.unwrap();
    assert_eq!(
        back.iter().map(|e| e.seq).collect::<Vec<u64>>(),
        vec![1, 2],
        "seq is assigned by the target"
    );
    assert_eq!(
        back[0].event_id, a.event_id,
        "an imported event keeps the id its children name"
    );
    // The dropped middle row leaves a parent that names an id this log does not
    // contain. Importing keeps it as written: silently re-parenting onto the
    // previous row would invent a causal edge the source never had (§17.1).
    assert_eq!(back[1].parent_event_id, b.event_id);
    assert_eq!(
        target.resolve_event(to, b.event_id.unwrap()).await.unwrap(),
        None,
        "the truncated anchor stays unresolvable rather than being rewritten"
    );
    assert_eq!(
        target.resolve_event(to, a.event_id.unwrap()).await.unwrap(),
        Some(1)
    );
    assert_eq!(
        back[0].branch.as_str(),
        "side",
        "import used to flatten every branch to main"
    );
    assert_eq!(back[0].task_id, Some(task));
    assert_eq!(back[0].intent_version, Some(intent));
    assert_eq!(back[1].branch.as_str(), "side");
    // The untouched third event still points at an id that exists in its own log.
    assert_eq!(c_before.parent_event_id, b.event_id);
}

/// §14.3's `Checkpoints` table: armed anchors have to outlive the process, and the
/// status machine is the only thing `checkpoint/release` reports on.
#[tokio::test]
async fn armed_checkpoints_are_durable_and_status_transitions_are_bounded() {
    let store = sqlite().await;
    let sid = SessionId::new();
    let other = SessionId::new();
    let cp = Checkpoint::armed(sid, EventId::new(), ActorId::new());
    store.arm(&cp).await.unwrap();
    // Idempotent on id, so a retry of `checkpoint/set` cannot double-arm (§24.1).
    store.arm(&cp).await.unwrap();

    assert_eq!(store.get(cp.id).await.unwrap().as_ref(), Some(&cp));
    assert_eq!(
        store
            .list_armed(Some(sid))
            .await
            .unwrap()
            .iter()
            .map(|c| c.id)
            .collect::<Vec<CheckpointId>>(),
        vec![cp.id]
    );
    assert!(store.list_armed(Some(other)).await.unwrap().is_empty());

    store
        .set_checkpoint_status(cp.id, CheckpointStatus::Hit)
        .await
        .unwrap();
    assert_eq!(
        store.get(cp.id).await.unwrap().unwrap().status,
        CheckpointStatus::Hit
    );
    // A hit is no longer armed, so §15.2 step 5 will not re-park anything on it.
    assert!(store.list_armed(Some(sid)).await.unwrap().is_empty());

    let unknown = CheckpointId::new();
    assert!(store
        .set_checkpoint_status(unknown, CheckpointStatus::Released)
        .await
        .is_err());
    assert_eq!(store.get(unknown).await.unwrap(), None);

    let second = Checkpoint::armed(sid, EventId::new(), ActorId::new());
    store.arm(&second).await.unwrap();
    store.clear(second.id).await.unwrap();
    assert_eq!(
        store.get(second.id).await.unwrap().unwrap().status,
        CheckpointStatus::Cleared
    );
}

/// A pre-§17.1 line — no identity at all — still decodes, so an old export can be
/// imported into a store that now expects ids (which it mints on append).
#[tokio::test]
async fn an_idless_legacy_line_imports_with_a_fresh_identity() {
    let sid = SessionId::new();
    let legacy = EventBuilder::new(7, 1_700_000_000_000, sid)
        .scope(ScopeId::default_local())
        .build(turn_start());
    assert_eq!(legacy.event_id, None, "hand-built events have no id");

    let store: Arc<dyn SessionPersistence> = Arc::new(InMemoryPersistence::new());
    harness_persist::import_events(store.as_ref(), sid, std::slice::from_ref(&legacy))
        .await
        .unwrap();
    let back = store.read(sid, 0, None).await.unwrap();
    assert_eq!(back.len(), 1);
    assert_eq!(back[0].seq, 1, "the target assigns seq, not the file");
    assert!(
        back[0].event_id.is_some(),
        "and the store supplies an identity"
    );

    let bytes = harness_persist::encode_all(std::slice::from_ref(&legacy)).unwrap();
    let (decoded, dropped) = harness_persist::decode_repair(&bytes).unwrap();
    assert_eq!(dropped, 0);
    assert_eq!(decoded[0].event_id, None);
    let round: SessionEvent = decoded[0].clone();
    assert_eq!(round.payload, legacy.payload);
}
