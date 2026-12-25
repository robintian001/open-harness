//! Team + Intent/Task end-to-end (§14, M4 PR-5): every state change the
//! orchestrator makes is recorded as a typed session event on the bound session.

use std::sync::Arc;

use harness_core::event::payload::{EventPayload, IntentSource, TaskStatus};
use harness_core::ids::{ActorId, AgentId, IntentVersion, ScopeId};
use harness_core::persist::InMemoryPersistence;
use harness_core::session::manager::SessionManager;
use harness_orchestration::{OrchestrationError, Orchestrator, WorkItem};

async fn orchestrator() -> Orchestrator {
    let manager = SessionManager::new(Arc::new(InMemoryPersistence::new()));
    let session = manager.create().await.unwrap();
    Orchestrator::new(session, AgentId::new(), ScopeId::default_local())
}

/// All event kinds currently recorded on the orchestrator's session.
async fn kinds(orch: &Orchestrator) -> Vec<String> {
    orch.session()
        .read_all()
        .await
        .unwrap()
        .iter()
        .map(|e| e.payload.kind().to_string())
        .collect()
}

fn item(title: &str) -> WorkItem {
    WorkItem {
        task: harness_orchestration::Task {
            id: harness_core::ids::TaskId::new(),
            title: title.into(),
            status: TaskStatus::Pending,
            assignee: None,
            session_id: None,
            intent_id: None,
        },
        brief: format!("handle: {title}"),
    }
}

#[tokio::test]
async fn team_assign_records_event_and_queues_inbox() {
    let orch = orchestrator().await;
    let member = AgentId::new();
    orch.register_member(member, "reviewer").await;
    assert!(orch.members().await.iter().any(|m| m.id == member));

    let payload = orch
        .assign(member, "reviewer", None, item("review PR"))
        .await
        .unwrap();
    assert_eq!(payload.member_id, member);
    assert_eq!(payload.role, "reviewer");

    // The team/assign@1 event landed on the session log.
    assert!(kinds(&orch).await.contains(&"team/assign@1".to_string()));

    // And the work item is waiting in the member's inbox.
    let got = orch.poll(member).await.expect("queued item");
    assert_eq!(got.task.title, "review PR");
}

#[tokio::test]
async fn intent_versions_supersede_and_emit() {
    let orch = orchestrator().await;
    let (id, v1) = orch.create_intent("do X", IntentSource::UserEdit).await;
    assert_eq!(v1.version.get(), 1);

    let v2 = orch
        .revise_intent(id, "do X then Y", IntentSource::ApprovalReject)
        .await
        .unwrap();
    assert_eq!(v2.version.get(), 2);
    assert_eq!(v2.supersedes, Some(IntentVersion::new(1)));

    // Two intent/version@1 events recorded.
    let kinds = kinds(&orch).await;
    assert_eq!(
        kinds.iter().filter(|k| *k == "intent/version@1").count(),
        2,
        "{kinds:?}"
    );

    // v1 is immutable in the store projection.
    let intent = orch.intent(id).await.unwrap();
    assert_eq!(intent.revisions[0].statement, "do X");
    assert_eq!(intent.revisions.len(), 2);
}

#[tokio::test]
async fn task_lifecycle_records_each_transition() {
    let orch = orchestrator().await;
    let actor = ActorId::new();
    let id = orch.create_task("ship", None).await;

    orch.transit_task(id, TaskStatus::Running, None, actor)
        .await
        .unwrap();
    orch.transit_task(
        id,
        TaskStatus::WaitingApproval,
        Some("needs ok".into()),
        actor,
    )
    .await
    .unwrap();
    orch.transit_task(id, TaskStatus::Done, Some("ok".into()), actor)
        .await
        .unwrap();

    let events = orch.session().read_all().await.unwrap();
    let transitions: Vec<(TaskStatus, TaskStatus)> = events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::TaskState(p) => Some((p.from, p.to)),
            _ => None,
        })
        .collect();
    assert_eq!(
        transitions,
        vec![
            (TaskStatus::Pending, TaskStatus::Running),
            (TaskStatus::Running, TaskStatus::WaitingApproval),
            (TaskStatus::WaitingApproval, TaskStatus::Done),
        ]
    );
    assert_eq!(orch.task(id).await.unwrap().status, TaskStatus::Done);
}

#[tokio::test]
async fn terminal_task_rejects_further_transits() {
    let orch = orchestrator().await;
    let actor = ActorId::new();
    let id = orch.create_task("done already", None).await;
    orch.transit_task(id, TaskStatus::Dropped, None, actor)
        .await
        .unwrap();
    // A dropped task is terminal — no event is written for the refused move.
    let before = kinds(&orch).await;
    let err = orch
        .transit_task(id, TaskStatus::Running, None, actor)
        .await
        .unwrap_err();
    assert!(
        matches!(err, OrchestrationError::InvalidTransition(_)),
        "{err}"
    );
    assert_eq!(kinds(&orch).await, before);
}
