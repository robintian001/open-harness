//! Workflow DAG + goal state machine (§14, §17.3, M4 PR-6).

use std::sync::Arc;

use async_trait::async_trait;
use harness_core::event::payload::{EventPayload, GoalStatus, PhaseStatus};
use harness_core::ids::WorkflowId;
use harness_core::persist::InMemoryPersistence;
use harness_core::session::manager::SessionManager;
use harness_orchestration::goal::{can_transition, GoalStore, GoalTracker};
use harness_orchestration::workflow::{Phase, PhaseKind, PhaseRunner, Workflow, WorkflowSpec};
use tokio::sync::Mutex;

async fn session() -> Arc<harness_core::session::Session> {
    SessionManager::new(Arc::new(InMemoryPersistence::new()))
        .create()
        .await
        .unwrap()
}

/// Records `phase/unit` for each executed unit, so we can assert on ordering.
struct Recorder {
    log: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl PhaseRunner for Recorder {
    async fn run_unit(&self, phase: &str, unit: &str) -> std::result::Result<(), String> {
        // Yield so concurrent (barrier) units actually interleave.
        tokio::task::yield_now().await;
        self.log.lock().await.push(format!("{phase}/{unit}"));
        Ok(())
    }
}

#[tokio::test]
async fn linear_dag_runs_in_order_with_start_end_events() {
    let sess = session().await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("A", PhaseKind::Pipeline).with_units(["a1"]));
    spec.phase(Phase::new("B", PhaseKind::Pipeline).with_units(["b1"]));
    spec.phase(Phase::new("C", PhaseKind::Pipeline).with_units(["c1"]));
    spec.edge("A", "B");
    spec.edge("B", "C");

    let wf = Workflow::new(WorkflowId::new(), spec);
    let completed = wf
        .run(&sess, Arc::new(Recorder { log: log.clone() }))
        .await
        .unwrap();
    assert_eq!(completed, vec!["A".to_string(), "B".into(), "C".into()]);
    assert_eq!(&*log.lock().await, &["A/a1", "B/b1", "C/c1"]);

    let events = sess.read_all().await.unwrap();
    let seq: Vec<(String, PhaseStatus)> = events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::WorkflowPhase(p) => Some((p.phase.clone(), p.status)),
            _ => None,
        })
        .collect();
    use PhaseStatus::*;
    assert_eq!(
        seq,
        vec![
            ("A".into(), Start),
            ("A".into(), End),
            ("B".into(), Start),
            ("B".into(), End),
            ("C".into(), Start),
            ("C".into(), End),
        ]
    );
}

#[tokio::test]
async fn barrier_converges_prerequisites_before_successor() {
    let sess = session().await;
    let log = Arc::new(Mutex::new(Vec::new()));
    // fan-out: P1 and P2 are independent; P3 depends on both.
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("P1", PhaseKind::Barrier).with_units(["p1a", "p1b"]));
    spec.phase(Phase::new("P2", PhaseKind::Barrier).with_units(["p2a"]));
    spec.phase(Phase::new("P3", PhaseKind::Pipeline).with_units(["p3"]));
    spec.edge("P1", "P3");
    spec.edge("P2", "P3");

    let wf = Workflow::new(WorkflowId::new(), spec);
    wf.run(&sess, Arc::new(Recorder { log: log.clone() }))
        .await
        .unwrap();

    // P3's unit runs only after every P1 / P2 unit (DAG barrier).
    let order = log.lock().await;
    let idx = |needle: &str| order.iter().position(|x| x == needle).unwrap();
    assert!(idx("P3/p3") > idx("P1/p1a"));
    assert!(idx("P3/p3") > idx("P1/p1b"));
    assert!(idx("P3/p3") > idx("P2/p2a"));
    drop(order);

    // On the log, P3 start follows both P1 and P2 end.
    let events = sess.read_all().await.unwrap();
    let last_end_of = |name: &str| -> i64 {
        events
            .iter()
            .position(|e| {
                matches!(&e.payload, EventPayload::WorkflowPhase(p) if p.phase == name && p.status == PhaseStatus::End)
            })
            .map(|i| i as i64)
            .unwrap_or(-1)
    };
    let p3_start = events
        .iter()
        .position(|e| {
            matches!(&e.payload, EventPayload::WorkflowPhase(p) if p.phase == "P3" && p.status == PhaseStatus::Start)
        })
        .unwrap() as i64;
    assert!(p3_start > last_end_of("P1"));
    assert!(p3_start > last_end_of("P2"));
}

#[tokio::test]
async fn cyclic_graph_is_rejected() {
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("X", PhaseKind::Pipeline));
    spec.phase(Phase::new("Y", PhaseKind::Pipeline));
    spec.edge("X", "Y");
    spec.edge("Y", "X");
    assert!(spec.waves().is_err());
}

#[tokio::test]
async fn goal_transitions_emit_events_and_survive_recovery() {
    let sess = session();
    let sess = sess.await;
    let tracker = GoalTracker::new(sess.clone());

    let (id, _) = tracker.create("ship M4").await.unwrap();
    assert_eq!(tracker.status(id).await, Some(GoalStatus::Active));

    tracker
        .transit(id, GoalStatus::Blocked, Some("awaiting approval".into()))
        .await
        .unwrap();
    assert_eq!(tracker.status(id).await, Some(GoalStatus::Blocked));
    tracker.transit(id, GoalStatus::Active, None).await.unwrap();

    // goal/state@1 recorded for create + both transitions.
    let events = sess.read_all().await.unwrap();
    let states = events
        .iter()
        .filter(|e| matches!(&e.payload, EventPayload::GoalState(_)))
        .count();
    assert_eq!(states, 3, "{states}");

    // Re-open from the log: the goal is still active (§15 recovery).
    let restored = GoalTracker::recover(sess.clone()).await.unwrap();
    assert_eq!(restored.status(id).await, Some(GoalStatus::Active));

    // And a rebuild directly off events agrees.
    let store = GoalStore::rebuild(&events);
    assert_eq!(store.status(id), Some(GoalStatus::Active));
}

#[test]
fn goal_state_machine_edges() {
    assert!(can_transition(GoalStatus::Active, GoalStatus::Blocked));
    assert!(can_transition(GoalStatus::Active, GoalStatus::Done));
    assert!(can_transition(GoalStatus::Blocked, GoalStatus::Active));
    assert!(!can_transition(GoalStatus::Blocked, GoalStatus::Done));
    assert!(!can_transition(GoalStatus::Done, GoalStatus::Active));
    assert!(!can_transition(GoalStatus::Dropped, GoalStatus::Active));
}
