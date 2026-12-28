//! §19 / §33 contract: **门禁依赖裁决** — a task whose upstream bar is not green does not
//! start, and a red gate feeds a regression back to the agent that owns it.
//!
//! The decision itself is `harness-core`'s (`GateLedger::require_can_start` is the only place
//! 1009 is worded); what this file pins is the orchestration half: where a bar is attached,
//! which transition it intercepts, what the task table and the event log look like when a
//! start is refused, and who gets the failure back.

use std::sync::Arc;

use harness_core::config::GateConfig;
use harness_core::error::CoreError;
use harness_core::event::payload::{
    EventPayload, GateVerdict, IntentSource, TaskStatePayload, TaskStatus,
};
use harness_core::gate::{GateKind, GateLevel, StubGateRunner, TestFailure, VerificationStatus};
use harness_core::ids::{ActorId, AgentId, ScopeId, TaskId};
use harness_core::persist::InMemoryPersistence;
use harness_core::session::manager::SessionManager;
use harness_core::session::Session;
use harness_orchestration::{OrchestrationError, Orchestrator};

/// A session with a fresh in-memory log, under the stock `[gate]` budgets.
async fn fresh() -> (Arc<InMemoryPersistence>, Arc<Session>) {
    with_gate(GateConfig::default()).await
}

async fn with_gate(cfg: GateConfig) -> (Arc<InMemoryPersistence>, Arc<Session>) {
    let store = Arc::new(InMemoryPersistence::new());
    let manager = SessionManager::new(store.clone()).with_gate(cfg);
    let session = manager.create().await.unwrap();
    (store, session)
}

fn orchestrator(session: Arc<Session>) -> Orchestrator {
    Orchestrator::new(session, AgentId::new(), ScopeId::default_local())
}

/// Two tasks under one intent: `upstream` must clear its bar before `downstream` starts.
async fn pair(orch: &Orchestrator) -> (TaskId, TaskId) {
    let (intent_id, _) = orch
        .create_intent("ship the gate", IntentSource::UserEdit)
        .await
        .unwrap();
    let upstream = orch.create_task("write it", Some(intent_id)).await;
    let downstream = orch.create_task("ship it", Some(intent_id)).await;
    (upstream, downstream)
}

/// Every `task/state@1` recorded so far.
async fn state_events(orch: &Orchestrator) -> Vec<TaskStatePayload> {
    orch.session()
        .read_all()
        .await
        .unwrap()
        .iter()
        .filter_map(|ev| match &ev.payload {
            EventPayload::TaskState(p) => Some(p.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_blocked_task_stays_pending_and_hears_one_sentence() {
    let (_store, session) = fresh().await;
    let orch = orchestrator(session);
    let (upstream, downstream) = pair(&orch).await;
    orch.require_gate(downstream, upstream, GateLevel::L1)
        .await
        .unwrap();

    let err = orch
        .transit_task(downstream, TaskStatus::Running, None, ActorId::new())
        .await
        .expect_err("the upstream L1 has never run, so the start must be refused");
    let OrchestrationError::Core(CoreError::TaskGateUnmet(msg)) = err else {
        panic!("expected the gate's own error, got {err:?}");
    };
    assert!(msg.contains(&upstream.to_string()), "{msg}");
    assert!(msg.contains("must pass gate"), "{msg}");
    assert!(
        msg.contains("no run at that level"),
        "never-ran is a different problem than failed: {msg}"
    );

    // Refusing is not doing: the table still says pending, and the log holds no `task/state@1`
    // claiming a start the gates forbade.
    assert_eq!(
        orch.task(downstream).await.unwrap().status,
        TaskStatus::Pending
    );
    assert!(
        state_events(&orch)
            .await
            .iter()
            .all(|p| p.task_id != downstream),
        "a refused start must not be recorded as a start"
    );
}

#[tokio::test]
async fn a_green_bar_opens_the_edge_it_was_hanging_on() {
    let (_store, session) = fresh().await;
    let orch = orchestrator(session);
    let (upstream, downstream) = pair(&orch).await;
    orch.require_gate(downstream, upstream, GateLevel::L1)
        .await
        .unwrap();
    // The bar is unmet until the upstream's own gate runs green.
    assert_eq!(
        orch.gate_blocker(downstream).await.map(|b| b.requires),
        Some(upstream)
    );

    let report = orch
        .run_gate(upstream, GateLevel::L1, None, &StubGateRunner::passing())
        .await
        .unwrap();
    assert_eq!(report.verdict(), GateVerdict::Passed);
    assert!(orch.gate_blocker(downstream).await.is_none());

    let payload = orch
        .transit_task(
            downstream,
            TaskStatus::Running,
            Some("upstream is green".into()),
            ActorId::new(),
        )
        .await
        .unwrap();
    assert_eq!(payload.from, TaskStatus::Pending);
    assert_eq!(payload.to, TaskStatus::Running);
    let events = orch.session().read_all().await.unwrap();
    // And the verdict that unlocked it is on the same log, nameable by task (§33).
    assert!(events
        .iter()
        .any(|ev| matches!(&ev.payload, EventPayload::GateResult(p) if p.task_id == upstream)));
    assert!(state_events(&orch)
        .await
        .last()
        .is_some_and(|p| p.task_id == downstream && p.to == TaskStatus::Running));
}

#[tokio::test]
async fn a_red_gate_feeds_a_regression_back_to_the_owner() {
    let (_store, session) = fresh().await;
    let orch = orchestrator(session);
    let member = AgentId::new();
    orch.register_member(member, "fixer").await;
    let (upstream, _) = pair(&orch).await;
    orch.assign_task(upstream, member).await.unwrap();

    let runner = StubGateRunner::failing(vec![TestFailure::new("tests::edge", "off by one")]);
    let report = orch
        .run_gate(upstream, GateLevel::L1, None, &runner)
        .await
        .unwrap();
    assert_eq!(report.verdict(), GateVerdict::Failed);

    // §33's event-level half: a pending follow-up row naming the failure it re-checks.
    let rows = orch.gates().runs_for(upstream);
    let follow_up = rows
        .iter()
        .find(|r| r.regression_of.is_some())
        .expect("a red run opens a regression run");
    assert_eq!(follow_up.status, VerificationStatus::Pending);
    assert_eq!(follow_up.level, GateLevel::L1);

    // And the task-level half: the same failure as work, in the owner's inbox.
    let fed = orch.regressions().await;
    assert_eq!(fed.len(), 1, "one red run, one regression task");
    let regression = &fed[0];
    assert!(regression.is_regression());
    assert_eq!(
        regression.assignee,
        Some(member),
        "the fix goes back to whoever owned the failure"
    );
    assert_eq!(
        regression.intent_id,
        orch.task(upstream).await.unwrap().intent_id,
        "and it stays attributable to the same agreement (§32)"
    );
    assert_eq!(regression.status, TaskStatus::Running);
    let item = orch
        .poll(member)
        .await
        .expect("the owner is handed the work, not just a row");
    assert!(item.brief.contains("tests::edge"), "{}", item.brief);
    assert!(item.brief.contains("off by one"), "{}", item.brief);

    // The hand-off is on the log: an assignment plus exactly one start for the regression.
    let events = orch.session().read_all().await.unwrap();
    assert!(events.iter().any(|ev| matches!(
        &ev.payload,
        EventPayload::TeamAssign(p) if p.task_id == Some(regression.id)
    )));
    assert_eq!(
        state_events(&orch)
            .await
            .iter()
            .filter(|p| p.task_id == regression.id && p.to == TaskStatus::Running)
            .count(),
        1
    );
    // §33: the fix is not blocked by the very bar it exists to clear — it carries none, and
    // only a later `require_gate` can hang one on it.
    assert!(orch.gate_bars(regression.id).await.is_empty());
    orch.transit_task(regression.id, TaskStatus::Done, None, ActorId::new())
        .await
        .expect("and it can be closed");
}

#[tokio::test]
async fn a_recorded_bar_can_be_told_not_to_intercept() {
    let cfg = GateConfig {
        dependency_enforcement: false,
        ..GateConfig::default()
    };
    let (_store, session) = with_gate(cfg).await;
    let orch = orchestrator(session);
    let (upstream, downstream) = pair(&orch).await;
    orch.require_gate(downstream, upstream, GateLevel::L1)
        .await
        .unwrap();

    // §33's "仅记录不拦截": the bar is still registered and still readable, it simply no
    // longer stands in the way.
    assert_eq!(orch.gate_bars(downstream).await.len(), 1);
    assert_eq!(
        orch.gates().status_of(upstream, GateLevel::L1),
        None,
        "the ledger does not invent a verdict because enforcement is off"
    );
    assert!(orch.gate_blocker(downstream).await.is_none());
    let payload = orch
        .transit_task(downstream, TaskStatus::Running, None, ActorId::new())
        .await
        .unwrap();
    assert_eq!(payload.to, TaskStatus::Running);
}

#[tokio::test]
async fn a_bar_must_point_at_tasks_that_exist() {
    let (_store, session) = fresh().await;
    let orch = orchestrator(session);
    let (upstream, downstream) = pair(&orch).await;

    // Self-gating would deadlock the DAG on its own way.
    let err = orch
        .require_gate(upstream, upstream, GateLevel::L1)
        .await
        .expect_err("a task cannot be its own bar");
    assert!(
        matches!(err, OrchestrationError::InvalidTransition(_)),
        "{err:?}"
    );

    // And an unknown one would block on a task nobody can run.
    let err = orch
        .require_gate(downstream, TaskId::new(), GateLevel::L1)
        .await
        .expect_err("the bar has to name a real task");
    assert!(matches!(err, OrchestrationError::NotFound(_)), "{err:?}");
    assert!(orch.gate_bars(downstream).await.is_empty());

    // Registering the same bar twice is one bar — §15.2's re-attach path replays these.
    orch.require_gate(downstream, upstream, GateLevel::L1)
        .await
        .unwrap();
    orch.require_gate(downstream, upstream, GateLevel::L1)
        .await
        .unwrap();
    assert_eq!(orch.gate_bars(downstream).await.len(), 1);
    assert_eq!(orch.gates().edges().len(), 1);
}

#[tokio::test]
async fn an_unmet_upper_level_does_not_borrow_a_lower_green() {
    let (_store, session) = fresh().await;
    let orch = orchestrator(session);
    let (upstream, downstream) = pair(&orch).await;
    orch.require_gate(downstream, upstream, GateLevel::L2)
        .await
        .unwrap();
    orch.run_gate(upstream, GateLevel::L1, None, &StubGateRunner::passing())
        .await
        .unwrap();

    // §33's ladder is about cost, not coverage: a passed L1 does not stand in for the L2 the
    // edge asked for, because the two run different commands.
    assert_eq!(
        orch.gates().status_of(upstream, GateLevel::L1),
        Some(VerificationStatus::Passed)
    );
    assert!(matches!(
        orch.transit_task(downstream, TaskStatus::Running, None, ActorId::new())
            .await
            .unwrap_err(),
        OrchestrationError::Core(CoreError::TaskGateUnmet(_))
    ));

    // A skipped verdict is not a pass either — the level was advertised with nothing to run
    // for that kind (`[gate]`'s stock L2 has no commands).
    let skipped = orch
        .run_gate(
            upstream,
            GateLevel::L2,
            Some(&[GateKind::Security]),
            &StubGateRunner::passing(),
        )
        .await
        .unwrap();
    assert_eq!(skipped.verdict(), GateVerdict::Skipped);
    assert!(orch
        .transit_task(downstream, TaskStatus::Running, None, ActorId::new())
        .await
        .is_err());
    assert_eq!(
        orch.gates().status_of(upstream, GateLevel::L2),
        Some(VerificationStatus::Skipped)
    );
}
