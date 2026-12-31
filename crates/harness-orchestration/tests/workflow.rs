//! Workflow DAG + goal state machine (§14, §17.3, M4 PR-6).
//!
//! M8-A Phase 3 adds two things this file covers:
//! * `SubAgentPhaseRunner` — a `PhaseRunner` that actually spawns sub-agents
//!   (verified with a MockAdapter script driving `SubAgentCoordinator::spawn`).
//! * `WorkflowSpec::edge_gates` + `Workflow::run_with_gate_check` — a §33
//!   binding on a DAG edge; a phase whose incoming gate is unmet fails the
//!   run rather than being silently deferred.

use std::sync::Arc;

use async_trait::async_trait;
use harness_core::config::{LlmConfig, OrchestrationConfig};
use harness_core::event::payload::{EventPayload, GoalStatus, PhaseStatus};
use harness_core::gate::GateLevel;
use harness_core::ids::WorkflowId;
use harness_core::llm::{ChatChunk, ToolSpec};
use harness_core::loop_engine::{AgentLoop, ToolInvoker};
use harness_core::persist::InMemoryPersistence;
use harness_core::session::manager::SessionManager;
use harness_llm::MockAdapter;
use harness_orchestration::goal::{can_transition, GoalStore, GoalTracker};
use harness_orchestration::workflow::{
    EdgeDef, Phase, PhaseDef, PhaseKind, PhaseRunner, SubAgentPhaseRunner, UnitContext, Workflow,
    WorkflowSpec, WorkflowSpecFile,
};
use harness_orchestration::SubAgentCoordinator;
use harness_tools::{shared_registry, RegistryInvoker, ToolRegistry};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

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

// ---------------------------------------------------------------------------
// M8-A Phase 3: real sub-agent execution + edge-gate interception
// ---------------------------------------------------------------------------

/// A workflow whose phases are `Pipeline` chains of three units, executed by
/// `SubAgentPhaseRunner` against a real `SubAgentCoordinator`. The LLM script
/// returns one canned reply per child turn, so the assertions are:
///   * every child session exists on the manager,
///   * every child turn wrote a `subagent/spawn@1` / `subagent/result@1`,
///   * the parent workflow session wrote one `workflow/phase@1` per phase.
#[tokio::test]
async fn subagent_phase_runner_drives_real_children() {
    // 3 units total across 2 phases → 3 child LLM turns.
    let mock = Arc::new(MockAdapter::new(vec![
        vec![ChatChunk::TextDelta("a".into()), ChatChunk::Done],
        vec![ChatChunk::TextDelta("b".into()), ChatChunk::Done],
        vec![ChatChunk::TextDelta("c".into()), ChatChunk::Done],
    ]));
    let manager = Arc::new(SessionManager::new(Arc::new(InMemoryPersistence::new())));
    let invoker = Arc::new(RegistryInvoker::new(
        shared_registry(ToolRegistry::new()),
        std::path::Path::new("."),
        None,
    ));
    let engine = Arc::new(AgentLoop::new(
        mock as Arc<dyn harness_core::llm::LlmAdapter>,
        invoker as Arc<dyn ToolInvoker>,
        &LlmConfig::default(),
    ));
    let coordinator = Arc::new(SubAgentCoordinator::new(
        manager.clone(),
        engine.clone(),
        OrchestrationConfig {
            max_subagent_depth: 2,
            max_concurrent_agents: 4,
            ..Default::default()
        },
    ));
    let sess = manager.create().await.unwrap();

    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("collect", PhaseKind::Pipeline).with_units(["u1", "u2"]));
    spec.phase(Phase::new("compose", PhaseKind::Pipeline).with_units(["u3"]));
    spec.edge("collect", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);

    let runner = Arc::new(SubAgentPhaseRunner::new(
        coordinator.clone(),
        CancellationToken::new(),
    ));
    let done = wf.run(&sess, runner).await.unwrap();
    assert_eq!(done, vec!["collect".to_string(), "compose".into()]);

    // Two `workflow/phase@1` start/end pairs on the workflow session.
    let wf_events = sess.read_all().await.unwrap();
    let phase_events = wf_events
        .iter()
        .filter(|e| matches!(&e.payload, EventPayload::WorkflowPhase(_)))
        .count();
    assert_eq!(phase_events, 4, "expected 2 starts + 2 ends");

    // Three child sessions exist and each recorded a completed result.
    let metas = manager.list().await.unwrap();
    let mut completed_children = 0;
    for m in metas {
        if m.session_id == sess.id() {
            continue;
        }
        let child = manager.get(m.session_id).await.unwrap().unwrap();
        for ev in child.read_all().await.unwrap() {
            if let EventPayload::SubagentResult(p) = &ev.payload {
                assert_eq!(
                    p.status,
                    harness_core::event::payload::SubagentStatus::Completed
                );
                completed_children += 1;
            }
        }
    }
    assert_eq!(completed_children, 3, "three spawn turns expected");
}

/// A `run_with_gate_check` refuses to schedule a downstream phase when its
/// incoming edge's bound `GateLevel` has not been marked passed. Nothing runs
/// for the gated phase, and the parent session records only the upstream
/// phase pair.
#[tokio::test]
async fn gate_check_blocks_a_dependent_phase() {
    let sess = session().await;
    let log = Arc::new(Mutex::new(Vec::new()));

    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("up", PhaseKind::Pipeline).with_units(["u"]));
    spec.phase(Phase::new("down", PhaseKind::Pipeline).with_units(["d"]));
    spec.edge("up", "down");
    spec.edge_gate("up", "down", GateLevel::L1);
    let wf = Workflow::new(WorkflowId::new(), spec);

    // Predicate: always says "not passed", so `down` never schedules.
    let check = Arc::new(|_from: &str, _to: &str, _lvl: GateLevel| false);
    let err = wf
        .run_with_gate_check(&sess, Arc::new(Recorder { log: log.clone() }), check)
        .await
        .expect_err("gate must refuse the run");
    assert!(
        err.to_string().contains("GATE_UNMET"),
        "error should name the refusal: {err}"
    );

    // `up` ran, `down` never scheduled a unit.
    assert_eq!(&*log.lock().await, &["up/u"]);

    // `up` has both start/end events; `down` never even got a Start.
    let events = sess.read_all().await.unwrap();
    let phase_names: Vec<(String, PhaseStatus)> = events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::WorkflowPhase(p) => Some((p.phase.clone(), p.status)),
            _ => None,
        })
        .collect();
    assert_eq!(
        phase_names,
        vec![
            ("up".to_string(), PhaseStatus::Start),
            ("up".into(), PhaseStatus::End)
        ],
        "down must not be scheduled"
    );
}

/// With the check returning `true`, the gated path is exactly the plain path:
/// both phases run and both record start/end events.
#[tokio::test]
async fn gate_check_allows_the_run_when_predicates_pass() {
    let sess = session().await;
    let log = Arc::new(Mutex::new(Vec::new()));

    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("up", PhaseKind::Pipeline).with_units(["u"]));
    spec.phase(Phase::new("down", PhaseKind::Pipeline).with_units(["d"]));
    spec.edge("up", "down");
    spec.edge_gate("up", "down", GateLevel::L1);
    let wf = Workflow::new(WorkflowId::new(), spec);

    let check = Arc::new(|_from: &str, _to: &str, _lvl: GateLevel| true);
    let done = wf
        .run_with_gate_check(&sess, Arc::new(Recorder { log: log.clone() }), check)
        .await
        .unwrap();
    assert_eq!(done, vec!["up".to_string(), "down".into()]);
    assert_eq!(&*log.lock().await, &["up/u", "down/d"]);
}

/// `subagent_phase_runner_drives_real_children` above asserts the parent log
/// sees no user-visible text; this probe verifies the tool surface itself
/// advertises nothing extra (`agent.spawn` is a distinct code path from
/// workflow phases — a workflow that runs sub-agents doesn't need the model
/// to call the tool). Kept here so a future refactor that couples them trips
/// an assertion instead of a silent behaviour change.
#[test]
fn workflow_execution_does_not_require_the_spawn_tool() {
    let reg = ToolRegistry::new();
    let shared = shared_registry(reg);
    let inv = RegistryInvoker::new(shared, std::path::Path::new("."), None);
    let names: Vec<String> = inv
        .tool_specs()
        .into_iter()
        .map(|ToolSpec { name, .. }| name)
        .collect();
    assert!(
        !names.iter().any(|n| n == "agent.spawn"),
        "an empty registry must not advertise spawn: {names:?}"
    );
}

// ---------------------------------------------------------------------------
// M8-B: pipeline relay (upstream unit outputs reach downstream phases)
// ---------------------------------------------------------------------------

/// A runner that (a) returns a deterministic output per unit and (b) records
/// which upstream keys it was handed, so the relay can be asserted from both
/// sides.
type SeenLog = Arc<Mutex<Vec<(String, Vec<String>)>>>;

struct RelayRunner {
    seen: SeenLog,
}

#[async_trait]
impl PhaseRunner for RelayRunner {
    async fn run_unit(&self, _phase: &str, _unit: &str) -> std::result::Result<(), String> {
        // Unused: this runner exercises the context-aware path.
        Ok(())
    }
    async fn run_unit_with_context(
        &self,
        phase: &str,
        unit: &str,
        ctx: &UnitContext<'_>,
    ) -> std::result::Result<String, String> {
        let keys: Vec<String> = ctx.upstream.keys().cloned().collect();
        self.seen
            .lock()
            .await
            .push((format!("{phase}/{unit}"), keys));
        // Output is deterministic and clearly attributable to the unit.
        Ok(format!("{phase}::{unit}-output"))
    }
}

#[tokio::test]
async fn downstream_phase_receives_upstream_outputs() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("collect", PhaseKind::Pipeline).with_units(["u1", "u2"]));
    spec.phase(Phase::new("compose", PhaseKind::Pipeline).with_units(["c1"]));
    spec.edge("collect", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);

    let (completed, outputs) = wf
        .run_and_collect(&sess, Arc::new(RelayRunner { seen: seen.clone() }))
        .await
        .unwrap();
    assert_eq!(completed, vec!["collect".to_string(), "compose".into()]);

    // Every unit's output was captured under "{phase}/{unit}".
    assert_eq!(
        outputs.get("collect/u1").map(String::as_str),
        Some("collect::u1-output")
    );
    assert_eq!(
        outputs.get("collect/u2").map(String::as_str),
        Some("collect::u2-output")
    );
    assert_eq!(
        outputs.get("compose/c1").map(String::as_str),
        Some("compose::c1-output")
    );

    // collect (root) saw nothing; compose saw both collect units.
    let seen = seen.lock().await;
    let upstream_of = |needle: &str| -> Vec<String> {
        seen.iter()
            .find(|(k, _)| k == needle)
            .map(|(_, v)| v.clone())
            .unwrap()
    };
    assert!(
        upstream_of("collect/u1").is_empty(),
        "root phase has no upstream"
    );
    assert!(upstream_of("collect/u2").is_empty());
    let compose_up = upstream_of("compose/c1");
    assert!(
        compose_up.contains(&"collect/u1".to_string()),
        "{compose_up:?}"
    );
    assert!(
        compose_up.contains(&"collect/u2".to_string()),
        "{compose_up:?}"
    );
}

/// M8-B: every non-empty unit output is *also* written as a
/// `workflow/unit-output@1` event on the workflow session, so the relay survives
/// beyond the per-process map (a replay or another host can rebuild it). The
/// event text is the full output and matches what the collected map holds.
#[tokio::test]
async fn unit_output_events_persist_relay_on_workflow_session() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("collect", PhaseKind::Pipeline).with_units(["u1", "u2"]));
    spec.phase(Phase::new("compose", PhaseKind::Barrier).with_units(["c1"]));
    spec.edge("collect", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);

    let (completed, outputs) = wf
        .run_and_collect(&sess, Arc::new(RelayRunner { seen }))
        .await
        .unwrap();
    assert_eq!(completed, vec!["collect".to_string(), "compose".into()]);

    let events = sess.read_all().await.unwrap();
    let mut written: Vec<(String, String, String)> = events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::UnitOutput(p) => {
                assert_eq!(p.workflow_id, wf.id, "event names its workflow");
                Some((p.phase.clone(), p.unit.clone(), p.text.clone()))
            }
            _ => None,
        })
        .collect();
    written.sort();
    assert_eq!(
        written,
        vec![
            (
                "collect".to_string(),
                "u1".into(),
                "collect::u1-output".into()
            ),
            ("collect".into(), "u2".into(), "collect::u2-output".into()),
            ("compose".into(), "c1".into(), "compose::c1-output".into()),
        ],
        "every non-empty unit output (pipeline + barrier) is persisted"
    );

    // The durable event text equals the in-memory relay text — same full string.
    for (phase, unit, text) in &written {
        assert_eq!(
            outputs.get(&format!("{phase}/{unit}")).map(String::as_str),
            Some(text.as_str()),
            "event and map agree"
        );
    }
}

/// A runner that only sequences (the classic `run_unit` path returning empty
/// text) writes no `workflow/unit-output@1`: the log stays as sparse as it was
/// before the durable relay, so pure-sequencing hosts see no new frames.
#[tokio::test]
async fn sequencing_only_runner_writes_no_unit_output_event() {
    let sess = session().await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("a", PhaseKind::Pipeline).with_units(["x"]));
    let wf = Workflow::new(WorkflowId::new(), spec);

    let done = wf
        .run(&sess, Arc::new(Recorder { log: log.clone() }))
        .await
        .unwrap();
    assert_eq!(done, vec!["a".to_string()]);

    let events = sess.read_all().await.unwrap();
    let unit_events = events
        .iter()
        .filter(|e| matches!(&e.payload, EventPayload::UnitOutput(_)))
        .count();
    assert_eq!(
        unit_events, 0,
        "an empty-output runner must not write relay events"
    );
    // The phase start/end pair is still recorded, unchanged.
    let phase_events = events
        .iter()
        .filter(|e| matches!(&e.payload, EventPayload::WorkflowPhase(_)))
        .count();
    assert_eq!(phase_events, 2);
}

#[tokio::test]
async fn relay_only_flows_to_transitive_ancestors_not_parallel_siblings() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    // P1 and P2 are independent roots; P3 depends only on P1.
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("P1", PhaseKind::Pipeline).with_units(["a"]));
    spec.phase(Phase::new("P2", PhaseKind::Pipeline).with_units(["b"]));
    spec.phase(Phase::new("P3", PhaseKind::Pipeline).with_units(["c"]));
    spec.edge("P1", "P3");
    let wf = Workflow::new(WorkflowId::new(), spec);

    wf.run_and_collect(&sess, Arc::new(RelayRunner { seen: seen.clone() }))
        .await
        .unwrap();

    let seen = seen.lock().await;
    let p3_up = seen
        .iter()
        .find(|(k, _)| k == "P3/c")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert!(
        p3_up.contains(&"P1/a".to_string()),
        "P3 must see its ancestor P1: {p3_up:?}"
    );
    assert!(
        !p3_up.contains(&"P2/b".to_string()),
        "P3 must NOT see sibling P2: {p3_up:?}"
    );
}

#[tokio::test]
async fn barrier_upstream_units_all_reach_the_dependent_phase() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("fan", PhaseKind::Barrier).with_units(["x", "y"]));
    spec.phase(Phase::new("join", PhaseKind::Pipeline).with_units(["j"]));
    spec.edge("fan", "join");
    let wf = Workflow::new(WorkflowId::new(), spec);

    let (_, outputs) = wf
        .run_and_collect(&sess, Arc::new(RelayRunner { seen: seen.clone() }))
        .await
        .unwrap();

    // Both barrier units produced output, and join saw both.
    assert!(outputs.contains_key("fan/x") && outputs.contains_key("fan/y"));
    let seen = seen.lock().await;
    let join_up = seen
        .iter()
        .find(|(k, _)| k == "join/j")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert!(join_up.contains(&"fan/x".to_string()) && join_up.contains(&"fan/y".to_string()));
}

/// The relay is only useful if it actually reaches a *real* sub-agent prompt.
/// Here the compose child's own `user/message@1` must carry the collect answer,
/// proving the data flow is durable on the existing event (no new kind).
#[tokio::test]
async fn subagent_phase_runner_embeds_upstream_in_child_prompt() {
    let mock = Arc::new(MockAdapter::new(vec![
        vec![
            ChatChunk::TextDelta("COLLECT-REPORT-DATA".into()),
            ChatChunk::Done,
        ],
        vec![ChatChunk::TextDelta("final report".into()), ChatChunk::Done],
    ]));
    let manager = Arc::new(SessionManager::new(Arc::new(InMemoryPersistence::new())));
    let invoker = Arc::new(RegistryInvoker::new(
        shared_registry(ToolRegistry::new()),
        std::path::Path::new("."),
        None,
    ));
    let engine = Arc::new(AgentLoop::new(
        mock as Arc<dyn harness_core::llm::LlmAdapter>,
        invoker as Arc<dyn ToolInvoker>,
        &LlmConfig::default(),
    ));
    let coordinator = Arc::new(SubAgentCoordinator::new(
        manager.clone(),
        engine.clone(),
        OrchestrationConfig {
            max_subagent_depth: 2,
            max_concurrent_agents: 4,
            ..Default::default()
        },
    ));
    let sess = manager.create().await.unwrap();

    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("collect", PhaseKind::Pipeline).with_units(["draft"]));
    spec.phase(Phase::new("compose", PhaseKind::Pipeline).with_units(["write"]));
    spec.edge("collect", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);
    let runner = Arc::new(SubAgentPhaseRunner::new(
        coordinator.clone(),
        CancellationToken::new(),
    ));

    let (done, outputs) = wf.run_and_collect(&sess, runner).await.unwrap();
    assert_eq!(done, vec!["collect".to_string(), "compose".into()]);
    // The collect child's answer became the relayed output.
    assert!(
        outputs
            .get("collect/draft")
            .map(|t| t.contains("COLLECT-REPORT-DATA"))
            .unwrap_or(false),
        "collect output should be captured: {outputs:?}"
    );

    // Find the compose child (its prompt is [compose] write ...) and assert the
    // upstream heading + collect text were embedded into its user/message.
    let mut found_compose_prompt = false;
    for m in manager.list().await.unwrap() {
        if m.session_id == sess.id() {
            continue;
        }
        let child = manager.get(m.session_id).await.unwrap().unwrap();
        for ev in child.read_all().await.unwrap() {
            if let EventPayload::UserMessage(p) = &ev.payload {
                if p.content
                    .as_text()
                    .is_some_and(|t| t.contains("[compose] write"))
                {
                    let body = p.content.as_text().unwrap();
                    assert!(
                        body.contains("上游阶段产出") && body.contains("COLLECT-REPORT-DATA"),
                        "compose prompt must embed upstream, got: {body}"
                    );
                    found_compose_prompt = true;
                }
            }
        }
    }
    assert!(found_compose_prompt, "compose child prompt not found");
}

/// The relay's *storage* is unbounded (a host reading the collected map must see
/// the whole upstream answer), but the *prompt* handed to a downstream child is
/// capped: an overlong upstream output is truncated with an ellipsis and its tail
/// never reaches the child, keeping a wide fan-in from blowing the context.
#[tokio::test]
async fn subagent_phase_runner_bounds_upstream_in_child_prompt() {
    let long = format!("HEAD-{}TAILCUT", "x".repeat(2000)); // ~2012 chars
    let mock = Arc::new(MockAdapter::new(vec![
        vec![ChatChunk::TextDelta(long.clone()), ChatChunk::Done],
        vec![ChatChunk::TextDelta("final report".into()), ChatChunk::Done],
    ]));
    let manager = Arc::new(SessionManager::new(Arc::new(InMemoryPersistence::new())));
    let invoker = Arc::new(RegistryInvoker::new(
        shared_registry(ToolRegistry::new()),
        std::path::Path::new("."),
        None,
    ));
    let engine = Arc::new(AgentLoop::new(
        mock as Arc<dyn harness_core::llm::LlmAdapter>,
        invoker as Arc<dyn ToolInvoker>,
        &LlmConfig::default(),
    ));
    let coordinator = Arc::new(SubAgentCoordinator::new(
        manager.clone(),
        engine.clone(),
        OrchestrationConfig::default(),
    ));
    let sess = manager.create().await.unwrap();

    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("collect", PhaseKind::Pipeline).with_units(["draft"]));
    spec.phase(Phase::new("compose", PhaseKind::Pipeline).with_units(["write"]));
    spec.edge("collect", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);
    let runner = Arc::new(SubAgentPhaseRunner::new(
        coordinator.clone(),
        CancellationToken::new(),
    ));

    let (done, outputs) = wf.run_and_collect(&sess, runner).await.unwrap();
    assert_eq!(done, vec!["collect".to_string(), "compose".into()]);
    // (1) stored relay keeps the FULL upstream text.
    assert!(
        outputs
            .get("collect/draft")
            .map(|t| t.contains("TAILCUT"))
            .unwrap_or(false),
        "collected output must not be truncated"
    );

    // (2) only the downstream prompt is bounded.
    let mut checked = false;
    for m in manager.list().await.unwrap() {
        if m.session_id == sess.id() {
            continue;
        }
        let child = manager.get(m.session_id).await.unwrap().unwrap();
        for ev in child.read_all().await.unwrap() {
            if let EventPayload::UserMessage(p) = &ev.payload {
                if p.content
                    .as_text()
                    .is_some_and(|t| t.contains("[compose] write"))
                {
                    let body = p.content.as_text().unwrap();
                    assert!(
                        body.contains("上游阶段产出") && body.contains("HEAD-"),
                        "compose prompt must still embed the upstream head: {body}"
                    );
                    assert!(
                        body.contains('…'),
                        "overlong upstream must carry a truncation ellipsis"
                    );
                    assert!(
                        !body.contains("TAILCUT"),
                        "truncation must drop the tail beyond the per-unit cap"
                    );
                    assert!(
                        body.chars().count() < long.chars().count(),
                        "bounded prompt must be shorter than the full upstream"
                    );
                    checked = true;
                }
            }
        }
    }
    assert!(checked, "compose child prompt not found");
}

// ---- WorkflowSpecFile: the disk/wire form now lives in the library (M8-B) ----

#[test]
fn spec_file_maps_phases_edges_and_gates_to_spec() {
    // `collect` is a barrier; `compose` depends on it both via `depends_on`
    // (ungated edge) and an explicit `[[edges]]` gate — to_spec must collapse
    // these to a single edge carrying the L3 gate, not duplicate the edge.
    let json = r#"{
        "phases": [
            {"name": "collect", "kind": "barrier", "units": ["git", "tickets"]},
            {"name": "compose", "depends_on": ["collect"]}
        ],
        "edges": [
            {"from": "collect", "to": "compose", "gate": "l3"}
        ]
    }"#;
    let file: WorkflowSpecFile = serde_json::from_str(json).unwrap();
    let spec = file.to_spec().unwrap();

    assert_eq!(spec.get("collect").unwrap().kind, PhaseKind::Barrier);
    assert_eq!(spec.get("compose").unwrap().kind, PhaseKind::Pipeline);
    assert_eq!(
        spec.edges,
        vec![("collect".to_string(), "compose".to_string())],
        "depends_on + explicit edge must dedup to one edge"
    );
    assert_eq!(
        spec.edge_gates
            .get(&("collect".to_string(), "compose".to_string())),
        Some(&GateLevel::L3),
        "[[edges]] gate binds onto the shared edge"
    );
    assert_eq!(
        spec.waves().unwrap(),
        vec![vec!["collect".to_string()], vec!["compose".to_string()]]
    );
}

#[test]
fn spec_file_defaults_phase_kind_to_pipeline() {
    let file: WorkflowSpecFile = serde_json::from_str(r#"{"phases": [{"name": "solo"}]}"#).unwrap();
    assert_eq!(file.phases[0].kind, PhaseKind::Pipeline);
    assert_eq!(
        file.to_spec().unwrap().get("solo").unwrap().kind,
        PhaseKind::Pipeline
    );
}

#[test]
fn spec_file_rejects_edge_to_unknown_phase() {
    let file = WorkflowSpecFile {
        phases: vec![PhaseDef {
            name: "collect".into(),
            kind: PhaseKind::Pipeline,
            units: vec![],
            depends_on: vec![],
        }],
        edges: vec![EdgeDef {
            from: "collect".into(),
            to: "ghost".into(),
            gate: None,
        }],
    };
    let err = file.to_spec().unwrap_err().to_string();
    assert!(err.contains("unknown phase"), "got: {err}");
}

#[test]
fn spec_file_detects_cycle_before_running() {
    let file = WorkflowSpecFile {
        phases: vec![
            PhaseDef {
                name: "a".into(),
                kind: PhaseKind::Pipeline,
                units: vec![],
                depends_on: vec!["b".into()],
            },
            PhaseDef {
                name: "b".into(),
                kind: PhaseKind::Pipeline,
                units: vec![],
                depends_on: vec!["a".into()],
            },
        ],
        edges: vec![],
    };
    let err = file.to_spec().unwrap_err().to_string();
    assert!(err.contains("cycle"), "got: {err}");
}

// ---------------------------------------------------------------------------
// M8-B: gate check and pipeline relay compose on one run path
// ---------------------------------------------------------------------------

/// A gated pipeline that also relays: with the gate passing, the downstream
/// phase both receives upstream outputs through `UnitContext` *and* the caller
/// gets the full `"{phase}/{unit}"` map back — the product neither
/// `run_with_gate_check` (drops outputs) nor `run_and_collect` (no gate) gives.
#[tokio::test]
async fn gated_and_relayed_run_composes_both() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("up", PhaseKind::Pipeline).with_units(["u1"]));
    spec.phase(Phase::new("down", PhaseKind::Pipeline).with_units(["d1"]));
    spec.edge("up", "down");
    spec.edge_gate("up", "down", GateLevel::L1);
    let wf = Workflow::new(WorkflowId::new(), spec);

    let check = Arc::new(|_f: &str, _t: &str, _l: GateLevel| true);
    let (done, outputs) = wf
        .run_and_collect_with_gate(&sess, Arc::new(RelayRunner { seen: seen.clone() }), check)
        .await
        .unwrap();

    assert_eq!(done, vec!["up".to_string(), "down".into()]);
    assert_eq!(
        outputs.get("up/u1").map(String::as_str),
        Some("up::u1-output")
    );
    assert_eq!(
        outputs.get("down/d1").map(String::as_str),
        Some("down::d1-output")
    );
    let seen = seen.lock().await;
    let down = seen.iter().find(|(k, _)| k == "down/d1").expect("down ran");
    assert!(
        down.1.iter().any(|k| k == "up/u1"),
        "down must still receive the relayed upstream: {:?}",
        down.1
    );
}

/// With the gate refusing, the shared engine stops before scheduling the
/// downstream phase: `up` runs (and relays) but `down` never dispatches a unit.
#[tokio::test]
async fn gated_and_relayed_run_blocks_before_downstream_when_gate_fails() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("up", PhaseKind::Pipeline).with_units(["u1"]));
    spec.phase(Phase::new("down", PhaseKind::Pipeline).with_units(["d1"]));
    spec.edge("up", "down");
    spec.edge_gate("up", "down", GateLevel::L1);
    let wf = Workflow::new(WorkflowId::new(), spec);

    let check = Arc::new(|_f: &str, _t: &str, _l: GateLevel| false);
    let err = wf
        .run_and_collect_with_gate(&sess, Arc::new(RelayRunner { seen: seen.clone() }), check)
        .await
        .expect_err("gate must refuse the run");
    assert!(err.to_string().contains("GATE_UNMET"), "got: {err}");

    let seen = seen.lock().await;
    let keys: Vec<&str> = seen.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["up/u1"], "down must not run under an unmet gate");
}

// ---------------------------------------------------------------------------
// M8-C fault tolerance: a failing leaf degrades the DAG instead of aborting it.
// ---------------------------------------------------------------------------

/// A runner that reports the upstream keys each unit saw and *fails* any unit
/// whose name is in `failing` (mimicking a sub-agent that overran its step
/// budget), the exact shape `SubAgentPhaseRunner` returns on `Failed`.
struct FaultRunner {
    failing: Vec<&'static str>,
    seen: SeenLog,
}

#[async_trait]
impl PhaseRunner for FaultRunner {
    async fn run_unit(&self, _phase: &str, _unit: &str) -> std::result::Result<(), String> {
        Ok(())
    }
    async fn run_unit_with_context(
        &self,
        phase: &str,
        unit: &str,
        ctx: &UnitContext<'_>,
    ) -> std::result::Result<String, String> {
        tokio::task::yield_now().await;
        let keys: Vec<String> = ctx.upstream.keys().cloned().collect();
        self.seen
            .lock()
            .await
            .push((format!("{phase}/{unit}"), keys));
        if self.failing.contains(&unit) {
            Err(format!(
                "subagent {phase}/{unit} failed: error 1006: step budget (6) exhausted"
            ))
        } else {
            Ok(format!("{phase}::{unit}-output"))
        }
    }
}

#[tokio::test]
async fn barrier_unit_failure_degrades_without_aborting_the_dag() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("analyze", PhaseKind::Barrier).with_units(["ok", "bad"]));
    spec.phase(Phase::new("compose", PhaseKind::Pipeline).with_units(["c1"]));
    spec.edge("analyze", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);

    let report = wf
        .run_and_collect_report(
            &sess,
            Arc::new(FaultRunner {
                failing: vec!["bad"],
                seen: seen.clone(),
            }),
        )
        .await
        .expect("a failing leaf must not abort the run");

    // Both phases completed: the sibling `ok` survived and `compose` still ran.
    assert_eq!(
        report.completed,
        vec!["analyze".to_string(), "compose".into()]
    );
    // Exactly the one bad leaf is flagged.
    assert_eq!(report.failed_units, vec!["analyze/bad".to_string()]);
    // The good leaf kept its real output; the bad leaf's output is the failure
    // text (recorded so downstream relay sees the gap, not a silent hole).
    assert_eq!(report.outputs["analyze/ok"], "analyze::ok-output");
    assert!(
        report.outputs["analyze/bad"].contains("1006"),
        "failure text must be relayed: {}",
        report.outputs["analyze/bad"]
    );
    // compose actually received the degraded upstream in its context.
    let seen = seen.lock().await;
    let (_k, compose_keys) = seen
        .iter()
        .find(|(k, _)| k == "compose/c1")
        .expect("compose ran");
    assert!(
        compose_keys.contains(&"analyze/bad".to_string()),
        "compose must see the failed leaf: {compose_keys:?}"
    );
}

#[tokio::test]
async fn pipeline_unit_failure_runs_remaining_units() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("p", PhaseKind::Pipeline).with_units(["u1", "u2", "u3"]));
    let wf = Workflow::new(WorkflowId::new(), spec);

    let report = wf
        .run_and_collect_report(
            &sess,
            Arc::new(FaultRunner {
                failing: vec!["u2"],
                seen: seen.clone(),
            }),
        )
        .await
        .expect("a failing unit must not abort the pipeline");

    assert_eq!(report.completed, vec!["p".to_string()]);
    assert_eq!(report.failed_units, vec!["p/u2".to_string()]);
    // u1 and u3 kept running and produced real output despite u2 failing between
    // them (the old behaviour broke the loop at u2 and never reached u3).
    assert_eq!(report.outputs["p/u1"], "p::u1-output");
    assert_eq!(report.outputs["p/u3"], "p::u3-output");
    assert!(report.outputs["p/u2"].contains("1006"));
}

#[tokio::test]
async fn clean_run_reports_no_failed_units() {
    let sess = session().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("collect", PhaseKind::Pipeline).with_units(["u1"]));
    spec.phase(Phase::new("compose", PhaseKind::Pipeline).with_units(["c1"]));
    spec.edge("collect", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);

    let report = wf
        .run_and_collect_report(
            &sess,
            Arc::new(FaultRunner {
                failing: vec![],
                seen: seen.clone(),
            }),
        )
        .await
        .unwrap();

    assert!(report.failed_units.is_empty(), "no leaf failed");
    assert_eq!(
        report.completed,
        vec!["collect".to_string(), "compose".into()]
    );
    assert_eq!(report.outputs["collect/u1"], "collect::u1-output");
}

/// A runner that *succeeds* on every unit yet returns a blank/whitespace string
/// for units in `blanking` (and `"   "` for a unit named `ws`). This is the shape
/// of a sub-agent that completes but produces no text — a plan-then-blank
/// synthesis step — which is a silent blank deliverable, not a data error.
struct BlankRunner {
    blanking: Vec<&'static str>,
}

#[async_trait]
impl PhaseRunner for BlankRunner {
    async fn run_unit(&self, _phase: &str, _unit: &str) -> std::result::Result<(), String> {
        Ok(())
    }
    async fn run_unit_with_context(
        &self,
        phase: &str,
        unit: &str,
        _ctx: &UnitContext<'_>,
    ) -> std::result::Result<String, String> {
        if self.blanking.contains(&unit) {
            Ok(String::new())
        } else if unit == "ws" {
            Ok("   ".to_string())
        } else {
            Ok(format!("{phase}::{unit}-output"))
        }
    }
}

#[tokio::test]
async fn completed_but_blank_unit_is_reported_as_empty_not_failed() {
    let sess = session().await;
    let mut spec = WorkflowSpec::new();
    spec.phase(Phase::new("analyze", PhaseKind::Pipeline).with_units(["ok", "blank", "ws"]));
    spec.phase(Phase::new("compose", PhaseKind::Pipeline).with_units(["c1"]));
    spec.edge("analyze", "compose");
    let wf = Workflow::new(WorkflowId::new(), spec);

    let report = wf
        .run_and_collect_report(
            &sess,
            Arc::new(BlankRunner {
                blanking: vec!["blank"],
            }),
        )
        .await
        .expect("a blank unit must not abort the run");

    // Nothing errored: a blank is a success in name, so it is NOT a failed_unit.
    assert!(
        report.failed_units.is_empty(),
        "no unit returned Err: {:?}",
        report.failed_units
    );
    // ...but both the empty and the whitespace-only output are surfaced (trim),
    // in BTreeMap key order, so a silent blank is never counted as a delivery.
    assert_eq!(
        report.empty_units,
        vec!["analyze/blank".to_string(), "analyze/ws".into()]
    );
    // The real-output sibling is not flagged.
    assert_eq!(report.outputs["analyze/ok"], "analyze::ok-output");
    assert!(!report.empty_units.iter().any(|k| k == "analyze/ok"));
    // The whole DAG still completed cleanly (a blank is not a control-flow break).
    assert_eq!(
        report.completed,
        vec!["analyze".to_string(), "compose".into()]
    );
}
