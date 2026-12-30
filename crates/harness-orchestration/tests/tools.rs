//! Orchestration tools reached through the tool surface (M8-A Phase 1+2).
//!
//! The unit tests inside `src/tools.rs` only prove schemas are well-formed.
//! What this file locks down is the wiring: the registry the LLM sees exposes
//! `agent.spawn` / `task.create` / `task.transit`, the invoker dispatches into
//! a real `SubAgentCoordinator` / `Orchestrator`, sessions and events land
//! where they should. Driving a full parent LLM turn on top of that (scripted
//! tool_use → tool result → final reply) is exercised end-to-end in Phase 4.

use std::collections::HashMap;
use std::sync::Arc;

use harness_core::config::{LlmConfig, OrchestrationConfig};
use harness_core::event::payload::{SubagentStatus, TaskStatus};
use harness_core::ids::{AgentId, ScopeId, SessionId};
use harness_core::llm::{ChatChunk, ToolSpec};
use harness_core::loop_engine::{AgentLoop, ToolInvoker};
use harness_core::persist::InMemoryPersistence;
use harness_core::session::manager::SessionManager;
use harness_llm::MockAdapter;
use harness_orchestration::{
    register_orchestration_tools_with_orchestrator, OrchestrationError, Orchestrator,
    SessionOrchestratorResolver, SubAgentCoordinator,
};
use harness_tools::{shared_registry, RegistryInvoker, ToolRegistry};
use serde_json::json;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

/// Test-only resolver: lazily mints an `Orchestrator` per session id,
/// mirroring the logic the server's `ServerOrchestratorResolver` runs in
/// production. Keeping the map + manager here lets the crate test drive the
/// same trait the server plugs into without importing `harness-server`.
struct MapResolver {
    manager: Arc<SessionManager>,
    map: Mutex<HashMap<SessionId, Arc<Orchestrator>>>,
}

#[async_trait::async_trait]
impl SessionOrchestratorResolver for MapResolver {
    async fn resolve(
        &self,
        session_id: SessionId,
    ) -> Result<Arc<Orchestrator>, OrchestrationError> {
        if let Some(existing) = self.map.lock().await.get(&session_id) {
            return Ok(existing.clone());
        }
        let session = self
            .manager
            .get(session_id)
            .await
            .map_err(OrchestrationError::Core)?
            .ok_or_else(|| OrchestrationError::NotFound(format!("session {session_id}")))?;
        let scope: ScopeId = session.scope();
        let orch = Arc::new(Orchestrator::new(session, AgentId::new(), scope));
        self.map.lock().await.insert(session_id, orch.clone());
        Ok(orch)
    }
}

/// A runtime + a real coordinator + the shared invoker the LLM would talk to.
/// Every piece uses `Arc` so the coordinator can call back into the same
/// engine that owns the parent turn — Phase 1's whole thesis.
struct Fixture {
    #[allow(dead_code)]
    engine: Arc<AgentLoop>,
    coordinator: Arc<SubAgentCoordinator>,
    manager: Arc<SessionManager>,
    invoker: Arc<RegistryInvoker>,
    resolver: Arc<MapResolver>,
    /// Retained so a test can inspect the child's LLM request if needed.
    #[allow(dead_code)]
    mock: Arc<MockAdapter>,
}

impl Fixture {
    fn new(script: Vec<Vec<ChatChunk>>) -> Self {
        let mock = Arc::new(MockAdapter::new(script));
        let manager = Arc::new(SessionManager::new(Arc::new(InMemoryPersistence::new())));
        let registry = shared_registry(ToolRegistry::new());
        let invoker = Arc::new(RegistryInvoker::new(
            registry.clone(),
            std::path::Path::new("."),
            None,
        ));
        let engine = Arc::new(AgentLoop::new(
            mock.clone() as Arc<dyn harness_core::llm::LlmAdapter>,
            invoker.clone() as Arc<dyn ToolInvoker>,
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
        let resolver = Arc::new(MapResolver {
            manager: manager.clone(),
            map: Mutex::new(HashMap::new()),
        });
        {
            let mut reg = registry.write().unwrap_or_else(|e| e.into_inner());
            register_orchestration_tools_with_orchestrator(
                &mut reg,
                coordinator.clone(),
                CancellationToken::new(),
                Some(resolver.clone()),
            );
        }
        Self {
            engine,
            coordinator,
            manager,
            invoker,
            resolver,
            mock,
        }
    }

    /// Invoke a tool as if a live turn owned `session_id` — mirrors what the
    /// loop does with `invoke_in(session.id(), ...)`.
    async fn invoke_in(
        &self,
        session_id: SessionId,
        name: &str,
        args: serde_json::Value,
    ) -> harness_core::loop_engine::InvokeOutcome {
        self.invoker.invoke_in(session_id, name, args).await
    }
}

// ---------------------------------------------------------------------------
// Phase 1: `agent.spawn`
// ---------------------------------------------------------------------------

/// The advertised tool set the LLM sees on the next turn. If a refactor drops
/// the registration or moves it after the loop is built, this assertion fails
/// before any of the more complex turns run.
#[test]
fn registration_advertises_the_three_orchestration_tools() {
    let fx = Fixture::new(vec![vec![ChatChunk::Done]]);
    let names: Vec<String> = fx
        .invoker
        .tool_specs()
        .into_iter()
        .map(|ToolSpec { name, .. }| name)
        .collect();
    for expected in ["agent.spawn", "task.create", "task.transit"] {
        assert!(
            names.iter().any(|n| n == expected),
            "{expected} missing from tool_specs: {names:?}"
        );
    }
}

/// Calling `agent.spawn` through the same invoker the loop uses must
/// actually drive `SubAgentCoordinator::spawn` and return the child's text.
#[tokio::test]
async fn invoking_agent_spawn_through_the_registry_drives_a_real_subagent() {
    let fx = Fixture::new(vec![vec![
        ChatChunk::TextDelta("1, 2, 3".to_string()),
        ChatChunk::Done,
    ]]);

    let out = fx
        .invoker
        .invoke("agent.spawn", json!({ "task": "count to three" }))
        .await;
    assert_eq!(
        out.status,
        harness_core::loop_engine::InvokeStatus::Ok,
        "spawn failed: {:?}",
        out.error
    );
    assert!(
        out.content.contains("1, 2, 3"),
        "child text not returned: {:?}",
        out.content
    );

    let metas = fx.manager.list().await.unwrap();
    assert!(!metas.is_empty(), "child session never opened");
    let mut saw_completed = false;
    for m in metas {
        let sess = fx.manager.get(m.session_id).await.unwrap().expect("child");
        for ev in sess.read_all().await.unwrap() {
            if let harness_core::event::payload::EventPayload::SubagentResult(p) = &ev.payload {
                assert_eq!(p.status, SubagentStatus::Completed, "{p:?}");
                saw_completed = true;
            }
        }
    }
    assert!(
        saw_completed,
        "no completed subagent/result@1 recorded by the coordinator"
    );
}

/// A model that omits `task` must produce a tool error, not a silent
/// success and not a panic.
#[tokio::test]
async fn missing_task_argument_surfaces_as_a_clean_tool_error() {
    let fx = Fixture::new(vec![vec![ChatChunk::Done]]);
    let out = fx.invoker.invoke("agent.spawn", json!({})).await;
    assert_eq!(out.status, harness_core::loop_engine::InvokeStatus::Error);
    let err = out.error.unwrap_or_default();
    assert!(
        err.contains("task"),
        "error should mention the missing `task` field: {err:?}"
    );
}

/// Registering twice is a no-op (warn + skip): a host that unconditionally
/// calls `register_orchestration_tools*` after the built-ins must not blow
/// up or shadow an existing tool of the same name.
#[test]
fn double_registration_is_skipped_not_fatal() {
    let fx = Fixture::new(vec![vec![ChatChunk::Done]]);
    let registry = fx.invoker.registry();
    let mut reg = registry.write().unwrap_or_else(|e| e.into_inner());
    let added = register_orchestration_tools_with_orchestrator(
        &mut reg,
        Arc::clone(&fx.coordinator),
        CancellationToken::new(),
        Some(Arc::clone(&fx.resolver) as Arc<dyn SessionOrchestratorResolver>),
    );
    assert!(
        added.is_empty(),
        "second call must not shadow: added {added:?}"
    );
}

// ---------------------------------------------------------------------------
// Phase 2: `task.create` + `task.transit`
// ---------------------------------------------------------------------------

/// End-to-end: create a task on a real session, transition it to running,
/// and see both sides recorded in the parent session's durable log.
#[tokio::test]
async fn task_create_then_transit_records_task_state_event() {
    let fx = Fixture::new(vec![vec![ChatChunk::Done]]);
    let session = fx.manager.create().await.unwrap();
    let sid = session.id();

    // 1. task.create returns the minted id.
    let created = fx
        .invoke_in(sid, "task.create", json!({ "title": "summarize the week" }))
        .await;
    assert_eq!(
        created.status,
        harness_core::loop_engine::InvokeStatus::Ok,
        "task.create failed: {:?}",
        created.error
    );
    let task_id_str = created.content.trim().to_string();
    let task_id: harness_core::ids::TaskId = task_id_str.parse().expect("returned id parses back");

    // 2. task.transit → running succeeds (no gates wired, so §33 is a no-op).
    let moved = fx
        .invoke_in(
            sid,
            "task.transit",
            json!({ "task_id": task_id.to_string(), "to": "running" }),
        )
        .await;
    assert_eq!(
        moved.status,
        harness_core::loop_engine::InvokeStatus::Ok,
        "task.transit failed: {:?}",
        moved.error
    );
    assert!(
        moved.content.contains(&task_id_str),
        "reply should name the task: {:?}",
        moved.content
    );
    assert!(
        moved.content.contains("Running"),
        "reply should describe the transition: {:?}",
        moved.content
    );

    // 3. The durable log carries exactly one `task/state@1` with `to: Running`.
    let events = session.read_all().await.unwrap();
    let mut saw_running = false;
    for ev in &events {
        if let harness_core::event::payload::EventPayload::TaskState(p) = &ev.payload {
            assert_eq!(p.task_id, task_id);
            assert_eq!(p.to, TaskStatus::Running);
            saw_running = true;
        }
    }
    assert!(
        saw_running,
        "no task/state@1 → Running recorded: {events:?}"
    );
}

/// A `task.transit` on a session the caller does not know about surfaces a
/// clean tool error rather than panicking or silently no-op-ing.
#[tokio::test]
async fn task_transit_on_unknown_task_is_a_clean_error() {
    let fx = Fixture::new(vec![vec![ChatChunk::Done]]);
    let session = fx.manager.create().await.unwrap();
    let unknown = harness_core::ids::TaskId::new();
    let out = fx
        .invoke_in(
            session.id(),
            "task.transit",
            json!({ "task_id": unknown.to_string(), "to": "running" }),
        )
        .await;
    assert_eq!(out.status, harness_core::loop_engine::InvokeStatus::Error);
    // TaskStore::transit on an unknown id raises NotFound; the tool turns it
    // into a `ToolError::Other` the pipeline propagates as-is.
    let err = out.error.unwrap_or_default();
    assert!(
        err.contains("not found")
            || err.contains("no such task")
            || err.contains(&unknown.to_string()),
        "unexpected error body: {err:?}"
    );
}

/// A tool call whose `ToolContext` has no session (the bare `invoke` path
/// used by plugins / `tools/call`) must refuse rather than fabricate an
/// orchestrator — the plan explicitly ties the task tools to a live session.
#[tokio::test]
async fn task_tools_refuse_without_a_bound_session() {
    let fx = Fixture::new(vec![vec![ChatChunk::Done]]);
    // `RegistryInvoker::invoke` uses a nil session id, but our resolver is
    // still consulted with that id — and the manager will reject the unknown
    // session. Either way the tool must not panic.
    let out = fx
        .invoker
        .invoke("task.create", json!({ "title": "orphan" }))
        .await;
    assert_eq!(out.status, harness_core::loop_engine::InvokeStatus::Error);
    assert!(
        out.error.unwrap_or_default().contains("session"),
        "should complain about the missing/unknown session"
    );
}
