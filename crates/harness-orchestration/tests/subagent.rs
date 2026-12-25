//! Sub-agent fork / spawn behavior (§14, M4 PR-4): fresh vs. inherited context,
//! the depth guard, the concurrency cap, and cancellation propagation.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use harness_core::config::{LlmConfig, OrchestrationConfig};
use harness_core::event::payload::{EventPayload, SubagentMode, SubagentStatus};
use harness_core::ids::AgentId;
use harness_core::llm::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError};
use harness_core::loop_engine::AgentLoop;
use harness_llm::MockAdapter;
use harness_orchestration::{OrchestrationError, SubAgentCoordinator};
use harness_tools::{RegistryInvoker, ToolRegistry};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

fn text_turn(text: &str) -> Vec<ChatChunk> {
    vec![ChatChunk::TextDelta(text.to_string()), ChatChunk::Done]
}

fn engine_from(llm: Arc<dyn LlmAdapter>) -> Arc<AgentLoop> {
    let invoker = Arc::new(RegistryInvoker::new(
        Arc::new(ToolRegistry::new()),
        std::path::Path::new("."),
        None,
    ));
    Arc::new(AgentLoop::new(llm, invoker, &LlmConfig::default()))
}

fn cfg(depth: u32, concurrent: usize) -> OrchestrationConfig {
    OrchestrationConfig {
        max_subagent_depth: depth,
        max_concurrent_agents: concurrent,
        ..Default::default()
    }
}

#[tokio::test]
async fn spawn_runs_independent_session_and_emits_lifecycle() {
    let mock = Arc::new(MockAdapter::new(vec![text_turn("child answer")]));
    let coord = SubAgentCoordinator::in_memory(engine_from(mock.clone()), cfg(2, 4));

    let mut rx = coord.manager().event_bus().subscribe();
    let parent = AgentId::new();
    let res = coord
        .spawn(parent, "summarize the log", &CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(res.status, SubagentStatus::Completed);
    assert!(res.output.contains("child answer"));
    assert!(res.result_ref.is_some());

    // The child session carries the spawn + result events, in order.
    let child = coord.manager().get(res.session_id).await.unwrap().unwrap();
    let kinds: Vec<&str> = child
        .read_all()
        .await
        .unwrap()
        .iter()
        .map(|e| e.payload.kind())
        .collect();
    assert!(kinds.contains(&"subagent/spawn@1"), "{kinds:?}");
    assert!(kinds.contains(&"subagent/result@1"), "{kinds:?}");

    // And they fanned out live on the shared bus.
    let mut saw_spawn = false;
    while let Ok(ev) = rx.try_recv() {
        if let EventPayload::SubagentSpawn(p) = &ev.payload {
            assert_eq!(p.parent_id, parent);
            assert_eq!(p.mode, SubagentMode::Spawn);
            saw_spawn = true;
        }
    }
    assert!(saw_spawn, "spawn event must reach the bus");
}

#[tokio::test]
async fn fork_inherits_parent_context_without_polluting_parent() {
    // turn 0 -> parent reply, turn 1 -> child reply.
    let mock = Arc::new(MockAdapter::new(vec![
        text_turn("parent answer"),
        text_turn("child answer"),
    ]));
    let engine = engine_from(mock.clone());
    let coord = SubAgentCoordinator::in_memory(engine.clone(), cfg(2, 4));

    // Give the parent one real turn so it has derived history to inherit.
    let parent_sess = coord.manager().create().await.unwrap();
    let parent_agent = AgentId::new();
    engine
        .run_turn(&parent_sess, "hello from parent")
        .await
        .unwrap();
    let parent_seq_before = parent_sess.latest_seq().await.unwrap();

    let res = coord
        .fork(
            &parent_sess,
            parent_agent,
            "child task",
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(res.status, SubagentStatus::Completed);

    // The child's first LLM request must contain the inherited parent message.
    let req = mock.last_request().expect("child made a request");
    let has_parent_ctx = req
        .messages
        .iter()
        .filter_map(|m| m.content.as_text())
        .any(|t| t.contains("hello from parent"));
    assert!(
        has_parent_ctx,
        "child request should carry inherited context: {req:?}"
    );

    // The parent event log was not written to by the fork.
    assert_eq!(
        parent_sess.latest_seq().await.unwrap(),
        parent_seq_before,
        "fork must not append to the parent session"
    );
}

#[tokio::test]
async fn depth_guard_rejects_over_nested_spawn() {
    let mock = Arc::new(MockAdapter::new(vec![text_turn("x")]));
    // max depth 0 -> the very first child (depth 1) is refused.
    let coord = SubAgentCoordinator::in_memory(engine_from(mock), cfg(0, 4));
    let err = coord
        .spawn(AgentId::new(), "task", &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, OrchestrationError::DepthExceeded { depth: 1, max: 0 }),
        "{err}"
    );
}

#[tokio::test]
async fn pre_cancelled_parent_yields_cancelled_result() {
    let mock = Arc::new(MockAdapter::new(vec![text_turn("never completes cleanly")]));
    let coord = SubAgentCoordinator::in_memory(engine_from(mock), cfg(2, 4));
    let parent = CancellationToken::new();
    parent.cancel();
    let res = coord.spawn(AgentId::new(), "task", &parent).await.unwrap();
    assert_eq!(res.status, SubagentStatus::Cancelled, "{res:?}");
    assert!(res.result_ref.is_none());
}

#[tokio::test]
async fn concurrency_cap_rejects_second_agent() {
    let (gate_tx, gate_rx) = oneshot::channel::<()>();
    let started = Arc::new(AtomicBool::new(false));
    let llm = Arc::new(GateAdapter {
        started: started.clone(),
        gate: tokio::sync::Mutex::new(Some(gate_rx)),
    });
    let coord = Arc::new(SubAgentCoordinator::in_memory(engine_from(llm), cfg(2, 1)));

    // A: acquires the single permit, then blocks inside the turn.
    let a_coord = coord.clone();
    let a = tokio::spawn(async move {
        a_coord
            .spawn(AgentId::new(), "A", &CancellationToken::new())
            .await
    });
    // Wait until A is actually parked inside chat_stream (holding the permit).
    while !started.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    // B: no permit left -> ConcurrencyExceeded.
    let b = coord
        .spawn(AgentId::new(), "B", &CancellationToken::new())
        .await;
    assert!(
        matches!(b, Err(OrchestrationError::ConcurrencyExceeded { max: 1 })),
        "{b:?}"
    );
    // Let A finish.
    let _ = gate_tx.send(());
    let ares = a.await.unwrap().unwrap();
    assert_eq!(ares.status, SubagentStatus::Completed);
}

/// Emits nothing until the gate opens, so the owning turn holds its permit.
struct GateAdapter {
    started: Arc<AtomicBool>,
    gate: tokio::sync::Mutex<Option<oneshot::Receiver<()>>>,
}

#[async_trait]
impl LlmAdapter for GateAdapter {
    fn name(&self) -> &'static str {
        "gate"
    }
    async fn chat_stream(&self, _req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
        self.started.store(true, Ordering::SeqCst);
        if let Some(rx) = self.gate.lock().await.as_mut() {
            let _ = rx.await;
        }
        // Two turns' worth: the first turn returns a completed text.
        let chunks = vec![ChatChunk::TextDelta("done".to_string()), ChatChunk::Done];
        Ok(Box::pin(futures::stream::iter(
            chunks.into_iter().map(Ok::<ChatChunk, LlmError>),
        )))
    }
}

// (no-op placeholder removed)
