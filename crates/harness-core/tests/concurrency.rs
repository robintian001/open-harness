//! Multi-session concurrency, the BUSY gate, parallel tool dispatch and live
//! event fan-out (§7-2, §20, §22, §23, §24.2 code 1007).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use harness_core::config::LlmConfig;
use harness_core::error::CoreError;
use harness_core::event::payload::{
    AssistantMessagePayload, Content, EventPayload, FinishReason, ToolCallRef, TurnStatus,
};
use harness_core::event::SessionEvent;
use harness_core::ids::{ScopeId, SessionId, ToolCallId};
use harness_core::llm::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError, ToolSpec};
use harness_core::loop_engine::{AgentLoop, InvokeOutcome, InvokeStatus, LoopError, ToolInvoker};
use harness_core::persist::{InMemoryPersistence, SessionPersistence};
use harness_core::session::Session;
use serde_json::{Map as JsonMap, Value as JsonValue};

/// One scripted reply per `chat_stream` call, consumed from the end.
struct ScriptedLlm {
    script: Mutex<Vec<Vec<ChatChunk>>>,
}

impl ScriptedLlm {
    fn new(script: Vec<Vec<ChatChunk>>) -> Self {
        Self {
            script: Mutex::new(script),
        }
    }
}

#[async_trait]
impl LlmAdapter for ScriptedLlm {
    fn name(&self) -> &'static str {
        "scripted"
    }
    async fn chat_stream(&self, _req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
        let turn = self
            .script
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| vec![text_delta("idle"), ChatChunk::Done]);
        Ok(Box::pin(futures::stream::iter(
            turn.into_iter().map(Ok::<ChatChunk, LlmError>),
        )))
    }
}

/// Replies with plain text; used to drive many sessions at once.
struct TextLlm {
    reply: &'static str,
}

#[async_trait]
impl LlmAdapter for TextLlm {
    fn name(&self) -> &'static str {
        "text"
    }
    async fn chat_stream(&self, _req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
        // Yield once so overlapping turns really interleave at await points.
        tokio::task::yield_now().await;
        Ok(Box::pin(futures::stream::iter(vec![
            Ok(ChatChunk::TextDelta(self.reply.into())),
            Ok(ChatChunk::Done),
        ])))
    }
}

/// Blocks the *first* call until the gate fires; later calls reply at once.
struct GatedLlm {
    gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

#[async_trait]
impl LlmAdapter for GatedLlm {
    fn name(&self) -> &'static str {
        "gated"
    }
    async fn chat_stream(&self, _req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
        // Take the receiver outside the lock so no guard is held across await.
        let rx = { self.gate.lock().unwrap().take() };
        if let Some(rx) = rx {
            let _ = rx.await;
        }
        Ok(Box::pin(futures::stream::iter(vec![
            Ok(ChatChunk::TextDelta("done".into())),
            Ok(ChatChunk::Done),
        ])))
    }
}

struct NoTools;

#[async_trait]
impl ToolInvoker for NoTools {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        Vec::new()
    }
    fn has_tool(&self, _name: &str) -> bool {
        false
    }
    async fn invoke(&self, name: &str, _args: JsonValue) -> InvokeOutcome {
        InvokeOutcome {
            status: InvokeStatus::Error,
            content: format!("no tool: {name}"),
            truncated: false,
            duration_ms: 0,
            error: Some("unreachable".into()),
            changes: Vec::new(),
        }
    }
}

/// Sleeps for the number of milliseconds carried in `arguments.ms`, so a test
/// can observe completion order and real overlap.
struct SlowTools {
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl SlowTools {
    fn new() -> Self {
        Self {
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        }
    }
    fn peak(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ToolInvoker for SlowTools {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            name: "slow".into(),
            description: "sleeps".into(),
            parameters: JsonValue::Object(JsonMap::new()),
        }]
    }
    fn has_tool(&self, name: &str) -> bool {
        name == "slow"
    }
    async fn invoke(&self, _name: &str, args: JsonValue) -> InvokeOutcome {
        let ms = args.get("ms").and_then(|v| v.as_u64()).unwrap_or(0);
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        InvokeOutcome {
            status: InvokeStatus::Ok,
            content: format!("slept {ms}"),
            truncated: false,
            duration_ms: ms as u32,
            error: None,
            changes: Vec::new(),
        }
    }
}

fn text_delta(t: &str) -> ChatChunk {
    ChatChunk::TextDelta(t.to_string())
}

/// A tool call that asks [`SlowTools`] to sleep `ms` milliseconds.
fn call_with_ms(id: ToolCallId, ms: u64) -> Vec<ChatChunk> {
    vec![
        ChatChunk::ToolCallStart {
            tool_call_id: id,
            name: "slow".into(),
        },
        ChatChunk::ToolCallArgsDelta {
            tool_call_id: id,
            delta: format!("{{\"ms\":{ms}}}"),
        },
        ChatChunk::ToolCallEnd { tool_call_id: id },
    ]
}

async fn new_session() -> Session {
    Session::open(
        Arc::new(InMemoryPersistence::new()),
        SessionId::new(),
        ScopeId::default_local(),
    )
    .await
    .unwrap()
}

fn loop_with(llm: Arc<dyn LlmAdapter>, tools: Arc<dyn ToolInvoker>) -> AgentLoop {
    AgentLoop::new(llm, tools, &LlmConfig::default())
}

fn is_turn_start(ev: &SessionEvent) -> bool {
    matches!(ev.payload, EventPayload::TurnStart(_))
}

fn tool_results(events: &[SessionEvent]) -> Vec<(u64, ToolCallId, String)> {
    events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::ToolResult(p) => Some((
                e.seq,
                p.tool_call_id,
                p.output.as_text().unwrap_or_default().to_string(),
            )),
            _ => None,
        })
        .collect()
}

/// §7-2 / §20: sessions are independent — eight of them drive a turn at the
/// same time and every log stays clean and per-session.
#[tokio::test]
async fn eight_sessions_run_one_turn_each_in_parallel() {
    let engine = loop_with(Arc::new(TextLlm { reply: "fine" }), Arc::new(NoTools));
    let mut sessions = Vec::new();
    for _ in 0..8 {
        sessions.push(Arc::new(new_session().await));
    }

    let runs = sessions.iter().map(|s| engine.run_turn(s, "hello"));
    let outcomes = futures::future::join_all(runs).await;

    for out in outcomes {
        let out = out.expect("concurrent session turn must succeed");
        assert_eq!(out.status, TurnStatus::Completed);
        assert_eq!(out.final_text, "fine");
    }
    for s in &sessions {
        let events = s.read_all().await.unwrap();
        assert_eq!(events.iter().filter(|e| is_turn_start(e)).count(), 1);
        // Each log covers exactly its own session, densely numbered.
        assert_eq!(
            events.iter().map(|e| e.seq).collect::<Vec<u64>>(),
            (1..=events.len() as u64).collect::<Vec<u64>>()
        );
        assert!(events.iter().all(|e| e.session_id == s.id()));
    }
}

/// §24.2 1007: one turn per session at a time. The first turn parks inside the
/// LLM call, so the second attempt must be rejected rather than interleaved.
#[tokio::test]
async fn second_concurrent_turn_on_same_session_is_busy() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let engine = loop_with(
        Arc::new(GatedLlm {
            gate: Mutex::new(Some(rx)),
        }),
        Arc::new(NoTools),
    );
    let session = new_session().await;

    let (first, second, released) = tokio::join!(
        engine.run_turn(&session, "one"),
        engine.run_turn(&session, "two"),
        async move { tx.send(()) }
    );

    let first = first.expect("the claimed turn must finish");
    assert!(
        matches!(second, Err(LoopError::Core(CoreError::Busy))),
        "expected BUSY, got {second:?}"
    );
    assert!(released.is_ok());

    // The rejected turn left nothing behind — not even its user message.
    let events = session.read_all().await.unwrap();
    assert_eq!(events.iter().filter(|e| is_turn_start(e)).count(), 1);
    assert_eq!(first.events.len(), events.len());

    // Once the guard is released a new turn is accepted again.
    let again = engine.run_turn(&session, "three").await;
    assert!(again.is_ok());
    assert_eq!(
        session
            .read_all()
            .await
            .unwrap()
            .iter()
            .filter(|e| is_turn_start(e))
            .count(),
        2
    );
}

/// §23: calls are recorded in the model's order, results land as they finish.
#[tokio::test]
async fn tool_results_are_appended_in_completion_order() {
    let ids: Vec<ToolCallId> = (0..3).map(|_| ToolCallId::new()).collect();
    // Called slowest-first, so a sequential dispatch would report the results
    // in this same order while the concurrent path must not.
    let mut script_first = call_with_ms(ids[0], 60);
    script_first.extend(call_with_ms(ids[2], 10));
    script_first.extend(call_with_ms(ids[1], 30));
    script_first.push(ChatChunk::Done);

    let llm = Arc::new(ScriptedLlm::new(vec![
        vec![text_delta("ok"), ChatChunk::Done],
        script_first,
    ]));
    let tools = Arc::new(SlowTools::new());
    let engine = loop_with(llm, tools.clone());
    let session = new_session().await;

    let out = engine.run_turn(&session, "go").await.unwrap();

    let results = tool_results(&out.events);
    assert_eq!(results.len(), 3);
    // All three calls were recorded before any result: the model's order is
    // preserved for the request replay even though results are unordered.
    let calls: Vec<u64> = out
        .events
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::ToolCall(_)))
        .map(|e| e.seq)
        .collect();
    assert_eq!(calls.len(), 3);
    assert!(
        calls.iter().all(|c| c < &results[0].0),
        "tool/call@1 must precede every result: calls={calls:?} first result={}",
        results[0].0
    );
    // 60 / 30 / 10 ms → completion order is the reverse of the call order.
    assert_eq!(
        results.iter().map(|r| r.2.as_str()).collect::<Vec<&str>>(),
        vec!["slept 10", "slept 30", "slept 60"],
        "results must follow completion order"
    );
    assert_eq!(results[0].1, ids[2]);
    assert_eq!(
        results.iter().map(|r| r.0).collect::<Vec<u64>>(),
        vec![results[0].0, results[0].0 + 1, results[0].0 + 2],
        "result seq must be dense"
    );
}

/// The semaphore is what bounds overlap, not the number of calls.
#[tokio::test]
async fn tool_concurrency_is_bounded_by_the_semaphore() {
    let ids: Vec<ToolCallId> = (0..6).map(|_| ToolCallId::new()).collect();
    let mut script_first = Vec::new();
    for id in &ids {
        script_first.extend(call_with_ms(*id, 10));
    }
    script_first.push(ChatChunk::Done);
    let llm = Arc::new(ScriptedLlm::new(vec![
        vec![text_delta("ok"), ChatChunk::Done],
        script_first,
    ]));
    let tools = Arc::new(SlowTools::new());
    let engine = AgentLoop::new(llm, tools.clone(), &LlmConfig::default())
        .with_tool_concurrency(2)
        .with_max_steps(4);
    let session = new_session().await;

    let out = engine.run_turn(&session, "go").await.unwrap();
    assert_eq!(tool_results(&out.events).len(), 6);
    assert_eq!(
        tools.peak(),
        2,
        "at most max_tool_concurrency calls may overlap"
    );
}

/// Unknown tools must still be answered, and concurrently with the rest.
#[tokio::test]
async fn unknown_tool_is_recorded_as_an_error_result() {
    let id = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm::new(vec![
        vec![text_delta("ok"), ChatChunk::Done],
        vec![
            ChatChunk::ToolCallStart {
                tool_call_id: id,
                name: "nope".into(),
            },
            ChatChunk::ToolCallArgsDelta {
                tool_call_id: id,
                delta: "{\"ms\":0}".into(),
            },
            ChatChunk::ToolCallEnd { tool_call_id: id },
            ChatChunk::Done,
        ],
    ]));
    let engine = loop_with(llm, Arc::new(SlowTools::new()));
    let session = new_session().await;
    let out = engine.run_turn(&session, "go").await.unwrap();
    let result = out
        .events
        .iter()
        .find_map(|e| match &e.payload {
            EventPayload::ToolResult(p) if p.tool_call_id == id => Some(p.clone()),
            _ => None,
        })
        .expect("the call must get a result");
    assert_eq!(
        result.status,
        harness_core::event::payload::ToolResultStatus::Error
    );
    assert!(result.error.is_some());
    // The turn still completes; an unknown tool is data, not a crash.
    assert_eq!(out.status, TurnStatus::Completed);
}

/// §22 / §24 `event/subscribe`: the live feed mirrors the durable log.
#[tokio::test]
async fn subscribe_mirrors_every_persisted_event() {
    let session = new_session().await;
    let mut rx = session.subscribe();
    let engine = loop_with(Arc::new(TextLlm { reply: "streamed" }), Arc::new(NoTools));

    let out = engine.run_turn(&session, "hello").await.unwrap();
    let mut seen = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        seen.push(ev);
    }
    assert_eq!(seen.len(), out.events.len());
    for (a, b) in seen.iter().zip(out.events.iter()) {
        assert_eq!(a.seq, b.seq);
        assert_eq!(a.payload, b.payload);
    }

    // A second subscriber created after the turn still sees nothing stale,
    // and a late listener only receives what follows it.
    let mut late = session.subscribe();
    let again = engine.run_turn(&session, "again").await.unwrap();
    let mut tail = Vec::new();
    while let Ok(ev) = late.try_recv() {
        tail.push(ev);
    }
    assert_eq!(tail.len(), again.events.len());
    assert_eq!(tail[0].seq, again.events[0].seq);
}

/// Subscribers that fall behind lose updates instead of stalling the loop.
#[tokio::test]
async fn a_lagging_subscriber_does_not_block_the_loop() {
    let session = new_session().await;
    let _rx = session.subscribe();
    let engine = loop_with(Arc::new(TextLlm { reply: "r" }), Arc::new(NoTools));
    for i in 0..5 {
        let out = engine.run_turn(&session, &format!("t{i}")).await.unwrap();
        assert_eq!(out.status, TurnStatus::Completed);
    }
    assert_eq!(
        session
            .read_all()
            .await
            .unwrap()
            .iter()
            .filter(|e| is_turn_start(e))
            .count(),
        5
    );
}

/// §20: single-process concurrency well past the required 50 active sessions.
#[tokio::test]
async fn fifty_sessions_append_concurrently_without_contention_loss() {
    let store: Arc<dyn SessionPersistence> = Arc::new(InMemoryPersistence::new());
    let mut handles = Vec::new();
    for _ in 0..50 {
        let store = store.clone();
        handles.push(tokio::spawn(async move {
            let sid = SessionId::new();
            let session = Session::open(store, sid, ScopeId::default_local())
                .await
                .unwrap();
            for i in 0..4 {
                session
                    .append(EventPayload::AssistantMessage(
                        harness_core::event::payload::AssistantMessagePayload {
                            message_id: harness_core::ids::MessageId::new(),
                            content: harness_core::event::payload::Content::text(format!("m{i}")),
                            finish_reason: FinishReason::Stop,
                            tool_calls: Vec::<ToolCallRef>::new(),
                        },
                    ))
                    .await
                    .unwrap();
            }
            sid
        }));
    }
    let mut ids = Vec::new();
    for h in handles {
        ids.push(h.await.unwrap());
    }
    for sid in ids {
        let events = store.read(sid, 0, None).await.unwrap();
        assert_eq!(
            events.iter().map(|e| e.seq).collect::<Vec<u64>>(),
            vec![1, 2, 3, 4]
        );
    }
    assert_eq!(store.list_sessions().await.unwrap().len(), 50);
}

/// Property: whatever interleaving the scheduler picks, a session's seq stays
/// dense and unique (§17.1).
mod prop {
    use super::*;
    use proptest::prelude::*;

    /// Spawn `sessions` concurrent writers of `events` appends each and report
    /// every session whose seq list is not `1..=n`.
    async fn seq_violations(sessions: usize, events: usize) -> Vec<String> {
        let store: Arc<dyn SessionPersistence> = Arc::new(InMemoryPersistence::new());
        let mut handles = Vec::new();
        for _ in 0..sessions {
            let store = store.clone();
            handles.push(tokio::spawn(async move {
                let sid = SessionId::new();
                let mut seqs = Vec::new();
                for _ in 0..events {
                    let ev = store
                        .append(
                            sid,
                            &ScopeId::default_local(),
                            EventPayload::AssistantMessage(AssistantMessagePayload {
                                message_id: harness_core::ids::MessageId::new(),
                                content: Content::text("x"),
                                finish_reason: FinishReason::Stop,
                                tool_calls: Vec::new(),
                            }),
                            &harness_core::persist::EventDraft::default(),
                        )
                        .await
                        .unwrap();
                    seqs.push(ev.seq);
                }
                (sid, seqs)
            }));
        }
        let mut seen: std::collections::HashMap<SessionId, Vec<u64>> =
            std::collections::HashMap::new();
        for h in handles {
            let (sid, seqs) = h.await.unwrap();
            seen.entry(sid).or_default().extend(seqs);
        }
        seen.into_iter()
            .filter_map(|(sid, mut seqs)| {
                seqs.sort_unstable();
                let want: Vec<u64> = (1..=seqs.len() as u64).collect();
                (seqs != want).then(|| format!("{sid}: got {seqs:?}, want {want:?}"))
            })
            .collect()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]

        #[test]
        fn concurrent_appends_are_always_dense_and_unique(
            sessions in 1usize..=50usize,
            events in 1usize..=12usize,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let bad = rt.block_on(seq_violations(sessions, events));
            prop_assert!(
                bad.is_empty(),
                "{} session(s) lost density or uniqueness: {:?}",
                bad.len(),
                bad
            );
        }
    }
}
