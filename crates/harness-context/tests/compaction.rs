//! §12 end-to-end: metering, the window budget and the fold a loop writes when a
//! derived history stops fitting.
//!
//! These run the real loop against an in-memory log with a scripted mock adapter,
//! because the contract under test is that *the loop, the compactor and the
//! replay agree* — a unit test of `BasicCompaction` alone cannot show that the
//! recorded `compaction/apply@1` replays back to the same context (§5.1).

use std::sync::Arc;

use harness_context::{ContextWiring, SpillStore};
use harness_core::chat::Role;
use harness_core::config::{CompactionPolicy, ContextConfig, HarnessConfig, LlmConfig};
use harness_core::event::payload::{
    Content, EventPayload, SystemMessageReason, UserMessagePayload,
};
use harness_core::event::SessionEvent;
use harness_core::ids::{MessageId, ScopeId, SessionId};
use harness_core::llm::{ChatChunk, ToolSpec};
use harness_core::loop_engine::{AgentLoop, InvokeOutcome, InvokeStatus, ToolInvoker};
use harness_core::persist::InMemoryPersistence;
use harness_core::session::{events_to_history_provenance, Session};
use harness_llm::MockAdapter;

/// The loop needs an invoker even when the scenario never calls a tool.
struct NoTools;

#[async_trait::async_trait]
impl ToolInvoker for NoTools {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        Vec::new()
    }
    fn has_tool(&self, name: &str) -> bool {
        name == "never"
    }
    async fn invoke(&self, _name: &str, _arguments: serde_json::Value) -> InvokeOutcome {
        InvokeOutcome {
            status: InvokeStatus::Ok,
            content: String::new(),
            truncated: false,
            duration_ms: 0,
            error: None,
            changes: Vec::new(),
        }
    }
}

/// A history of `count` messages, each ~175 chars, i.e. ~44 estimated tokens.
async fn seed(session: &Session, count: usize) {
    for i in 0..count {
        session
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(format!("fact {i}: {}", "context padding ".repeat(12))),
                attachments: Vec::new(),
            }))
            .await
            .unwrap();
    }
}

fn context(dir: &std::path::Path, window: usize, policy: CompactionPolicy) -> ContextConfig {
    ContextConfig {
        window_tokens: window,
        reserve_output_tokens: 10,
        compaction: policy,
        spill_dir: dir.join("spill"),
    }
}

fn text_and_done() -> Vec<ChatChunk> {
    vec![ChatChunk::TextDelta("ok".into()), ChatChunk::Done]
}

struct Harness {
    session: Session,
    engine: AgentLoop,
    wiring: Arc<ContextWiring>,
    adapter: Arc<MockAdapter>,
}

impl Harness {
    async fn new(cfg: ContextConfig, script: Vec<Vec<ChatChunk>>) -> Self {
        let store = Arc::new(InMemoryPersistence::new());
        let wiring = Arc::new(ContextWiring::for_context(&cfg));
        let session = Session::open(store, SessionId::new(), ScopeId::default_local())
            .await
            .unwrap()
            .with_compaction_resolver(wiring.resolver());
        let adapter = Arc::new(MockAdapter::new(script));
        let engine = wiring.apply_to(AgentLoop::new(
            adapter.clone(),
            Arc::new(NoTools),
            &LlmConfig::default(),
        ));
        Harness {
            session,
            engine,
            wiring,
            adapter,
        }
    }
}

fn compactions(events: &[SessionEvent]) -> Vec<(u64, u64, u32)> {
    events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::CompactionApply(p) => Some((p.range.0, p.range.1, p.saved_tokens)),
            _ => None,
        })
        .collect()
}

fn summary_ref(events: &[SessionEvent]) -> harness_core::ids::ContentRef {
    events
        .iter()
        .find_map(|e| match &e.payload {
            EventPayload::CompactionApply(p) => Some(p.summary_ref.clone()),
            _ => None,
        })
        .expect("a compaction event was recorded")
}

#[tokio::test]
async fn an_over_budget_history_folds_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::new(
        context(dir.path(), 400, CompactionPolicy::Basic),
        vec![text_and_done()],
    )
    .await;
    seed(&h.session, 30).await;
    let before = h.session.derive_history().await.unwrap().len();

    let out = h
        .engine
        .run_turn(&h.session, "the newest question")
        .await
        .unwrap();
    let events = h.session.read_all().await.unwrap();
    let folds = compactions(&events);

    assert_eq!(folds.len(), 1, "one fold per turn: {folds:?}");
    assert!(folds[0].2 > 0, "the fold must save tokens");
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e.payload, EventPayload::CompactionApply(_))),
        "the turn's own event list carries the fold"
    );
    // The recorded range covers the oldest stretch; the recent events stay.
    let latest = events.last().unwrap().seq;
    assert!(folds[0].0 < folds[0].1, "an inclusive pair: {folds:?}");
    assert!(folds[0].1 < latest, "the newest events stay verbatim");

    let after = h.session.derive_history().await.unwrap();
    assert!(
        after.len() + 5 < before + 5,
        "{before} messages should fold to fewer: {}",
        after.len()
    );
    // §12: the summary replaces the past, the present is untouched — the newest
    // exchange still goes out verbatim.
    assert!(after
        .iter()
        .any(|m| m.content.as_text() == Some("the newest question")));
    assert_eq!(after.last().unwrap().content.as_text(), Some("ok"));
    let sent = h
        .adapter
        .last_request()
        .expect("a request went out")
        .messages;
    // The loop sent the compacted view, and it sent exactly what a replay
    // rebuilds — the one message missing is the reply this request produced.
    assert_eq!(sent.len(), after.len() - 1, "loop view == replay view");
    assert!(sent
        .iter()
        .any(|m| m.content.as_text() == Some("the newest question")));
    assert!(sent
        .first()
        .unwrap()
        .content
        .as_text()
        .unwrap()
        .starts_with("[context summary]"));
}

/// §17.2: the fold is written twice on purpose — once as `compaction/apply@1` (the
/// machine-readable record of which event range was replaced) and once as
/// `system/message@1` with reason `prompt_segment`, the sentence the model is actually
/// told. A replay that only had the first could not rebuild the request it was sent.
#[tokio::test]
async fn a_fold_also_leaves_a_system_message_where_it_shortened_the_context() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::new(
        context(dir.path(), 400, CompactionPolicy::Basic),
        vec![text_and_done()],
    )
    .await;
    seed(&h.session, 30).await;
    h.engine.run_turn(&h.session, "latest").await.unwrap();
    let events = h.session.read_all().await.unwrap();

    let notes: Vec<&SessionEvent> = events
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::SystemMessage(_)))
        .collect();
    assert_eq!(notes.len(), 1, "one fold, one system note: {notes:?}");
    let EventPayload::SystemMessage(note) = &notes[0].payload else {
        unreachable!()
    };
    assert_eq!(note.reason, SystemMessageReason::PromptSegment);
    assert_eq!(notes[0].payload.kind(), "system/message@1");
    let body = note.content.as_text().unwrap_or_default();
    assert!(body.starts_with("Context compacted: events "), "{body}");
    // It rides directly after the fold it explains.
    let fold_at = events
        .iter()
        .position(|e| matches!(e.payload, EventPayload::CompactionApply(_)))
        .unwrap();
    assert_eq!(notes[0].seq, events[fold_at].seq + 1);

    // And the next request carries it as a system turn, which is the whole point of
    // the kind: the model is told in words that its context was shortened.
    let sent = h
        .adapter
        .last_request()
        .expect("a request went out")
        .messages;
    assert!(
        sent.iter()
            .any(|m| m.role == Role::System && m.content.as_text() == Some(body)),
        "the compacted note never reached the provider: {sent:?}"
    );
}

#[tokio::test]
async fn the_summary_body_lives_in_the_spill_dir_and_the_event_only_points_at_it() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::new(
        context(dir.path(), 400, CompactionPolicy::Basic),
        vec![text_and_done()],
    )
    .await;
    seed(&h.session, 20).await;
    let events = h
        .engine
        .run_turn(&h.session, "latest")
        .await
        .unwrap()
        .events;
    let reference = summary_ref(&events);

    let spilled = h
        .wiring
        .spill()
        .read(&reference)
        .unwrap()
        .expect("the referenced body exists on disk");
    assert!(
        spilled
            .content
            .as_text()
            .unwrap()
            .contains("earlier message(s)"),
        "{spilled:?}"
    );
    let on_wire = serde_json::to_string(&events).unwrap();
    assert!(
        !on_wire.contains("earlier message(s)"),
        "the log carries a reference, not the summary body"
    );
    assert!(dir.path().join("spill").is_dir());
}

#[tokio::test]
async fn a_history_that_fits_never_writes_a_compaction_event() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::new(
        context(dir.path(), 128_000, CompactionPolicy::Basic),
        vec![text_and_done()],
    )
    .await;
    seed(&h.session, 3).await;
    h.engine.run_turn(&h.session, "short").await.unwrap();
    assert!(compactions(&h.session.read_all().await.unwrap()).is_empty());
    assert!(!dir.path().join("spill").exists(), "nothing spilled");
}

#[tokio::test]
async fn turning_the_policy_off_keeps_the_history_whole() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::new(
        context(dir.path(), 400, CompactionPolicy::Off),
        vec![text_and_done()],
    )
    .await;
    seed(&h.session, 30).await;
    h.engine.run_turn(&h.session, "latest").await.unwrap();
    assert!(compactions(&h.session.read_all().await.unwrap()).is_empty());
    // 30 seeded + the new user message + the assistant reply.
    assert_eq!(h.session.derive_history().await.unwrap().len(), 32);
}

#[tokio::test]
async fn usage_reported_by_the_adapter_reaches_the_turn_and_the_meta() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::new(
        context(dir.path(), 128_000, CompactionPolicy::Basic),
        vec![vec![
            ChatChunk::TextDelta("ok".into()),
            ChatChunk::Usage {
                input_tokens: 120,
                output_tokens: 7,
            },
            ChatChunk::Done,
        ]],
    )
    .await;
    let out = h.engine.run_turn(&h.session, "meter me").await.unwrap();
    assert_eq!(out.usage.input_tokens, 120);
    assert_eq!(out.usage.output_tokens, 7);
    assert_eq!(out.usage.total(), 127);

    let meta = h.session.meta().await.unwrap().expect("meta exists");
    assert_eq!(meta.input_tokens, 120);
    assert_eq!(meta.output_tokens, 7);
}

#[tokio::test]
async fn a_turn_without_reported_usage_still_prices_every_request() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::new(
        context(dir.path(), 128_000, CompactionPolicy::Basic),
        vec![text_and_done()],
    )
    .await;
    let out = h
        .engine
        .run_turn(&h.session, "estimate only")
        .await
        .unwrap();
    assert_eq!(out.usage.total(), 0);
    let meta = h.session.meta().await.unwrap().unwrap();
    assert_eq!(meta.input_tokens, 0);
    assert_eq!(meta.output_tokens, 0);
    // The estimator priced the context, which is what the budget needs (§12).
    let priced: Vec<u32> = out
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::RequestContext(p) => Some(p.tokens),
            _ => None,
        })
        .collect();
    assert_eq!(priced.len(), 1);
    assert!(priced[0] > 0, "{priced:?}");
}

#[tokio::test]
async fn a_replay_rebuilds_the_compacted_context_without_re_running_the_loop() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = context(dir.path(), 400, CompactionPolicy::Basic);
    let h = Harness::new(cfg.clone(), vec![text_and_done()]).await;
    seed(&h.session, 25).await;
    h.engine
        .run_turn(&h.session, "last question")
        .await
        .unwrap();
    let events = h.session.read_all().await.unwrap();
    let warm = h.session.derive_history().await.unwrap();

    // A cold reader: the same log, no projection cache, the same spill dir.
    let spill = SpillStore::new(cfg.spill_dir.clone());
    let (replayed, _) = events_to_history_provenance(&events, Some(&spill));
    assert_eq!(
        warm, replayed,
        "compaction is a derived view, not a rewrite"
    );
    assert!(replayed
        .iter()
        .any(|m| m.content.as_text() == Some("last question")));
    assert_eq!(
        replayed.last().unwrap().content.as_text(),
        Some("ok"),
        "the newest turn survives the fold"
    );
    // The folded head of the replayed history is the spilled summary itself.
    let head = replayed.first().unwrap();
    assert_eq!(head, &spill.read(&summary_ref(&events)).unwrap().unwrap());
}

#[test]
fn the_wiring_follows_the_profile() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        context: ContextConfig {
            window_tokens: 1_000,
            compaction: CompactionPolicy::Off,
            ..ContextConfig::default()
        },
        ..HarnessConfig::default()
    };
    let wiring = ContextWiring::for_config(&cfg);
    assert!(wiring.compaction().is_none());
    assert_eq!(wiring.config().window_tokens, 1_000);
    assert_eq!(wiring.spill().dir(), cfg.context.spill_dir);
}
