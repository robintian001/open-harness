//! `harness-persist` — session persistence backends.
//!
//! SQLite in WAL mode is the primary event store (§5.4, §15); the JSONL
//! frame codec from `harness-core` is kept for export/import only. An
//! in-memory backend ships here as well so other crates can test against
//! the same `SessionPersistence` contract without touching the disk.
//!
//!   * `memory` — `InMemoryPersistence`, the reference implementation
//!   * `schema` — versioned DDL for events / session_meta /
//!     session_projection / replay_snapshots
//!   * `sqlite` — `SqlitePersistence`: pool + WAL + per-append transaction
//!     + projection cache + §15.2 recovery
//!   * `jsonl` — export / import with torn-tail repair
//!   * `audit` — §18 append-only, hash-chained audit channel
//!   * `gate` — §33 `verification_runs`, the durable projection of `gate/result@1`
//!   * `replay` — §15.3 `replay_snapshots` and §34 `replays`
//!   * `update` — §11 `update_manifests`, the durable pending/applied OTA queue

/// §32 change-block table: the durable projection of `file/change@1`.
pub mod attribution;
pub mod audit;
/// §33 verification-run table: the durable projection of `gate/result@1`.
pub mod gate;
pub mod jsonl;
pub mod memory;
/// §15.3 / §34: the snapshot cache and the replay registry, both over the log's database.
pub mod replay;
pub mod schema;
/// §11 / M7 B4: the durable plugin-shipped skill table.
pub mod skill;
pub mod sqlite;
/// §11 / M7 A3: the durable pending/applied manifest queue.
pub mod update;

pub use attribution::SqliteAttributionStore;
pub use audit::{AuditChainStatus, AuditLog, AuditRecord, GENESIS_HASH};
pub use gate::SqliteGateStore;
pub use harness_core::audit::{kinds, AuditEntry, AuditSink, MemoryAuditSink, NullAuditSink};
pub use harness_core::persist::now_ms;
pub use jsonl::{
    decode_repair, encode_all, import_events, import_jsonl_bytes, import_jsonl_file, repair_file,
    ImportReport,
};
pub use memory::InMemoryPersistence;
pub use replay::{SqliteReplayStore, SqliteSnapshotStore};
pub use schema::{migrate, MIGRATIONS, SCHEMA_VERSION};
pub use skill::SqliteSkillStore;
pub use sqlite::{SqliteCheckpointStore, SqliteOptions, SqlitePersistence};
pub use update::SqliteUpdateStore;

/// Open the default store for a session directory: SQLite at
/// `<dir>/sessions.db` (§5.4).
pub async fn default_store(dir: &std::path::Path) -> harness_core::Result<SqlitePersistence> {
    SqlitePersistence::open(dir.join("sessions.db")).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::chat::ChatMessage;
    use harness_core::event::payload::{
        AssistantMessagePayload, Content, EventPayload, FinishReason, StepStartPayload, TurnCause,
        TurnEndPayload, TurnStartPayload, TurnStatus,
    };
    use harness_core::event::SessionEvent;
    use harness_core::ids::{
        AgentId, EventId, MessageId, ModelId, ScopeId, SessionId, StepId, ToolCallId, TurnId,
    };
    use harness_core::llm::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError, ToolSpec};
    use harness_core::loop_engine::{AgentLoop, InvokeOutcome, InvokeStatus, ToolInvoker};
    use harness_core::persist::{EventDraft, Projection, SessionPersistence, SessionStatus};
    use harness_core::session::Session;
    use serde_json::{Map as JsonMap, Value as JsonValue};
    use std::sync::Arc;

    /// A file-backed database whose tempdir is kept alive for the test body.
    struct TestDb {
        _dir: tempfile::TempDir,
        store: Arc<SqlitePersistence>,
    }

    impl TestDb {
        async fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let store = SqlitePersistence::open(dir.path().join("sessions.db"))
                .await
                .unwrap();
            Self {
                _dir: dir,
                store: Arc::new(store),
            }
        }

        fn store(&self) -> Arc<SqlitePersistence> {
            self.store.clone()
        }
    }

    fn turn_start(turn_id: TurnId) -> EventPayload {
        EventPayload::TurnStart(TurnStartPayload {
            turn_id,
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: None,
        })
    }

    #[tokio::test]
    async fn event_roundtrip_keeps_envelope_and_payload() {
        let db = TestDb::new().await;
        let s = db.store();
        let sid = SessionId::new();
        let scope = ScopeId::default_local();
        let parent = EventId::new();
        let first = s
            .append(
                sid,
                &scope,
                turn_start(TurnId::new()),
                &EventDraft::with_parent(parent),
            )
            .await
            .unwrap();
        assert_eq!(first.seq, 1);
        let second = s
            .append(
                sid,
                &scope,
                EventPayload::AssistantMessage(AssistantMessagePayload {
                    message_id: MessageId::new(),
                    content: Content::text("hello"),
                    finish_reason: FinishReason::Stop,
                    tool_calls: Vec::new(),
                }),
                &EventDraft::default(),
            )
            .await
            .unwrap();
        assert_eq!(second.seq, 2);

        let back = s.read(sid, 0, None).await.unwrap();
        assert_eq!(back.len(), 2);
        // Reconstructed from columns + JSON, so equality proves the mapping is
        // lossless for everything the loop relies on.
        assert_eq!(back[0].payload, first.payload);
        assert_eq!(back[0].parent_event_id, Some(parent));
        assert_eq!(back[1].payload, second.payload);
        assert_eq!(back[0].session_id, sid);
        assert_eq!(back[0].scope, scope);
        assert_eq!(back[0].branch.as_str(), "main");
        assert_eq!(s.latest_seq(sid).await.unwrap(), 2);
        let meta = s.meta(sid).await.unwrap().unwrap();
        assert_eq!(meta.last_flush_seq, 2);
        assert_eq!(meta.session_id, sid);
    }

    #[tokio::test]
    async fn read_honours_watermark_and_limit() {
        let db = TestDb::new().await;
        let s = db.store();
        let sid = SessionId::new();
        let scope = ScopeId::default_local();
        for _ in 0..5 {
            s.append(
                sid,
                &scope,
                turn_start(TurnId::new()),
                &EventDraft::default(),
            )
            .await
            .unwrap();
        }
        assert_eq!(s.read(sid, 3, None).await.unwrap().len(), 2);
        assert_eq!(s.read(sid, 0, Some(2)).await.unwrap().len(), 2);
        assert_eq!(s.read(sid, 0, Some(2)).await.unwrap()[1].seq, 2);
    }

    #[tokio::test]
    async fn meta_status_usage_and_projection_persist() {
        let db = TestDb::new().await;
        let s = db.store();
        let sid = SessionId::new();
        s.ensure_session(sid, ScopeId::default_local())
            .await
            .unwrap();
        s.set_status(sid, SessionStatus::Active).await.unwrap();
        s.record_usage(sid, 7, 2).await.unwrap();
        s.record_usage(sid, 1, 1).await.unwrap();
        let meta = s.meta(sid).await.unwrap().unwrap();
        assert_eq!(meta.status, SessionStatus::Active);
        assert_eq!((meta.input_tokens, meta.output_tokens), (8, 3));

        let p = Projection::of(
            4,
            vec![ChatMessage::user("hi"), ChatMessage::assistant("yo")],
        );
        s.save_projection(sid, &p).await.unwrap();
        assert_eq!(s.projection(sid).await.unwrap().unwrap(), p);
        // Overwrite, not duplicate.
        let p2 = Projection::of(5, vec![ChatMessage::user("later")]);
        s.save_projection(sid, &p2).await.unwrap();
        assert_eq!(s.projection(sid).await.unwrap().unwrap(), p2);
        assert!(s
            .set_status(SessionId::new(), SessionStatus::Idle)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn concurrent_appends_across_sessions_leave_no_gap_or_duplicate() {
        let db = TestDb::new().await;
        let s = db.store();
        let sessions: Vec<SessionId> = (0..8).map(|_| SessionId::new()).collect();
        let mut handles = Vec::new();
        for sid in sessions.clone() {
            let s = s.clone();
            handles.push(tokio::spawn(async move {
                let mut seqs = Vec::new();
                for _ in 0..6 {
                    let ev = s
                        .append(
                            sid,
                            &ScopeId::default_local(),
                            turn_start(TurnId::new()),
                            &EventDraft::default(),
                        )
                        .await
                        .unwrap();
                    seqs.push(ev.seq);
                }
                seqs
            }));
        }
        for h in handles {
            let mut seqs = h.await.unwrap();
            seqs.sort_unstable();
            assert_eq!(seqs, (1..=6u64).collect::<Vec<u64>>());
        }
        for sid in sessions {
            assert_eq!(s.read(sid, 0, None).await.unwrap().len(), 6);
        }
    }

    #[tokio::test]
    async fn recover_closes_a_dangling_turn_and_marks_the_session_interrupted() {
        let db = TestDb::new().await;
        let s = db.store();
        let sid = SessionId::new();
        let scope = ScopeId::default_local();
        let turn_id = TurnId::new();
        s.append(sid, &scope, turn_start(turn_id), &EventDraft::default())
            .await
            .unwrap();
        s.append(
            sid,
            &scope,
            EventPayload::StepStart(StepStartPayload {
                turn_id,
                step_id: StepId::new(),
                model: ModelId::new("m"),
            }),
            &EventDraft::default(),
        )
        .await
        .unwrap();
        // turn/start with no turn/end: the process "died" here.
        s.set_status(sid, SessionStatus::Active).await.unwrap();

        let report = s.recover().await.unwrap();
        assert_eq!(report.interrupted_turns, 1);

        let events = s.read(sid, 0, None).await.unwrap();
        // §17.2: recovery also writes a `system/message@1` after the repair, so the
        // closing turn/end is the last *turn* event rather than the last frame.
        let closed = events
            .iter()
            .rev()
            .find(|e| matches!(e.payload, EventPayload::TurnEnd(_)))
            .expect("recovery must close the dangling turn");
        match &closed.payload {
            EventPayload::TurnEnd(p) => {
                assert_eq!(p.turn_id, turn_id);
                assert_eq!(p.status, TurnStatus::Interrupted);
                assert_eq!(p.steps, 1);
            }
            other => panic!("expected turn/end@1 to close the dangling turn, got {other:?}"),
        }
        let attempt = events
            .iter()
            .find(|e| matches!(e.payload, EventPayload::AssistantAttempt(_)))
            .expect("recovery must record the cancelled attempt");
        assert_eq!(attempt.seq, 3);
        assert_eq!(closed.seq, 4);
        let notice = events
            .iter()
            .find(|e| matches!(e.payload, EventPayload::SystemMessage(_)))
            .expect("recovery must state what it repaired (§17.2)");
        assert_eq!(notice.seq, 5);
        assert_eq!(
            s.meta(sid).await.unwrap().unwrap().status,
            SessionStatus::Interrupted
        );
        // Recovery leaves no stale projection behind (§15.2 step 2).
        assert!(s.projection(sid).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn recover_drops_events_past_the_committed_watermark() {
        let db = TestDb::new().await;
        let s = db.store();
        let sid = SessionId::new();
        let scope = ScopeId::default_local();
        s.ensure_session(sid, scope.clone()).await.unwrap();
        let turn_id = TurnId::new();
        s.append(sid, &scope, turn_start(turn_id), &EventDraft::default())
            .await
            .unwrap();
        s.append(
            sid,
            &scope,
            EventPayload::TurnEnd(TurnEndPayload {
                turn_id,
                status: TurnStatus::Completed,
                steps: 1,
                error: None,
            }),
            &EventDraft::default(),
        )
        .await
        .unwrap();
        // A row beyond the sealed watermark imitates a write whose commit never
        // landed; inserted out of band so `append` does not advance the seal.
        sqlx::query(
            "INSERT INTO events(session_id, seq, ts, kind, payload, branch, scope)
             VALUES (?, 3, ?, 'step/start@1', '{}', 'main', ?)",
        )
        .bind(sid.to_string())
        .bind(now_ms())
        .bind(scope.as_str())
        .execute(s.pool())
        .await
        .unwrap();

        let report = s.recover().await.unwrap();
        assert_eq!(report.truncated_events, 1);
        assert_eq!(report.interrupted_turns, 0);
        let kept = s.read(sid, 0, None).await.unwrap();
        assert_eq!(kept.iter().map(|e| e.seq).collect::<Vec<u64>>(), vec![1, 2]);
        assert_eq!(
            s.meta(sid).await.unwrap().unwrap().last_flush_seq,
            2,
            "a complete turn must not be rewritten by recovery"
        );
    }

    #[tokio::test]
    async fn export_jsonl_from_sqlite_decodes_back() {
        let db = TestDb::new().await;
        let s = db.store();
        let sid = SessionId::new();
        for _ in 0..3 {
            s.append(
                sid,
                &ScopeId::default_local(),
                turn_start(TurnId::new()),
                &EventDraft::default(),
            )
            .await
            .unwrap();
        }
        let bytes = s.export_jsonl(sid).await.unwrap();
        let (events, dropped) = crate::jsonl::decode_repair(&bytes).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(dropped, 0);
        assert_eq!(
            events.iter().map(|e| e.seq).collect::<Vec<u64>>(),
            vec![1, 2, 3]
        );
    }

    #[tokio::test]
    async fn reopen_same_file_keeps_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sessions.db");
        let sid = SessionId::new();
        {
            let s = SqlitePersistence::open(&path).await.unwrap();
            s.append(
                sid,
                &ScopeId::default_local(),
                turn_start(TurnId::new()),
                &EventDraft::default(),
            )
            .await
            .unwrap();
        }
        let s = SqlitePersistence::open(&path).await.unwrap();
        assert_eq!(s.read(sid, 0, None).await.unwrap().len(), 1);
        assert_eq!(s.list_sessions().await.unwrap().len(), 1);
        // The WAL was checkpointed away or kept beside the db; either way the
        // file exists where we asked for it.
        assert!(path.exists());
    }

    /// §19: an incremental projection must be bit-identical to a full replay.
    /// Runs the real loop on SQLite and compares the two paths event by event.
    #[tokio::test]
    async fn projection_cache_matches_full_replay_through_the_loop() {
        let db = TestDb::new().await;
        let store = db.store();
        let session = Session::open(store.clone(), SessionId::new(), ScopeId::default_local())
            .await
            .unwrap();
        let engine = AgentLoop::new(
            Arc::new(TwoStepLlm),
            Arc::new(StubInvoker),
            &harness_core::config::LlmConfig::default(),
        );
        let out = engine.run_turn(&session, "read README.md").await.unwrap();
        assert_eq!(out.events.len(), 15);
        let cached = session.derive_history().await.unwrap();
        let replay = session.rebuild_projection().await.unwrap();
        assert_eq!(cached, replay);
        assert_eq!(cached.len(), 4);

        // A second turn keeps appending from the cache; the derived context
        // must still equal a cold replay of all events.
        let second = engine.run_turn(&session, "again").await.unwrap();
        assert_eq!(second.events.len(), 8);
        let after = session.derive_history().await.unwrap();
        let after_replay = session.rebuild_projection().await.unwrap();
        assert_eq!(after, after_replay);
        assert_eq!(after.len(), 6);

        let events: Vec<SessionEvent> = store.read(session.id(), 0, None).await.unwrap();
        assert_eq!(events.len(), 23);
        assert_eq!(events.first().unwrap().seq, 1);
        assert_eq!(events.last().unwrap().seq, 23);
        assert_eq!(
            store
                .meta(session.id())
                .await
                .unwrap()
                .unwrap()
                .last_flush_seq,
            23
        );
    }

    /// Emits a tool call on the first turn and a plain reply afterwards.
    struct TwoStepLlm;
    #[async_trait::async_trait]
    impl LlmAdapter for TwoStepLlm {
        fn name(&self) -> &'static str {
            "two-step"
        }
        async fn chat_stream(&self, req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
            let calls_tool = req
                .messages
                .iter()
                .all(|m| m.role != harness_core::chat::Role::Tool);
            if calls_tool {
                let id = ToolCallId::new();
                Ok(Box::pin(futures::stream::iter(vec![
                    Ok(ChatChunk::ToolCallStart {
                        tool_call_id: id,
                        name: "fs.read".into(),
                    }),
                    Ok(ChatChunk::ToolCallArgsDelta {
                        tool_call_id: id,
                        delta: "{\"path\":\"README.md\"}".into(),
                    }),
                    Ok(ChatChunk::ToolCallEnd { tool_call_id: id }),
                    Ok(ChatChunk::Done),
                ])))
            } else {
                Ok(Box::pin(futures::stream::iter(vec![
                    Ok(ChatChunk::TextDelta("done".into())),
                    Ok(ChatChunk::Done),
                ])))
            }
        }
    }

    struct StubInvoker;
    #[async_trait::async_trait]
    impl ToolInvoker for StubInvoker {
        fn tool_specs(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "fs.read".into(),
                description: "read".into(),
                parameters: JsonValue::Object(JsonMap::new()),
            }]
        }
        fn has_tool(&self, name: &str) -> bool {
            name == "fs.read"
        }
        async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
            InvokeOutcome {
                status: InvokeStatus::Ok,
                content: "contents".into(),
                truncated: false,
                duration_ms: 1,
                error: None,
                changes: Vec::new(),
            }
        }
    }
}
