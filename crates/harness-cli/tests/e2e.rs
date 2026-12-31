//! End-to-end golden test for the mock chat pipeline (§20, §19).
//!
//! Runs the in-process equivalent of `harness-cli chat --provider mock` against
//! the durable SQLite backend, asserts the event kind sequence, reads the log
//! back through a *second* handle (what a later process would see) and
//! round-trips it through the JSONL frame codec. A subprocess smoke test covers
//! the real binary.

use std::process::Command;
use std::sync::Arc;

use harness_core::config::HarnessConfig;
use harness_core::event::payload::EndSeedReason;
use harness_core::event::{decode_line, EventPayload, SessionEvent};
use harness_core::ids::{ScopeId, SessionId};
use harness_core::loop_engine::AgentLoop;
use harness_core::persist::SessionPersistence;
use harness_core::session::{history_hash, split_end_seed, Session};
use harness_llm::MockAdapter;
use harness_persist::{import_jsonl_file, InMemoryPersistence, SqlitePersistence};
use harness_tools::{default_registry, shared_registry, RegistryInvoker};

/// Deterministic, in-process equivalent of `harness-cli chat --provider
/// mock`: runs a scripted two-turn mock (fs.read → final text) against the
/// default registry and asserts the resulting event sequence matches the
/// golden shape.
#[tokio::test]
async fn golden_mock_chat_emits_expected_event_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"# hello harness\n").unwrap();

    // §5.4: SQLite is the source of truth, so the golden runs against it — an
    // in-memory log could only prove the loop is self-consistent.
    let store = SqlitePersistence::open(dir.path().join("sessions.db"))
        .await
        .unwrap();
    let sid = SessionId::new();
    let session = Session::open(Arc::new(store), sid, ScopeId::default_local())
        .await
        .unwrap();
    let adapter = Arc::new(MockAdapter::fs_read_scenario("README.md", "hi"));
    let invoker = Arc::new(RegistryInvoker::new(
        shared_registry(default_registry()),
        workspace,
        None,
    ));
    let cfg = HarnessConfig::default();
    let engine = AgentLoop::new(adapter, invoker, &cfg.llm);

    let out = engine.run_turn(&session, "read README.md").await.unwrap();

    let kinds: Vec<&'static str> = out
        .events
        .iter()
        // The payload union states its own wire kind (§17.2), which is what keeps this
        // list from drifting the next time a kind lands.
        .map(|e| e.payload.kind())
        .collect();

    // The M1 shape is a strict prefix of this sequence; step 2 re-enters
    // RequestHeader/Context before the final assistant message.
    let expected: &[&str] = &[
        "user/message@1",
        "turn/start@1",
        "step/start@1",
        "request/context@1",
        "request/header@1",
        "assistant/message@1",
        "tool/call@1",
        "tool/result@1",
        "step/end@1",
        "step/start@1",
        "request/context@1",
        "request/header@1",
        "assistant/message@1",
        "step/end@1",
        "turn/end@1",
    ];
    assert_eq!(kinds, expected, "actual: {kinds:?}");

    // What the backend persisted must equal what the loop reported, and the
    // JSONL export must decode back byte-for-byte to the same events.
    let persisted = session.read_all().await.unwrap();
    assert_eq!(persisted, out.events);

    // A fresh handle on the same file is what the next process reads: durable,
    // same order, nothing that only lived in this one's cache (§15).
    let reopened = SqlitePersistence::open(dir.path().join("sessions.db"))
        .await
        .unwrap();
    let reread = reopened.read(sid, 0, None).await.unwrap();
    assert_eq!(reread, out.events);
    assert_eq!(
        reopened.latest_seq(sid).await.unwrap(),
        out.events.len() as u64
    );

    let bytes = session.export_jsonl().await.unwrap();
    let mut reader = std::io::BufReader::new(std::io::Cursor::new(bytes));
    let mut back: Vec<SessionEvent> = Vec::new();
    while let Some(ev) = decode_line(&mut reader).unwrap() {
        back.push(ev);
    }
    // §17.2: an export is the log *plus* one seal frame that describes the file, so
    // the round-trip comparison is against the log and the seal is checked apart.
    let (back, seal) = split_end_seed(back);
    assert_eq!(back.len(), out.events.len());
    for (a, b) in back.iter().zip(out.events.iter()) {
        assert_eq!(a.seq, b.seq);
        assert_eq!(a, b);
    }
    let seal = seal.expect("an export carries its own end seed");
    let EventPayload::SessionEndSeed(seed) = &seal.payload else {
        panic!("the trailing frame of an export must be the end seed");
    };
    assert_eq!(seed.seed_ref.reason, EndSeedReason::Exported);
    assert_eq!(seed.seed_ref.last_seq, out.events.len() as u64);
    // The seal addresses the frame just past the log it describes (§17.1).
    assert_eq!(seal.seq, seed.seed_ref.last_seq + 1);
    // `context_hash` is the derived history of the file, which a reader can only
    // check against the live session if the two paths really agree (§19).
    assert_eq!(
        seed.seed_ref.context_hash.as_deref(),
        Some(history_hash(&session.derive_history().await.unwrap()).as_str())
    );
    // Sealing an export must not close the session — the log stays open (§17.2).
    assert!(!session.is_closed().await.unwrap());

    // The derived history is a replay of the log, not a hand-built list:
    // user input, assistant tool call, tool result, final assistant text.
    let history = session.derive_history().await.unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(history[0].role, harness_core::chat::Role::User);
    assert!(history[3]
        .content
        .as_text()
        .is_some_and(|t| t.contains("hi")));
}

/// Verifies the `harness-cli` binary actually runs end-to-end via subprocess
/// with `--provider mock --no-stream`. Skipped if the binary is unavailable
/// (e.g. when running `cargo test --lib` in isolation).
#[test]
fn cli_binary_chat_smoke() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"hi\n").unwrap();

    let output = Command::new(&bin)
        // Pin the shell off so this structural smoke test keeps exercising the
        // single-tool fs.read mock path (15 events) independently of bash's
        // default; bash registration/execution is covered in harness-tools.
        .env("HARNESS_ENABLE_BASH", "0")
        .args([
            "--workspace",
            workspace.to_str().unwrap(),
            "--session-dir",
            dir.path().to_str().unwrap(),
            "--json",
            "chat",
            "--provider",
            "mock",
            "--no-stream",
            "--",
            "read README.md",
        ])
        .output()
        .expect("run harness-cli");
    assert!(
        output.status.success(),
        "cli failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("turn/end@1"), "unexpected output: {stdout}");
    // Every printed line is one decoded event envelope.
    let lines: Vec<&str> = stdout.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 15, "unexpected event count: {lines:?}");
    for line in &lines {
        let v: serde_json::Value =
            serde_json::from_str(line).unwrap_or_else(|e| panic!("not a JSON event ({e}): {line}"));
        assert!(v["kind"].is_string(), "missing kind in {v}");
        assert!(v["seq"].is_number(), "missing seq in {v}");
    }

    // §5.4: the run must be durable in SQLite, visible to a *later* process.
    let sid = serde_json::from_str::<serde_json::Value>(lines[0]).unwrap()["session_id"]
        .as_str()
        .expect("session_id in first event")
        .to_string();
    assert!(
        dir.path().join("sessions.db").exists(),
        "chat did not write the SQLite store"
    );

    let listed = Command::new(&bin)
        .args([
            "--session-dir",
            dir.path().to_str().unwrap(),
            "session",
            "list",
        ])
        .output()
        .expect("run harness-cli session list");
    assert!(listed.status.success());
    assert!(
        String::from_utf8_lossy(&listed.stdout).contains(&sid),
        "session list lost the persisted session: {}",
        String::from_utf8_lossy(&listed.stdout)
    );

    let exported = Command::new(&bin)
        .args([
            "--session-dir",
            dir.path().to_str().unwrap(),
            "session",
            "export",
            &sid,
        ])
        .output()
        .expect("run harness-cli session export");
    assert!(exported.status.success());
    let export = String::from_utf8_lossy(&exported.stdout);
    let events: Vec<serde_json::Value> = export
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("exported line is JSON"))
        .collect();
    // 15 turn events + the §17.2 seal frame.
    assert_eq!(
        events.len(),
        16,
        "export must replay the whole turn and seal it"
    );
    assert_eq!(
        events
            .iter()
            .map(|e| e["seq"].as_u64().unwrap())
            .collect::<Vec<u64>>(),
        (1..=16u64).collect::<Vec<u64>>(),
        "exported seq must be dense and ordered"
    );
    assert_eq!(events[14]["kind"], "turn/end@1");
    assert_eq!(events[15]["kind"], "session/end-seed@1");
    assert_eq!(events[15]["data"]["seed_ref"]["reason"], "exported");
    assert_eq!(events[15]["data"]["seed_ref"]["last_seq"], 15);
}

/// §7-2: the default streaming path prints each event the moment it lands, but
/// the durable log must be indistinguishable from `--no-stream` (§19).
#[test]
fn cli_stream_and_no_stream_persist_the_same_events() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"hi\n").unwrap();

    let chat = |extra: &str| {
        let mut args = vec![
            "--workspace".to_string(),
            workspace.to_str().unwrap().to_string(),
            "--session-dir".to_string(),
            dir.path().to_str().unwrap().to_string(),
            "--json".to_string(),
        ];
        if !extra.is_empty() {
            args.push(extra.to_string());
        }
        args.extend([
            "chat".to_string(),
            "--provider".to_string(),
            "mock".to_string(),
            "--".to_string(),
            "read README.md".to_string(),
        ]);
        let out = Command::new(&bin)
            // Keep both runs on the deterministic fs.read mock path; see the note
            // in `cli_binary_chat_smoke` about decoupling from bash's default.
            .env("HARNESS_ENABLE_BASH", "0")
            .args(&args)
            .output()
            .expect("run harness-cli chat");
        assert!(
            out.status.success(),
            "stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };

    let streamed = chat("");
    let buffered = chat("--no-stream");

    let kinds = |raw: &str| -> Vec<(u64, String)> {
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<serde_json::Value>(l).expect("event line is JSON"))
            .map(|v| {
                (
                    v["seq"].as_u64().unwrap(),
                    v["kind"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    };

    let a = kinds(&streamed);
    let b = kinds(&buffered);
    assert_eq!(a.len(), 15, "streamed stdout: {streamed}");
    assert_eq!(a, b, "streaming changed the emitted events");
    assert_eq!(
        a.iter().map(|(seq, _)| *seq).collect::<Vec<u64>>(),
        (1..=15u64).collect::<Vec<u64>>()
    );
}

/// §15.2 + `session cancel`: a turn that a previous process died inside is
/// closed as `interrupted` by a later run, durably.
#[tokio::test]
async fn cli_session_cancel_closes_an_abandoned_turn() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("sessions.db");
    let store = Arc::new(harness_persist::SqlitePersistence::open(&db).await.unwrap());
    let sid = SessionId::new();
    let session = Session::open(store.clone(), sid, ScopeId::default_local())
        .await
        .unwrap();
    session
        .append(EventPayload::UserMessage(
            harness_core::event::payload::UserMessagePayload {
                message_id: harness_core::ids::MessageId::new(),
                content: harness_core::event::payload::Content::text("unfinished"),
                attachments: Vec::new(),
            },
        ))
        .await
        .unwrap();
    session
        .append(EventPayload::TurnStart(
            harness_core::event::payload::TurnStartPayload {
                turn_id: harness_core::ids::TurnId::new(),
                agent_id: harness_core::ids::AgentId::new(),
                cause: harness_core::event::payload::TurnCause::UserInput,
                input: None,
            },
        ))
        .await
        .unwrap();
    // The process dies with the turn open: no turn/end@1 exists.
    drop(session);
    drop(store);

    let cancelled = Command::new(&bin)
        .args([
            "--session-dir",
            dir.path().to_str().unwrap(),
            "session",
            "cancel",
            &sid.to_string(),
        ])
        .output()
        .expect("run harness-cli session cancel");
    assert!(
        cancelled.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&cancelled.stderr)
    );
    let note = String::from_utf8_lossy(&cancelled.stdout);
    assert!(
        note.contains("closed 1 dangling turn"),
        "unexpected cancel output: {note}"
    );
    assert!(
        note.contains("status=interrupted"),
        "unexpected status: {note}"
    );

    // The repair is durable, not just a log line.
    let exported = Command::new(&bin)
        .args([
            "--session-dir",
            dir.path().to_str().unwrap(),
            "session",
            "export",
            &sid.to_string(),
        ])
        .output()
        .expect("run harness-cli session export");
    assert!(exported.status.success());
    let events: Vec<serde_json::Value> = String::from_utf8_lossy(&exported.stdout)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("exported line is JSON"))
        .collect();
    // §17.2: four repaired frames, the crash-recovery notice the store appended,
    // and the export's own seal.
    assert_eq!(events.len(), 6, "repairs must be persisted: {events:?}");
    assert_eq!(events[2]["kind"], "assistant/attempt@1");
    assert_eq!(events[2]["data"]["status"], "cancelled");
    assert_eq!(events[3]["kind"], "turn/end@1");
    assert_eq!(events[3]["data"]["status"], "interrupted");
    assert_eq!(events[4]["kind"], "system/message@1");
    assert_eq!(events[4]["data"]["reason"], "policy");
    let recovery_note = events[4]["data"]["content"]["text"]
        .as_str()
        .unwrap_or_default();
    assert!(
        recovery_note.contains("Recovered from an unclean shutdown: 1 turn(s)"),
        "the recovery notice must say what was repaired: {recovery_note}"
    );
    assert_eq!(events[5]["kind"], "session/end-seed@1");
    assert_eq!(events[5]["data"]["seed_ref"]["reason"], "exported");
    assert_eq!(events[5]["data"]["seed_ref"]["last_seq"], 5);
}

/// §5.4: `session export --out FILE` archives the frame stream, and that file is
/// a complete description of the session — importing it into an empty store
/// rebuilds the same events, in the same order.
#[tokio::test]
async fn cli_exported_file_imports_back_event_for_event() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"hi\n").unwrap();

    let run = |args: &[&str]| {
        let out = Command::new(&bin)
            .args([
                "--workspace",
                workspace.to_str().unwrap(),
                "--session-dir",
                dir.path().to_str().unwrap(),
                "--json",
            ])
            .args(args)
            .output()
            .expect("run harness-cli");
        assert!(
            out.status.success(),
            "stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };

    let emitted = run(&[
        "chat",
        "--provider",
        "mock",
        "--no-stream",
        "--",
        "read README.md",
    ]);
    let sid = emitted
        .lines()
        .next()
        .and_then(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .and_then(|v| v["session_id"].as_str().map(str::to_string))
        .expect("session id in the first event");

    let archive = dir.path().join("archive.jsonl");
    let note = run(&[
        "session",
        "export",
        &sid,
        "--out",
        archive.to_str().unwrap(),
    ]);
    assert!(archive.exists(), "--out must write the archive");

    let source = SqlitePersistence::open(dir.path().join("sessions.db"))
        .await
        .unwrap();
    let stored = source
        .read(sid.parse::<SessionId>().unwrap(), 0, None)
        .await
        .unwrap();
    // The note reports frames it actually decoded back, not a byte heuristic.
    let announced: u64 = note
        .split_whitespace()
        .filter_map(|t| t.parse().ok())
        .next()
        .expect("export note announces the frame count");
    assert_eq!(announced as usize, stored.len(), "note={note}");

    let fresh = InMemoryPersistence::new();
    let report = import_jsonl_file(&fresh, sid.parse::<SessionId>().unwrap(), &archive)
        .await
        .unwrap();
    assert_eq!(report.imported as usize, stored.len(), "{}", note.trim());
    assert_eq!(report.dropped_bytes, 0, "the archive was intact");
    // §17.4: nothing was lifted (the archive is current) and the seal frame is
    // counted as a seal, not as an imported event.
    assert_eq!(report.migrated, 0, "a current archive needs no migration");
    assert_eq!(
        report.sealed, 1,
        "the archive's end seed must be recognised"
    );
    let imported = fresh
        .read(sid.parse::<SessionId>().unwrap(), 0, None)
        .await
        .unwrap();
    // `append` assigns seq and ts inside the transaction (§17.1), so an import
    // re-stamps the clock but must keep the order and every payload byte.
    let shape = |ev: &SessionEvent| (ev.seq, ev.session_id.to_string(), ev.payload.clone());
    assert_eq!(
        imported.iter().map(shape).collect::<Vec<_>>(),
        stored.iter().map(shape).collect::<Vec<_>>(),
        "an import rebuilds the same turn"
    );
    assert_eq!(
        imported.iter().map(|e| e.seq).collect::<Vec<u64>>(),
        (1..=stored.len() as u64).collect::<Vec<u64>>()
    );
}

/// M4 orchestration subcommands run against the real binary (in-memory store),
/// each recording its typed events so the printed stream is the assertion.
#[test]
fn cli_orchestration_subcommands_emit_events() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();

    let run = |args: &[&str]| {
        let out = Command::new(&bin)
            .args(["--workspace", workspace.to_str().unwrap()])
            .args(["--set", "session.backend=memory"])
            .args(args)
            .output()
            .expect("run harness-cli");
        assert!(
            out.status.success(),
            "failed: {:?}\n{}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).to_string()
    };

    let spawn = run(&["agent", "spawn", "--", "summarize the log"]);
    assert!(spawn.contains("status=Completed"), "{spawn}");
    assert!(spawn.contains("subagent/spawn@1"), "{spawn}");
    assert!(spawn.contains("subagent/result@1"), "{spawn}");

    let team = run(&[
        "team",
        "assign",
        "--role",
        "reviewer",
        "--task",
        "review PR",
    ]);
    assert!(team.contains("assigned team/"), "{team}");
    assert!(team.contains("team/assign@1"), "{team}");

    let spec = dir.path().join("wf.toml");
    std::fs::write(
        &spec,
        "[[phases]]\nname=\"a\"\nunits=[\"x\"]\n\n[[phases]]\nname=\"b\"\nkind=\"barrier\"\nunits=[\"y\",\"z\"]\ndepends_on=[\"a\"]\n",
    )
    .unwrap();
    let wf = run(&["workflow", "run", spec.to_str().unwrap()]);
    assert!(wf.contains("workflow completed phases"), "{wf}");
    for need in ["a Start", "a End", "b Start", "b End"] {
        assert!(wf.contains(need), "missing {need}:\n{wf}");
    }

    let plugins = run(&["plugin", "list"]);
    // No plugins are linked into the CLI, so the honest output is the empty note.
    assert!(
        plugins.contains("(no plugins registered or declared)"),
        "{plugins}"
    );
}

// ---------------------------------------------------------------------------
// §22.1 checkpoints across two processes. The parked turn runs in-process with the
// wiring `harness-cli chat` uses (durable prewarm + the poller that imports gates,
// mirrors the hit and reads a release back), while `checkpoint arm` /
// `checkpoint release` and the *second* `chat` go through the real binary, so the two
// processes share nothing but the SQLite file.
// ---------------------------------------------------------------------------

use std::time::Duration;

use harness_core::checkpoint::{
    CheckpointStatus, CheckpointStore, CheckpointWatch, ReleaseDirective,
};
use harness_core::event::payload::{CheckpointTransition, TurnStatus};
use harness_core::ids::CheckpointId;
use harness_core::llm::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError};
use harness_core::loop_engine::TurnOptions;
use harness_core::session::manager::SessionManager;

/// Hands out one streamed reply per permit, so the test decides exactly when a step may
/// finish. §17.1 ids are random, so a checkpoint can only name an event that has already
/// landed — the turn has to still be in flight when the arm arrives (§22.1 / D6), and a
/// blocked call makes that ordering deterministic instead of raced.
struct GatedAdapter {
    gate: Arc<tokio::sync::Semaphore>,
    text: String,
}

#[async_trait::async_trait]
impl LlmAdapter for GatedAdapter {
    fn name(&self) -> &'static str {
        "gated"
    }

    async fn chat_stream(
        &self,
        _req: ChatRequest,
    ) -> std::result::Result<ChunkStream<'static>, LlmError> {
        let gate = self.gate.clone();
        let text = self.text.clone();
        Ok(Box::pin(futures::stream::unfold(0u32, move |i| {
            let gate = gate.clone();
            let text = text.clone();
            async move {
                match i {
                    0 => {
                        // Take the permit for good: dropping it would hand it back and let
                        // the next call through on its own, and the whole point here is that
                        // the run is still inside the call when a gate gets armed (§22.1).
                        let Ok(permit) = gate.acquire_owned().await else {
                            return None;
                        };
                        permit.forget();
                        Some((Ok(ChatChunk::TextDelta(text)), 1))
                    }
                    1 => Some((Ok(ChatChunk::Done), 2)),
                    _ => None,
                }
            }
        })))
    }
}

/// `harness-cli chat`'s poller, tick for tick: import gates armed after the run started,
/// mirror the park onto the row so a stranger can see it, and wake on a release written
/// by another process (§22.1, §15.2 step 5).
fn spawn_chat_poller(
    registry: Arc<dyn CheckpointStore>,
    watch: Arc<CheckpointWatch>,
    sid: SessionId,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut mirrored: Option<CheckpointId> = None;
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            if let Ok(fresh) = registry.list_armed(Some(sid)).await {
                for cp in fresh {
                    watch.arm(cp);
                }
            }
            let Some(id) = watch.waiting_on() else {
                continue;
            };
            let Ok(Some(cp)) = registry.get(id).await else {
                continue;
            };
            match cp.status {
                CheckpointStatus::Armed => {
                    if mirrored != Some(id)
                        && registry
                            .set_checkpoint_status(id, CheckpointStatus::Hit)
                            .await
                            .is_ok()
                    {
                        mirrored = Some(id);
                    }
                }
                CheckpointStatus::Hit => mirrored = Some(id),
                CheckpointStatus::Released => {
                    watch.release(id, ReleaseDirective::Advance { text: None });
                    mirrored = None;
                }
                CheckpointStatus::Cleared => {
                    watch.clear(id);
                    mirrored = None;
                }
            }
        }
    })
}

/// Poll the durable log for the first event matching `f` at or after `from_seq`.
async fn wait_for(
    session: &Session,
    from_seq: u64,
    what: &str,
    mut f: impl FnMut(&SessionEvent) -> bool,
) -> SessionEvent {
    for tick in 0..400 {
        let all = session.read_all().await.unwrap();
        let found = all
            .iter()
            .filter(|e| e.seq >= from_seq)
            .find(|e| f(e))
            .cloned();
        if let Some(ev) = found {
            return ev;
        }
        // On a timeout the log itself is the diagnosis: seq, kind and anchor.
        let seen: Vec<String> = all
            .iter()
            .filter(|e| e.seq >= from_seq)
            .map(|e| {
                format!(
                    "{} {}{}",
                    e.seq,
                    serde_json::to_value(&e.payload)
                        .ok()
                        .and_then(|v| v["kind"].as_str().map(str::to_string))
                        .unwrap_or_else(|| "?".into()),
                    e.event_id.map(|i| format!(" @{i}")).unwrap_or_default()
                )
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(25)).await;
        if tick == 399 {
            panic!("no event for {what} within 10s; tail: {seen:?}");
        }
    }
    unreachable!()
}

/// Wait for the durable checkpoint row to reach `want`. The poller mirrors the park and
/// reads a release on its own tick, so this is the ordering under test rather than a hope.
async fn wait_row_status(
    registry: &Arc<dyn CheckpointStore>,
    id: CheckpointId,
    want: CheckpointStatus,
    why: &str,
) {
    for _ in 0..200 {
        let got = registry
            .get(id)
            .await
            .unwrap()
            .expect("the row exists")
            .status;
        if got == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("checkpoint {id} never reached {} ({why})", want.as_str());
}

#[tokio::test(flavor = "multi_thread")]
async fn cli_checkpoint_gate_parks_a_run_until_it_is_released() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"# hello harness\n").unwrap();
    let session_dir = dir.path().to_str().unwrap().to_string();
    let ws_arg = workspace.to_str().unwrap().to_string();
    // `(ok, printed)` for one `harness-cli` invocation against the same store the test
    // holds open. `block_in_place` keeps the parked turn's task running while it waits.
    let cli = |args: &[&str]| -> (bool, String) {
        let bin = bin.clone();
        let session_dir = session_dir.clone();
        let ws_arg = ws_arg.clone();
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let out = tokio::task::block_in_place(move || {
            Command::new(&bin)
                .args(["--session-dir", &session_dir, "--workspace", &ws_arg])
                .args(&args)
                .output()
                .expect("run harness-cli")
        });
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.success(), text)
    };

    let store = SqlitePersistence::open(dir.path().join("sessions.db"))
        .await
        .unwrap();
    let registry: Arc<dyn CheckpointStore> = store
        .checkpoint_store()
        .expect("the sqlite backend carries the checkpoint table");
    let mgr = SessionManager::new(Arc::new(store));
    let sid = SessionId::new();
    let session = mgr.open(sid).await.unwrap();
    let cfg = HarnessConfig::default();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let adapter: Arc<dyn LlmAdapter> = Arc::new(GatedAdapter {
        gate: gate.clone(),
        text: "the parked answer".into(),
    });
    let engine = AgentLoop::new(
        adapter,
        Arc::new(RegistryInvoker::new(
            shared_registry(default_registry()),
            workspace.clone(),
            None,
        )),
        &cfg.llm,
    );
    let watch = Arc::new(CheckpointWatch::new());
    let poller = spawn_chat_poller(registry.clone(), watch.clone(), sid);

    // ---- turn 1: armed by another process, released with an inserted instruction.
    let mut handle = engine.start_turn_opts(
        &session,
        "read README.md",
        TurnOptions::default().with_checkpoints(watch.clone(), None),
    );
    let turn1 = tokio::spawn(async move {
        while handle.updates.recv().await.is_some() {}
        handle.join().await
    });
    let header = wait_for(&session, 0, "request/header@1", |e| {
        matches!(&e.payload, EventPayload::RequestHeader(_))
    })
    .await;
    let anchor = header.event_id.expect("the backend mints an id");
    let (ok, armed) = cli(&[
        "checkpoint",
        "arm",
        "--session",
        &sid.to_string(),
        "--at",
        &anchor.to_string(),
    ]);
    assert!(ok, "arm failed: {armed}");
    let gate_a: CheckpointId = armed
        .split_whitespace()
        .nth(1)
        .expect("arm prints the checkpoint id")
        .parse()
        .unwrap();
    assert!(armed.contains(&format!("on session {sid}")), "{armed}");
    // One poller tick to import a gate this process did not arm. Nothing can pass the
    // anchor meanwhile: the reply is still waiting on the semaphore.
    tokio::time::sleep(Duration::from_millis(400)).await;
    gate.add_permits(1);

    let hit = wait_for(&session, 0, "checkpoint/hit@1(hit)", |e| {
        matches!(&e.payload, EventPayload::CheckpointHit(p) if p.transition == CheckpointTransition::Hit)
    })
    .await;
    let hit_of = match &hit.payload {
        EventPayload::CheckpointHit(p) => p.clone(),
        other => panic!("expected a checkpoint hit, got {other:?}"),
    };
    assert_eq!(hit_of.checkpoint_id, gate_a, "{hit_of:?}");
    assert_eq!(hit_of.at_event_id, anchor, "the run parks on its anchor");
    assert!(
        watch.is_waiting(),
        "parked, not merely busy — that is what makes 1011 observable (§22.1)"
    );
    // The park is mirrored onto the row, so a process that never saw the run can find it.
    wait_row_status(
        &registry,
        gate_a,
        CheckpointStatus::Hit,
        "the poller mirrors the hit (§22.1)",
    )
    .await;

    // A second run refuses to write past a gate it does not own. Over the wire the same
    // condition answers 1011 (§24.2); the CLI prints the id and how to answer it.
    let (ok, refused) = cli(&[
        "chat",
        "--resume",
        &sid.to_string(),
        "--provider",
        "mock",
        "--no-stream",
        "--",
        "second question",
    ]);
    assert!(!ok, "a parked session must refuse a second run: {refused}");
    assert!(refused.contains("checkpoint waiting"), "{refused}");
    assert!(refused.contains(&gate_a.to_string()), "{refused}");
    assert!(
        refused.contains("checkpoint release"),
        "the refusal has to name the way out: {refused}"
    );
    assert!(watch.is_waiting(), "refusing must not disturb the park");

    // Release with an instruction: the *same* turn continues, and the instruction is
    // filed on the log behind the anchor rather than only held in memory (§22.1).
    assert!(
        watch.release(
            gate_a,
            ReleaseDirective::Advance {
                text: Some("and cite the readme".into())
            }
        ),
        "the turn is parked on this gate"
    );
    let out1 = tokio::time::timeout(Duration::from_secs(20), turn1)
        .await
        .expect("the parked turn stays parked until somebody answers it")
        .unwrap()
        .expect("turn 1");
    assert_eq!(out1.status, TurnStatus::Completed);
    assert!(out1.final_text.contains("the parked answer"), "{:?}", out1);
    let transitions: Vec<CheckpointTransition> = out1
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::CheckpointHit(p) => Some(p.transition),
            _ => None,
        })
        .collect();
    assert_eq!(
        transitions,
        vec![CheckpointTransition::Hit, CheckpointTransition::Released],
        "a replay has to show both sides of the suspension (§5.1)"
    );
    let user_texts: Vec<String> = out1
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::UserMessage(p) => p.content.as_text().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        user_texts.iter().any(|t| t == "and cite the readme"),
        "the released instruction belongs on the log: {user_texts:?}"
    );
    // The released gate is spent: the session takes work again.
    let (ok, listed) = cli(&["session", "list"]);
    assert!(ok, "{listed}");

    // ---- turn 2: released by another process, through the durable row alone.
    let base = session.read_all().await.unwrap().len() as u64;
    let mut handle = engine.start_turn_opts(
        &session,
        "read README.md again",
        TurnOptions::default().with_checkpoints(watch.clone(), None),
    );
    let turn2 = tokio::spawn(async move {
        while handle.updates.recv().await.is_some() {}
        handle.join().await
    });
    let header2 = wait_for(&session, base + 1, "turn 2 request/header@1", |e| {
        matches!(&e.payload, EventPayload::RequestHeader(_))
    })
    .await;
    let anchor2 = header2.event_id.unwrap();
    let (ok, armed2) = cli(&[
        "checkpoint",
        "arm",
        "--session",
        &sid.to_string(),
        "--at",
        &anchor2.to_string(),
    ]);
    assert!(ok, "arm failed: {armed2}");
    let gate_b: CheckpointId = armed2.split_whitespace().nth(1).unwrap().parse().unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    gate.add_permits(1);
    wait_for(&session, base + 1, "turn 2 hit", |e| {
        matches!(&e.payload, EventPayload::CheckpointHit(p) if p.transition == CheckpointTransition::Hit)
    })
    .await;
    // The other process only has the row to go by, so wait for the park to be on it.
    wait_row_status(
        &registry,
        gate_b,
        CheckpointStatus::Hit,
        "the second park is mirrored too",
    )
    .await;
    let (ok, released) = cli(&[
        "checkpoint",
        "release",
        &gate_b.to_string(),
        "--next",
        "continue",
    ]);
    assert!(ok, "release failed: {released}");
    assert!(released.contains("released"), "{released}");
    assert!(
        released.contains("within 200 ms"),
        "the release has to say how it reaches the parked run: {released}"
    );
    let out2 = tokio::time::timeout(Duration::from_secs(20), turn2)
        .await
        .expect("the row-driven release resumes the turn")
        .unwrap()
        .expect("turn 2");
    assert_eq!(out2.status, TurnStatus::Completed);
    assert_eq!(
        out2.events
            .iter()
            .filter(|e| matches!(&e.payload, EventPayload::UserMessage(_)))
            .count(),
        1,
        "a cross-process release cannot carry an instruction: the row has no directive column"
    );
    poller.abort();
}

/// The `checkpoint` subcommand lifecycle against a durable session: arming refuses an
/// anchor that is not in the log, listing shows what is armed, clearing settles it, and
/// answering an unknown id is an error rather than a silent no-op (§14.3, §22.1).
#[test]
fn cli_checkpoint_subcommands_arm_list_clear() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"hi\n").unwrap();
    let run = |args: &[&str]| -> (bool, String) {
        let out = Command::new(&bin)
            .args([
                "--session-dir",
                dir.path().to_str().unwrap(),
                "--workspace",
                workspace.to_str().unwrap(),
            ])
            .args(args)
            .output()
            .expect("run harness-cli");
        (
            out.status.success(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            ),
        )
    };

    let (ok, chat) = run(&[
        "chat",
        "--provider",
        "mock",
        "--no-stream",
        "--json",
        "--",
        "read README.md",
    ]);
    assert!(ok, "chat failed: {chat}");
    let events: Vec<serde_json::Value> = chat
        .lines()
        .filter(|l| l.contains("\"kind\""))
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let sid = events[0]["session_id"].as_str().unwrap().to_string();
    let anchor = events
        .iter()
        .find(|e| e["kind"] == "turn/end@1")
        .and_then(|e| e["event_id"].as_str())
        .expect("the turn ended with an id")
        .to_string();

    let (ok, out) = run(&["checkpoint", "list", "--session", &sid]);
    assert!(ok && out.contains("no armed checkpoints"), "{out}");

    let (ok, out) = run(&["checkpoint", "arm", "--session", &sid, "--at", &anchor]);
    assert!(ok, "{out}");
    let cp: CheckpointId = out.split_whitespace().nth(1).unwrap().parse().unwrap();
    assert!(out.starts_with(&format!("armed {cp}")), "{out}");

    let (ok, out) = run(&["checkpoint", "list", "--session", &sid]);
    assert!(ok, "{out}");
    assert!(
        out.contains(&cp.to_string()) && out.contains("armed"),
        "{out}"
    );

    // An anchor from another session cannot park anything (§22.1), and an unknown
    // checkpoint id is an error the caller can act on rather than a silent success.
    let (ok, out) = run(&[
        "checkpoint",
        "arm",
        "--session",
        &sid,
        "--at",
        &harness_core::ids::EventId::new().to_string(),
    ]);
    assert!(!ok, "arming a foreign anchor must fail: {out}");
    let (ok, out) = run(&[
        "checkpoint",
        "release",
        &CheckpointId::new().to_string(),
        "--next",
        "continue",
    ]);
    assert!(!ok && out.contains("checkpoint not found"), "{out}");

    let (ok, out) = run(&[
        "checkpoint",
        "release",
        &cp.to_string(),
        "--next",
        "insert",
        "--text",
        "and cite the readme",
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("never hit"), "{out}");
    assert!(
        out.contains("dropped at the process boundary"),
        "the CLI must not pretend an instruction crossed processes: {out}"
    );

    let (ok, out) = run(&["checkpoint", "arm", "--session", &sid, "--at", &anchor]);
    assert!(ok, "{out}");
    let cp2: CheckpointId = out.split_whitespace().nth(1).unwrap().parse().unwrap();
    let (ok, out) = run(&["checkpoint", "clear", &cp2.to_string()]);
    assert!(ok && out.contains("cleared"), "{out}");
    let (ok, out) = run(&["checkpoint", "list", "--session", &sid]);
    assert!(ok && out.contains("no armed checkpoints"), "{out}");
}

/// §18: this front door has no RPC layer to record actions for it, so the commands
/// themselves write the rows. A chat run, an export and a checkpoint arm/clear all have
/// to show up in the same append-only chain the server keeps — and it must still verify.
#[tokio::test]
async fn cli_actions_land_in_the_audit_chain() {
    let bin = match std::env::var("CARGO_BIN_EXE_harness-cli") {
        Ok(p) => p,
        Err(_) => return,
    };
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"hi\n").unwrap();
    let run = |args: &[&str]| -> (bool, String) {
        let out = Command::new(&bin)
            .args([
                "--session-dir",
                dir.path().to_str().unwrap(),
                "--workspace",
                workspace.to_str().unwrap(),
            ])
            .args(args)
            .output()
            .expect("run harness-cli");
        (
            out.status.success(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            ),
        )
    };

    let (ok, chat) = run(&[
        "chat",
        "--provider",
        "mock",
        "--no-stream",
        "--json",
        "--",
        "read README.md",
    ]);
    assert!(ok, "chat failed: {chat}");
    let events: Vec<serde_json::Value> = chat
        .lines()
        .filter(|l| l.contains("\"kind\""))
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let sid = events[0]["session_id"].as_str().unwrap().to_string();
    let anchor = events
        .iter()
        .find(|e| e["kind"] == "turn/end@1")
        .and_then(|e| e["event_id"].as_str())
        .expect("the turn ended with an id")
        .to_string();

    let (ok, out) = run(&["session", "export", &sid]);
    assert!(ok, "{out}");
    let (ok, out) = run(&["checkpoint", "arm", "--session", &sid, "--at", &anchor]);
    assert!(ok, "{out}");
    let cp: CheckpointId = out.split_whitespace().nth(1).unwrap().parse().unwrap();
    let (ok, out) = run(&["checkpoint", "clear", &cp.to_string()]);
    assert!(ok, "{out}");

    // Read the chain back through a second handle: an audit row a later process cannot
    // find is not an audit trail.
    let store = SqlitePersistence::open(dir.path().join("sessions.db"))
        .await
        .unwrap();
    let audit = store.audit_log();
    let rows = audit.list(None, None, 200).await.unwrap();
    let kinds: Vec<&str> = rows.iter().map(|r| r.kind.as_str()).collect();
    for want in [
        "session/start",
        "session/export",
        "checkpoint/set",
        "checkpoint/clear",
    ] {
        assert!(kinds.contains(&want), "missing {want} in {kinds:?}");
    }
    assert_eq!(
        rows.iter().filter(|r| r.kind == "session/start").count(),
        1,
        "one chat run is one row: {kinds:?}"
    );
    // Every row names who did it and belongs to the config's default partition.
    assert!(
        rows.iter().all(|r| !r.actor.is_empty()),
        "an audit row without an actor: {rows:?}"
    );
    assert!(
        rows.iter()
            .all(|r| r.scope == ScopeId::default_local().as_str()),
        "{rows:?}"
    );
    let statuses = audit.verify_all().await.unwrap();
    assert!(
        statuses.iter().all(|s| s.ok),
        "the CLI's own writes must not break the chain: {statuses:?}"
    );
}
