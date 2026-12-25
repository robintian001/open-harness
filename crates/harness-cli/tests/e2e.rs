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
use harness_core::event::{decode_line, EventPayload, SessionEvent};
use harness_core::ids::{ScopeId, SessionId};
use harness_core::loop_engine::AgentLoop;
use harness_core::persist::SessionPersistence;
use harness_core::session::Session;
use harness_llm::MockAdapter;
use harness_persist::{import_jsonl_file, InMemoryPersistence, SqlitePersistence};
use harness_tools::{default_registry, RegistryInvoker};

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
        Arc::new(default_registry()),
        workspace,
        None,
    ));
    let cfg = HarnessConfig::default();
    let engine = AgentLoop::new(adapter, invoker, &cfg.llm);

    let out = engine.run_turn(&session, "read README.md").await.unwrap();

    let kinds: Vec<&'static str> = out
        .events
        .iter()
        .map(|e| match &e.payload {
            EventPayload::UserMessage(_) => "user/message@1",
            EventPayload::TurnStart(_) => "turn/start@1",
            EventPayload::StepStart(_) => "step/start@1",
            EventPayload::RequestContext(_) => "request/context@1",
            EventPayload::RequestHeader(_) => "request/header@1",
            EventPayload::AssistantMessage(_) => "assistant/message@1",
            EventPayload::ToolCall(_) => "tool/call@1",
            EventPayload::ToolResult(_) => "tool/result@1",
            EventPayload::StepEnd(_) => "step/end@1",
            EventPayload::TurnEnd(_) => "turn/end@1",
            EventPayload::AssistantAttempt(_) => "assistant/attempt@1",
            EventPayload::CompactionApply(_) => "compaction/apply@1",
            EventPayload::ApprovalRequest(_) => "approval/request@1",
            EventPayload::ApprovalDecision(_) => "approval/decision@1",
            EventPayload::SubagentSpawn(_) => "subagent/spawn@1",
            EventPayload::SubagentResult(_) => "subagent/result@1",
            EventPayload::TeamAssign(_) => "team/assign@1",
            EventPayload::WorkflowPhase(_) => "workflow/phase@1",
            EventPayload::TaskState(_) => "task/state@1",
            EventPayload::IntentVersioned(_) => "intent/version@1",
            EventPayload::CheckpointHit(_) => "checkpoint/hit@1",
            EventPayload::GoalState(_) => "goal/state@1",
        })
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
    assert_eq!(back.len(), out.events.len());
    for (a, b) in back.iter().zip(out.events.iter()) {
        assert_eq!(a.seq, b.seq);
        assert_eq!(a, b);
    }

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
    assert_eq!(events.len(), 15, "export must replay the whole turn");
    assert_eq!(
        events
            .iter()
            .map(|e| e["seq"].as_u64().unwrap())
            .collect::<Vec<u64>>(),
        (1..=15u64).collect::<Vec<u64>>(),
        "exported seq must be dense and ordered"
    );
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
    assert_eq!(events.len(), 4, "repairs must be persisted: {events:?}");
    assert_eq!(events[2]["kind"], "assistant/attempt@1");
    assert_eq!(events[2]["data"]["status"], "cancelled");
    assert_eq!(events[3]["kind"], "turn/end@1");
    assert_eq!(events[3]["data"]["status"], "interrupted");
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
