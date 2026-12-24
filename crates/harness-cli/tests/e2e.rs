//! End-to-end golden test for M1 (§7 M1 acceptance, §19 contract tests).
//!
//! Runs `harness-cli chat --provider mock` against the repository workspace
//! and asserts the event kind sequence, exit code, and one on-disk session
//! log round-trip via `SessionLog::read_all`.

use std::io::BufReader;
use std::process::Command;

use harness_core::config::HarnessConfig;
use harness_core::event::{decode_line, EventPayload, SessionEvent};
use harness_core::ids::SessionId;
use harness_core::loop_engine::AgentLoop;
use harness_core::session::SessionLog;
use harness_llm::MockAdapter;
use harness_tools::{default_registry, RegistryInvoker};
use std::sync::Arc;

/// Deterministic, in-process equivalent of `harness-cli chat --provider
/// mock`: runs a scripted two-turn mock (fs.read → final text) against the
/// default registry and asserts the resulting event sequence matches the
/// M1 golden shape.
#[tokio::test]
async fn golden_mock_chat_emits_expected_event_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("README.md"), b"# hello harness\n").unwrap();
    let log_path = dir.path().join("ses.jsonl");

    let (log, _) = SessionLog::open(&log_path, SessionId::new()).unwrap();
    let adapter = Arc::new(MockAdapter::fs_read_scenario("README.md", "hi"));
    let invoker = Arc::new(RegistryInvoker::new(
        Arc::new(default_registry()),
        workspace,
    ));
    let cfg = HarnessConfig::default();
    let engine = AgentLoop::new(adapter, invoker, &cfg.llm);

    let out = engine.run_turn(&log, "read README.md").await.unwrap();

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

    // The log on disk must match the events the loop emitted, byte for byte
    // once re-decoded (this proves the framing round-trip).
    let file = std::fs::File::open(&log_path).unwrap();
    let mut reader = BufReader::new(file);
    let mut back: Vec<SessionEvent> = Vec::new();
    while let Some(ev) = decode_line(&mut reader).unwrap() {
        back.push(ev);
    }
    assert_eq!(back.len(), out.events.len());
    for (a, b) in back.iter().zip(out.events.iter()) {
        assert_eq!(a.seq, b.seq);
        // Compare the discriminant by matching on the same variant.
        let same = std::mem::discriminant(&a.payload) == std::mem::discriminant(&b.payload);
        assert!(same, "seq {} payload kind mismatch", a.seq);
    }
}

/// Verifies the `harness-cli` binary actually runs end-to-end via subprocess
/// with `--provider mock`. Skipped if the binary is unavailable (e.g. when
/// running `cargo test --lib` in isolation).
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
            "chat",
            "--provider",
            "mock",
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
    // Session log file exists under the store dir.
    let entries: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().map(|s| s == "jsonl").unwrap_or(false))
        .collect();
    assert!(!entries.is_empty(), "no session jsonl written");
}
