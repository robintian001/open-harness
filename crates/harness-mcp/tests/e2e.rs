//! End-to-end MCP tests: a real server is bound on an ephemeral port and a
//! `reqwest` client speaks JSON-RPC over HTTP plus the SSE notification stream.
//!
//! Coverage tracks §PR-3 of the M5 plan: `initialize`, `tools/list` returning the
//! built-in tools, an end-to-end `tools/call`, the SSE push path, and both auth
//! refusals (no bearer / bad bearer) under `[auth].enforce` — plus §18's promise
//! that this front door writes into the same audit chain as the WebSocket one.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use serde_json::{json, Value as Json};

use harness_core::config::{ApprovalPolicy, AuthConfig, HarnessConfig, JwtAlg};
use harness_core::event::payload::{EventPayload, TurnCause, TurnStartPayload};
use harness_core::event::{EventBuilder, SessionEvent};
use harness_core::ids::{AgentId, MessageId, ScopeId, SessionId, TurnId};
use harness_llm::MockAdapter;
use harness_persist::InMemoryPersistence;
use harness_server::{auth, ServerBuilder, ServerState};

const TIMEOUT: Duration = Duration::from_secs(5);

async fn spawn(state: Arc<ServerState>) -> SocketAddr {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (local, _h) = harness_mcp::bind(state, addr).await.unwrap();
    local
}

fn base_config() -> HarnessConfig {
    HarnessConfig {
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    }
}

/// An enforce-mode config backed by a fresh HMAC secret in the environment.
fn enforce_config(env_var: &str, scope_default: &str) -> HarnessConfig {
    std::env::set_var(env_var, "mcp-test-secret-value");
    HarnessConfig {
        auth: AuthConfig {
            enforce: true,
            alg: JwtAlg::Hmac,
            secret_env: Some(env_var.to_string()),
            default_scope: scope_default.to_string(),
            access_ttl_secs: 60,
            leeway_secs: 0,
            ..AuthConfig::default()
        },
        ..base_config()
    }
}

/// POST one JSON-RPC request, returning the parsed response frame.
async fn rpc(addr: SocketAddr, bearer: Option<&str>, body: Json) -> (reqwest::StatusCode, Json) {
    let client = reqwest::Client::new();
    let mut req = client.post(format!("http://{addr}/mcp")).json(&body);
    if let Some(t) = bearer {
        req = req.bearer_auth(t);
    }
    let resp = tokio::time::timeout(TIMEOUT, req.send())
        .await
        .expect("request timed out")
        .expect("request failed");
    let status = resp.status();
    let text = tokio::time::timeout(TIMEOUT, resp.text())
        .await
        .expect("body timed out")
        .expect("body read failed");
    let json = if text.is_empty() {
        Json::Null
    } else {
        serde_json::from_str(&text).unwrap_or(Json::Null)
    };
    (status, json)
}

async fn build_state(cfg: HarnessConfig) -> Arc<ServerState> {
    ServerBuilder::new(cfg)
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("(mock)")))
        .build()
        .await
        .unwrap()
}

#[tokio::test]
async fn initialize_advertises_protocol_and_tools_capability() {
    let state = build_state(base_config()).await;
    let addr = spawn(state).await;
    let (status, frame) = rpc(
        addr,
        None,
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK, "{frame}");
    assert_eq!(
        frame["result"]["protocolVersion"],
        harness_mcp::MCP_PROTOCOL_VERSION
    );
    assert!(frame["result"]["capabilities"]["tools"].is_object());
    assert_eq!(frame["result"]["serverInfo"]["name"], "harness-mcp");
}

#[tokio::test]
async fn tools_list_exposes_the_builtin_file_tools() {
    let state = build_state(base_config()).await;
    let addr = spawn(state).await;
    let (_, frame) = rpc(
        addr,
        None,
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
    )
    .await;
    let tools = frame["result"]["tools"].as_array().expect("tools array");
    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    assert!(names.contains(&"fs.read"), "{names:?}");
    assert!(names.contains(&"fs.write"), "{names:?}");
    assert!(names.contains(&"fs.list"), "{names:?}");
    // Every advertised tool carries an inputSchema object (§MCP).
    for t in tools {
        assert!(t["inputSchema"].is_object(), "{t}");
    }
}

#[tokio::test]
async fn tools_call_reads_a_real_file_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("hello.txt"), "mcp-says-hi").unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        ..base_config()
    };
    let state = build_state(cfg).await;
    let addr = spawn(state).await;
    let (_, frame) = rpc(
        addr,
        None,
        json!({
            "jsonrpc":"2.0","id":3,"method":"tools/call",
            "params": {"name":"fs.read","arguments":{"path":"hello.txt"}}
        }),
    )
    .await;
    assert_eq!(frame["result"]["isError"], json!(false), "{frame}");
    let text = frame["result"]["content"][0]["text"]
        .as_str()
        .expect("text content");
    assert!(text.contains("mcp-says-hi"), "unexpected content: {text}");
}

#[tokio::test]
async fn unknown_method_is_method_not_found() {
    let state = build_state(base_config()).await;
    let addr = spawn(state).await;
    let (_, frame) = rpc(
        addr,
        None,
        json!({"jsonrpc":"2.0","id":4,"method":"resources/list","params":{}}),
    )
    .await;
    assert_eq!(frame["error"]["code"], -32601, "{frame}");
}

#[tokio::test]
async fn enforce_rejects_missing_and_bad_bearer() {
    let state = build_state(enforce_config("HARNESS_MCP_TEST_SECRET_A", "local/default")).await;
    let addr = spawn(state).await;
    let init = json!({"jsonrpc":"2.0","id":5,"method":"initialize","params":{}});

    // No bearer at all.
    let (status, _) = rpc(addr, None, init.clone()).await;
    assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED);

    // A garbage bearer.
    let (status2, frame2) = rpc(addr, Some("not-a-jwt"), init).await;
    assert_eq!(status2, reqwest::StatusCode::UNAUTHORIZED, "{frame2}");
    assert_eq!(
        frame2["error"]["code"],
        harness_core::error::codes::UNAUTHORIZED
    );
}

#[tokio::test]
async fn valid_bearer_allows_tools_call() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.txt"), "scoped-ok").unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        ..enforce_config("HARNESS_MCP_TEST_SECRET_B", "local/default")
    };
    let state = build_state(cfg).await;
    let addr = spawn(state.clone()).await;
    let (token, _) =
        auth::sign_token(&state.config.auth, "tenant-1", Some("local/default")).unwrap();

    let (_, frame) = rpc(
        addr,
        Some(&token),
        json!({
            "jsonrpc":"2.0","id":6,"method":"tools/call",
            "params":{"name":"fs.read","arguments":{"path":"t.txt"}}
        }),
    )
    .await;
    assert_eq!(frame["result"]["isError"], json!(false), "{frame}");
    assert!(frame["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .contains("scoped-ok"));
}

#[tokio::test]
async fn sse_announces_endpoint_and_forwards_scoped_events() {
    let state = build_state(base_config()).await;
    let addr = spawn(state.clone()).await;
    let client = reqwest::Client::new();

    let resp = tokio::time::timeout(TIMEOUT, client.get(format!("http://{addr}/sse")).send())
        .await
        .expect("sse connect timed out")
        .expect("sse connect failed");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let mut stream = resp.bytes_stream();

    // First frame: the endpoint handshake naming the POST path.
    let first = tokio::time::timeout(TIMEOUT, stream.next())
        .await
        .expect("first chunk timed out")
        .expect("stream errored")
        .expect("chunk read failed");
    let first_text = String::from_utf8_lossy(&first).to_string();
    assert!(first_text.contains("event: endpoint"), "{first_text}");
    assert!(first_text.contains("/mcp"), "{first_text}");

    // Now publish a default-scope event; the open SSE stream must forward it.
    let ev = make_event(ScopeId::default_local());
    // The event's own serde form of the session id (Display is prefixed, so we
    // match against what actually lands in the forwarded JSON body).
    let sid = serde_json::to_value(&ev.session_id)
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();
    state.bus.publish(ev.clone());
    let second = tokio::time::timeout(TIMEOUT, stream.next())
        .await
        .expect("second chunk timed out")
        .expect("stream errored")
        .expect("chunk read failed");
    let second_text = String::from_utf8_lossy(&second).to_string();
    assert!(second_text.contains("event: message"), "{second_text}");
    assert!(second_text.contains(&sid), "{second_text}");
}

#[tokio::test]
async fn sse_does_not_leak_foreign_scope_events() {
    let state = build_state(base_config()).await;
    let addr = spawn(state.clone()).await;
    let client = reqwest::Client::new();

    let resp = tokio::time::timeout(TIMEOUT, client.get(format!("http://{addr}/sse")).send())
        .await
        .expect("sse connect timed out")
        .expect("sse connect failed");
    let mut stream = resp.bytes_stream();

    // Drain the endpoint handshake.
    let _ = tokio::time::timeout(TIMEOUT, stream.next())
        .await
        .expect("endpoint timed out");

    // Publish an event in a foreign scope; nothing should arrive for it.
    state.bus.publish(make_event(ScopeId::new("org/foreign")));

    // The next read must time out rather than surface the foreign event.
    let next = tokio::time::timeout(Duration::from_millis(300), stream.next()).await;
    assert!(
        next.is_err(),
        "foreign-scope event leaked to the default-scope SSE stream"
    );
}

/// The enforce config with the §27 scope tree opened for this server.
fn enforce_tree_config(env_var: &str, scope_default: &str) -> HarnessConfig {
    let mut cfg = enforce_config(env_var, scope_default);
    cfg.auth.scope_tree = true;
    cfg
}

#[tokio::test]
async fn sse_tree_mode_forwards_descendant_events() {
    let state = build_state(enforce_tree_config("HARNESS_MCP_TEST_SECRET_TREE", "org")).await;
    let addr = spawn(state.clone()).await;
    let (token, _) = auth::sign_token(&state.config.auth, "parent-bot", Some("org")).unwrap();
    let client = reqwest::Client::new();

    let resp = tokio::time::timeout(
        TIMEOUT,
        client
            .get(format!("http://{addr}/sse"))
            .bearer_auth(&token)
            .send(),
    )
    .await
    .expect("sse connect timed out")
    .expect("sse connect failed");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let mut stream = resp.bytes_stream();
    let _ = tokio::time::timeout(TIMEOUT, stream.next())
        .await
        .expect("endpoint timed out");

    // With the tree open a parent tenant's SSE stream forwards descendant
    // events (§27) while a non-descendant partition stays hidden.
    let ev = make_event(ScopeId::parse("org/team-a").unwrap());
    let sid = serde_json::to_value(&ev.session_id)
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();
    state.bus.publish(ev);
    state
        .bus
        .publish(make_event(ScopeId::parse("other/team").unwrap()));

    let next = tokio::time::timeout(TIMEOUT, stream.next())
        .await
        .expect("descendant chunk timed out")
        .expect("stream errored")
        .expect("chunk read failed");
    let text = String::from_utf8_lossy(&next).to_string();
    assert!(text.contains("event: message"), "{text}");
    assert!(
        text.contains(&sid),
        "descendant event must reach the parent SSE stream: {text}"
    );
}

fn make_event(scope: ScopeId) -> Arc<SessionEvent> {
    let sid = SessionId::new();
    let payload = EventPayload::TurnStart(TurnStartPayload {
        turn_id: TurnId::new(),
        agent_id: AgentId::new(),
        cause: TurnCause::UserInput,
        input: Some(MessageId::new()),
    });
    Arc::new(
        EventBuilder::new(1, 1_700_000_000_000, sid)
            .scope(scope)
            .build(payload),
    )
}

/// §18: MCP is a second front door onto the same runtime, so a tool called through
/// it has to land in the same tamper-evident chain, with the bearer's subject as the
/// actor. Otherwise the chain only records what the WebSocket was told.
#[tokio::test]
async fn tools_call_over_mcp_lands_in_the_audit_chain() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.txt"), "audited-over-mcp").unwrap();
    let mut cfg = enforce_config("HARNESS_MCP_TEST_SECRET_C", "local/default");
    cfg.workspace = dir.path().to_path_buf();
    cfg.session.backend = harness_core::config::StorageBackend::Sqlite;
    cfg.session.db_path = dir.path().join("harness.db");
    let sqlite = Arc::new(
        harness_persist::SqlitePersistence::open(&cfg.session.db_path)
            .await
            .unwrap(),
    );
    let audit = sqlite.audit_log();
    let state = ServerBuilder::new(cfg)
        .store(sqlite as Arc<dyn harness_core::persist::SessionPersistence>)
        .adapter(Arc::new(MockAdapter::reply("(mock)")))
        .build()
        .await
        .unwrap();
    let addr = spawn(state.clone()).await;
    let (token, _) =
        auth::sign_token(&state.config.auth, "mcp-operator", Some("local/default")).unwrap();

    let (_, frame) = rpc(
        addr,
        Some(&token),
        json!({
            "jsonrpc":"2.0","id":9,"method":"tools/call",
            "params":{"name":"fs.read","arguments":{"path":"t.txt"}}
        }),
    )
    .await;
    assert_eq!(frame["result"]["isError"], json!(false), "{frame}");

    let rows = audit.list(None, Some("tools/call"), 20).await.unwrap();
    assert_eq!(rows.len(), 1, "an MCP tools/call must be audited: {frame}");
    assert_eq!(rows[0].actor, "mcp-operator", "{:?}", rows[0]);
    assert_eq!(rows[0].scope, "local/default");
    assert_eq!(rows[0].target, "fs.read");
    // Writing from this door must not disturb the chain the other door keeps.
    let statuses = audit.verify_all().await.unwrap();
    assert!(
        statuses.iter().all(|s| s.ok),
        "audit chain broke after an MCP write: {statuses:?}"
    );
}
