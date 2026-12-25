//! End-to-end tests over a real WebSocket connection (§5.7).
//!
//! A server is bound on an ephemeral port; a `tokio-tungstenite` client speaks
//! the §24 JSON-RPC dialect: auth handshake, session lifecycle, event fan-out,
//! tool listing, approval resolution, and the two refusal paths (unauthorized
//! and cross-scope).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value as Json};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use base64::Engine;
use harness_core::config::{ApprovalPolicy, AuthConfig, HarnessConfig, JwtAlg};
use harness_core::error::codes;
use harness_core::persist::InMemoryPersistence;
use harness_llm::MockAdapter;
use harness_server::{auth, bind, ServerBuilder, ServerState};

const TIMEOUT: Duration = Duration::from_secs(5);

/// A connected test client that authenticates and correlates replies by id.
struct Client {
    ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    next_id: u64,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        let url = format!("ws://{addr}/ws");
        let (ws, _) = tokio::time::timeout(TIMEOUT, tokio_tungstenite::connect_async(url))
            .await
            .expect("connect timed out")
            .expect("handshake failed");
        Self { ws, next_id: 1 }
    }

    async fn send(&mut self, frame: Json) {
        self.ws
            .send(WsMessage::Text(frame.to_string()))
            .await
            .expect("send failed");
    }

    /// Read one text frame as JSON.
    async fn recv(&mut self) -> Json {
        loop {
            let msg = tokio::time::timeout(TIMEOUT, self.ws.next())
                .await
                .expect("recv timed out")
                .expect("stream closed")
                .expect("ws error");
            if let WsMessage::Text(t) = msg {
                return serde_json::from_str(&t).unwrap();
            }
        }
    }

    /// Send a request (auto id) and wait for the reply carrying that id,
    /// buffering any notifications that arrive first into `pending`.
    async fn request(&mut self, method: &str, params: Json, pending: &mut Vec<Json>) -> Json {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        loop {
            let frame = self.recv().await;
            if frame.get("id").and_then(|v| v.as_u64()) == Some(id) {
                return frame;
            }
            if frame.get("method").is_some() {
                pending.push(frame);
            }
        }
    }

    /// Await a notification whose `method` matches, scanning `pending` first.
    async fn wait_notification(&mut self, pending: &mut Vec<Json>, method: &str) -> Json {
        // Drain already-buffered frames.
        if let Some(pos) = pending.iter().position(|f| f["method"] == method) {
            return pending.remove(pos);
        }
        loop {
            let frame = self.recv().await;
            if frame.get("method").and_then(|v| v.as_str()) == Some(method) {
                return frame;
            }
            if frame.get("method").is_some() {
                pending.push(frame);
            }
        }
    }
}

async fn spawn_server(state: Arc<ServerState>) -> SocketAddr {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (local, _handle) = bind(state, addr).await.unwrap();
    local
}

fn auto_allow_config() -> HarnessConfig {
    HarnessConfig {
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    }
}

async fn authed_client(addr: SocketAddr, token: &str) -> Client {
    let mut c = Client::connect(addr).await;
    let mut pending = Vec::new();
    let reply = c
        .request("auth", json!({"token": token}), &mut pending)
        .await;
    assert_eq!(reply["result"]["auth"], "ok", "auth failed: {reply}");
    c
}

/// Connect presenting a bearer token in the `Authorization` header, the way a
/// JWT client authenticates before sending any frame (§24.3, M5).
async fn connect_with_bearer(addr: SocketAddr, bearer: &str) -> Client {
    let url = format!("ws://{addr}/ws");
    let mut req = url.into_client_request().expect("bad ws url");
    req.headers_mut()
        .insert(AUTHORIZATION, format!("Bearer {bearer}").parse().unwrap());
    let (ws, _) = tokio::time::timeout(TIMEOUT, tokio_tungstenite::connect_async(req))
        .await
        .expect("connect timed out")
        .expect("ws connect failed");
    Client { ws, next_id: 1 }
}

#[tokio::test]
async fn full_conversation_streams_events_and_ends_the_turn() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("the final answer")))
        .token(Some("t0".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "t0").await;
    let mut pending = Vec::new();

    let started = c.request("session/start", json!({}), &mut pending).await;
    let session_id = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    let sub = c
        .request(
            "event/subscribe",
            json!({"session_id": session_id}),
            &mut pending,
        )
        .await;
    assert_eq!(sub["result"]["subscribed"], true);

    let sent = c
        .request(
            "session/send",
            json!({"session_id": session_id, "text": "hi"}),
            &mut pending,
        )
        .await;
    assert_eq!(sent["result"]["streaming"], true);

    // Drain notifications until a turn/end event arrives. `event/subscribe`
    // already filters to this session server-side, so we only check the kind.
    let turn_end = tokio::time::timeout(TIMEOUT, async {
        loop {
            let n = c.wait_notification(&mut pending, "session/event").await;
            if n["params"]["kind"] == "turn/end@1" {
                return n;
            }
        }
    })
    .await
    .expect("no turn/end event observed");
    assert_eq!(turn_end["method"], "session/event");
}

#[tokio::test]
async fn tools_list_returns_registered_schemas() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("t1".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "t1").await;
    let mut pending = Vec::new();
    let reply = c.request("tools/list", json!({}), &mut pending).await;
    let names: Vec<&str> = reply["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"fs.read"), "{names:?}");
    assert!(names.contains(&"fs.write"), "{names:?}");
    assert!(names.contains(&"fs.list"), "{names:?}");
}

#[tokio::test]
async fn unauthenticated_connection_is_rejected() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("secret".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // First frame is not an auth attempt.
    let mut c = Client::connect(addr).await;
    c.send(json!({"jsonrpc": "2.0", "id": 1, "method": "health/ping"}))
        .await;
    let reply = c.recv().await;
    assert_eq!(reply["error"]["code"], codes::UNAUTHORIZED, "{reply}");

    // Wrong token is also rejected.
    let mut c2 = Client::connect(addr).await;
    c2.send(json!({"jsonrpc": "2.0", "id": 1, "method": "auth", "params": {"token": "nope"}}))
        .await;
    let reply2 = c2.recv().await;
    assert_eq!(reply2["error"]["code"], codes::UNAUTHORIZED, "{reply2}");
}

#[tokio::test]
async fn cross_scope_request_is_denied() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("t2".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // Connection A authenticates without naming a tenant, so it sits in
    // `[auth].default_scope` and its sessions are created there (§16).
    let mut a = Client::connect(addr).await;
    let mut ap = Vec::new();
    let auth_a = a.request("auth", json!({"token": "t2"}), &mut ap).await;
    assert_eq!(auth_a["result"]["auth"], "ok");
    let started = a.request("session/start", json!({}), &mut ap).await;
    assert_eq!(started["result"]["scope"], "local/default", "{started}");
    let a_sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Connection B names a foreign tenant on the (legacy) handshake.
    let mut b = Client::connect(addr).await;
    let mut bp = Vec::new();
    let auth_b = b
        .request(
            "auth",
            json!({"token": "t2", "scope": "org/other"}),
            &mut bp,
        )
        .await;
    assert_eq!(auth_b["result"]["auth"], "ok");

    // B may read what B created: scoped-create puts B's session in `org/other`.
    let b_started = b.request("session/start", json!({}), &mut bp).await;
    assert_eq!(b_started["result"]["scope"], "org/other", "{b_started}");
    let b_sid = b_started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let b_own = b
        .request("session/get", json!({"session_id": &b_sid}), &mut bp)
        .await;
    assert!(b_own.get("error").is_none(), "own-scope read: {b_own}");

    // Reading the *other* tenant's session id is refused in both directions.
    let denied = b
        .request("session/get", json!({"session_id": &a_sid}), &mut bp)
        .await;
    assert_eq!(denied["error"]["code"], codes::SCOPE_DENIED, "{denied}");
    let denied_back = a
        .request("session/get", json!({"session_id": &b_sid}), &mut ap)
        .await;
    assert_eq!(
        denied_back["error"]["code"],
        codes::SCOPE_DENIED,
        "{denied_back}"
    );

    // `event/subscribe` mirrors a live session, so it answers the same code (§16).
    let denied_stream = b
        .request("event/subscribe", json!({"session_id": &a_sid}), &mut bp)
        .await;
    assert_eq!(
        denied_stream["error"]["code"],
        codes::SCOPE_DENIED,
        "{denied_stream}"
    );
    let own_stream = a
        .request("event/subscribe", json!({"session_id": &a_sid}), &mut ap)
        .await;
    assert_eq!(own_stream["result"]["subscribed"], true, "{own_stream}");

    // `session/list` is filtered by the same visibility rule (§16).
    assert_eq!(listed_ids(&mut a, &mut ap).await, vec![a_sid.clone()]);
    assert_eq!(listed_ids(&mut b, &mut bp).await, vec![b_sid.clone()]);
}

/// Every `session_id` in this connection's `session/list` reply, in order.
async fn listed_ids(c: &mut Client, pending: &mut Vec<Json>) -> Vec<String> {
    let reply = c.request("session/list", json!({}), pending).await;
    reply["result"]["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["session_id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn approval_gate_blocks_until_resolved() {
    // RequireConfirm makes every pipeline tool call wait for a verdict.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "hello gate").unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::RequireConfirm,
            approval_timeout_secs: 30,
        },
        ..HarnessConfig::default()
    };
    let state = ServerBuilder::new(cfg)
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("t3".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "t3").await;

    // A direct tools/call runs the pipeline; fs.read is gated. Spawn the call,
    // then poll approval/respond until the pending request exists and is
    // allowed, which unblocks the call to return.
    let id = c.next_id;
    c.next_id += 1;
    c.send(json!({
        "jsonrpc": "2.0", "id": id, "method": "tools/call",
        "params": {"name": "fs.read", "arguments": {"path": "README.md"}}
    }))
    .await;

    // Resolve the gate (retry until it has registered).
    let mut resolved = false;
    for _ in 0..50 {
        let mut pc = Client::connect(addr).await;
        let mut pp = Vec::new();
        let a = pc.request("auth", json!({"token": "t3"}), &mut pp).await;
        assert_eq!(a["result"]["auth"], "ok");
        let r = pc
            .request("approval/respond", json!({"verdict": "allow"}), &mut pp)
            .await;
        if r.get("result").is_some() {
            resolved = true;
            break;
        }
        drop(pc);
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(resolved, "approval never became pending");

    // The original tools/call reply now arrives.
    let reply = loop {
        let frame = c.recv().await;
        if frame.get("id").and_then(|v| v.as_u64()) == Some(id) {
            break frame;
        }
    };
    assert_eq!(
        reply["result"]["status"], "ok",
        "fs.read should have proceeded after allow: {reply}"
    );
}

// ---- §6.2 integration: cancel + export -------------------------------------

#[tokio::test]
async fn session_export_round_trips_to_durable_events() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("exported answer")))
        .token(Some("te".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "te").await;
    let mut pending = Vec::new();

    let started = c.request("session/start", json!({}), &mut pending).await;
    let session_id = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let _ = c
        .request(
            "event/subscribe",
            json!({"session_id": session_id}),
            &mut pending,
        )
        .await;
    let _ = c
        .request(
            "session/send",
            json!({"session_id": session_id, "text": "hi"}),
            &mut pending,
        )
        .await;

    // Let the turn land durably before exporting.
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let n = c.wait_notification(&mut pending, "session/event").await;
            if n["params"]["kind"] == "turn/end@1" {
                return;
            }
        }
    })
    .await
    .expect("no turn/end before export");

    let exp = c
        .request(
            "session/export",
            json!({"session_id": session_id}),
            &mut pending,
        )
        .await;
    assert_eq!(exp["result"]["format"], "jsonl");
    let b64 = exp["result"]["base64"].as_str().unwrap();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .unwrap();
    let (events, dropped) = harness_persist::decode_repair(&bytes).unwrap();
    assert_eq!(dropped, 0, "export should be intact");
    let kinds: Vec<String> = events
        .iter()
        .map(|e| {
            serde_json::to_value(e).unwrap()["kind"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert!(kinds.contains(&"turn/start@1".to_string()), "{kinds:?}");
    assert!(kinds.contains(&"turn/end@1".to_string()), "{kinds:?}");
}

#[tokio::test]
async fn session_cancel_is_wired_and_does_not_wedge_the_session() {
    // A multi-step tool scenario keeps the turn alive across real `tokio::fs`
    // awaits, giving the cancel RPC a window to observe.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "cancel me").unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    };
    let state = ServerBuilder::new(cfg)
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::fs_read_scenario(
            "README.md",
            "cancel me",
        )))
        .token(Some("tc".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "tc").await;
    let mut pending = Vec::new();

    let started = c.request("session/start", json!({}), &mut pending).await;
    let session_id = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let _ = c
        .request(
            "session/send",
            json!({"session_id": session_id, "text": "read it"}),
            &mut pending,
        )
        .await;

    // Fire cancel; the RPC path must return a boolean either way.
    let cancelled = c
        .request(
            "session/cancel",
            json!({"session_id": session_id}),
            &mut pending,
        )
        .await;
    assert!(
        cancelled["result"]["cancelled"].is_boolean(),
        "cancel should return a bool: {cancelled}"
    );

    // Once the turn settles the BUSY gate must clear: a second send is accepted
    // (proving cancel did not leave the session permanently locked).
    let again = tokio::time::timeout(TIMEOUT, async {
        loop {
            let r = c
                .request(
                    "session/send",
                    json!({"session_id": session_id, "text": "again"}),
                    &mut pending,
                )
                .await;
            if r["result"]["streaming"].as_bool() == Some(true) {
                return r;
            }
            // Still BUSY: back off and retry until the prior turn is reaped.
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("session stayed BUSY after cancel");
    assert_eq!(again["result"]["streaming"], true);
}

// ---- §6.3 performance ------------------------------------------------------

#[tokio::test]
async fn health_ping_round_trip_is_fast() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("tp".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "tp").await;
    let mut pending = Vec::new();

    // Warm the connection (first frame pays TLS-free setup + scheduler jitter).
    for _ in 0..5 {
        let _ = c.request("health/ping", json!({}), &mut pending).await;
    }

    let mut samples = Vec::new();
    for _ in 0..50 {
        let t0 = std::time::Instant::now();
        let r = c.request("health/ping", json!({}), &mut pending).await;
        samples.push(t0.elapsed());
        assert_eq!(r["result"]["status"], "ok");
    }
    samples.sort();
    let median = samples[samples.len() / 2];
    // §6.3: local round-trip under 5 ms (median, robust to scheduler blips).
    assert!(
        median < Duration::from_millis(5),
        "ping median round-trip {median:?} exceeded 5 ms"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_concurrent_subscribers_all_receive_the_turn() {
    const N: usize = 100;
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("fan-out")))
        .token(Some("tf".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // One control connection mints the session that everyone will watch.
    let mut ctrl = authed_client(addr, "tf").await;
    let mut cp = Vec::new();
    let started = ctrl.request("session/start", json!({}), &mut cp).await;
    let session_id = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Barrier: the turn must only start once every subscriber has finished
    // `event/subscribe`, otherwise late forwarders miss the terminal event.
    let barrier = Arc::new(tokio::sync::Barrier::new(N + 1));

    // Every subscriber connects, auths, subscribes, then waits for turn/end.
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..N {
        let session_id = session_id.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            let mut c = authed_client(addr, "tf").await;
            let mut pending = Vec::new();
            let sub = c
                .request(
                    "event/subscribe",
                    json!({"session_id": session_id}),
                    &mut pending,
                )
                .await;
            if sub["result"]["subscribed"] != true {
                // Still trip the barrier so the main task is not stranded.
                let _ = tokio::time::timeout(Duration::from_secs(15), barrier.wait()).await;
                return false;
            }
            // Park until every subscriber is ready and the turn has been sent.
            if tokio::time::timeout(Duration::from_secs(15), barrier.wait())
                .await
                .is_err()
            {
                return false;
            }
            // Wait for the terminal event (server-side already session-filtered).
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let n = c.wait_notification(&mut pending, "session/event").await;
                    if n["params"]["kind"] == "turn/end@1" {
                        return true;
                    }
                }
            })
            .await
            .unwrap_or(false)
        });
    }

    // Release all subscribers, then drive one turn on the shared session.
    barrier.wait().await;
    let _ = ctrl
        .request(
            "session/send",
            json!({"session_id": session_id, "text": "broadcast"}),
            &mut cp,
        )
        .await;

    let mut received = 0usize;
    while let Some(done) = tasks.join_next().await {
        if done.unwrap_or(false) {
            received += 1;
        }
    }
    // Fan-out must be lossless: all N subscribers see the terminal event.
    assert_eq!(received, N, "{received}/{N} subscribers received turn/end");
}

// --- PR-2: M5 JWT access authentication + tenancy ----------------------

/// A config with `[auth].enforce` on and a symmetric HMAC secret pulled from
/// the environment (never the file, §13).
fn enforce_auth_config(secret_env: &str) -> HarnessConfig {
    HarnessConfig {
        auth: AuthConfig {
            enforce: true,
            alg: JwtAlg::Hmac,
            secret_env: Some(secret_env.into()),
            access_ttl_secs: 120,
            leeway_secs: 0,
            ..AuthConfig::default()
        },
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    }
}

#[tokio::test]
async fn jwt_bearer_authenticates_matching_scope_reads_own_session() {
    std::env::set_var("HARNESS_TEST_E2E_JWT_A", "e2e-jwt-secret-a");
    let cfg = enforce_auth_config("HARNESS_TEST_E2E_JWT_A");
    let state = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("ok")))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // The default manager scope is `local/default`, so a token carrying that
    // scope can create and read its own sessions (§16).
    let (jwt, _) = auth::sign_token(&cfg.auth, "local/default", Some("local/default")).unwrap();
    let mut c = connect_with_bearer(addr, &jwt).await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    assert!(started["result"]["session_id"].is_string(), "{started}");
    assert_eq!(started["result"]["scope"], "local/default");
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let got = c
        .request("session/get", json!({"session_id": sid}), &mut pending)
        .await;
    assert!(
        got.get("error").is_none(),
        "own-scope read must pass: {got}"
    );
}

#[tokio::test]
async fn jwt_scope_from_claims_denies_foreign_tenant() {
    std::env::set_var("HARNESS_TEST_E2E_JWT_B", "e2e-jwt-secret-b");
    let cfg = enforce_auth_config("HARNESS_TEST_E2E_JWT_B");
    let state = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // Sessions land in the *connection's* tenant (M6 scoped-create), so the
    // owner's session lives in `local/default` (§16).
    let (jwt_local, _) = auth::sign_token(&cfg.auth, "local/default", None).unwrap();
    let mut owner = connect_with_bearer(addr, &jwt_local).await;
    let mut p = Vec::new();
    let started = owner.request("session/start", json!({}), &mut p).await;
    assert_eq!(started["result"]["scope"], "local/default", "{started}");
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (jwt_other, _) = auth::sign_token(&cfg.auth, "acme", Some("acme/tenant")).unwrap();
    let mut intruder = connect_with_bearer(addr, &jwt_other).await;
    let mut p2 = Vec::new();
    let denied = intruder
        .request("session/get", json!({"session_id": sid}), &mut p2)
        .await;
    assert_eq!(denied["error"]["code"], codes::SCOPE_DENIED, "{denied}");

    // The same intruder is *not* blocked from its own tenant: the signed scope
    // is where its session is created, and it can read it back.
    let own = intruder.request("session/start", json!({}), &mut p2).await;
    assert_eq!(own["result"]["scope"], "acme/tenant", "{own}");
    let own_sid = own["result"]["session_id"].as_str().unwrap().to_string();
    let readable = intruder
        .request("session/get", json!({"session_id": own_sid}), &mut p2)
        .await;
    assert!(readable.get("error").is_none(), "{readable}");
    // And the owner cannot read across into `acme/tenant`.
    let back = owner
        .request("session/get", json!({"session_id": own_sid}), &mut p)
        .await;
    assert_eq!(back["error"]["code"], codes::SCOPE_DENIED, "{back}");
}

#[tokio::test]
async fn jwt_garbage_token_is_unauthorized() {
    std::env::set_var("HARNESS_TEST_E2E_JWT_C", "e2e-jwt-secret-c");
    let cfg = enforce_auth_config("HARNESS_TEST_E2E_JWT_C");
    let state = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // A non-JWT bearer fails header auth; the handshake then demands a first
    // `auth` frame, and a garbage token there is refused with UNAUTHORIZED.
    let mut c = connect_with_bearer(addr, "not-a-jwt").await;
    let mut pending = Vec::new();
    let reply = c
        .request("auth", json!({"token": "still-not-a-jwt"}), &mut pending)
        .await;
    assert_eq!(reply["error"]["code"], codes::UNAUTHORIZED, "{reply}");
}

// --- PR-1 (M6): scoped-create + §27 scope-tree visibility ----------------

/// Enforce-mode config with the §27 scope tree explicitly closed or open.
fn tenancy_config(secret_env: &str, tree: bool) -> HarnessConfig {
    HarnessConfig {
        auth: AuthConfig {
            enforce: true,
            alg: JwtAlg::Hmac,
            secret_env: Some(secret_env.into()),
            access_ttl_secs: 120,
            leeway_secs: 0,
            scope_tree: tree,
            ..AuthConfig::default()
        },
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    }
}

/// Connect presenting a JWT whose signed `scope` claim is `scope` (§24.3).
async fn tenant_client(
    addr: SocketAddr,
    cfg: &HarnessConfig,
    subject: &str,
    scope: &str,
) -> Client {
    let (jwt, _) = auth::sign_token(&cfg.auth, subject, Some(scope)).unwrap();
    connect_with_bearer(addr, &jwt).await
}

#[tokio::test]
async fn scoped_create_puts_session_in_connection_tenant() {
    std::env::set_var("HARNESS_TEST_E2E_SCOPED_CREATE", "e2e-scoped-create-secret");
    let cfg = tenancy_config("HARNESS_TEST_E2E_SCOPED_CREATE", false);
    let state = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    let mut team_a = tenant_client(addr, &cfg, "bot-a", "org/team-a").await;
    let mut pa = Vec::new();
    let started = team_a.request("session/start", json!({}), &mut pa).await;
    assert_eq!(started["result"]["scope"], "org/team-a", "{started}");
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        listed_ids(&mut team_a, &mut pa).await,
        vec![sid.clone()],
        "the creating tenant must see its own session"
    );

    // A sibling tenant cannot read it and does not list it.
    let mut team_b = tenant_client(addr, &cfg, "bot-b", "org/team-b").await;
    let mut pb = Vec::new();
    let denied = team_b
        .request("session/get", json!({"session_id": sid.clone()}), &mut pb)
        .await;
    assert_eq!(denied["error"]["code"], codes::SCOPE_DENIED, "{denied}");
    assert!(
        listed_ids(&mut team_b, &mut pb).await.is_empty(),
        "org/team-b must not list an org/team-a session"
    );

    // The store default is a third, separate partition of the same store.
    let mut local = tenant_client(addr, &cfg, "bot-c", "local/default").await;
    let mut pl = Vec::new();
    assert!(
        listed_ids(&mut local, &mut pl).await.is_empty(),
        "local/default must not list an org/team-a session"
    );
}

#[tokio::test]
async fn scope_tree_parent_reads_child_session() {
    std::env::set_var("HARNESS_TEST_E2E_TREE_ON", "e2e-tree-on-secret");
    let cfg = tenancy_config("HARNESS_TEST_E2E_TREE_ON", true);
    let state = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // The child tenant creates the session under `org/team-a`.
    let mut child = tenant_client(addr, &cfg, "child", "org/team-a").await;
    let mut cp = Vec::new();
    let started = child.request("session/start", json!({}), &mut cp).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    // A sibling is still refused even with the tree open (§27: no lateral reach).
    let mut sibling = tenant_client(addr, &cfg, "sibling", "org/team-b").await;
    let mut sp = Vec::new();
    let denied = sibling
        .request("session/get", json!({"session_id": sid.clone()}), &mut sp)
        .await;
    assert_eq!(denied["error"]["code"], codes::SCOPE_DENIED, "{denied}");

    // The parent `org` connection reaches down the tree for read *and* write.
    let mut parent = tenant_client(addr, &cfg, "parent", "org").await;
    let mut pp = Vec::new();
    let got = parent
        .request("session/get", json!({"session_id": sid.clone()}), &mut pp)
        .await;
    assert!(got.get("error").is_none(), "parent read must pass: {got}");
    let sent = parent
        .request(
            "session/send",
            json!({"session_id": sid.clone(), "text": "from the parent"}),
            &mut pp,
        )
        .await;
    assert_eq!(sent["result"]["streaming"], true, "{sent}");
    assert_eq!(
        listed_ids(&mut parent, &mut pp).await,
        vec![sid.clone()],
        "a parent lists its descendants' sessions"
    );
}

#[tokio::test]
async fn scope_tree_disabled_by_default() {
    std::env::set_var("HARNESS_TEST_E2E_TREE_OFF", "e2e-tree-off-secret");
    // The M3/M5 config builder never names `scope_tree`: the default is closed.
    let cfg = enforce_auth_config("HARNESS_TEST_E2E_TREE_OFF");
    assert!(
        !cfg.auth.scope_tree,
        "[auth].scope_tree must default to false"
    );
    let state = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    let mut child = tenant_client(addr, &cfg, "child", "org/team-a").await;
    let mut cp = Vec::new();
    let started = child.request("session/start", json!({}), &mut cp).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Same topology as the tree test, but the ancestor is refused.
    let mut parent = tenant_client(addr, &cfg, "parent", "org").await;
    let mut pp = Vec::new();
    let denied = parent
        .request("session/get", json!({"session_id": sid.clone()}), &mut pp)
        .await;
    assert_eq!(denied["error"]["code"], codes::SCOPE_DENIED, "{denied}");
    assert!(
        listed_ids(&mut parent, &mut pp).await.is_empty(),
        "with the tree closed an ancestor lists nothing of its descendants"
    );
    let denied_send = parent
        .request(
            "session/send",
            json!({"session_id": sid, "text": "should be refused"}),
            &mut pp,
        )
        .await;
    assert_eq!(
        denied_send["error"]["code"],
        codes::SCOPE_DENIED,
        "{denied_send}"
    );
}

// --- PR-2 (M6): §27 parsing enforced at every trust boundary --------------

/// A scope string is a partition *key*: since scoped-create it decides where a
/// session is written. Accepting an unparseable one (`org//team`, `/org`, nine
/// segments, a space) would create a partition whose relation to its intended
/// parent is undefined, which `[auth].scope_tree` then ranks arbitrarily (§27).
#[tokio::test]
async fn malformed_tenant_scope_is_refused_at_every_boundary() {
    std::env::set_var("HARNESS_TEST_E2E_BOUNDARY", "e2e-boundary-secret");

    // (1) Operator input: `[auth].default_scope` fails the build rather than
    // serving a broken partition to every scope-less connection.
    let mut cfg = tenancy_config("HARNESS_TEST_E2E_BOUNDARY", false);
    cfg.auth.default_scope = "org//fallback".into();
    let built = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .build()
        .await;
    let err = match built {
        Ok(_) => panic!("an unusable [auth].default_scope must fail the build"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("default_scope") || err.to_string().contains("org//fallback"),
        "build error should name the scope: {err}"
    );

    // (2) Signed input: a verified signature proves who issued the token, not that
    // its tenant path is usable.
    cfg.auth.default_scope = "local/default".into();
    let state = ServerBuilder::new(cfg.clone())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let (jwt, _) = auth::sign_token(&cfg.auth, "bot", Some("org//team")).unwrap();
    let mut c = Client::connect(addr).await;
    let mut p = Vec::new();
    let reply = c.request("auth", json!({"token": jwt}), &mut p).await;
    assert_eq!(reply["error"]["code"], codes::UNAUTHORIZED, "{reply}");

    // (3) Legacy input: the deprecated self-declared scope still has to parse.
    let legacy = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("t9".into()))
        .build()
        .await
        .unwrap();
    let legacy_addr = spawn_server(legacy).await;
    let mut c2 = Client::connect(legacy_addr).await;
    let mut p2 = Vec::new();
    let refused = c2
        .request(
            "auth",
            json!({"token": "t9", "scope": "org/ team x"}),
            &mut p2,
        )
        .await;
    assert_eq!(refused["error"]["code"], codes::UNAUTHORIZED, "{refused}");

    // A well-formed tenant on a fresh connection still works, so the gate is the
    // parser and not the deprecation warning. (The refused handshake closed its
    // socket, which is the intended behaviour for a bad credential.)
    let mut c2 = Client::connect(legacy_addr).await;
    let mut p2 = Vec::new();
    let ok = c2
        .request(
            "auth",
            json!({"token": "t9", "scope": "org/team-x"}),
            &mut p2,
        )
        .await;
    assert_eq!(ok["result"]["auth"], "ok", "{ok}");
    let started = c2.request("session/start", json!({}), &mut p2).await;
    assert_eq!(started["result"]["scope"], "org/team-x", "{started}");
}
