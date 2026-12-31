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
use harness_core::ids::{PluginId, SkillId};
use harness_core::persist::InMemoryPersistence;
use harness_core::skill::{Skill, SkillMeta};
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

// §11 / §24.1 (M7 A5): the update/* RPC group over the zero-outbound default.
#[tokio::test]
async fn update_group_holds_the_zero_outbound_red_line() {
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

    // update/check with [update].enabled off (the default) reports disabled and
    // fetches nothing.
    let reply = c.request("update/check", json!({}), &mut pending).await;
    assert_eq!(reply["result"]["enabled"], json!(false), "{reply}");
    assert!(reply["result"]["available_version"].is_null(), "{reply}");

    // update/status reads the (empty) durable queue.
    let status = c.request("update/status", json!({}), &mut pending).await;
    assert_eq!(
        status["result"]["manifests"].as_array().unwrap().len(),
        0,
        "{status}"
    );

    // update/apply is refused before any disk work while updates are off (1013).
    let apply = c.request("update/apply", json!({}), &mut pending).await;
    assert_eq!(apply["error"]["code"], codes::UPDATE_UNAVAILABLE, "{apply}");
}

// §11 / §24.1 (M7 B4): the skill/* RPC group drives the live `SkillRegistry` over the
// durable plugin-skill queue. `install` is the A2 seam: a plugin's skills are recorded
// in the store (here, after build, so the registry starts without them), and the RPC
// promotes them; `toggle` adjudicates a skill's own authority; `uninstall` withdraws.
#[tokio::test]
async fn skill_group_installs_gets_toggles_and_uninstalls() {
    let store = Arc::new(InMemoryPersistence::new());
    let state = ServerBuilder::new(auto_allow_config())
        .store(store)
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("t1".into()))
        .build()
        .await
        .unwrap();

    let skill_store = state
        .skill_store
        .clone()
        .expect("the backend keeps a durable skill queue");
    let plugin = PluginId::new();
    let writer = Skill::from_plugin(
        SkillId::new(),
        SkillMeta {
            name: "writer".into(),
            description: "writes prose".into(),
            ..Default::default()
        },
        "# writer body",
        plugin,
        ScopeId::default_local(),
    );
    skill_store.insert(&writer).await.unwrap();
    // An inert skill: a non-empty allowed_tools closed set naming no loaded tool.
    let ghost = Skill::from_plugin(
        SkillId::new(),
        SkillMeta {
            name: "ghost".into(),
            allowed_tools: vec!["no.such.tool".into()],
            ..Default::default()
        },
        "# ghost",
        plugin,
        ScopeId::default_local(),
    );
    skill_store.insert(&ghost).await.unwrap();

    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "t1").await;
    let mut pending = Vec::new();

    let has = |reply: &Json, id: SkillId| -> bool {
        reply["result"]["skills"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["id"].as_str() == Some(&id.to_string()))
    };

    // Not in the live registry yet (only the durable store carries them).
    let before = c.request("skill/list", json!({}), &mut pending).await;
    assert!(!has(&before, writer.id), "{before}");

    // install promotes both plugin skills into the live registry.
    let inst = c
        .request(
            "skill/install",
            json!({ "plugin_id": plugin.to_string() }),
            &mut pending,
        )
        .await;
    assert_eq!(inst["result"]["installed"], json!(2), "{inst}");
    let listed = c.request("skill/list", json!({}), &mut pending).await;
    assert!(has(&listed, writer.id), "{listed}");

    // get returns the full detail, body included.
    let got = c
        .request(
            "skill/get",
            json!({ "skill_id": writer.id.to_string() }),
            &mut pending,
        )
        .await;
    assert_eq!(got["result"]["name"], json!("writer"), "{got}");
    assert_eq!(got["result"]["body"], json!("# writer body"), "{got}");

    // toggle disables writer (empty allowed_tools => never inert, so always permitted).
    let tog = c
        .request(
            "skill/toggle",
            json!({ "skill_id": writer.id.to_string(), "enabled": false }),
            &mut pending,
        )
        .await;
    assert_eq!(tog["result"]["enabled"], json!(false), "{tog}");

    // enabling the inert skill is refused 1015: its allowed_tools name no loaded tool.
    c.request(
        "skill/toggle",
        json!({ "skill_id": ghost.id.to_string(), "enabled": false }),
        &mut pending,
    )
    .await;
    let ghost_on = c
        .request(
            "skill/toggle",
            json!({ "skill_id": ghost.id.to_string(), "enabled": true }),
            &mut pending,
        )
        .await;
    assert_eq!(ghost_on["error"]["code"], codes::SKILL_DENIED, "{ghost_on}");

    // an unknown id is 1014 (distinct from a missing tool, 1005).
    let nf = c
        .request(
            "skill/get",
            json!({ "skill_id": SkillId::new().to_string() }),
            &mut pending,
        )
        .await;
    assert_eq!(nf["error"]["code"], codes::SKILL_NOT_FOUND, "{nf}");

    // uninstall withdraws both from the registry and the durable rows.
    let un = c
        .request(
            "skill/uninstall",
            json!({ "plugin_id": plugin.to_string() }),
            &mut pending,
        )
        .await;
    assert_eq!(un["result"]["removed"], json!(2), "{un}");
    let after = c.request("skill/list", json!({}), &mut pending).await;
    assert!(!has(&after, writer.id), "{after}");

    // the durable rows are gone, so a re-install finds nothing (1014).
    let reinstall = c
        .request(
            "skill/install",
            json!({ "plugin_id": plugin.to_string() }),
            &mut pending,
        )
        .await;
    assert_eq!(
        reinstall["error"]["code"],
        codes::SKILL_NOT_FOUND,
        "{reinstall}"
    );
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
    // Install the process-wide pipeline *before* the server binds its instruments:
    // `Metrics::global()` resolves the meter provider at creation time, so a server
    // built first would record into a provider nothing reads (§18).
    let capture = span_capture();
    // RequireConfirm makes every pipeline tool call wait for a verdict.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "hello gate").unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::RequireConfirm,
            approval_timeout_secs: 30,
            ..Default::default()
        },
        // §18: the gate is the one place that knows how long a confirmation waited,
        // so this test also proves `harness.approval.duration_ms` has a producer.
        telemetry: harness_core::config::TelemetryConfig {
            enabled: true,
            ..Default::default()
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

    // A direct tools/call runs the pipeline; fs.write is gated (read-only tools
    // like fs.read are auto-allowed by the seeded rules, so the gate can only be
    // exercised through a write). Spawn the call, then poll approval/respond
    // until the pending request exists and is allowed, which unblocks the call.
    let id = c.next_id;
    c.next_id += 1;
    c.send(json!({
        "jsonrpc": "2.0", "id": id, "method": "tools/call",
        "params": {"name": "fs.write", "arguments": {"path": "out.md", "content": "gated"}}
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
        "fs.write should have proceeded after allow: {reply}"
    );

    // The wait was measured, not assumed: one sample carries the allow verdict.
    let mut samples = 0;
    for _ in 0..100 {
        samples = capture
            .histogram_samples(
                "harness.approval.duration_ms",
                &[("verdict", "allow"), ("policy", "require_confirm")],
            )
            .unwrap_or(0);
        if samples >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        samples >= 1,
        "approval/respond must record the wait it measured (§18)"
    );
}

/// The UI approval path: a tool call issued from inside a session turn must
/// surface `approval/request@1` on that session's `event/subscribe` stream.
/// Regression: the pipeline used to publish with a nil session id, which the
/// per-session forwarder drops, so the card never appeared.
#[tokio::test]
async fn session_turn_approval_request_reaches_the_subscriber() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "hello gate").unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::RequireConfirm,
            approval_timeout_secs: 30,
            ..Default::default()
        },
        ..HarnessConfig::default()
    };
    let state = ServerBuilder::new(cfg)
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::fs_write_scenario(
            "out.md",
            "hello gate",
        )))
        .token(Some("t3s".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "t3s").await;
    let mut pending = Vec::new();

    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let sub = c
        .request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    assert_eq!(sub["result"]["subscribed"], true);
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "write out.md"}),
        &mut pending,
    )
    .await;

    // Reaching this notification already proves the event carried the session
    // id: the forwarder filters `ev.session_id == sid` before it sends.
    let request = tokio::time::timeout(TIMEOUT, async {
        loop {
            let n = c.wait_notification(&mut pending, "session/event").await;
            if n["params"]["kind"] == "approval/request@1" {
                return n;
            }
        }
    })
    .await
    .expect("approval/request@1 never reached the subscriber");
    assert!(
        request["params"]
            .to_string()
            .contains("requires confirmation"),
        "the request must carry its reason: {request}"
    );

    // A second connection resolves the gate; the turn then runs to completion.
    let mut r = authed_client(addr, "t3s").await;
    let mut rp = Vec::new();
    let resolved = r
        .request("approval/respond", json!({"verdict": "allow"}), &mut rp)
        .await;
    assert!(
        resolved.get("result").is_some(),
        "respond must find the pending request: {resolved}"
    );

    // Both the decision and the turn end reach the subscriber.
    let mut saw_decision = false;
    let mut saw_turn_end = false;
    let finished = tokio::time::timeout(TIMEOUT, async {
        while !(saw_decision && saw_turn_end) {
            let n = c.wait_notification(&mut pending, "session/event").await;
            match n["params"]["kind"].as_str() {
                Some("approval/decision@1") => saw_decision = true,
                Some("turn/end@1") => saw_turn_end = true,
                _ => {}
            }
        }
    })
    .await;
    assert!(
        finished.is_ok(),
        "turn must finish after allow (decision={saw_decision}, turn_end={saw_turn_end})"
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
    // §17.2: the export arrives sealed, so a reader of the base64 alone can tell a
    // complete archive from a partial one — over the wire exactly as on disk.
    let frames: Vec<Json> = events
        .iter()
        .map(|e| serde_json::to_value(e).unwrap())
        .collect();
    let seal = frames.last().expect("an export is never empty");
    assert_eq!(seal["kind"], "session/end-seed@1", "{kinds:?}");
    assert_eq!(seal["data"]["seed_ref"]["reason"], "exported");
    assert_eq!(
        seal["data"]["seed_ref"]["last_seq"],
        Json::from(kinds.len() as u64 - 1),
        "the seal counts the frames it follows"
    );
    assert!(
        seal["data"]["seed_ref"]["context_hash"].is_string(),
        "the seal fingerprints the history the file derives: {seal}"
    );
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

// ---------------------------------------------------------------------------
// §22.1 `checkpoint_wait` over the wire — the §19 contract test, and the first
// time error code 1011 is reachable at all.
// ---------------------------------------------------------------------------

use std::sync::atomic::Ordering as AtomicOrdering;

use harness_core::config::SessionConfig;
use harness_core::event::payload::EventPayload;
use harness_core::event::SessionEvent;
use harness_core::ids::SessionId as ParsedSessionId;
use harness_core::llm::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError};
use harness_server::rpc::jsonrpc_codes;

/// An adapter that does not start streaming until the test opens its gate. §17.1 ids
/// are random, so a checkpoint can only name an event that has already landed — which
/// means the turn has to still be in flight when `checkpoint/set` arrives. The gate
/// makes that ordering deterministic instead of raced.
struct GatedAdapter {
    gate: tokio::sync::watch::Receiver<bool>,
    text: &'static str,
    calls: std::sync::atomic::AtomicUsize,
}

impl GatedAdapter {
    fn new(gate: tokio::sync::watch::Receiver<bool>, text: &'static str) -> Self {
        Self {
            gate,
            text,
            calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

#[async_trait::async_trait]
impl LlmAdapter for GatedAdapter {
    fn name(&self) -> &'static str {
        "gated"
    }

    async fn chat_stream(&self, _req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
        let first = self.calls.fetch_add(1, AtomicOrdering::SeqCst) == 0;
        let gate = self.gate.clone();
        let text = self.text.to_string();
        Ok(Box::pin(futures::stream::unfold(0u32, move |i| {
            let mut gate = gate.clone();
            let text = text.clone();
            async move {
                match i {
                    0 => {
                        if first && !*gate.borrow_and_update() && gate.changed().await.is_err() {
                            return None;
                        }
                        Some((Ok(ChatChunk::TextDelta(text)), 1))
                    }
                    1 => Some((Ok(ChatChunk::Done), 2)),
                    _ => None,
                }
            }
        })))
    }
}

/// Wait for a `session/event` notification matching `f`, buffering the frames that do
/// not (subscribe mirrors every event, and the assertions below care about order).
async fn wait_event(c: &mut Client, pending: &mut Vec<Json>, f: impl Fn(&Json) -> bool) -> Json {
    if let Some(pos) = pending.iter().position(&f) {
        return pending.remove(pos);
    }
    loop {
        let frame = c.recv().await;
        if f(&frame) {
            return frame;
        }
        if frame.get("method").is_some() {
            pending.push(frame);
        }
    }
}

fn of_kind(kind: &'static str) -> impl Fn(&Json) -> bool {
    move |f| f["params"]["kind"] == kind
}

/// A turn parked on its own `request/header@1`, with the ids a release needs.
struct Parked {
    c: Client,
    pending: Vec<Json>,
    sid: ParsedSessionId,
    anchor: String,
    cp: String,
}

/// Start a session, send a turn, arm a `checkpoint/set` against the event the turn has
/// just written, and return once the hit is on the stream (§22.1 / D6).
async fn parked_on_request_header(cfg: HarnessConfig, token: &str) -> (Arc<ServerState>, Parked) {
    let (tx, rx) = tokio::sync::watch::channel(false);
    let state = ServerBuilder::new(cfg)
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(GatedAdapter::new(rx, "the final answer")))
        .token(Some(token.into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state.clone()).await;
    let mut c = authed_client(addr, token).await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid: ParsedSessionId = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let sub = c
        .request(
            "event/subscribe",
            json!({"session_id": sid.to_string()}),
            &mut pending,
        )
        .await;
    assert_eq!(sub["result"]["subscribed"], true, "{sub}");
    let sent = c
        .request(
            "session/send",
            json!({"session_id": sid.to_string(), "text": "hi"}),
            &mut pending,
        )
        .await;
    assert_eq!(sent["result"]["streaming"], true, "{sent}");

    let header = wait_event(&mut c, &mut pending, of_kind("request/header@1")).await;
    let anchor = header["params"]["event_id"]
        .as_str()
        .expect("the backend mints an id")
        .to_string();
    let set = c
        .request(
            "checkpoint/set",
            json!({"session_id": sid.to_string(), "at_event_id": &anchor}),
            &mut pending,
        )
        .await;
    assert_eq!(set["result"]["status"], "armed", "{set}");
    let cp = set["result"]["checkpoint_id"].as_str().unwrap().to_string();
    // The turn's next write is the one that finds the anchor armed.
    tx.send(true).unwrap();
    let hit = wait_event(&mut c, &mut pending, |f| {
        f["params"]["kind"] == "checkpoint/hit@1" && f["params"]["data"]["transition"] == "hit"
    })
    .await;
    assert_eq!(hit["params"]["data"]["at_event_id"], anchor, "{hit}");
    // An id's event form is the bare uuid (the newtype is `serde(transparent)`) while
    // its RPC-reply form is the prefixed `Display` one, so compare the uuid (§17.1).
    let bare = |v: &str| v.strip_prefix("ckpt_").unwrap_or(v).to_string();
    assert_eq!(
        hit["params"]["data"]["checkpoint_id"].as_str().map(bare),
        Some(bare(&cp)),
        "{hit}"
    );
    (
        state,
        Parked {
            c,
            pending,
            sid,
            anchor,
            cp,
        },
    )
}

/// §19: `checkpoint/set` → `checkpoint/hit@1(hit)` → `session/send` refused with **1011**
/// (not 1007) → `checkpoint/release(next=insert)` → the *same* turn continues, with the
/// inserted instruction on the log behind the anchor (§22.1).
#[tokio::test]
async fn checkpoint_suspend_release_makes_1011_reachable() {
    let (state, mut p) = parked_on_request_header(auto_allow_config(), "tcp").await;

    // Parked, not merely busy: the caller has a gate to answer.
    let blocked =
        p.c.request(
            "session/send",
            json!({"session_id": p.sid.to_string(), "text": "again"}),
            &mut p.pending,
        )
        .await;
    assert_eq!(
        blocked["error"]["code"],
        codes::CHECKPOINT_WAITING,
        "1011 must be reachable while a turn is parked: {blocked}"
    );

    let released =
        p.c.request(
            "checkpoint/release",
            json!({
                "checkpoint_id": &p.cp,
                "next": "insert",
                "text": "use the other branch",
            }),
            &mut p.pending,
        )
        .await;
    assert_eq!(released["result"]["released"], true, "{released}");
    assert_eq!(released["result"]["status"], "released", "{released}");

    let rel = wait_event(&mut p.c, &mut p.pending, |f| {
        f["params"]["kind"] == "checkpoint/hit@1" && f["params"]["data"]["transition"] == "released"
    })
    .await;
    assert_eq!(rel["params"]["data"]["next"], "advance", "{rel}");

    let end = wait_event(&mut p.c, &mut p.pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "completed", "{end}");

    // The durable log is the authority: one turn, the hit pair, the inserted
    // instruction under the anchor, and a dense seq throughout (§17.1, §22.1).
    let log = state.manager.store().read(p.sid, 0, None).await.unwrap();
    let kinds: Vec<&str> = log.iter().map(|e| e.payload.kind()).collect();
    assert_eq!(
        kinds,
        vec![
            "user/message@1",
            "turn/start@1",
            "step/start@1",
            "request/context@1",
            "request/header@1",
            "checkpoint/hit@1",
            "checkpoint/hit@1",
            "user/message@1",
            "assistant/message@1",
            "step/end@1",
            "turn/end@1",
        ],
        "the release continued the original turn instead of starting a new one"
    );
    assert!(
        log.iter()
            .filter(|e| e.payload.kind() == "turn/start@1")
            .count()
            == 1,
        "one turn across the suspension"
    );
    for (idx, ev) in log.iter().enumerate() {
        assert_eq!(ev.seq, idx as u64 + 1, "seq stays dense through a park");
        assert!(ev.event_id.is_some(), "every logged event is addressable");
    }
    let hits: Vec<&SessionEvent> = log
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::CheckpointHit(_)))
        .collect();
    assert_eq!(hits.len(), 2);
    let anchor = p.anchor.parse::<harness_core::ids::EventId>().unwrap();
    assert_eq!(
        hits[0].parent_event_id,
        Some(anchor),
        "the hit hangs off its anchor"
    );
    assert_eq!(hits[1].parent_event_id, Some(anchor));
    let inserted = log
        .iter()
        .find(|e| e.payload.kind() == "user/message@1" && e.parent_event_id == Some(anchor))
        .expect("the release instruction was filed under the anchor");
    match &inserted.payload {
        EventPayload::UserMessage(m) => {
            assert_eq!(m.content.as_text(), Some("use the other branch"))
        }
        other => unreachable!("not a user message: {other:?}"),
    }
}

/// §22.1's conservative timeout: nobody answered, so the turn ends `interrupted` with
/// 1011 rather than being quietly let through, and the slot is freed afterwards.
#[tokio::test]
async fn an_unanswered_checkpoint_times_out_with_1011() {
    let cfg = HarnessConfig {
        session: SessionConfig {
            checkpoint_timeout: Some(Duration::from_secs(1)),
            ..Default::default()
        },
        ..auto_allow_config()
    };
    let (state, mut p) = parked_on_request_header(cfg, "tmo").await;

    let cleared = wait_event(&mut p.c, &mut p.pending, |f| {
        f["params"]["kind"] == "checkpoint/hit@1" && f["params"]["data"]["transition"] == "cleared"
    })
    .await;
    assert_eq!(cleared["params"]["data"]["next"], "hold", "{cleared}");

    let end = wait_event(&mut p.c, &mut p.pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "interrupted", "{end}");
    assert_eq!(
        end["params"]["data"]["error"]["code"],
        codes::CHECKPOINT_WAITING,
        "{end}"
    );

    // The turn is gone, so the session takes work again — and the checkpoint is spent,
    // not left armed to park some later turn (§14.3).
    let again =
        p.c.request(
            "session/send",
            json!({"session_id": p.sid.to_string(), "text": "still here"}),
            &mut p.pending,
        )
        .await;
    assert!(
        again.get("error").is_none(),
        "the slot was released with the park: {again}"
    );
    assert_eq!(
        state
            .checkpoints
            .list_armed(Some(p.sid))
            .await
            .unwrap()
            .len(),
        0,
        "an expired checkpoint is no longer armed"
    );
}

/// A cancel answered while parked closes the turn the way §22.1 asks: the checkpoint is
/// cleared, `turn/end@1(interrupted)` is written, nothing dangles.
#[tokio::test]
async fn cancelling_a_parked_turn_over_the_wire_closes_it() {
    let (state, mut p) = parked_on_request_header(auto_allow_config(), "tcan").await;

    let cancelled =
        p.c.request(
            "session/cancel",
            json!({"session_id": p.sid.to_string()}),
            &mut p.pending,
        )
        .await;
    assert_eq!(cancelled["result"]["cancelled"], true, "{cancelled}");

    let end = wait_event(&mut p.c, &mut p.pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "interrupted", "{end}");
    assert_eq!(
        end["params"]["data"]["error"]["code"],
        codes::TURN_CANCELLED,
        "a cancel is 3002, not the checkpoint timeout"
    );

    let log = state.manager.store().read(p.sid, 0, None).await.unwrap();
    assert_eq!(
        log.iter()
            .filter(|e| e.payload.kind() == "turn/start@1")
            .count(),
        log.iter()
            .filter(|e| e.payload.kind() == "turn/end@1")
            .count(),
        "no dangling turn survived the park"
    );
    assert!(
        log.iter().any(|e| e.payload.kind() == "step/end@1"),
        "the in-flight step was closed too (§15.2)"
    );
}

/// The checkpoint group is tenant-gated like every other method (§16 → 1003), and an
/// anchor or id that does not exist is the caller's bad params (§24.2 adds no code).
#[tokio::test]
async fn checkpoint_methods_refuse_foreign_tenants_and_unknown_ids() {
    let (state, mut p) = parked_on_request_header(auto_allow_config(), "tsc").await;
    // Release the parked turn so the store assertions below see a settled session.
    let rel =
        p.c.request(
            "checkpoint/release",
            json!({"checkpoint_id": &p.cp, "next": "continue"}),
            &mut p.pending,
        )
        .await;
    assert_eq!(rel["result"]["released"], true, "{rel}");
    wait_event(&mut p.c, &mut p.pending, of_kind("turn/end@1")).await;

    // A second connection whose handshake names a foreign tenant (§16). It must be a
    // fresh connection: a second `auth` on an already-authenticated socket is ignored,
    // which would leave the reader sitting in `local/default` and hide the refusal.
    let addr = spawn_server(state.clone()).await;
    let mut other = Client::connect(addr).await;
    let mut op = Vec::new();
    let handshake = other
        .request(
            "auth",
            json!({"token": "tsc", "scope": "org/other"}),
            &mut op,
        )
        .await;
    assert_eq!(handshake["result"]["auth"], "ok", "{handshake}");
    let foreign_start = other.request("session/start", json!({}), &mut op).await;
    assert_eq!(
        foreign_start["result"]["scope"], "org/other",
        "{foreign_start}"
    );

    let foreign_set = other
        .request(
            "checkpoint/set",
            json!({"session_id": p.sid.to_string(), "at_event_id": &p.anchor}),
            &mut op,
        )
        .await;
    assert_eq!(
        foreign_set["error"]["code"],
        codes::SCOPE_DENIED,
        "{foreign_set}"
    );
    let foreign_clear = other
        .request("checkpoint/clear", json!({"checkpoint_id": &p.cp}), &mut op)
        .await;
    assert_eq!(
        foreign_clear["error"]["code"],
        codes::SCOPE_DENIED,
        "{foreign_clear}"
    );

    // An anchor that is not in this session cannot be armed: it could never become the
    // last event in the log, so accepting it would be a checkpoint that never hits.
    let bad_anchor =
        p.c.request(
            "checkpoint/set",
            json!({
                "session_id": p.sid.to_string(),
                "at_event_id": harness_core::ids::EventId::new().to_string(),
            }),
            &mut p.pending,
        )
        .await;
    assert_eq!(
        bad_anchor["error"]["code"],
        jsonrpc_codes::INVALID_PARAMS,
        "{bad_anchor}"
    );

    let unknown = p
        .c
        .request(
            "checkpoint/release",
            json!({"checkpoint_id": harness_core::ids::CheckpointId::new().to_string(), "next": "stop"}),
            &mut p.pending,
        )
        .await;
    assert_eq!(
        unknown["error"]["code"],
        jsonrpc_codes::INVALID_PARAMS,
        "{unknown}"
    );
    let bad_next =
        p.c.request(
            "checkpoint/release",
            json!({"checkpoint_id": &p.cp, "next": "whatever"}),
            &mut p.pending,
        )
        .await;
    assert_eq!(
        bad_next["error"]["code"],
        jsonrpc_codes::INVALID_PARAMS,
        "{bad_next}"
    );

    // The released checkpoint is settled in the registry, and clearing an unknown id is
    // reported rather than absorbed.
    let stored = state
        .checkpoints
        .get(p.cp.parse().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status.as_str(), "released", "{stored:?}");
    assert_eq!(
        state
            .checkpoints
            .list_armed(Some(p.sid))
            .await
            .unwrap()
            .len(),
        0
    );
    let cleared =
        p.c.request(
            "checkpoint/clear",
            json!({"checkpoint_id": &p.cp}),
            &mut p.pending,
        )
        .await;
    assert_eq!(cleared["result"]["cleared"], true, "{cleared}");
    assert_eq!(
        state
            .checkpoints
            .get(p.cp.parse().unwrap())
            .await
            .unwrap()
            .unwrap()
            .status
            .as_str(),
        "cleared"
    );
}

/// §24.1: the checkpoint group is registered, so the method table has grown past the
/// 12 session/tools/approval/event methods M5 shipped.
#[tokio::test]
async fn checkpoint_methods_are_routed_not_method_not_found() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("trt".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "trt").await;
    let mut pending = Vec::new();
    for method in ["checkpoint/set", "checkpoint/clear", "checkpoint/release"] {
        let reply = c.request(method, json!({}), &mut pending).await;
        assert_ne!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::METHOD_NOT_FOUND),
            "{method} is registered (§24.1)"
        );
        // With no params at all the only honest answer is invalid params.
        assert_eq!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::INVALID_PARAMS),
            "{method}: {reply}"
        );
    }
    // And a turn that never touches a checkpoint is unaffected by the wiring.
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "hi"}),
        &mut pending,
    )
    .await;
    let end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "completed", "{end}");
}

// --- PR-B (§18): the trace pipeline and the tamper-evident audit chain -------

use std::sync::OnceLock;

use harness_core::config::StorageBackend;
use harness_core::ids::ScopeId;
use harness_persist::SqlitePersistence;
use harness_telemetry::TelemetryPipeline;

static SPAN_CAPTURE: OnceLock<TelemetryPipeline> = OnceLock::new();

/// One in-memory OTel pipeline for the whole binary: a process holds exactly one
/// global subscriber, so the tests share its exporter and each one filters the
/// finished spans by the session id it created (§18).
fn span_capture() -> &'static TelemetryPipeline {
    SPAN_CAPTURE.get_or_init(|| {
        let mut cfg = HarnessConfig::default();
        cfg.telemetry.enabled = true;
        // The turn tree is built from `info_span!`s, so a quieter filter would
        // drop the very spans this asserts on; the log output stays readable
        // because the assertions read spans, not lines.
        cfg.telemetry.filter = "info".into();
        let pipeline = TelemetryPipeline::in_memory(&cfg);
        // First caller wins the global slot; a second `set_global_default` would
        // fail, and the pipeline in this `OnceLock` is the one already installed.
        let _ = pipeline.install_global();
        pipeline
    })
}

/// `(name, span id, parent id, attributes, trace id)` of every finished span that
/// names this session — either as the turn tree's `session.id` or as the request
/// span's `rpc.session_id` (§24).
type SpanRow = (String, String, String, Vec<(String, String)>, String);

fn session_spans(pipeline: &TelemetryPipeline, session: &str) -> Vec<SpanRow> {
    pipeline
        .exported_spans()
        .iter()
        .filter_map(|s| {
            let attrs: Vec<(String, String)> = s
                .attributes
                .iter()
                .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                .collect();
            let named = ["session.id", "rpc.session_id"];
            if !attrs
                .iter()
                .any(|(k, v)| named.contains(&k.as_str()) && v == session)
            {
                return None;
            }
            Some((
                s.name.to_string(),
                s.span_context.span_id().to_string(),
                s.parent_span_id.to_string(),
                attrs,
                s.span_context.trace_id().to_string(),
            ))
        })
        .collect()
}

/// Names of every finished span in the traces this session's tree belongs to.
/// `llm.request` carries a `step.id` but no session attribute of its own, so the
/// trace — not the attribute — is how it is found (§18).
fn trace_names(pipeline: &TelemetryPipeline, traces: &[String]) -> Vec<String> {
    pipeline
        .exported_spans()
        .iter()
        .filter(|s| traces.contains(&s.span_context.trace_id().to_string()))
        .map(|s| s.name.to_string())
        .collect()
}

fn attr<'a>(row: &'a SpanRow, key: &str) -> Option<&'a str> {
    row.3
        .iter()
        .find(|(k, _)| k.as_str() == key)
        .map(|(_, v)| v.as_str())
}

/// §18 + §24: one served turn has to arrive as the documented three-level tree,
/// hanging off the request span that started it. A flat list of spans would let a
/// regression in the wiring pass unnoticed.
#[tokio::test]
async fn a_served_turn_traces_turn_step_and_tool() {
    let capture = span_capture();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "trace me").unwrap();
    let cfg = HarnessConfig {
        workspace: dir.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        // The metric pump runs only under `[telemetry].enabled`. With no
        // `otlp_endpoint` the server's own pipeline exports nothing, so it records
        // through the process-wide provider — which is this test's in-memory
        // pipeline (§29).
        telemetry: harness_core::config::TelemetryConfig {
            enabled: true,
            ..Default::default()
        },
        ..HarnessConfig::default()
    };
    let state = ServerBuilder::new(cfg)
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::fs_read_scenario(
            "README.md",
            "trace me",
        )))
        .token(Some("ttrace".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "ttrace").await;
    let mut pending = Vec::new();

    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "read the readme"}),
        &mut pending,
    )
    .await;
    let end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "completed", "{end}");

    // A span reaches the exporter when it *ends*, and the `turn/end` notification
    // can beat the turn span's close, so poll instead of guessing a sleep.
    let mut tree: Vec<SpanRow> = Vec::new();
    for _ in 0..100 {
        tree = session_spans(capture, &sid);
        let have = |n: &str| tree.iter().any(|r| r.0 == n);
        // A span reaches the exporter when it ends, and the turn closes last, so
        // wait for the whole shape rather than for the first piece.
        if have("turn") && have("step") && have("tool") && have("rpc") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let find = |name: &str| tree.iter().find(|r| r.0 == name).cloned();
    let turn = find("turn").expect("no turn span for the served turn");
    let step = find("step").expect("no step span under the turn");
    let tool = find("tool").expect("no tool span under the step");
    // Several requests name this session (`event/subscribe` included), so the
    // parent has to be the one that actually started the turn.
    let request = tree
        .iter()
        .find(|r| r.0 == "rpc" && attr(r, "rpc.method") == Some("session/send"))
        .cloned()
        .expect("the served request has no span (§24)");

    assert_eq!(step.2, turn.1, "step must be a child of the turn");
    assert_eq!(tool.2, step.1, "tool must be a child of the step");
    assert_eq!(
        turn.2, request.1,
        "the turn must hang off the request that started it"
    );
    assert_eq!(attr(&request, "rpc.method"), Some("session/send"));
    assert_eq!(attr(&turn, "session.id"), Some(sid.as_str()));
    assert_eq!(attr(&tool, "tool.name"), Some("fs.read"));
    // One trace id for the whole tree, so any node can be the entry point — and the
    // request that started it is in the same trace (§24).
    assert_eq!(turn.4, step.4);
    assert_eq!(step.4, tool.4);
    assert_eq!(request.4, turn.4);
    // §18 also asks for the provider attempt as its own segment under the step; it
    // carries no session attribute, so the trace is how it is located.
    let names = trace_names(capture, std::slice::from_ref(&turn.4));
    assert!(
        names.iter().any(|n| n == "llm.request"),
        "no llm.request segment in the turn's trace: {names:?}"
    );

    // The same turn has to move the §18 numbers, not just draw spans: the counters
    // the event pump folds off the bus, the token accounting the loop hands over,
    // and the live-session gauge. Recording is asynchronous, so poll for it.
    let mut tokens = 0;
    let mut appended = 0;
    let mut live = 0;
    for _ in 0..100 {
        tokens = capture
            .gauge_metric("harness.token.budget_remaining", &[])
            .unwrap_or(0);
        appended = capture
            .sum_metric("harness.events.append_total", &[("kind", "turn/end@1")])
            .unwrap_or(0);
        live = capture
            .gauge_metric("harness.sessions.active", &[])
            .unwrap_or(0);
        if tokens > 0 && appended > 0 && live >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        tokens > 0,
        "the loop never reported its window budget to the host's meters"
    );
    assert!(
        appended >= 1,
        "an append of turn/end@1 must reach harness.events.append_total (got {appended})"
    );
    // Floors rather than exact counts, in this assertion and the next: every server
    // built by this test binary records into the one process-wide meter provider and
    // samples its own session cache, so only the floor this turn can prove is ours.
    assert!(
        live >= 1,
        "the session this server holds open must show on harness.sessions.active"
    );
}

/// §18: the audit channel records the actions a client took and the attempts it
/// was refused, per tenant scope, and the chain still verifies afterwards.
#[tokio::test]
async fn the_audit_chain_records_actions_and_cross_tenant_refusals() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "audited").unwrap();
    let mut cfg = auto_allow_config();
    cfg.workspace = dir.path().to_path_buf();
    cfg.session.backend = StorageBackend::Sqlite;
    cfg.session.db_path = dir.path().join("harness.db");
    let sqlite = Arc::new(SqlitePersistence::open(&cfg.session.db_path).await.unwrap());
    let audit = sqlite.audit_log();
    let store: Arc<dyn harness_core::persist::SessionPersistence> = sqlite;
    let state = ServerBuilder::new(cfg)
        .store(store)
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("taudit".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;

    // Tenant A: open a session and call a tool through the pipeline.
    let mut a = Client::connect(addr).await;
    let mut ap = Vec::new();
    let auth_a = a.request("auth", json!({"token": "taudit"}), &mut ap).await;
    assert_eq!(auth_a["result"]["auth"], "ok");
    let started = a.request("session/start", json!({}), &mut ap).await;
    let a_sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let called = a
        .request(
            "tools/call",
            json!({"name": "fs.read", "arguments": {"path": "README.md"}}),
            &mut ap,
        )
        .await;
    assert!(called.get("error").is_none(), "{called}");

    // Tenant B reaches for A's session and is refused (1003) — the refusal is the
    // event an operator actually wants back.
    let mut b = Client::connect(addr).await;
    let mut bp = Vec::new();
    let auth_b = b
        .request(
            "auth",
            json!({"token": "taudit", "scope": "org/other"}),
            &mut bp,
        )
        .await;
    assert_eq!(auth_b["result"]["auth"], "ok");
    let denied = b
        .request("session/get", json!({"session_id": &a_sid}), &mut bp)
        .await;
    assert_eq!(denied["error"]["code"], codes::SCOPE_DENIED, "{denied}");

    let local = ScopeId::default_local();
    let other = ScopeId::new("org/other");
    let rows = audit.list(None, None, 200).await.unwrap();
    let kinds: Vec<&str> = rows.iter().map(|r| r.kind.as_str()).collect();
    assert!(kinds.contains(&"session/start"), "{kinds:?}");
    assert!(kinds.contains(&"tools/call"), "{kinds:?}");
    assert!(kinds.contains(&"scope/denied"), "{kinds:?}");
    // Every row names who did it — a chain of anonymous entries is not an audit.
    assert!(
        rows.iter().all(|r| !r.actor.is_empty()),
        "an audit row without an actor: {rows:?}"
    );

    let opened = audit
        .list(Some(&local), Some("session/start"), 10)
        .await
        .unwrap();
    assert_eq!(
        opened.len(),
        1,
        "{}",
        "session/start must land in its own scope"
    );
    assert_eq!(opened[0].target, a_sid);
    let refusals = audit
        .list(Some(&other), Some("scope/denied"), 10)
        .await
        .unwrap();
    assert_eq!(refusals.len(), 1);
    assert_eq!(refusals[0].target, a_sid);

    // Both chains verify, and they are separate chains: appending to one never
    // moves the other's head (§16 scope isolation, §18 tamper evidence).
    for scope in [&local, &other] {
        let status = audit.verify_chain(scope).await.unwrap();
        assert!(
            status.ok,
            "chain broke in {scope}: {:?} @{:?}",
            status.reason, status.broken_at
        );
        assert!(status.rows > 0);
    }
    let all = audit.verify_all().await.unwrap();
    assert!(all.iter().all(|s| s.ok), "{all:?}");
}

/// §18 / §24.1 (M7 C1): the `audit/*` group is the wire face of the chain the test
/// above inspects in-process. A caller lists and re-verifies *its own* scope's chain
/// over the socket, and reaches for another scope only under §27 — here the scope
/// tree is off, so naming a foreign scope is a cross-tenant read and the shared
/// funnel answers 1003 (and records the denial). A backend with no audit table
/// (a memory store) reports `available: false` rather than inventing a chain.
#[tokio::test]
async fn audit_group_lists_and_verifies_over_the_wire() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "audited wire").unwrap();
    let mut cfg = auto_allow_config();
    cfg.workspace = dir.path().to_path_buf();
    cfg.session.backend = StorageBackend::Sqlite;
    cfg.session.db_path = dir.path().join("harness.db");
    let store: Arc<dyn harness_core::persist::SessionPersistence> =
        Arc::new(SqlitePersistence::open(&cfg.session.db_path).await.unwrap());
    let state = ServerBuilder::new(cfg)
        .store(store)
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("tauditwire".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "tauditwire").await;
    let mut pending = Vec::new();

    // Generate rows through the ordinary §18 funnel: open a session, call a tool.
    let started = c.request("session/start", json!({}), &mut pending).await;
    assert!(started.get("result").is_some(), "{started}");
    let called = c
        .request(
            "tools/call",
            json!({"name": "fs.read", "arguments": {"path": "README.md"}}),
            &mut pending,
        )
        .await;
    assert!(called.get("error").is_none(), "{called}");

    // audit/list reads back the caller's own scope chain, newest first.
    let list = c
        .request("audit/list", json!({"limit": 50}), &mut pending)
        .await;
    assert_eq!(list["result"]["available"], json!(true), "{list}");
    assert_eq!(
        list["result"]["scope"],
        json!(ScopeId::default_local().as_str()),
        "{list}"
    );
    let kinds: Vec<&str> = list["result"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["kind"].as_str().unwrap())
        .collect();
    assert!(kinds.contains(&"session/start"), "{kinds:?}");
    assert!(kinds.contains(&"tools/call"), "{kinds:?}");
    let count = list["result"]["count"].as_u64().unwrap();
    assert!(count >= 2, "{list}");
    // Each row carries its chain digests, so an operator can re-hash offline and agree.
    let first = &list["result"]["entries"][0];
    assert!(!first["hash"].as_str().unwrap().is_empty(), "{first}");

    // Narrowing by kind is honored.
    let only_start = c
        .request("audit/list", json!({"kind": "session/start"}), &mut pending)
        .await;
    assert_eq!(only_start["result"]["count"], json!(1), "{only_start}");

    // audit/verify re-hashes the chain and reports it intact.
    let verify = c.request("audit/verify", json!({}), &mut pending).await;
    assert_eq!(verify["result"]["available"], json!(true), "{verify}");
    assert_eq!(verify["result"]["ok"], json!(true), "{verify}");
    assert!(verify["result"]["rows"].as_u64().unwrap() >= 2, "{verify}");

    // A foreign scope is unreachable with the tree off: 1003, and the denial itself
    // becomes a `scope/denied` row (so the next list grows by one — the point is the
    // refusal is auditable, not silent).
    let cross = c
        .request("audit/list", json!({"scope": "org/other"}), &mut pending)
        .await;
    assert_eq!(cross["error"]["code"], codes::SCOPE_DENIED, "{cross}");

    // A malformed scope string is bad params (-32602), not a denial: an empty
    // segment (`bad//scope`) fails `ScopeId::parse` before any reachability check.
    let bad = c
        .request("audit/verify", json!({"scope": "bad//scope"}), &mut pending)
        .await;
    assert_eq!(bad["error"]["code"], jsonrpc_codes::INVALID_PARAMS, "{bad}");
}

/// §18 (M7 C1): a memory backend keeps no audit table, so both `audit/*` methods
/// answer `available: false` instead of fabricating a chain that never existed.
#[tokio::test]
async fn audit_group_reports_unavailable_without_a_durable_table() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("tauditmem".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "tauditmem").await;
    let mut pending = Vec::new();

    let list = c.request("audit/list", json!({}), &mut pending).await;
    assert_eq!(list["result"]["available"], json!(false), "{list}");
    assert_eq!(list["result"]["count"], json!(0), "{list}");
    let verify = c.request("audit/verify", json!({}), &mut pending).await;
    assert_eq!(verify["result"]["available"], json!(false), "{verify}");
    assert_eq!(verify["result"]["ok"], json!(true), "{verify}");
}

// --- PR-D (§32): the attribution jump contract ------------------------------

/// §19 "归因跳转契约测试" + "索引重建测试", over the wire.
///
/// The contract is the whole chain a consumer needs: a `(file, line)` answers with the
/// change that owns it, that change names the event that recorded it, the event's `seq`
/// is resolvable so a UI can jump to it, and the same change is reachable backwards from
/// the event. A line nobody owns answers 1012 rather than an empty list, because an
/// empty list is also what a disabled index would say.
#[tokio::test]
async fn attribution_jump_contract() {
    let ws = tempfile::tempdir().unwrap();
    let db = tempfile::tempdir().unwrap();
    let cfg = HarnessConfig {
        workspace: ws.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    };
    // A durable store, because the rebuild half of the contract is about what survives
    // the process that wrote the change (§15.2 step 3).
    let store = Arc::new(
        SqlitePersistence::open(db.path().join("sessions.db"))
            .await
            .unwrap(),
    );
    let state = ServerBuilder::new(cfg)
        .store(store.clone())
        .adapter(Arc::new(MockAdapter::fs_write_scenario(
            "notes.txt",
            "one\ntwo\nthree\n",
        )))
        .token(Some("attr".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "attr").await;
    let mut pending: Vec<Json> = Vec::new();

    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "写三行笔记"}),
        &mut pending,
    )
    .await;
    let end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "completed", "{end}");

    // Step 1 of the chain: the write landed a `file/change@1` on the stream (§17.3).
    let change = pending
        .iter()
        .find(|f| f["params"]["kind"] == "file/change@1")
        .cloned()
        .expect("an fs.write turn records file/change@1 (§32)");
    let change_id = change["params"]["data"]["change_id"]
        .as_str()
        .unwrap()
        .to_string();
    let event_id = change["params"]["event_id"].as_str().unwrap().to_string();
    let event_seq = change["params"]["seq"].as_u64().unwrap();
    assert_eq!(change["params"]["data"]["file"], "notes.txt");

    // Step 2: the line answers with that change, and names the event it came from.
    let jump = c
        .request(
            "attribution/lookup",
            json!({"session_id": &sid, "file": "notes.txt", "line": 2}),
            &mut pending,
        )
        .await;
    assert!(
        jump["result"].is_object(),
        "a line the run wrote must answer: {jump}"
    );
    let chain = jump["result"]["chain"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert_eq!(chain.len(), 1, "{jump}");
    assert_eq!(chain[0]["change_id"], change_id);
    assert_eq!(chain[0]["event_id"], event_id);
    // The `seq` is what makes the reply jumpable: the timeline is addressed by seq, so
    // a consumer needs no second round trip to open the event (§19).
    assert_eq!(
        chain[0]["event_seq"].as_u64(),
        Some(event_seq),
        "the change's event resolves to the seq it landed at: {jump}"
    );
    // A freshly created file owns lines 1..=3 and had nothing before, so the old span is
    // the empty marker (§32): `start == end + 1`.
    let old_start = chain[0]["old_range"]["start"].as_u64().unwrap_or(u64::MAX);
    let old_end = chain[0]["old_range"]["end"].as_u64().unwrap_or(u64::MAX);
    assert!(
        old_end < old_start,
        "a creation has an empty old range: {}",
        chain[0]["old_range"]
    );
    assert_eq!(chain[0]["new_range"]["start"].as_u64(), Some(1));
    assert_eq!(chain[0]["new_range"]["end"].as_u64(), Some(3));

    // Step 3: backwards from the event, the same change is listed (§24.1 history).
    let back = c
        .request(
            "attribution/history",
            json!({"session_id": &sid, "event_id": &event_id}),
            &mut pending,
        )
        .await;
    assert_eq!(back["result"]["count"].as_u64(), Some(1), "{back}");
    assert_eq!(back["result"]["changes"][0]["change_id"], change_id);

    // And the session's whole history is the durable list, not just this one change.
    let all = c
        .request(
            "attribution/history",
            json!({"session_id": &sid, "limit": 20}),
            &mut pending,
        )
        .await;
    assert!(all["result"]["count"].as_u64().unwrap_or(0) >= 1, "{all}");

    // Step 4: a line nobody touched is 1012, and a foreign session is still 1003/1002.
    let miss = c
        .request(
            "attribution/lookup",
            json!({"session_id": &sid, "file": "notes.txt", "line": 99}),
            &mut pending,
        )
        .await;
    assert_eq!(
        miss["error"]["code"].as_i64(),
        Some(codes::ATTRIBUTION_MISS),
        "an unowned line answers 1012: {miss}"
    );
    let bad = c
        .request("attribution/lookup", json!({}), &mut pending)
        .await;
    assert_eq!(
        bad["error"]["code"].as_i64(),
        Some(jsonrpc_codes::INVALID_PARAMS),
        "{bad}"
    );
}

/// §32's rebuild half, over the wire: the rows in `change_blocks` answer a query a live
/// index cannot — a session reopened by a *different* process (here: a second server on
/// the same database, which has nothing indexed in memory).
#[tokio::test]
async fn attribution_rows_answer_a_cold_reader() {
    let ws = tempfile::tempdir().unwrap();
    let db = tempfile::tempdir().unwrap();
    let path = db.path().join("sessions.db");
    let cfg = || HarnessConfig {
        workspace: ws.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    };
    let store = Arc::new(SqlitePersistence::open(&path).await.unwrap());
    let first = ServerBuilder::new(cfg())
        .store(store.clone())
        .adapter(Arc::new(MockAdapter::fs_write_scenario(
            "cold.txt",
            "alpha\nbeta\n",
        )))
        .token(Some("cold1".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(first).await;
    let mut c = authed_client(addr, "cold1").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "写两行"}),
        &mut pending,
    )
    .await;
    let end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "completed", "{end}");
    drop(c);

    // A second server over the same file: no live index, only the table.
    let store2 = Arc::new(SqlitePersistence::open(&path).await.unwrap());
    let second = ServerBuilder::new(cfg())
        .store(store2)
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("cold2".into()))
        .build()
        .await
        .unwrap();
    let addr2 = spawn_server(second).await;
    let mut c2 = authed_client(addr2, "cold2").await;
    let mut pending2 = Vec::new();
    let jump = c2
        .request(
            "attribution/lookup",
            json!({"session_id": &sid, "file": "cold.txt", "line": 1}),
            &mut pending2,
        )
        .await;
    assert!(
        jump["result"]["chain"]
            .as_array()
            .is_some_and(|c| !c.is_empty()),
        "the durable rows must answer a cold reader: {jump}"
    );
}

/// §24.1: the attribution group is routed — the table has grown from the 15 methods PR-A
/// left to 17 — and it is tenant-gated like every other read (§27). Attribution states
/// which team touched which line, so a foreign tenant reading it is exactly the leak §16
/// exists to stop.
#[tokio::test]
async fn attribution_group_is_routed_and_refuses_foreign_tenants() {
    let ws = tempfile::tempdir().unwrap();
    let cfg = HarnessConfig {
        workspace: ws.path().to_path_buf(),
        security: harness_core::config::SecurityConfig {
            approval: ApprovalPolicy::AutoAllow,
            ..Default::default()
        },
        ..HarnessConfig::default()
    };
    let state = ServerBuilder::new(cfg)
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::fs_write_scenario(
            "routed.txt",
            "a\nb\n",
        )))
        .token(Some("atr".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "atr").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "写两行"}),
        &mut pending,
    )
    .await;
    let end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "completed", "{end}");
    // The owning tenant does get an answer, so the refusals below are not vacuous.
    let own = c
        .request(
            "attribution/lookup",
            json!({"session_id": &sid, "file": "routed.txt", "line": 1}),
            &mut pending,
        )
        .await;
    assert!(
        own["result"]["chain"]
            .as_array()
            .is_some_and(|c| !c.is_empty()),
        "the owning tenant must get an answer: {own}"
    );

    // Registered: the honest answer to "no params at all" is invalid params, and -32601
    // would mean the group was never wired in.
    for method in ["attribution/lookup", "attribution/history"] {
        let reply = c.request(method, json!({}), &mut pending).await;
        assert_ne!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::METHOD_NOT_FOUND),
            "{method} is registered (§24.1)"
        );
        assert_eq!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::INVALID_PARAMS),
            "{method}: {reply}"
        );
    }

    // A second connection whose handshake names a foreign tenant (§16).
    let mut other = Client::connect(addr).await;
    let mut op = Vec::new();
    let handshake = other
        .request(
            "auth",
            json!({"token": "atr", "scope": "org/other"}),
            &mut op,
        )
        .await;
    assert_eq!(handshake["result"]["auth"], "ok", "{handshake}");
    let denied = other
        .request(
            "attribution/lookup",
            json!({"session_id": &sid, "file": "routed.txt", "line": 1}),
            &mut op,
        )
        .await;
    assert_eq!(
        denied["error"]["code"],
        codes::SCOPE_DENIED,
        "one tenant cannot read another's attribution: {denied}"
    );
    let denied_history = other
        .request("attribution/history", json!({"session_id": &sid}), &mut op)
        .await;
    assert_eq!(
        denied_history["error"]["code"],
        codes::SCOPE_DENIED,
        "{denied_history}"
    );
}
// --- PR-E (§33): the gate group over the wire --------------------------------

/// §19's 门禁依赖裁决 contract, over the wire: a green L1 upstream clears the bar its
/// dependent hangs on, a dependent of a task that never ran stays blocked with core's one
/// wording, a red run opens its regression follow-up, and a level the deployment does not
/// advertise is the caller's mistake (-32602) rather than a verdict (1009).
///
/// The commands are answered by a stub runner: §19's contract is the *adjudication*, and a
/// wire test that shelled out to `cargo` would measure this machine's toolchain instead of
/// the gate (§33, §20 — which measures L1's startup overhead for exactly this reason).
#[tokio::test]
async fn gate_dependency_contract() {
    use harness_core::gate::{GateOutcome, StubGateRunner, TestFailure};
    use harness_core::ids::TaskId;

    let dir = tempfile::tempdir().unwrap();
    let db = tempfile::tempdir().unwrap();
    let mut cfg = auto_allow_config();
    cfg.workspace = dir.path().to_path_buf();
    cfg.session.backend = StorageBackend::Sqlite;
    cfg.session.db_path = db.path().join("gate.db");
    let sqlite = Arc::new(SqlitePersistence::open(&cfg.session.db_path).await.unwrap());
    let audit = sqlite.audit_log();
    let store: Arc<dyn harness_core::persist::SessionPersistence> = sqlite;
    // Four commands get executed, in call order: three greens and then the red that
    // starts §33's loop. Anything after the script falls back to passing.
    let state = ServerBuilder::new(cfg)
        .store(store)
        .adapter(Arc::new(MockAdapter::fs_write_scenario(
            "gated.txt",
            "alpha\nbeta\n",
        )))
        .gate_runner(Arc::new(StubGateRunner::scripted(vec![
            GateOutcome::passed(4),
            GateOutcome::passed(5),
            GateOutcome::passed(6),
            GateOutcome::failed(
                vec![TestFailure::new("types::gate_wire", "left == right")],
                Some(101),
                9,
            ),
        ])))
        .token(Some("gate".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "gate").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "写两行"}),
        &mut pending,
    )
    .await;
    // The change first, so the log order is pinned: §33 would anchor on it if the change
    // belonged to the task being verified.
    let change = wait_event(&mut c, &mut pending, of_kind("file/change@1")).await;
    let change_id = change["params"]["event_id"].as_str().unwrap().to_string();
    let end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    assert_eq!(end["params"]["data"]["status"], "completed", "{end}");
    // §33's anchor rule in order: the task's `file/change@1`, else the task's newest
    // event, else the session head. These tasks own no event — the wire has no task slot
    // until `task/*` lands (PR-G) — so the run anchors on the head, which is still a real
    // event id rather than an invented one.
    let anchor = end["params"]["event_id"].as_str().unwrap().to_string();
    assert_ne!(
        anchor, change_id,
        "the fallback is the head, not the first change"
    );

    // Typed ids: `json!` writes them in the wire spelling (`Serialize` gives the bare
    // uuid, the form §17.3 and every reply here use), while `Display`'s `task_…` form is
    // what the §33 sentence quotes. Both parse back on the way in.
    let upstream = TaskId::new();
    let dependent = TaskId::new();
    let stranded = TaskId::new();
    let never_ran = TaskId::new();

    let first = c
        .request(
            "gate/run",
            json!({"session_id": &sid, "task_id": &upstream, "level": "l1"}),
            &mut pending,
        )
        .await;
    assert_eq!(first["result"]["verdict"], "passed", "{first}");
    let runs = first["result"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1, "one command is configured for L1: {first}");
    assert_eq!(
        runs[0]["command_line"], "cargo check --workspace --all-targets",
        "the gate runs the configured CI argv, not a paraphrase (§33)"
    );
    assert_eq!(
        runs[0]["trace_event_id"], anchor,
        "the row anchors an event"
    );
    assert!(runs[0]["regression_of"].is_null());
    assert_eq!(runs[0]["exit_code"], 0);
    let vid = runs[0]["verification_id"].as_str().unwrap().to_string();
    assert!(
        runs[0]["id"].is_null(),
        "one spelling for one uuid on the wire: {first}"
    );
    let landed = wait_event(&mut c, &mut pending, of_kind("gate/result@1")).await;
    assert_eq!(landed["params"]["data"]["verdict"], "passed", "{landed}");
    assert_eq!(
        landed["params"]["data"]["verification_id"], vid,
        "the id on the wire and the id in the log are one string (§17.3 join)"
    );

    // The dependent's bar hangs on a task that is now green at that level.
    let second = c
        .request(
            "gate/run",
            json!({
                "session_id": &sid, "task_id": &dependent, "level": "l1",
                "requires": [&upstream],
            }),
            &mut pending,
        )
        .await;
    assert_eq!(second["result"]["verdict"], "passed", "{second}");
    assert_eq!(second["result"]["bars"].as_array().unwrap().len(), 1);
    assert!(
        second["result"]["blocked"].is_null(),
        "the upstream cleared L1, so the edge is open: {second}"
    );
    wait_event(&mut c, &mut pending, of_kind("gate/result@1")).await;

    // A bar on a task with no run at all stays shut — and the reason is core's sentence,
    // not one this handler wrote (§33's single 1009出口).
    let third = c
        .request(
            "gate/run",
            json!({
                "session_id": &sid, "task_id": &stranded, "level": "l1",
                "requires": [&never_ran],
            }),
            &mut pending,
        )
        .await;
    assert_eq!(
        third["result"]["verdict"], "passed",
        "its own run went green; the bar is somebody else's"
    );
    let blocked = third["result"]["blocked"].clone();
    assert_eq!(blocked["gate"], "l1", "{third}");
    assert_eq!(blocked["requires"], json!(never_ran));
    let reason = blocked["reason"].as_str().unwrap();
    assert!(
        reason.contains(&format!("task {never_ran} must pass gate l1")),
        "{reason}"
    );
    assert!(
        reason.contains(&format!("{stranded} is blocked:")),
        "the read side quotes 1009 verbatim, not a paraphrase: {reason}"
    );
    assert!(
        reason.contains("it has no run at that level"),
        "\"never ran\" is its own answer: {reason}"
    );
    assert_eq!(
        blocked["summary"].as_str(),
        Some(format!("task {stranded} needs task {never_ran} to pass gate l1").as_str()),
        "{third}"
    );
    wait_event(&mut c, &mut pending, of_kind("gate/result@1")).await;

    // §33's loop: the red L0 reports itself and opens the pending follow-up that points
    // back at the verified event. The follow-up is a row, never an event — §17.3 has no
    // `pending` verdict.
    let red = c
        .request(
            "gate/run",
            json!({"session_id": &sid, "task_id": &upstream, "level": "l0"}),
            &mut pending,
        )
        .await;
    assert_eq!(red["result"]["verdict"], "failed", "{red}");
    assert_eq!(red["result"]["runs"][0]["exit_code"], 101);
    assert_eq!(
        red["result"]["runs"][0]["failures"][0]["test"],
        "types::gate_wire"
    );
    let gated = wait_event(&mut c, &mut pending, of_kind("gate/result@1")).await;
    assert_eq!(gated["params"]["data"]["verdict"], "failed", "{gated}");
    let listed = c
        .request(
            "gate/list",
            json!({"session_id": &sid, "task_id": &upstream, "level": "l0"}),
            &mut pending,
        )
        .await;
    let rows = listed["result"]["runs"].as_array().unwrap();
    assert_eq!(
        rows.len(),
        2,
        "the red run plus its pending regression: {listed}"
    );
    assert_eq!(rows[0]["status"], "pending", "newest first");
    assert_eq!(
        rows[0]["regression_of"], rows[1]["trace_event_id"],
        "the follow-up points back at the event its red run verified (§33 喂回): {listed}"
    );
    assert_eq!(rows[1]["status"], "failed");
    assert!(rows[1]["regression_of"].is_null());

    // `gate/status` answers from the id, and an id nobody ran is 1009 (§24.2 folds
    // `TASK_NOT_FOUND` into the gate code rather than inventing a fifth one).
    let one = c
        .request(
            "gate/status",
            json!({"session_id": &sid, "verification_id": &vid}),
            &mut pending,
        )
        .await;
    assert_eq!(one["result"]["status"], "passed", "{one}");
    assert_eq!(one["result"]["run"]["task_id"], json!(upstream));
    let missing = c
        .request(
            "gate/status",
            json!({"session_id": &sid, "verification_id": uuid_like()}),
            &mut pending,
        )
        .await;
    assert_eq!(
        missing["error"]["code"],
        codes::TASK_GATE_UNMET,
        "an unknown verification is 1009: {missing}"
    );

    // The read side of the panel: what is advertised, and what the task is waiting on.
    let panel = c
        .request(
            "gate/list",
            json!({"session_id": &sid, "task_id": &stranded}),
            &mut pending,
        )
        .await;
    assert_eq!(
        panel["result"]["advertised"],
        json!(["l0", "l1", "l2"]),
        "{panel}"
    );
    assert_eq!(panel["result"]["enabled"], json!(true));
    assert!(
        panel["result"]["blocked"]["gate"].is_string(),
        "the bar on a never-run upstream still reads blocked: {panel}"
    );

    // Three refusals, each a different mistake, and none of them 1009: L3 is not
    // advertised here (config), a typo'd kind would run nothing (params), and a task that
    // gates itself could never start (params).
    let unadvertised = c
        .request(
            "gate/run",
            json!({"session_id": &sid, "task_id": &upstream, "level": "l3"}),
            &mut pending,
        )
        .await;
    assert_eq!(
        unadvertised["error"]["code"],
        jsonrpc_codes::INVALID_PARAMS,
        "{unadvertised}"
    );
    assert!(
        unadvertised["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("not in [gate].levels")),
        "{unadvertised}"
    );
    let bad_kind = c
        .request(
            "gate/run",
            json!({"session_id": &sid, "task_id": &upstream, "level": "l0", "kinds": ["nope"]}),
            &mut pending,
        )
        .await;
    assert_eq!(
        bad_kind["error"]["code"],
        jsonrpc_codes::INVALID_PARAMS,
        "{bad_kind}"
    );
    let self_ref = c
        .request(
            "gate/run",
            json!({
                "session_id": &sid, "task_id": &upstream, "level": "l1",
                "requires": [&upstream],
            }),
            &mut pending,
        )
        .await;
    assert_eq!(
        self_ref["error"]["code"],
        jsonrpc_codes::INVALID_PARAMS,
        "a self-bar could never open: {self_ref}"
    );

    // §18: an executed gate is an action, so every green and the one red are in the
    // chain — and the chain still verifies with them in it.
    let local = ScopeId::default_local();
    let gate_rows = audit
        .list(Some(&local), Some("gate/run"), 50)
        .await
        .unwrap();
    assert_eq!(
        gate_rows.len(),
        4,
        "the refused calls ran nothing and are not audited: {:?}",
        gate_rows.iter().map(|r| &r.kind).collect::<Vec<_>>()
    );
    assert!(
        gate_rows
            .iter()
            .all(|r| r.target == sid && !r.actor.is_empty()),
        "{gate_rows:?}"
    );
    let verdicts: Vec<Json> = gate_rows
        .iter()
        .map(|r| serde_json::from_str::<Json>(&r.payload_json).unwrap())
        .collect();
    assert_eq!(
        verdicts.iter().filter(|p| p["verdict"] == "passed").count(),
        3,
        "{verdicts:?}"
    );
    assert!(
        verdicts.iter().any(|p| p["verdict"] == "failed"),
        "{verdicts:?}"
    );
    assert!(
        verdicts.iter().all(|p| p["level"].is_string()),
        "the audit row states which level ran: {verdicts:?}"
    );
    let chain = audit.verify_chain(&local).await.unwrap();
    assert!(chain.ok, "gate rows broke the chain: {:?}", chain.reason);
}

/// §24.1: the gate group is routed — the table has grown from the 17 methods PR-D left to
/// **20** — and it is tenant-gated like everything else (§27). `gate/run` executes commands
/// in the workspace, so a foreign tenant reaching it is worse than a read leak.
#[tokio::test]
async fn gate_group_is_routed_and_refuses_foreign_tenants() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("grt".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "grt").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Registered: the honest answer to "no params at all" is invalid params, and -32601
    // would mean the group was never wired in.
    for method in ["gate/run", "gate/status", "gate/list"] {
        let reply = c.request(method, json!({}), &mut pending).await;
        assert_ne!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::METHOD_NOT_FOUND),
            "{method} is registered (§24.1)"
        );
        assert_eq!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::INVALID_PARAMS),
            "{method}: {reply}"
        );
    }

    let mut other = Client::connect(addr).await;
    let mut op = Vec::new();
    let handshake = other
        .request(
            "auth",
            json!({"token": "grt", "scope": "org/other"}),
            &mut op,
        )
        .await;
    assert_eq!(handshake["result"]["auth"], "ok", "{handshake}");
    for (method, params) in [
        (
            "gate/run",
            json!({"session_id": &sid, "task_id": "task_x", "level": "l0"}),
        ),
        (
            "gate/status",
            json!({"session_id": &sid, "verification_id": uuid_like()}),
        ),
        ("gate/list", json!({"session_id": &sid})),
    ] {
        let denied = other.request(method, params, &mut op).await;
        assert_eq!(
            denied["error"]["code"],
            codes::SCOPE_DENIED,
            "one tenant cannot drive another's gate: {denied}"
        );
    }
}

/// A syntactically valid id that nothing ever minted.
fn uuid_like() -> String {
    harness_core::ids::VerificationId::new().to_string()
}

// --- PR-F (§34): branch replay over the wire ---------------------------------

/// One model turn that writes `path` and then answers, spelled out because
/// `MockAdapter::fs_write_scenario` scripts exactly one turn and a replay needs a
/// trajectory on both sides of the fork.
fn write_turn(path: &str, content: &str) -> Vec<harness_llm::ChatChunk> {
    use harness_core::ids::ToolCallId;
    use harness_llm::ChatChunk;

    let tc = ToolCallId::new();
    let args = json!({ "path": path, "content": content });
    vec![
        ChatChunk::TextDelta("我来写入文件。".into()),
        ChatChunk::ToolCallStart {
            tool_call_id: tc,
            name: "fs.write".into(),
        },
        ChatChunk::ToolCallArgsDelta {
            tool_call_id: tc,
            delta: args.to_string(),
        },
        ChatChunk::ToolCallEnd { tool_call_id: tc },
        ChatChunk::Done,
    ]
}

fn say_turn(text: &str) -> Vec<harness_llm::ChatChunk> {
    vec![
        harness_llm::ChatChunk::TextDelta(text.into()),
        harness_llm::ChatChunk::Done,
    ]
}

/// Decode a `session/export` reply into its event rows: §17.1's framed envelope, not bare
/// JSONL, so it goes through the same reader a consumer of the archive uses (and the seal frame
/// counts as a row, which is the point of asserting on it).
fn exported_rows(reply: &Json) -> Vec<Json> {
    let b64 = reply["result"]["base64"]
        .as_str()
        .expect("export carries base64");
    let raw = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .expect("export is valid base64");
    let (events, dropped) = harness_persist::decode_repair(&raw).unwrap();
    assert_eq!(dropped, 0, "the archive decoded intact");
    events
        .iter()
        .map(|e| serde_json::to_value(e).unwrap())
        .collect()
}

/// §19's 分支重放对照 contract, over the wire: a what-if forked at a trunk event runs on its
/// own branch, the two trajectories diff identically every time they are read, the branch is
/// invisible to the trunk and refuses writes with 1010, and `replay/promote` — an append, not
/// an `UPDATE` — is what changes both answers.
///
/// The continuation is deliberately the server's **default** runner: the branch is served by
/// the same [`AgentLoop`](harness_core::loop_engine::AgentLoop) that ran the trunk's turns, so
/// the divergence this test sees is the instruction's and nothing else (§34's 双轨迹对照 has no
/// meaning otherwise). Five scripted turns: two for the trunk's first turn, one for its second
/// (the trunk keeps talking after the fork, which is what a diff compares against), two for the
/// branch's.
#[tokio::test]
async fn branch_replay_diff_contract() {
    use harness_core::ids::ReplayId;

    let dir = tempfile::tempdir().unwrap();
    let db = tempfile::tempdir().unwrap();
    let mut cfg = auto_allow_config();
    cfg.workspace = dir.path().to_path_buf();
    cfg.session.backend = harness_core::config::StorageBackend::Sqlite;
    cfg.session.db_path = db.path().join("replay.db");
    let sqlite = Arc::new(SqlitePersistence::open(&cfg.session.db_path).await.unwrap());
    let audit = sqlite.audit_log();
    let store: Arc<dyn harness_core::persist::SessionPersistence> = sqlite;
    let state = ServerBuilder::new(cfg)
        .store(store)
        .adapter(Arc::new(MockAdapter::new(vec![
            write_turn("alpha.txt", "alpha\n"),
            say_turn("已写入 alpha.txt。"),
            say_turn("主干的第二轮只回了一句话。"),
            write_turn("replayed.txt", "beta\n"),
            say_turn("换一条路：写的是 replayed.txt。"),
        ])))
        .token(Some("rpl".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "rpl").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;

    // Fork point: the end of the trunk's first turn.
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "写 alpha"}),
        &mut pending,
    )
    .await;
    let first_end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    let fork_event = first_end["params"]["event_id"]
        .as_str()
        .unwrap()
        .to_string();
    // The turn's slot is released when the spawned future returns, a moment after its last
    // event reaches the bus; without the pause a contract test would be measuring that window.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The trunk keeps going past the fork, so `replay/diff` has two trajectories to line up.
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "再说一遍"}),
        &mut pending,
    )
    .await;
    wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let reply = c
        .request(
            "replay/start",
            json!({
                "session_id": &sid,
                "from_event_id": &fork_event,
                "new_instruction": "改成写 replayed.txt",
            }),
            &mut pending,
        )
        .await;
    let record = reply["result"]["record"].clone();
    let branch = record["branch"].as_str().unwrap().to_string();
    let rid = record["replay_id"].as_str().unwrap().to_string();
    assert_eq!(branch, "branch_1", "§34 allocates branch_N: {reply}");
    assert_eq!(record["status"], "completed", "{reply}");
    assert_eq!(record["from_event_id"], json!(fork_event.as_str()));
    assert_eq!(record["new_instruction"], "改成写 replayed.txt");
    assert!(record["model"].is_null(), "no model override was asked for");
    assert_eq!(
        record["readonly"],
        json!(true),
        "`[replay].readonly_by_default` is on: {record}"
    );
    assert!(
        record["from_seq"].as_u64().unwrap() > 0,
        "the anchor resolves to a real seq: {record}"
    );
    let from_seq = record["from_seq"].as_u64().unwrap();
    assert!(
        record["events"].as_array().unwrap().len() >= 3,
        "the continuation appended its own turn to the branch: {record}"
    );
    assert!(
        record["snapshots"]
            .as_array()
            .unwrap()
            .contains(&json!(from_seq)),
        "§15.3: the fork point is filed as the branch's first snapshot: {record}"
    );
    // The branch really ran: the file it wrote exists, the trunk's later turn never made one.
    assert!(dir.path().join("replayed.txt").exists());

    let diff = reply["result"]["diff"].clone();
    assert_eq!(diff["branch"], json!(branch.as_str()));
    assert_eq!(diff["promoted"], json!(false));
    assert_eq!(diff["from_seq"], json!(from_seq));
    let trunk_steps = diff["trunk"].as_array().unwrap();
    let replay_steps = diff["replay"].as_array().unwrap();
    assert!(!trunk_steps.is_empty(), "the trunk spoke after the fork");
    assert!(!replay_steps.is_empty(), "the branch spoke its own way");
    assert!(
        !diff["diverged_at"].as_array().unwrap().is_empty(),
        "两条轨迹必须不同: {diff}"
    );
    let kinds_of = |steps: &[Json]| {
        steps
            .iter()
            .map(|s| s["kind"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    let replay_kinds = kinds_of(replay_steps);
    assert!(
        replay_kinds.contains(&"user/message@1".to_string()),
        "the instruction is the branch's first step: {replay_kinds:?}"
    );
    assert!(
        replay_kinds.contains(&"file/change@1".to_string()),
        "the branch's write is attributed to the branch (§32's column): {replay_kinds:?}"
    );
    assert!(
        !kinds_of(trunk_steps).contains(&"file/change@1".to_string()),
        "the trunk's second turn answered in text only: {diff}"
    );

    // §19's determinism clause, on the wire: the same two trajectories diff to the same answer,
    // whether the caller names the replay or the branch.
    let again = c
        .request(
            "replay/diff",
            json!({"session_id": &sid, "replay_id": &rid}),
            &mut pending,
        )
        .await;
    assert_eq!(again["result"]["diff"], diff, "replay/diff is stable");
    let by_name = c
        .request(
            "replay/diff",
            json!({"session_id": &sid, "branch": &branch}),
            &mut pending,
        )
        .await;
    assert_eq!(by_name["result"]["diff"], diff, "{by_name}");
    let bogus = c
        .request(
            "replay/diff",
            json!({"session_id": &sid, "branch": "branch_9"}),
            &mut pending,
        )
        .await;
    assert_eq!(
        bogus["error"]["code"].as_i64(),
        Some(jsonrpc_codes::INVALID_PARAMS),
        "a branch nobody started is the caller's mistake, not 1010: {bogus}"
    );

    // Before promotion the branch is private: nothing on it is in the trunk's derived history.
    let before = c
        .request("session/export", json!({"session_id": &sid}), &mut pending)
        .await;
    let before_rows = exported_rows(&before);
    assert!(
        before_rows.iter().all(|r| r["branch"] == "main"),
        "§34: an un-promoted branch does not reach the trunk's log: {:?}",
        before_rows
            .iter()
            .map(|r| r["branch"].clone())
            .collect::<Vec<_>>()
    );

    // 1010, on the request rather than inside a spawned turn: §24.2 lists it beside 1009 as an
    // adjudication, and the wording is core's (`Session::ensure_writable`), not the handler's.
    let refused = c
        .request(
            "session/send",
            json!({"session_id": &sid, "text": "继续改", "branch": &branch}),
            &mut pending,
        )
        .await;
    assert_eq!(
        refused["error"]["code"],
        codes::REPLAY_READONLY,
        "a read-only branch refuses a write: {refused}"
    );
    let reason = refused["error"]["message"].as_str().unwrap();
    assert!(
        reason.contains("read-only until it is promoted") && reason.contains("(§34)"),
        "{reason}"
    );
    let st = c
        .request(
            "replay/status",
            json!({"session_id": &sid, "replay_id": &rid}),
            &mut pending,
        )
        .await;
    assert_eq!(st["result"]["writable"], json!(false), "{st}");
    assert_eq!(st["result"]["trunk_sees_branch"], json!(false), "{st}");
    assert_eq!(
        st["result"]["readonly_reason"].as_str().unwrap(),
        reason,
        "status quotes the sentence a refused send gives, so a greyed input explains itself"
    );

    // Promote: an append on the trunk (§34 「新提交」), which is the only thing that changes
    // either answer. The branch's own rows keep their `branch` value.
    let promoted = c
        .request(
            "replay/promote",
            json!({"session_id": &sid, "replay_id": &rid}),
            &mut pending,
        )
        .await;
    assert_eq!(promoted["result"]["status"], "promoted", "{promoted}");
    assert_eq!(promoted["result"]["writable"], json!(true));
    assert_eq!(promoted["result"]["branch"], json!(branch.as_str()));
    let joined = wait_event(&mut c, &mut pending, of_kind("session/branch_promoted@1")).await;
    assert_eq!(joined["params"]["data"]["branch"], json!(branch.as_str()));
    assert_eq!(joined["params"]["data"]["replay_id"], json!(rid.as_str()));
    assert_eq!(
        joined["params"]["data"]["from_event_id"],
        json!(fork_event.as_str())
    );
    assert_eq!(joined["params"]["data"]["fork_seq"], json!(from_seq));
    assert!(
        joined["params"]["data"]["through_seq"].as_u64().unwrap() >= from_seq,
        "{joined}"
    );
    assert!(
        joined["params"]["data"]["superseded"].is_null(),
        "one branch joined alone, so nothing is archived: {joined}"
    );

    // After promotion both answers flip, and they flip because of that one event.
    let st2 = c
        .request(
            "replay/status",
            json!({"session_id": &sid, "replay_id": &rid}),
            &mut pending,
        )
        .await;
    assert_eq!(st2["result"]["trunk_sees_branch"], json!(true), "{st2}");
    assert_eq!(st2["result"]["writable"], json!(true), "{st2}");
    assert_eq!(st2["result"]["readonly_reason"], Json::Null, "{st2}");
    let after = c
        .request("session/export", json!({"session_id": &sid}), &mut pending)
        .await;
    let after_rows = exported_rows(&after);
    assert!(
        after_rows
            .iter()
            .any(|r| r["branch"] == json!(branch.as_str())),
        "the promoted branch's events are trunk history now"
    );
    assert!(after_rows
        .iter()
        .any(|r| { r["kind"] == "session/branch_promoted@1" && r["branch"] == "main" }));
    assert!(
        after_rows.len() > before_rows.len(),
        "and the count went up by the joined window"
    );
    let accepted = c
        .request(
            "session/send",
            json!({"session_id": &sid, "text": "接着改", "branch": &branch}),
            &mut pending,
        )
        .await;
    assert_eq!(
        accepted["result"]["streaming"],
        json!(true),
        "a promoted branch takes writes (§34): {accepted}"
    );
    assert_eq!(accepted["result"]["branch"], json!(branch.as_str()));
    // The trunk itself is still addressable by name, and still the default.
    let trunk_send = c
        .request(
            "session/send",
            json!({"session_id": &sid, "text": "主干继续", "branch": "main"}),
            &mut pending,
        )
        .await;
    assert_eq!(
        trunk_send["result"]["branch"],
        json!("main"),
        "{trunk_send}"
    );
    let promote_again = c
        .request(
            "replay/promote",
            json!({"session_id": &sid, "replay_id": &rid}),
            &mut pending,
        )
        .await;
    assert_eq!(
        promote_again["error"]["code"].as_i64(),
        Some(jsonrpc_codes::INVALID_PARAMS),
        "a promotion is not a button to press twice: {promote_again}"
    );
    assert!(
        !rid.parse::<ReplayId>().unwrap().to_string().is_empty(),
        "the wire id parses back to §34's typed id"
    );

    // §18: a what-if that ran and a branch that joined are both actions, and the chain still
    // verifies with them in it.
    let local = ScopeId::default_local();
    let starts = audit
        .list(Some(&local), Some("replay/start"), 50)
        .await
        .unwrap();
    let promotes = audit
        .list(Some(&local), Some("replay/promote"), 50)
        .await
        .unwrap();
    assert_eq!(starts.len(), 1, "one replay started: {starts:?}");
    assert_eq!(promotes.len(), 1, "one branch promoted: {promotes:?}");
    assert!(starts.iter().all(|r| r.target == sid));
    let start_payload: Json = serde_json::from_str(&starts[0].payload_json).unwrap();
    assert_eq!(
        start_payload["replay_id"],
        json!(rid.as_str()),
        "{start_payload}"
    );
    assert_eq!(
        start_payload["branch"],
        json!(branch.as_str()),
        "the chain row names the branch whose events appeared: {start_payload}"
    );
    let promote_payload: Json = serde_json::from_str(&promotes[0].payload_json).unwrap();
    assert_eq!(promote_payload["status"], "promoted", "{promote_payload}");
    let chain = audit.verify_chain(&local).await.unwrap();
    assert!(chain.ok, "replay rows broke the chain: {:?}", chain.reason);
}

/// §15.3 / §15.2 step 2, over the wire: the snapshot a replay leaves behind folds to exactly
/// what the log folds to at the same seq — same messages, same token count, same context hash —
/// and it is readable from a *second* connection to the database, which is the only reason the
/// `replay_snapshots` and `replays` tables exist (§34's branch survives a restart).
#[tokio::test]
async fn snapshot_consistency_contract() {
    use harness_core::persist::SessionPersistence;
    let dir = tempfile::tempdir().unwrap();
    let db = tempfile::tempdir().unwrap();
    let path = db.path().join("snapshots.db");
    let mut cfg = auto_allow_config();
    cfg.workspace = dir.path().to_path_buf();
    cfg.session.backend = harness_core::config::StorageBackend::Sqlite;
    cfg.session.db_path = path.clone();
    let sqlite = Arc::new(SqlitePersistence::open(&path).await.unwrap());
    let store: Arc<dyn harness_core::persist::SessionPersistence> = sqlite;
    let state = ServerBuilder::new(cfg)
        .store(store)
        .adapter(Arc::new(MockAdapter::new(vec![
            write_turn("alpha.txt", "alpha\nbeta\n"),
            say_turn("已写入 alpha.txt。"),
            write_turn("branch-only.txt", "gamma\n"),
            say_turn("分支写的是 branch-only.txt。"),
        ])))
        .token(Some("snap".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "snap").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    c.request("event/subscribe", json!({"session_id": &sid}), &mut pending)
        .await;
    c.request(
        "session/send",
        json!({"session_id": &sid, "text": "写两行"}),
        &mut pending,
    )
    .await;
    let end = wait_event(&mut c, &mut pending, of_kind("turn/end@1")).await;
    let anchor = end["params"]["event_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let reply = c
        .request(
            "replay/start",
            json!({
                "session_id": &sid,
                "from_event_id": &anchor,
                "new_instruction": "改成写 branch-only.txt",
            }),
            &mut pending,
        )
        .await;
    assert_eq!(reply["result"]["record"]["status"], "completed", "{reply}");
    let record = reply["result"]["record"].clone();
    let branch = record["branch"].as_str().unwrap().to_string();
    let from_seq = record["from_seq"].as_u64().unwrap();
    let seqs = record["snapshots"].as_array().unwrap();
    assert!(!seqs.is_empty(), "§15.3 wrote snapshots: {record}");
    let newest = seqs.last().unwrap();

    // A fresh pool over the same file: nothing in the server's process is consulted, so what
    // comes back is what was stored.
    let peer = Arc::new(SqlitePersistence::open(&path).await.unwrap());
    let snapshots = peer
        .snapshot_store()
        .expect("sqlite keeps replay_snapshots");
    let session_id: ParsedSessionId = sid.parse().unwrap();
    let branch_id = harness_core::ids::BranchId::new(branch.clone());
    let at_fork = snapshots
        .load_at(session_id, &branch_id, from_seq)
        .await
        .unwrap()
        .expect("the fork point is snapshotted under the branch name");
    assert!(
        at_fork.is_consistent(),
        "§15.3: the row verifies its own checksum and context hash"
    );
    let peer_manager = harness_core::session::manager::SessionManager::new(
        peer.clone() as Arc<dyn harness_core::persist::SessionPersistence>
    );
    let trunk = peer_manager
        .open_in(session_id, &ScopeId::default_local())
        .await
        .unwrap();
    let cold = trunk.snapshot_state_at(from_seq).await.unwrap();
    assert_eq!(at_fork.seq, from_seq);
    assert_eq!(
        at_fork.state.messages, cold.messages,
        "§15.2 step 2: the cache may not disagree with the log"
    );
    assert_eq!(at_fork.state.token_count, cold.token_count);
    assert_eq!(at_fork.state.context_hash, cold.context_hash);
    assert!(at_fork.state.verifies());

    // The newest snapshot of the finished branch is the branch's own last seq, it verifies, and
    // a cold fold of the same branch through the same `Session::for_branch` rule gives the
    // byte-identical state — §15.2 step 2 on the branch's side of the fork, not just the trunk's.
    let newest_seq = newest.as_u64().unwrap();
    let at_newest = snapshots
        .load_at(session_id, &branch_id, newest_seq)
        .await
        .unwrap()
        .expect("the branch's newest snapshot is addressable");
    assert!(at_newest.is_consistent(), "{:?}", at_newest);
    let branch_cold = trunk
        .for_branch(branch_id.clone(), from_seq, false)
        .snapshot_state_at(newest_seq)
        .await
        .unwrap();
    assert_eq!(at_newest.state, branch_cold);
    assert!(
        at_newest.state.messages.len() > cold.messages.len(),
        "the branch appended steps between the fork and its newest snapshot"
    );

    // §34's registry outlives the process that minted it: `replay/status` would be answering
    // from this table after a restart.
    let records = peer
        .replay_store()
        .expect("sqlite keeps the replays registry");
    let durable = records
        .get(
            session_id,
            record["replay_id"].as_str().unwrap().parse().unwrap(),
        )
        .await
        .unwrap()
        .expect("the record survives the connection that made it");
    assert_eq!(durable.branch.to_string(), branch);
    assert_eq!(
        serde_json::to_value(durable.from_event_id).unwrap(),
        json!(anchor.as_str()),
        "the registry row points at the same trunk event the request named (§17.1's id)"
    );
    assert_eq!(
        durable.status.as_str(),
        "completed",
        "a restart does not resume a finished what-if"
    );
    let listed = c
        .request(
            "replay/status",
            json!({"session_id": &sid, "replay_id": record["replay_id"].as_str().unwrap()}),
            &mut pending,
        )
        .await;
    assert_eq!(
        listed["result"]["branch"],
        json!(branch.as_str()),
        "{listed}"
    );
    assert_eq!(listed["result"]["writable"], json!(false), "{listed}");
}

/// §24.1: the replay group is routed — the table has grown from the 20 methods PR-E left to
/// **24** — and it is tenant-gated like everything else, because `replay/start` spends a
/// tenant's tokens and `replay/promote` rewrites what every later reader of their session sees.
#[tokio::test]
async fn replay_group_is_routed_and_refuses_foreign_tenants() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("rrt".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "rrt").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    for method in [
        "replay/start",
        "replay/status",
        "replay/diff",
        "replay/promote",
    ] {
        let reply = c.request(method, json!({}), &mut pending).await;
        assert_ne!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::METHOD_NOT_FOUND),
            "{method} is registered (§24.1)"
        );
        assert_eq!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::INVALID_PARAMS),
            "{method}: {reply}"
        );
    }
    // §24.1's four are the whole group: listing is not a fifth verb hiding behind a
    // `-32601`, it is reached through `replay/status` by id.
    let list = c.request("replay/list", json!({}), &mut pending).await;
    assert_eq!(
        list["error"]["code"].as_i64(),
        Some(jsonrpc_codes::METHOD_NOT_FOUND),
        "{list}"
    );

    let mut other = Client::connect(addr).await;
    let mut op = Vec::new();
    let handshake = other
        .request(
            "auth",
            json!({"token": "rrt", "scope": "org/other"}),
            &mut op,
        )
        .await;
    assert_eq!(handshake["result"]["auth"], "ok", "{handshake}");
    for (method, params) in [
        (
            "replay/start",
            json!({"session_id": &sid, "from_event_id": uuid_like(), "new_instruction": "x"}),
        ),
        (
            "replay/status",
            json!({"session_id": &sid, "replay_id": uuid_like()}),
        ),
        (
            "replay/diff",
            json!({"session_id": &sid, "branch": "branch_1"}),
        ),
        (
            "replay/promote",
            json!({"session_id": &sid, "replay_id": uuid_like()}),
        ),
    ] {
        let denied = other.request(method, params, &mut op).await;
        assert_eq!(
            denied["error"]["code"],
            codes::SCOPE_DENIED,
            "one tenant cannot drive another's branches: {denied}"
        );
    }
}

/// §14.1 / §24.1: the intent group is routed and a revise guarded by an optimistic base
/// version behaves exactly as §24.2 promises — a base behind the head is **1008**, the
/// code's only production point, and nothing else about the call happened. The task group is
/// routed too (no `task/create` per §24.1), and both read tables start empty on a fresh session.
#[tokio::test]
async fn intent_version_stale_is_1008_and_groups_are_routed() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("ivt".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "ivt").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Create a v1 intent.
    let created = c
        .request(
            "intent/create",
            json!({"session_id": &sid, "statement": "ship feature X"}),
            &mut pending,
        )
        .await;
    let iid = created["result"]["intent_id"].as_str().unwrap().to_string();
    assert_eq!(created["result"]["version"], json!(1), "{created}");
    assert_eq!(created["result"]["source"], json!("user_edit"), "{created}");

    // Read it back: head is v1 and the chain has one revision.
    let got = c
        .request(
            "intent/get",
            json!({"session_id": &sid, "intent_id": &iid}),
            &mut pending,
        )
        .await;
    assert_eq!(got["result"]["head"], json!(1), "{got}");
    assert_eq!(got["result"]["revisions"].as_array().unwrap().len(), 1);

    // List shows the one intent for this session.
    let listed = c
        .request("intent/list", json!({"session_id": &sid}), &mut pending)
        .await;
    assert_eq!(listed["result"]["count"], json!(1), "{listed}");

    // Revise against the head (base v1) succeeds and appends v2 superseding v1.
    let updated = c
        .request(
            "intent/update",
            json!({"session_id": &sid, "intent_id": &iid, "statement": "ship X then Y", "intent_version": 1}),
            &mut pending,
        )
        .await;
    assert_eq!(updated["result"]["version"], json!(2), "{updated}");
    assert_eq!(updated["result"]["supersedes"], json!(1), "{updated}");

    // The same base is now stale: the head moved to v2, so a revise from v1 is refused
    // with 1008 rather than silently forking the chain (§24.2).
    let stale = c
        .request(
            "intent/update",
            json!({"session_id": &sid, "intent_id": &iid, "statement": "forked", "intent_version": 1}),
            &mut pending,
        )
        .await;
    assert_eq!(
        stale["error"]["code"].as_i64(),
        Some(codes::INTENT_VERSION_STALE),
        "a stale base is 1008, not a fork: {stale}"
    );
    // The refusal left the head untouched.
    let after = c
        .request(
            "intent/get",
            json!({"session_id": &sid, "intent_id": &iid}),
            &mut pending,
        )
        .await;
    assert_eq!(after["result"]["head"], json!(2), "{after}");

    // The task group is routed (not -32601) and reads an empty table on a fresh session;
    // §24.1 lists no `task/create`, so it is absent from the registry.
    for method in ["task/list", "task/get", "task/state/set"] {
        let reply = c
            .request(method, json!({"session_id": &sid}), &mut pending)
            .await;
        assert_ne!(
            reply["error"]["code"].as_i64(),
            Some(jsonrpc_codes::METHOD_NOT_FOUND),
            "{method} is registered (§24.1)"
        );
    }
    let empty = c
        .request("task/list", json!({"session_id": &sid}), &mut pending)
        .await;
    assert_eq!(empty["result"]["count"], json!(0), "{empty}");
    let no_create = c.request("task/create", json!({}), &mut pending).await;
    assert_eq!(
        no_create["error"]["code"].as_i64(),
        Some(jsonrpc_codes::METHOD_NOT_FOUND),
        "{no_create}"
    );
}

/// §24.1 / §16: the intent and task groups are tenant-gated like every other group — a
/// foreign scope reaches the method but never another tenant's session (1003).
#[tokio::test]
async fn intent_task_groups_refuse_foreign_tenants() {
    let state = ServerBuilder::new(auto_allow_config())
        .store(Arc::new(InMemoryPersistence::new()))
        .adapter(Arc::new(MockAdapter::reply("x")))
        .token(Some("itf".into()))
        .build()
        .await
        .unwrap();
    let addr = spawn_server(state).await;
    let mut c = authed_client(addr, "itf").await;
    let mut pending = Vec::new();
    let started = c.request("session/start", json!({}), &mut pending).await;
    let sid = started["result"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    let mut other = Client::connect(addr).await;
    let mut op = Vec::new();
    let handshake = other
        .request(
            "auth",
            json!({"token": "itf", "scope": "org/other"}),
            &mut op,
        )
        .await;
    assert_eq!(handshake["result"]["auth"], "ok", "{handshake}");
    for (method, params) in [
        ("intent/list", json!({"session_id": &sid})),
        (
            "intent/get",
            json!({"session_id": &sid, "intent_id": uuid_like()}),
        ),
        (
            "intent/update",
            json!({"session_id": &sid, "intent_id": uuid_like(), "statement": "x", "intent_version": 1}),
        ),
        ("task/list", json!({"session_id": &sid})),
        (
            "task/state/set",
            json!({"session_id": &sid, "task_id": uuid_like(), "to": "running"}),
        ),
    ] {
        let denied = other.request(method, params, &mut op).await;
        assert_eq!(
            denied["error"]["code"],
            codes::SCOPE_DENIED,
            "one tenant cannot read another's orchestration: {denied}"
        );
    }
}
