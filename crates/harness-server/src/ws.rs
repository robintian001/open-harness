//! WebSocket transport and the per-connection JSON-RPC message loop (§24.1,
//! §24.3).
//!
//! One socket = one writer task fed by an mpsc channel, so handler spawns
//! (`session/send`, `event/subscribe`) can push notifications concurrently
//! without racing the read loop for `&mut sink`.

use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::Response;
use futures::{SinkExt, StreamExt};
use harness_core::ids::ScopeId;
use serde_json::{json, Value as Json};

use crate::auth::{authorize, scope_from_claims, token_from_params, verify_jwt};
use crate::handlers::{dispatch, Notifier};
use crate::rpc::{self, ErrorObject};
use crate::state::ServerState;

/// Upgrade route handler. Reads an optional `Authorization: Bearer <token>`
/// header so a client can authenticate before sending its first frame. The
/// router is built with `Arc<ServerState>` as its state, so `State` extracts
/// directly.
pub async fn route(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    State(state): State<Arc<ServerState>>,
) -> Response {
    let header_token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|v| v.to_string());
    ws.on_upgrade(move |socket| connection(socket, state, header_token))
}

async fn connection(socket: WebSocket, state: Arc<ServerState>, header_token: Option<String>) {
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Json>(256);
    let notifier = Notifier::new(tx.clone());

    // Sole owner of the sink; serialises replies and pushed notifications.
    let writer = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            let text = serde_json::to_string(&frame).unwrap_or_default();
            if sink.send(Message::Text(text)).await.is_err() {
                break;
            }
        }
    });

    let scope = match handshake(&state, &tx, &mut stream, header_token).await {
        Some(scope) => scope,
        None => {
            drop(tx);
            let _ = writer.await;
            return;
        }
    };

    // Normal request loop.
    while let Some(msg) = stream.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                let req = match rpc::parse(&text) {
                    Ok(r) => r,
                    Err((rid, err)) => {
                        push(&tx, rpc::reply(rid, Err(err))).await;
                        continue;
                    }
                };
                if req.method == "auth" {
                    // Re-auth mid-session is accepted as a no-op success.
                    push(&tx, rpc::reply(req.id, Ok(json!({"auth": "ok"})))).await;
                    continue;
                }
                let outcome = dispatch(&state, &notifier, &scope, &req.method, req.params).await;
                push(&tx, rpc::reply(req.id, outcome)).await;
            }
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(_) => {} // Ping/Pong/Binary handled by axum or ignored for M3.
        }
    }

    drop(tx);
    let _ = writer.await;
}

/// Push a reply frame if one is warranted (notifications yield `None`).
async fn push(tx: &tokio::sync::mpsc::Sender<Json>, frame: Option<Json>) {
    if let Some(f) = frame {
        let _ = tx.send(f).await;
    }
}

/// Perform the auth handshake, returning the connection's scope on success.
/// A `None` return means the caller should tear the connection down (a reply
/// has already been pushed when one was warranted).
async fn handshake(
    state: &ServerState,
    tx: &tokio::sync::mpsc::Sender<Json>,
    stream: &mut (impl StreamExt<Item = Result<Message, axum::Error>> + Unpin),
    header_token: Option<String>,
) -> Option<ScopeId> {
    if state.config.auth.enforce {
        return jwt_handshake(state, tx, stream, header_token).await;
    }
    legacy_handshake(state, tx, stream, header_token).await
}

/// M5 JWT handshake (§24.3, §16): the tenant scope is read from verified claims,
/// never from a client-declared string. Accepts a Bearer header or an `auth`
/// first frame carrying `{"token": "<jwt>"}`.
async fn jwt_handshake(
    state: &ServerState,
    tx: &tokio::sync::mpsc::Sender<Json>,
    stream: &mut (impl StreamExt<Item = Result<Message, axum::Error>> + Unpin),
    header_token: Option<String>,
) -> Option<ScopeId> {
    let cfg = &state.config.auth;

    // A valid Authorization header authenticates without a first frame.
    if let Some(tok) = &header_token {
        if let Ok(claims) = verify_jwt(tok, cfg) {
            return Some(scope_from_claims(&claims, cfg));
        }
    }

    let first = match stream.next().await {
        Some(Ok(Message::Text(t))) => t,
        _ => return None,
    };
    let req = match rpc::parse(&first) {
        Ok(r) => r,
        Err((id, err)) => {
            push(tx, rpc::reply(id, Err(err))).await;
            return None;
        }
    };
    if req.method != "auth" {
        push(
            tx,
            rpc::reply(
                req.id,
                Err(ErrorObject::new(
                    harness_core::error::codes::UNAUTHORIZED,
                    "first frame must be auth",
                )),
            ),
        )
        .await;
        return None;
    }
    let token = token_from_params(&req.params).unwrap_or_default();
    match verify_jwt(token, cfg) {
        Ok(claims) => {
            let scope = scope_from_claims(&claims, cfg);
            push(
                tx,
                rpc::reply(
                    req.id,
                    Ok(json!({"auth": "ok", "scope": scope.to_string()})),
                ),
            )
            .await;
            Some(scope)
        }
        Err(err) => {
            push(tx, rpc::reply(req.id, Err(err))).await;
            None
        }
    }
}

/// M3 shared-token handshake, used while `[auth].enforce` is false. Behaviour is
/// unchanged from M3 so the single-tenant deployment path keeps working.
async fn legacy_handshake(
    state: &ServerState,
    tx: &tokio::sync::mpsc::Sender<Json>,
    stream: &mut (impl StreamExt<Item = Result<Message, axum::Error>> + Unpin),
    header_token: Option<String>,
) -> Option<ScopeId> {
    let expected = match &state.token {
        // No token configured: single-tenant dev mode, skip the handshake.
        None => return Some(ScopeId::default_local()),
        Some(t) => t.clone(),
    };

    // A valid Authorization header authenticates without a first frame.
    if let Some(tok) = &header_token {
        if authorize(Some(tok.as_str()), &expected).is_ok() {
            return Some(scope_default());
        }
    }

    let first = match stream.next().await {
        Some(Ok(Message::Text(t))) => t,
        _ => return None,
    };
    let req = match rpc::parse(&first) {
        Ok(r) => r,
        Err((id, err)) => {
            push(tx, rpc::reply(id, Err(err))).await;
            return None;
        }
    };
    if req.method != "auth" {
        push(
            tx,
            rpc::reply(
                req.id,
                Err(ErrorObject::new(
                    harness_core::error::codes::UNAUTHORIZED,
                    "first frame must be auth",
                )),
            ),
        )
        .await;
        return None;
    }
    match authorize(token_from_params(&req.params), &expected) {
        Ok(()) => {
            let scope = req
                .params
                .get("scope")
                .and_then(|v| v.as_str())
                .map(ScopeId::new)
                .unwrap_or_else(ScopeId::default_local);
            push(tx, rpc::reply(req.id, Ok(json!({"auth": "ok"})))).await;
            Some(scope)
        }
        Err(err) => {
            push(tx, rpc::reply(req.id, Err(err))).await;
            None
        }
    }
}

/// Default tenant scope for connections that authenticated via header (before
/// any frame could carry a scope override).
fn scope_default() -> ScopeId {
    ScopeId::default_local()
}
