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
use crate::handlers::{dispatch, Notifier, Principal};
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

    let principal = match handshake(&state, &tx, &mut stream, header_token).await {
        Some(p) => p,
        None => {
            drop(tx);
            let _ = writer.await;
            return;
        }
    };

    // Normal request loop. It also exits when the server begins closing connections
    // (§P0-2): the in-flight turn was spawned off this path, so breaking here does
    // not abort it — the writer below keeps the socket open until that turn stops
    // pushing deltas, which is the per-connection half of the graceful drain.
    let mut shutdown_rx = state.shutdown.subscribe();
    loop {
        let msg = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            next = stream.next() => next,
        };
        match msg {
            Some(Ok(Message::Text(text))) => {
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
                let outcome =
                    dispatch(&state, &notifier, &principal, &req.method, req.params).await;
                push(&tx, rpc::reply(req.id, outcome)).await;
            }
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
            Some(Ok(_)) => {} // Ping/Pong/Binary handled by axum or ignored for M3.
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

/// Perform the auth handshake, returning the connection's principal (tenant scope
/// plus the identity §18 records as the audit actor) on success.
/// A `None` return means the caller should tear the connection down (a reply
/// has already been pushed when one was warranted).
async fn handshake(
    state: &ServerState,
    tx: &tokio::sync::mpsc::Sender<Json>,
    stream: &mut (impl StreamExt<Item = Result<Message, axum::Error>> + Unpin),
    header_token: Option<String>,
) -> Option<Principal> {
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
) -> Option<Principal> {
    let cfg = &state.config.auth;

    // A valid Authorization header authenticates without a first frame.
    if let Some(tok) = &header_token {
        if let Ok(claims) = verify_jwt(tok, cfg) {
            if let Ok(scope) = scope_from_claims(&claims, cfg) {
                return Some(Principal::with_actor(scope, claims.sub));
            }
            // An unusable tenant claim authenticates nobody: like a bad signature,
            // the connection is dropped without serving a request (§16).
            return None;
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
        Ok(claims) => match scope_from_claims(&claims, cfg) {
            Ok(scope) => {
                push(
                    tx,
                    rpc::reply(
                        req.id,
                        Ok(json!({"auth": "ok", "scope": scope.to_string()})),
                    ),
                )
                .await;
                Some(Principal::with_actor(scope, claims.sub))
            }
            Err(err) => {
                push(tx, rpc::reply(req.id, Err(err))).await;
                None
            }
        },
        Err(err) => {
            push(tx, rpc::reply(req.id, Err(err))).await;
            None
        }
    }
}

/// M3 shared-token handshake, used while `[auth].enforce` is false. Behaviour is
/// unchanged from M3 so the single-tenant deployment path keeps working; the
/// tenant it lands on is `[auth].default_scope` (which is `local/default`).
async fn legacy_handshake(
    state: &ServerState,
    tx: &tokio::sync::mpsc::Sender<Json>,
    stream: &mut (impl StreamExt<Item = Result<Message, axum::Error>> + Unpin),
    header_token: Option<String>,
) -> Option<Principal> {
    let expected = match &state.token {
        // No token configured: single-tenant dev mode, skip the handshake.
        None => return Some(Principal::new(scope_default(state))),
        Some(t) => t.clone(),
    };

    // A valid Authorization header authenticates without a first frame.
    if let Some(tok) = &header_token {
        if authorize(Some(tok.as_str()), &expected).is_ok() {
            return Some(Principal::with_actor(scope_default(state), "shared-token"));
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
            // Pre-M5 clients could name their own tenant here. §16 says the
            // tenant must come from the server's own verification, so this knob
            // is deprecated: it still works while `enforce` is off, and M7 drops
            // it in favour of a signed claim.
            let scope = match req.params.get("scope").and_then(|v| v.as_str()) {
                Some(raw) => {
                    tracing::warn!(
                        scope = raw,
                        "client-declared scope on the legacy handshake is deprecated and will \
                         be removed in M7; enable [auth].enforce and carry the tenant in a \
                         signed JWT instead (§16)"
                    );
                    // Deprecated does not mean unvalidated: since scoped-create, this
                    // string names the partition a session is *written* into, so it
                    // still has to parse (§27).
                    match ScopeId::parse(raw) {
                        Ok(scope) => scope,
                        Err(err) => {
                            push(
                                tx,
                                rpc::reply(
                                    req.id,
                                    Err(ErrorObject::new(
                                        harness_core::error::codes::UNAUTHORIZED,
                                        format!("declared scope is not usable: {err}"),
                                    )),
                                ),
                            )
                            .await;
                            return None;
                        }
                    }
                }
                None => scope_default(state),
            };
            push(tx, rpc::reply(req.id, Ok(json!({"auth": "ok"})))).await;
            Some(Principal::with_actor(scope, "shared-token"))
        }
        Err(err) => {
            push(tx, rpc::reply(req.id, Err(err))).await;
            None
        }
    }
}

/// Tenant a legacy connection lands on when it names none: the validated
/// `[auth].default_scope` (`local/default` unless an operator moved it), which
/// [`ServerBuilder::build`] already parsed at startup (§27).
fn scope_default(state: &ServerState) -> ScopeId {
    state.default_scope.clone()
}
