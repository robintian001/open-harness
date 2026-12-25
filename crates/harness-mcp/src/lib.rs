//! `harness-mcp` — a Model Context Protocol server speaking JSON-RPC over HTTP
//! with an SSE notification channel (§24.3, M5).
//!
//! MCP is JSON-RPC 2.0 with a small method surface, so rather than pull an
//! external SDK we hand-roll the frames in the same style as
//! [`harness_server::rpc`] and reuse the assembled L2 runtime
//! ([`harness_server::ServerState`]): the tool [`RegistryInvoker`] drives
//! `tools/call` straight through the §23 pipeline, the [`EventBus`] feeds the
//! SSE stream, and access authentication is the very same `[auth]` JWT codec
//! from PR-2. A connection's tenant scope is derived from the verified claims,
//! so an MCP client is held to the same isolation as a WebSocket one (§16).
//!
//! Implemented subset: `initialize`, `tools/list`, `tools/call`, `ping`, plus a
//! live SSE `message` stream. `session/*` resources are deferred (a WebSocket
//! client already reaches them); this facade is about exposing the *tool*
//! surface to MCP-native hosts.
//!
//! [RegistryInvoker]: harness_tools::RegistryInvoker
//! [EventBus]: harness_core::event_bus::EventBus

pub mod protocol;
pub mod sse;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::Value as JsonValue;
use tokio::task::JoinHandle;

use harness_server::auth;
use harness_server::handlers::Principal;
use harness_server::rpc::{self, ErrorObject};
use harness_server::ServerState;

pub use sse::MCP_PROTOCOL_VERSION;

/// The MCP `tools/list` / `tools/call` handler: authenticate the bearer, then
/// dispatch one JSON-RPC request and reply with a single JSON-RPC response.
async fn handle_mcp(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let principal = match authenticate(&headers, &state) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let req = match rpc::parse(&body) {
        Ok(req) => req,
        Err((_id, err)) => {
            let frame = rpc::Response::err(JsonValue::Null, err).to_value();
            return (StatusCode::OK, Json(frame)).into_response();
        }
    };
    match protocol::dispatch(&state, &principal, req).await {
        Some(frame) => (StatusCode::OK, Json(frame)).into_response(),
        // A notification carries no id and therefore no reply body (§24.1).
        None => StatusCode::ACCEPTED.into_response(),
    }
}

/// Resolve the connection's principal (tenant scope plus the §18 audit actor)
/// from the `[auth]` configuration.
///
/// With enforcement off (single-tenant dev) the connection is admitted into the
/// default local scope, mirroring the WebSocket server's legacy path. With it on,
/// a valid bearer is required and the scope comes only from the signed claims —
/// never from anything the client asserts (§16).
pub(crate) fn authenticate(
    headers: &HeaderMap,
    state: &ServerState,
) -> Result<Principal, Response> {
    let cfg = &state.config.auth;
    if !cfg.enforce {
        // Already validated by `ServerBuilder::build` (§27).
        return Ok(Principal::with_actor(
            state.default_scope.clone(),
            "mcp:insecure",
        ));
    }
    let deny = || {
        let err = ErrorObject::new(
            harness_core::error::codes::UNAUTHORIZED,
            "missing or invalid bearer token",
        );
        (
            StatusCode::UNAUTHORIZED,
            Json(rpc::Response::err(JsonValue::Null, err).to_value()),
        )
            .into_response()
    };
    let token = bearer(headers).ok_or_else(deny)?;
    let claims = auth::verify_jwt(token, cfg).map_err(|_| deny())?;
    // A verified signature still has to name a usable partition (§27).
    auth::scope_from_claims(&claims, cfg)
        .map(|scope| Principal::with_actor(scope, claims.sub))
        .map_err(|_| deny())
}

/// Pull a `Bearer <token>` value out of the `Authorization` header.
fn bearer(headers: &HeaderMap) -> Option<&str> {
    let raw = headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    raw.strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

/// A minimal `/health` probe so an operator can check the MCP process without
/// speaking the protocol.
async fn health_http() -> &'static str {
    "ok"
}

/// Build the MCP router: the JSON-RPC endpoint, the SSE notification stream and
/// a plain health route.
pub fn router(state: Arc<ServerState>) -> Router {
    Router::new()
        .route("/mcp", post(handle_mcp))
        .route("/sse", get(sse::route))
        .route("/health", get(health_http))
        .with_state(state)
}

/// Bind the MCP server on `addr`, spawning the accept loop.
pub async fn bind(
    state: Arc<ServerState>,
    addr: SocketAddr,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local = listener.local_addr()?;
    let handle = tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, router(state)).await {
            tracing::error!(error = %e, "harness-mcp stopped");
        }
    });
    Ok((local, handle))
}
