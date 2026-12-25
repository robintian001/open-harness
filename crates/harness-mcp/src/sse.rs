//! The MCP SSE channel: an authenticated, scope-filtered notification stream.
//!
//! A client that has opened `/sse` first receives an `endpoint` event naming the
//! POST path it should send JSON-RPC requests to, then a `message` event per
//! session event that belongs to the connection's tenant scope. Reusing
//! [`EventBus::subscribe_filtered`] means an MCP client never observes another
//! tenant's events (§16), and the stream simply ends when the client disconnects
//! (the send half errors and the forwarder task exits).

use std::sync::Arc;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use futures::stream::{self, Stream};
use serde_json::Value as JsonValue;

use harness_core::event_bus::EventBus;
use harness_core::ids::ScopeId;
use harness_server::ServerState;

use crate::authenticate;

/// The MCP protocol revision this server advertises in `initialize`.
pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

/// Handle `GET /sse`: authenticate like `/mcp`, then stream scoped notifications.
pub async fn route(State(state): State<Arc<ServerState>>, headers: HeaderMap) -> Response {
    let scope = match authenticate(&headers, &state) {
        Ok(principal) => principal.scope,
        Err(resp) => return resp,
    };
    let stream = notification_stream(state.bus.clone(), scope, state.config.auth.scope_tree);
    Sse::new(stream).into_response()
}

/// Build an SSE stream that opens with the `endpoint` handshake and then yields a
/// `message` event for every event `scope` may reach. The forwarder task owns the
/// bus subscription and stops as soon as the consumer half is dropped.
fn notification_stream(
    bus: Arc<EventBus>,
    scope: ScopeId,
    tree: bool,
) -> impl Stream<Item = Result<Event, std::convert::Infallible>> {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, std::convert::Infallible>>(32);

    // Advertise where to POST requests before any session event can arrive.
    let endpoint = Event::default().event("endpoint").data("/mcp");
    let _ = tx.try_send(Ok(endpoint));

    // Subscribe before handing the stream back so no event published after the
    // client sees the `endpoint` frame can be missed by a not-yet-started task.
    // `tree` mirrors `[auth].scope_tree`, so an MCP client under a parent tenant
    // only sees descendants once the operator opts in (§16, §27).
    let mut sub = bus.subscribe_scoped(scope, tree);
    tokio::spawn(async move {
        while let Some(ev) = sub.recv().await {
            let params = serde_json::to_value(&*ev).unwrap_or(JsonValue::Null);
            let frame = jsonrpc_notification("notifications/message", params);
            let event = Event::default().event("message").data(frame.to_string());
            if tx.send(Ok(event)).await.is_err() {
                break; // consumer gone (client disconnected)
            }
        }
    });

    stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
}

/// Encode a fire-and-forget JSON-RPC notification frame for the SSE body.
fn jsonrpc_notification(method: &str, params: JsonValue) -> JsonValue {
    serde_json::json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    })
}
