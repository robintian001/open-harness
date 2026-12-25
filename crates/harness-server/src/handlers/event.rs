//! `event/subscribe` — bridge the durable [`EventBus`] fan-out to one socket.
//!
//! On subscribe the handler spawns a forwarder that clones a bus receiver and
//! pushes matching events as `session/event` notifications. The forwarder ends
//! when the connection's writer channel closes, so no explicit unsubscribe is
//! needed (§5.4).

use std::sync::Arc;

use harness_core::error::codes;
use harness_core::event_bus::EventBus;
use harness_core::ids::{ScopeId, SessionId};
use serde_json::{json, Value as Json};

use crate::handlers::{
    session::{core_err, require_scope},
    Notifier,
};
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

pub async fn subscribe(
    state: &ServerState,
    scope: &ScopeId,
    notifier: &Notifier,
    params: Json,
) -> Result<Json, ErrorObject> {
    let raw = params
        .get("session_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "session_id is required"))?;
    let id: SessionId = raw.parse().map_err(|e| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("bad session_id: {e}"),
        )
    })?;
    // Refuse to mirror a session the caller cannot see (§16 scope partition).
    // `get_in` gates on the connection's tenant; `require_scope` re-asserts it at
    // the RPC boundary (§16 asks for a double check on every access).
    let session = state
        .manager
        .get_in(id, scope)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;
    require_scope(&session, scope, state.config.auth.scope_tree)?;

    spawn_forwarder(state.bus.clone(), id, notifier.clone());
    Ok(json!({ "session_id": id.to_string(), "subscribed": true }))
}

/// Forward every bus event for `session_id` until the writer channel drops.
fn spawn_forwarder(bus: Arc<EventBus>, session_id: SessionId, notifier: Notifier) {
    let mut rx = bus.subscribe();
    tokio::spawn(async move {
        // Keep the bus alive for the forwarder's lifetime so `recv` only ends
        // on channel close, not on an intermediate Arc drop.
        let _bus = bus;
        loop {
            match rx.recv().await {
                Ok(ev) if ev.session_id == session_id => {
                    let params = serde_json::to_value(&*ev).unwrap_or(Json::Null);
                    notifier.notify("session/event", params);
                }
                Ok(_) => continue, // other session, ignore
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                // Lagged: a slow client misses intermediate events, but the
                // durable log is authoritative and reachable via export.
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
            }
        }
    });
}
