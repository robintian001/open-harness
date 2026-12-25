//! Request handlers split by method group (§5.3).
//!
//! Every handler takes the shared [`ServerState`] plus a [`Notifier`] for the
//! connection it belongs to, so streaming methods (`session/send`,
//! `event/subscribe`) can push notifications back while returning an ordinary
//! JSON-RPC reply.

pub mod admin;
pub mod approval;
pub mod checkpoint;
pub mod event;
pub mod session;
pub mod tool;

use serde_json::Value as Json;

use harness_core::ids::ScopeId;

use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// A cheap handle for pushing fire-and-forget notifications to one connection.
/// Backed by the connection's writer channel; if the channel is closed or full
/// the frame is dropped, mirroring the bus's best-effort semantics (§5.1).
#[derive(Clone)]
pub struct Notifier {
    tx: tokio::sync::mpsc::Sender<Json>,
}

impl Notifier {
    pub fn new(tx: tokio::sync::mpsc::Sender<Json>) -> Self {
        Self { tx }
    }

    /// Best-effort: never blocks the handler on a slow or gone client.
    pub fn notify(&self, method: &str, params: Json) {
        let frame = crate::rpc::notification(method, params);
        let _ = self.tx.try_send(frame);
    }
}

/// Route one decoded request to its handler. `scope` is the connection's tenant
/// (§16): it decides which sessions the call may reach, and — for
/// `session/start` — which tenant the new session is created under.
pub async fn dispatch(
    state: &ServerState,
    notifier: &Notifier,
    scope: &ScopeId,
    method: &str,
    params: Json,
) -> Result<Json, ErrorObject> {
    match method {
        "session/start" => session::start(state, scope, params).await,
        "session/get" => session::get(state, scope, params).await,
        "session/list" => session::list(state, scope).await,
        "session/send" => session::send(state, scope, notifier, params).await,
        "session/cancel" => session::cancel(state, scope, params).await,
        "session/export" => session::export(state, scope, params).await,
        "event/subscribe" => event::subscribe(state, scope, notifier, params).await,
        "tools/list" => tool::list(state).await,
        "tools/call" => tool::call(state, params).await,
        "approval/respond" => approval::respond(state, params).await,
        // §24.1 checkpoint group: arm / disarm / answer a suspension point (§22.1).
        "checkpoint/set" => checkpoint::set(state, scope, params).await,
        "checkpoint/clear" => checkpoint::clear(state, scope, params).await,
        "checkpoint/release" => checkpoint::release(state, scope, params).await,
        "health/ping" => admin::ping().await,
        "config/get" => admin::config(state).await,
        _ => Err(ErrorObject::new(
            jsonrpc_codes::METHOD_NOT_FOUND,
            format!("unknown method: {method}"),
        )),
    }
}
