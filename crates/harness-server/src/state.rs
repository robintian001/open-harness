//! Shared server state handed to every request handler (§5.3).
//!
//! One [`ServerState`] is built at startup and cloned into each connection
//! task. Everything in it is `Arc`-shared so a WebSocket message loop can
//! reach the runtime without locks beyond what the runtime already uses.

use std::sync::Arc;

use harness_core::config::HarnessConfig;
use harness_core::event_bus::EventBus;
use harness_core::ids::ScopeId;
use harness_core::loop_engine::AgentLoop;
use harness_core::session::manager::SessionManager;
use harness_security::ApprovalEngine;
use harness_tools::{RegistryInvoker, ToolRegistry};

pub struct ServerState {
    pub config: Arc<HarnessConfig>,
    pub manager: Arc<SessionManager>,
    /// The manager's fan-out bus, kept here so `event/subscribe` handlers
    /// clone a receiver without walking back through the manager.
    pub bus: Arc<EventBus>,
    pub engine: Arc<AgentLoop>,
    pub registry: Arc<ToolRegistry>,
    /// The tool pipeline owner, so `tools/call` can drive it directly without
    /// going through the agent loop's step logic (§24 `tools/call`).
    pub invoker: Arc<RegistryInvoker>,
    /// Approval gate. `approval/respond` resolves its pending map; the tool
    /// pipeline blocks on the same map during a turn.
    pub approval: Arc<ApprovalEngine>,
    /// `None` disables auth (local dev). Otherwise every connection must
    /// present this token in its first frame (§24.3, M3 token-only).
    pub token: Option<String>,
    /// `[auth].default_scope`, validated once at build (§27). Scope-less
    /// connections — the legacy handshake, and any token whose claims carry
    /// neither `scope` nor a usable `sub` — land here, so it is resolved at
    /// startup rather than being re-trusted per connection (§16).
    pub default_scope: ScopeId,
}

impl ServerState {
    pub fn token_required(&self) -> bool {
        self.token.is_some()
    }
}
