//! Adapter that wraps a plugin-supplied tool so every call re-checks the
//! plugin's [`CapabilityGrant`] before running (§5.3, §30 "undeclared means
//! denied", defense in depth past registration-time validation).
//!
//! The wrapper also carries a revocation flag (§30, M7 A2): when its owning
//! plugin is uninstalled or hot-replaced, the host flips the flag so any holder
//! that still has an `Arc<GrantedTool>` — a captured handle, or an in-flight
//! snapshot the invoker took moments earlier — refuses instead of running stale
//! code, even though the registry entry itself has already been withdrawn.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use harness_tools::{Tool, ToolContext, ToolError, ToolResult, ToolSchema};
use serde_json::Value as JsonValue;

use crate::capability::CapabilityGrant;

/// A tool owned by a plugin, gated by that plugin's grant and revocable when the
/// plugin is unloaded or replaced.
pub struct GrantedTool {
    inner: Arc<dyn Tool>,
    grant: Arc<CapabilityGrant>,
    /// Shared with the host's registration record so `uninstall` / `replace` can
    /// mark this exact tool dead without hunting for it in the registry.
    revoked: Arc<AtomicBool>,
}

impl GrantedTool {
    pub fn new(inner: Arc<dyn Tool>, grant: Arc<CapabilityGrant>) -> Self {
        Self {
            inner,
            grant,
            revoked: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The wrapped tool's declared name (used by the grant check).
    pub fn name(&self) -> String {
        self.inner.schema().name.to_string()
    }

    /// The host's handle for revoking this tool later (§30 uninstall/replace).
    pub fn revocation(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.revoked)
    }

    /// Mark this tool dead. Any later [`Tool::run`] returns
    /// [`ToolError::PluginUnavailable`] without touching the plugin's code.
    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Tool for GrantedTool {
    fn schema(&self) -> ToolSchema {
        self.inner.schema()
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let name = self.inner.schema().name;
        // Revocation is checked before the grant: a replaced plugin must read as
        // "gone", not "not granted", so a caller can tell the two apart.
        if self.revoked.load(Ordering::SeqCst) {
            return Err(ToolError::PluginUnavailable(format!(
                "plugin tool `{name}` was unloaded or replaced"
            )));
        }
        if !self.grant.allows_tool(name.as_str()) {
            return Err(ToolError::Other(format!(
                "plugin tool `{name}` not granted"
            )));
        }
        self.inner.run(ctx, args).await
    }
}
