//! Adapter that wraps a plugin-supplied tool so every call re-checks the
//! plugin's [`CapabilityGrant`] before running (§5.3, §30 "undeclared means
//! denied", defense in depth past registration-time validation).

use std::sync::Arc;

use async_trait::async_trait;
use harness_tools::{Tool, ToolContext, ToolError, ToolResult, ToolSchema};
use serde_json::Value as JsonValue;

use crate::capability::CapabilityGrant;

/// A tool owned by a plugin, gated by that plugin's grant.
pub struct GrantedTool {
    inner: Arc<dyn Tool>,
    grant: Arc<CapabilityGrant>,
}

impl GrantedTool {
    pub fn new(inner: Arc<dyn Tool>, grant: Arc<CapabilityGrant>) -> Self {
        Self { inner, grant }
    }

    /// The wrapped tool's declared name (used by the grant check).
    pub fn name(&self) -> String {
        self.inner.schema().name.to_string()
    }
}

#[async_trait]
impl Tool for GrantedTool {
    fn schema(&self) -> ToolSchema {
        self.inner.schema()
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let name = self.inner.schema().name;
        if !self.grant.allows_tool(name.as_str()) {
            return Err(ToolError::Other(format!(
                "plugin tool `{name}` not granted"
            )));
        }
        self.inner.run(ctx, args).await
    }
}
