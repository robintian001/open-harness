//! Bridge from `harness_core::loop_engine::ToolInvoker` to our `ToolRegistry`.
//!
//! Lives here so `harness-core` does not need to depend on this crate.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value as JsonValue;

use harness_core::llm::ToolSpec;
use harness_core::loop_engine::{InvokeOutcome, InvokeStatus, ToolInvoker};

use crate::pipeline;
use crate::registry::ToolRegistry;

pub struct RegistryInvoker {
    registry: Arc<ToolRegistry>,
    workspace_root: PathBuf,
}

impl RegistryInvoker {
    pub fn new(registry: Arc<ToolRegistry>, workspace_root: impl Into<PathBuf>) -> Self {
        Self {
            registry,
            workspace_root: workspace_root.into(),
        }
    }
}

#[async_trait]
impl ToolInvoker for RegistryInvoker {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        self.registry
            .schemas()
            .into_iter()
            .map(|s| ToolSpec {
                name: s.name.to_string(),
                description: s.description,
                parameters: s.parameters,
            })
            .collect()
    }

    fn has_tool(&self, name: &str) -> bool {
        self.registry
            .get(&crate::registry::ToolName::new(name))
            .is_some()
    }

    async fn invoke(&self, name: &str, arguments: JsonValue) -> InvokeOutcome {
        let key = crate::registry::ToolName::new(name);
        match pipeline::run(&self.registry, &self.workspace_root, &key, arguments).await {
            Ok(rec) => InvokeOutcome {
                status: match rec.status {
                    crate::pipeline::ToolStatus::Ok => InvokeStatus::Ok,
                    crate::pipeline::ToolStatus::Error => InvokeStatus::Error,
                },
                content: rec.output.as_str().to_string(),
                truncated: matches!(
                    &rec.output,
                    crate::tool::ToolOutput::Text {
                        truncated: true,
                        ..
                    }
                ),
                duration_ms: rec.duration_ms,
                error: rec.error,
            },
            Err(e) => InvokeOutcome {
                status: InvokeStatus::Error,
                content: format!("error: {e}"),
                truncated: false,
                duration_ms: 0,
                error: Some(e.to_string()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::default_registry;

    #[test]
    fn specs_include_fs_read() {
        let inv = RegistryInvoker::new(Arc::new(default_registry()), std::env::temp_dir());
        let names: Vec<_> = inv.tool_specs().into_iter().map(|s| s.name).collect();
        assert!(names.iter().any(|n| n == "fs.read"));
        assert!(inv.has_tool("fs.read"));
        assert!(!inv.has_tool("no.such"));
    }
}
