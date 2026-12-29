//! Bridge from `harness_core::loop_engine::ToolInvoker` to our `ToolRegistry`.
//!
//! Lives here so `harness-core` does not need to depend on this crate. The
//! invoker owns a §23 [`Pipeline`], which is where the workspace root, the
//! sandbox backend, the capability set and the retry policy come from.

use std::sync::Arc;

use async_trait::async_trait;
use harness_core::config::HarnessConfig;
use harness_core::ids::SessionId;
use harness_core::llm::ToolSpec;
use harness_core::loop_engine::{InvokeOutcome, InvokeStatus, ToolInvoker};
use harness_sandbox::Sandbox;
use serde_json::Value as JsonValue;

use crate::pipeline::{Pipeline, ToolStatus};
use crate::registry::{SharedRegistry, ToolName};

pub struct RegistryInvoker {
    /// Shared, runtime-editable handle (§30 hot-replace): a plugin swap mutates
    /// the registry behind this `Arc`, and every later call observes the new set.
    registry: SharedRegistry,
    pipeline: Pipeline,
}

impl RegistryInvoker {
    /// The M1-shaped constructor: a workspace and, if the host has one, the
    /// §5.2 backend dangerous tools must run behind.
    pub fn new(
        registry: SharedRegistry,
        workspace_root: impl Into<std::path::PathBuf>,
        sandbox: Option<Arc<dyn Sandbox>>,
    ) -> Self {
        let pipeline = match sandbox {
            Some(sb) => Pipeline::new(workspace_root).with_sandbox(sb),
            None => Pipeline::new(workspace_root),
        };
        Self { registry, pipeline }
    }

    /// Full control over every §23 input.
    pub fn with_pipeline(registry: SharedRegistry, pipeline: Pipeline) -> Self {
        Self { registry, pipeline }
    }

    /// Wire the invoker from a loaded configuration: capability, retry and
    /// sandbox limits come from it (§29).
    pub fn from_config(
        cfg: &HarnessConfig,
        registry: SharedRegistry,
        sandbox: Option<Arc<dyn Sandbox>>,
    ) -> Self {
        let pipeline = Pipeline::new(cfg.workspace.clone())
            .with_sandbox_config(cfg.sandbox.clone())
            .with_capabilities(&cfg.tools)
            .with_retry(cfg.retry.clone());
        let pipeline = match sandbox {
            Some(sb) => pipeline.with_sandbox(sb),
            None => pipeline,
        };
        Self { registry, pipeline }
    }

    /// The shared registry handle, so a host (or a plugin-swap path) can mutate
    /// the same tool set this invoker dispatches against.
    pub fn registry(&self) -> &SharedRegistry {
        &self.registry
    }

    pub fn pipeline(&self) -> &Pipeline {
        &self.pipeline
    }
}

#[async_trait]
impl ToolInvoker for RegistryInvoker {
    /// Only tools the §23 `capability` stage would actually let through. The
    /// model is not offered a shell it cannot use.
    fn tool_specs(&self) -> Vec<ToolSpec> {
        // Short synchronous read lock: `schemas()` clones out, then the guard
        // drops before any `await` (there are none in this method).
        let registry = self.registry.read().unwrap_or_else(|e| e.into_inner());
        registry
            .schemas()
            .into_iter()
            .filter(|s| {
                self.pipeline
                    .capability
                    .permits(s.name.as_str(), s.dangerous)
            })
            .map(|s| ToolSpec {
                name: s.name.to_string(),
                description: s.description,
                parameters: s.parameters,
            })
            .collect()
    }

    fn has_tool(&self, name: &str) -> bool {
        self.registry
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&ToolName::new(name))
            .is_some()
    }

    async fn invoke(&self, name: &str, arguments: JsonValue) -> InvokeOutcome {
        // A bare invoke has no owning session, so approval events it publishes
        // carry the nil id and reach no per-session subscriber.
        self.invoke_in(SessionId::from_uuid(uuid::Uuid::nil()), name, arguments)
            .await
    }

    async fn invoke_in(
        &self,
        session_id: SessionId,
        name: &str,
        arguments: JsonValue,
    ) -> InvokeOutcome {
        let key = ToolName::new(name);
        // Snapshot the tool under a short read lock and drop the guard before
        // the pipeline `await`s: a `std::sync` guard is not `Send`, so holding it
        // across `await` would both break the future's `Send` bound and risk
        // deadlocking a swap that wants the write lock. An unregistered name is
        // reported exactly as the registry-owning path would: `UnknownTool`.
        let tool = self
            .registry
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key);
        let outcome = match tool {
            Some(tool) => {
                crate::pipeline::run_tool_with_session(
                    tool,
                    &self.pipeline,
                    session_id,
                    &key,
                    arguments,
                )
                .await
            }
            None => Err(crate::pipeline::PipelineError::UnknownTool(key.to_string())),
        };
        match outcome {
            Ok(rec) => InvokeOutcome {
                status: match rec.status {
                    ToolStatus::Ok => InvokeStatus::Ok,
                    ToolStatus::Error => InvokeStatus::Error,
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
                // §32: the hunks the `post_process` stage measured ride up to the loop,
                // which is the only place with a session to append them to.
                changes: rec.changes,
            },
            Err(e) => {
                // A refusal never reached the tool, so the stage is part of the
                // message: `capability denied: ...` reads differently from an
                // execution failure in `tool/result@1`.
                InvokeOutcome {
                    status: InvokeStatus::Error,
                    content: format!("error: {e}"),
                    truncated: false,
                    duration_ms: 0,
                    error: Some(e.to_string()),
                    // A refusal never reached the tool, so nothing was written.
                    changes: Vec::new(),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::default_registry;
    use harness_core::config::{SandboxConfig, ToolConfig};
    use harness_sandbox::LocalSandbox;
    use serde_json::json;

    #[test]
    fn specs_include_the_file_tools_and_exclude_the_shell() {
        let inv = RegistryInvoker::new(
            crate::shared_registry(default_registry()),
            std::env::temp_dir(),
            None,
        );
        let names: Vec<_> = inv.tool_specs().into_iter().map(|s| s.name).collect();
        assert!(names.iter().any(|n| n == "fs.read"));
        assert!(names.iter().any(|n| n == "fs.write"));
        assert!(names.iter().any(|n| n == "fs.list"));
        // bash is not registered at all in the default registry.
        assert!(!names.iter().any(|n| n == "bash"));
        assert!(inv.has_tool("fs.read"));
        assert!(!inv.has_tool("no.such"));
    }

    #[tokio::test]
    async fn a_disabled_tool_is_offered_to_nobody_and_denied_anyway() {
        let cfg = HarnessConfig {
            tools: vec![
                ToolConfig::new("fs.read", false),
                ToolConfig::new("fs.list", true),
            ],
            ..HarnessConfig::default()
        };
        let inv = RegistryInvoker::from_config(
            &cfg,
            crate::shared_registry(crate::registry_for(&cfg)),
            Some(Arc::new(LocalSandbox::new(cfg.workspace.clone()))),
        );
        let names: Vec<_> = inv.tool_specs().into_iter().map(|s| s.name).collect();
        assert!(names.contains(&"fs.list".to_string()));
        assert!(
            !names.contains(&"fs.read".to_string()),
            "a disabled tool must not be advertised: {names:?}"
        );
        assert!(!names.contains(&"bash".to_string()));

        // And calling it directly is refused before the tool runs.
        let out = inv.invoke("fs.read", json!({"path": "x"})).await;
        assert_eq!(out.status, InvokeStatus::Error);
        assert!(out.error.unwrap().contains("capability denied"));
    }

    #[tokio::test]
    async fn a_configured_shell_call_runs_behind_the_backend() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = HarnessConfig {
            workspace: dir.path().to_path_buf(),
            tools: vec![ToolConfig::new("bash", true)],
            sandbox: SandboxConfig {
                timeout_ms: 20_000,
                ..SandboxConfig::default()
            },
            ..HarnessConfig::default()
        };
        let inv = RegistryInvoker::from_config(
            &cfg,
            crate::shared_registry(crate::registry_for(&cfg)),
            Some(Arc::new(LocalSandbox::new(dir.path()))),
        );
        assert!(inv.tool_specs().into_iter().any(|s| s.name == "bash"));
        let out = inv
            .invoke("bash", json!({"command": "echo from-bash"}))
            .await;
        assert_eq!(out.status, InvokeStatus::Ok, "{:?}", out.error);
        assert_eq!(out.content.trim(), "from-bash");
    }

    #[tokio::test]
    async fn a_shell_call_without_a_backend_reports_the_missing_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = HarnessConfig {
            workspace: dir.path().to_path_buf(),
            tools: vec![ToolConfig::new("bash", true)],
            ..HarnessConfig::default()
        };
        let inv = RegistryInvoker::from_config(
            &cfg,
            crate::shared_registry(crate::registry_for(&cfg)),
            None,
        );
        let out = inv.invoke("bash", json!({"command": "touch nope"})).await;
        assert_eq!(out.status, InvokeStatus::Error);
        assert!(
            out.error.as_deref().is_some_and(|e| e.contains("sandbox")),
            "{:?}",
            out.error
        );
        // Refusing for lack of a boundary must not have run the command.
        assert!(!dir.path().join("nope").exists());
    }

    /// §30 (M7 A2): mutating the shared registry behind a live invoker is observed
    /// by the next call — the primitive the plugin hot-replace rides on.
    #[tokio::test]
    async fn a_registry_swap_is_observed_by_the_next_call() {
        let shared = crate::shared_registry(default_registry());
        let inv = RegistryInvoker::new(shared.clone(), std::env::temp_dir(), None);
        assert!(inv.has_tool("fs.read"));

        // Drop one tool from the live registry; the invoker sees it gone at once.
        shared
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&ToolName::new("fs.read"));
        assert!(!inv.has_tool("fs.read"));
        assert!(inv.has_tool("fs.write"));
        let out = inv.invoke("fs.read", json!({"path": "x"})).await;
        assert_eq!(out.status, InvokeStatus::Error);
        assert!(out
            .error
            .as_deref()
            .is_some_and(|e| e.contains("tool not registered")));

        // Register a brand-new name; it is callable without rebuilding the invoker.
        struct Echo;
        #[async_trait]
        impl crate::tool::Tool for Echo {
            fn schema(&self) -> crate::tool::ToolSchema {
                crate::tool::ToolSchema {
                    name: ToolName::new("echo.ping"),
                    description: "echo".into(),
                    parameters: json!({"type": "object"}),
                    dangerous: false,
                    needs_sandbox: false,
                    network: false,
                }
            }
            async fn run(
                &self,
                _ctx: &crate::tool::ToolContext<'_>,
                _args: JsonValue,
            ) -> crate::tool::ToolResult {
                Ok(crate::tool::ToolOutput::text("pong", false))
            }
        }
        shared
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .register(Arc::new(Echo))
            .unwrap();
        assert!(inv.has_tool("echo.ping"));
        let out = inv.invoke("echo.ping", json!({})).await;
        assert_eq!(out.status, InvokeStatus::Ok, "{:?}", out.error);
        assert_eq!(out.content, "pong");
    }
}
