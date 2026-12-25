//! Hook registry — named interception points in the agent loop and tool
//! pipeline (§5.1, §22, §23).
//!
//! Hooks allow consumers (plugins, frontends, policy engines) to observe or
//! alter loop/pipeline behaviour without forking the core. Each hook declares
//! which [`HookPoint`] it attaches to and returns a [`HookOutcome`].

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value as JsonValue;

/// Named interception points in the execution flow (§22, §23).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HookPoint {
    /// Before a step begins derivation (§22 `agent/pre-step`).
    AgentPreStep,
    /// Before the LLM request is sent (§22 `agent/request`).
    AgentRequest,
    /// After the assistant stream ends (§22 `assistant/stream`).
    AssistantStream,
    /// Deciding whether the turn should stop (§22 `agent/turn-stopping`).
    AgentTurnStopping,
    /// Hitting a checkpoint before suspending (§22.1 `agent/pre-checkpoint`).
    AgentPreCheckpoint,
    /// Before tool execution (§23 `tools/pre-execute`).
    ToolsPreExecute,
    /// After tool execution (§23 `tools/post-execute`).
    ToolsPostExecute,
}

/// Context passed to a hook at invocation time.
pub struct HookContext {
    /// Which point fired.
    pub point: HookPoint,
    /// Arbitrary data the caller attaches (tool name, step_id, arguments, etc.)
    pub data: JsonValue,
}

/// The result of a hook invocation.
#[derive(Debug, Clone, PartialEq)]
pub enum HookOutcome {
    /// Allow the operation to continue unchanged.
    Proceed,
    /// Replace the data with a modified version (e.g. rewritten arguments).
    Modified(JsonValue),
    /// Reject the operation; the caller must stop and report an error.
    Reject(String),
}

/// Trait that all hooks implement.
#[async_trait]
pub trait Hook: Send + Sync {
    /// Which interception point this hook attaches to.
    fn point(&self) -> HookPoint;
    /// Execute the hook logic.
    async fn intercept(&self, ctx: &HookContext) -> HookOutcome;
}

/// Registry managing all registered hooks.
///
/// Hooks run in registration order. The first [`HookOutcome::Reject`] short
/// circuits the chain. [`HookOutcome::Modified`] replaces the context data for
/// subsequent hooks.
pub struct HookRegistry {
    hooks: Vec<Arc<dyn Hook>>,
}

impl HookRegistry {
    pub fn new() -> Self {
        Self { hooks: Vec::new() }
    }

    /// Register a hook; it will be called when its declared point fires.
    pub fn register(&mut self, hook: Arc<dyn Hook>) {
        self.hooks.push(hook);
    }

    /// Run all hooks for the given point. Returns the accumulated outcome:
    /// - If any hook returns `Reject`, propagation stops and that is returned.
    /// - If a hook returns `Modified`, subsequent hooks see the modified data.
    /// - If all hooks return `Proceed`, `Proceed` is returned.
    pub async fn run(&self, point: HookPoint, mut data: JsonValue) -> HookOutcome {
        for hook in &self.hooks {
            if hook.point() != point {
                continue;
            }
            let ctx = HookContext {
                point,
                data: data.clone(),
            };
            match hook.intercept(&ctx).await {
                HookOutcome::Reject(reason) => return HookOutcome::Reject(reason),
                HookOutcome::Modified(new_data) => {
                    data = new_data;
                }
                HookOutcome::Proceed => {}
            }
        }
        HookOutcome::Modified(data)
    }

    /// Number of registered hooks.
    pub fn len(&self) -> usize {
        self.hooks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.hooks.is_empty()
    }
}

impl Default for HookRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct AllowAll;
    #[async_trait]
    impl Hook for AllowAll {
        fn point(&self) -> HookPoint {
            HookPoint::ToolsPreExecute
        }
        async fn intercept(&self, _ctx: &HookContext) -> HookOutcome {
            HookOutcome::Proceed
        }
    }

    struct DenyBash;
    #[async_trait]
    impl Hook for DenyBash {
        fn point(&self) -> HookPoint {
            HookPoint::ToolsPreExecute
        }
        async fn intercept(&self, ctx: &HookContext) -> HookOutcome {
            if ctx.data.get("tool_name").and_then(|v| v.as_str()) == Some("bash") {
                HookOutcome::Reject("bash is forbidden".into())
            } else {
                HookOutcome::Proceed
            }
        }
    }

    struct AddTimestamp;
    #[async_trait]
    impl Hook for AddTimestamp {
        fn point(&self) -> HookPoint {
            HookPoint::ToolsPreExecute
        }
        async fn intercept(&self, ctx: &HookContext) -> HookOutcome {
            let mut data = ctx.data.clone();
            if let Some(obj) = data.as_object_mut() {
                obj.insert("ts".into(), json!(12345));
            }
            HookOutcome::Modified(data)
        }
    }

    #[tokio::test]
    async fn proceed_passes_through() {
        let mut reg = HookRegistry::new();
        reg.register(Arc::new(AllowAll));
        let outcome = reg
            .run(HookPoint::ToolsPreExecute, json!({"tool_name": "fs.read"}))
            .await;
        assert!(
            matches!(outcome, HookOutcome::Modified(d) if d.get("tool_name").unwrap() == "fs.read")
        );
    }

    #[tokio::test]
    async fn reject_short_circuits() {
        let mut reg = HookRegistry::new();
        reg.register(Arc::new(DenyBash));
        reg.register(Arc::new(AddTimestamp));
        let outcome = reg
            .run(HookPoint::ToolsPreExecute, json!({"tool_name": "bash"}))
            .await;
        assert_eq!(outcome, HookOutcome::Reject("bash is forbidden".into()));
    }

    #[tokio::test]
    async fn modification_chains() {
        let mut reg = HookRegistry::new();
        reg.register(Arc::new(AddTimestamp));
        let outcome = reg
            .run(HookPoint::ToolsPreExecute, json!({"tool_name": "fs.read"}))
            .await;
        match outcome {
            HookOutcome::Modified(d) => {
                assert_eq!(d["ts"], json!(12345));
                assert_eq!(d["tool_name"], json!("fs.read"));
            }
            other => panic!("expected Modified, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn different_point_not_called() {
        let mut reg = HookRegistry::new();
        reg.register(Arc::new(DenyBash));
        // DenyBash only attaches to ToolsPreExecute; running AgentPreStep should not trigger it.
        let outcome = reg
            .run(HookPoint::AgentPreStep, json!({"tool_name": "bash"}))
            .await;
        // No hook for this point, returns Modified with original data.
        match outcome {
            HookOutcome::Modified(d) => assert_eq!(d["tool_name"], json!("bash")),
            other => panic!("expected passthrough Modified, got {other:?}"),
        }
    }
}
