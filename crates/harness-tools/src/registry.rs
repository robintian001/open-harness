//! Tool name + registry (see architecture §28).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::tool::{Tool, ToolSchema};

/// Dot-separated tool identifier, e.g. `fs.read`, `bash`, `web.search`.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(transparent)]
pub struct ToolName(pub String);

impl ToolName {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ToolName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for ToolName {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl From<String> for ToolName {
    fn from(s: String) -> Self {
        Self(s)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("duplicate tool registration: {0}")]
    Duplicate(String),
    #[error("unknown tool: {0}")]
    Unknown(String),
}

pub struct ToolRegistry {
    tools: HashMap<ToolName, Arc<dyn Tool>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self {
            tools: HashMap::new(),
        }
    }

    pub fn register(&mut self, tool: Arc<dyn Tool>) -> Result<(), RegistryError> {
        let name = tool.schema().name.clone();
        if self.tools.contains_key(&name) {
            return Err(RegistryError::Duplicate(name.to_string()));
        }
        self.tools.insert(name, tool);
        Ok(())
    }

    /// Inject the shell tool (§5.2).
    ///
    /// No backend handle is captured here: the pipeline hands the boundary to
    /// the tool per call (§23 `sandbox_prepare`), so swapping bubblewrap for the
    /// local backend — or refusing to give one — stays the host's decision.
    pub fn register_bash(&mut self) -> Result<(), RegistryError> {
        self.register(std::sync::Arc::new(crate::builtin::BashTool::new()))
    }

    pub fn get(&self, name: &ToolName) -> Option<Arc<dyn Tool>> {
        self.tools.get(name).cloned()
    }

    /// Insert `tool`, overwriting any tool already registered under its name and
    /// returning the previous one (§30 hot-replace). Unlike [`register`], a
    /// same-name tool is the point, not an error.
    pub fn replace(&mut self, tool: Arc<dyn Tool>) -> Option<Arc<dyn Tool>> {
        let name = tool.schema().name.clone();
        self.tools.insert(name, tool)
    }

    /// Withdraw the tool named `name`, returning it if one was registered
    /// (§30 uninstall). A holder that captured the `Arc<dyn Tool>` earlier keeps a
    /// live handle; wrapping plugin tools carry their own revocation flag so such a
    /// stale handle still refuses after removal.
    pub fn remove(&mut self, name: &ToolName) -> Option<Arc<dyn Tool>> {
        self.tools.remove(name)
    }

    pub fn schemas(&self) -> Vec<ToolSchema> {
        let mut out: Vec<_> = self.tools.values().map(|t| t.schema()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn len(&self) -> usize {
        self.tools.len()
    }
    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }
    pub fn names(&self) -> Vec<ToolName> {
        let mut v: Vec<_> = self.tools.keys().cloned().collect();
        v.sort();
        v
    }

    /// Names of the registered tools that declare themselves read-only
    /// (`Tool::read_only`). The server seeds `AutoAllow` approval rules from this so
    /// the exemption follows the tool's own declaration rather than a hardcoded list.
    pub fn read_only_names(&self) -> Vec<String> {
        let mut v: Vec<_> = self
            .tools
            .iter()
            .filter(|(_, t)| t.read_only())
            .map(|(n, _)| n.as_str().to_string())
            .collect();
        v.sort();
        v
    }

    /// Return only tools whose names are in `enabled`. Empty filter keeps all.
    pub fn filter_enabled(&self, enabled: &[String]) -> Vec<Arc<dyn Tool>> {
        if enabled.is_empty() {
            return self.tools.values().cloned().collect();
        }
        enabled
            .iter()
            .filter_map(|n| self.tools.get(&ToolName::new(n.clone())).cloned())
            .collect()
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// A registry shared across the runtime and editable while serving: the handle
/// plugin hot-replace mutates (§30, M7 A2) and the invoker reads a snapshot from.
///
/// `std::sync::RwLock`, not the async one, because [`harness_core::loop_engine::ToolInvoker`]'s
/// `tool_specs` / `has_tool` are synchronous trait methods. The async call path only
/// ever holds the lock long enough to clone an `Arc<dyn Tool>` out — never across an
/// `await` — so a poisoned-lock-free critical section stays short and non-blocking.
pub type SharedRegistry = Arc<RwLock<ToolRegistry>>;

/// Wrap a finished registry into the shared, runtime-editable handle.
pub fn shared_registry(registry: ToolRegistry) -> SharedRegistry {
    Arc::new(RwLock::new(registry))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool::ToolContext;
    use async_trait::async_trait;
    use serde_json::{json, Value as JsonValue};
    use std::path::Path;

    struct StubTool {
        schema: ToolSchema,
    }

    #[async_trait]
    impl Tool for StubTool {
        fn schema(&self) -> ToolSchema {
            self.schema.clone()
        }
        async fn run(&self, _ctx: &ToolContext<'_>, _args: JsonValue) -> crate::tool::ToolResult {
            Ok(crate::tool::ToolOutput::text("stub", false))
        }
    }

    fn stub(name: &str) -> Arc<dyn Tool> {
        Arc::new(StubTool {
            schema: ToolSchema {
                name: ToolName::new(name),
                description: format!("{name} stub"),
                parameters: json!({"type": "object"}),
                dangerous: false,
                needs_sandbox: false,
                network: false,
            },
        })
    }

    #[test]
    fn register_and_get_roundtrip() {
        let mut r = ToolRegistry::new();
        r.register(stub("a.b")).unwrap();
        assert!(r.get(&ToolName::new("a.b")).is_some());
        assert!(r.get(&ToolName::new("missing")).is_none());
    }

    #[test]
    fn duplicate_registration_is_rejected() {
        let mut r = ToolRegistry::new();
        r.register(stub("a.b")).unwrap();
        let err = r.register(stub("a.b")).unwrap_err();
        assert!(matches!(err, RegistryError::Duplicate(_)));
    }

    #[test]
    fn filter_enabled_narrows_the_set() {
        let mut r = ToolRegistry::new();
        r.register(stub("a.b")).unwrap();
        r.register(stub("c.d")).unwrap();
        let kept = r.filter_enabled(&["a.b".into()]);
        assert_eq!(kept.len(), 1);
        let all = r.filter_enabled(&[]);
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn schemas_are_sorted_by_name() {
        let mut r = ToolRegistry::new();
        r.register(stub("z.a")).unwrap();
        r.register(stub("a.z")).unwrap();
        let names: Vec<_> = r
            .schemas()
            .into_iter()
            .map(|s| s.name.to_string())
            .collect();
        assert_eq!(names, vec!["a.z", "z.a"]);
    }

    #[test]
    fn replace_overwrites_and_returns_the_previous_tool() {
        let mut r = ToolRegistry::new();
        r.register(stub("a.b")).unwrap();
        let old = r.replace(stub("a.b"));
        assert!(old.is_some(), "replace returned the tool it displaced");
        assert_eq!(r.len(), 1, "replace swaps, it does not add");
        // Replacing a name that was never registered is a plain insert.
        assert!(r.replace(stub("c.d")).is_none());
        assert_eq!(r.len(), 2);
    }

    #[test]
    fn remove_withdraws_a_tool_by_name() {
        let mut r = ToolRegistry::new();
        r.register(stub("a.b")).unwrap();
        assert!(r.remove(&ToolName::new("a.b")).is_some());
        assert!(r.get(&ToolName::new("a.b")).is_none());
        // Removing an absent name is a no-op reported as such.
        assert!(r.remove(&ToolName::new("a.b")).is_none());
        assert!(r.is_empty());
    }

    #[test]
    fn shared_registry_reads_and_writes_through_the_lock() {
        let shared = shared_registry(ToolRegistry::new());
        shared
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .register(stub("a.b"))
            .unwrap();
        assert!(shared
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&ToolName::new("a.b"))
            .is_some());
    }

    #[allow(dead_code)]
    fn _path_marker(_p: &Path) {}
}
