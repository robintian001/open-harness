//! Tool name + registry (see architecture §28).

use std::collections::HashMap;
use std::sync::Arc;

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

    #[allow(dead_code)]
    fn _path_marker(_p: &Path) {}
}
