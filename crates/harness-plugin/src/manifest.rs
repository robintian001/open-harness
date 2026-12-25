//! Plugin manifest — the declared capability contract (§5.3, §30).

use harness_core::config::CapabilityDecl;
use harness_core::ids::PluginId;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// What a plugin advertises before it is loaded. `core_version_range` mirrors
/// the §11 compatibility declaration; M4 parses but does not enforce it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct PluginManifest {
    pub id: PluginId,
    pub name: String,
    pub version: String,
    /// Semver-ish range of harness-core versions the plugin targets. Only the
    /// string shape is validated in M4 (§11 enforcement is a later milestone).
    pub core_version_range: String,
    pub capabilities: CapabilityDecl,
}

impl PluginManifest {
    /// Parse a manifest from a JSON document. Both static plugins (embedded
    /// metadata) and `.wasm` plugins ship their manifest in this shape; TOML
    /// layering happens in `harness-core`'s `[plugins]` config, not here.
    pub fn from_json(s: &str) -> crate::error::Result<Self> {
        serde_json::from_str(s).map_err(|e| crate::error::PluginError::Manifest(e.to_string()))
    }

    /// Encode the manifest back to its canonical JSON form.
    pub fn to_json(&self) -> crate::error::Result<String> {
        serde_json::to_string(self).map_err(|e| crate::error::PluginError::Manifest(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_json_roundtrips() {
        let m = PluginManifest {
            id: PluginId::new(),
            name: "echo".into(),
            version: "1.0.0".into(),
            core_version_range: ">=0.3".into(),
            capabilities: CapabilityDecl {
                tools: vec!["echo".into()],
                event_subscriptions: vec!["tool/call@1".into()],
                credential_scopes: vec![],
                network: false,
                max_memory_bytes: Some(1024),
                max_cpu_ms: None,
            },
        };
        let s = serde_json::to_string(&m).unwrap();
        let back = PluginManifest::from_json(&s).unwrap();
        assert_eq!(back, m);
    }
}
