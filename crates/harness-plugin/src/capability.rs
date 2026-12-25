//! Runtime capability grant + manifest validation (§5.3, §30).
//!
//! A plugin declares capabilities in its manifest; at registration the host
//! compares the plugin's *implementation report* against that declaration and
//! issues a [`CapabilityGrant`]. Any capability present in the report but
//! missing from the declaration is rejected — "undeclared means denied". The
//! grant is then the authoritative, minimal-permission allowlist consulted at
//! every seam (tool install, event fan-out, credential read).

use std::collections::HashSet;

use harness_core::config::CapabilityDecl;
use harness_core::ids::PluginId;

use crate::error::{PluginError, Result};

/// The effective, validated permission set for one registered plugin.
#[derive(Debug, Clone)]
pub struct CapabilityGrant {
    pub plugin_id: PluginId,
    tools: HashSet<String>,
    event_subscriptions: HashSet<String>,
    credential_scopes: HashSet<String>,
    network: bool,
    max_memory_bytes: Option<u64>,
    max_cpu_ms: Option<u64>,
}

impl CapabilityGrant {
    /// True if the plugin may expose / be called for `tool`.
    pub fn allows_tool(&self, tool: &str) -> bool {
        self.tools.contains(tool)
    }

    /// True if the plugin may receive events of the given wire `kind`.
    pub fn allows_event(&self, kind: &str) -> bool {
        self.event_subscriptions.contains(kind)
    }

    /// True if the plugin may read credentials under `scope`.
    pub fn allows_scope(&self, scope: &str) -> bool {
        self.credential_scopes.contains(scope)
    }

    pub fn network(&self) -> bool {
        self.network
    }

    /// Effective memory ceiling: the tighter of declaration and report, so a
    /// plugin can only ever lower the cap the manifest asked for.
    pub fn max_memory_bytes(&self) -> Option<u64> {
        self.max_memory_bytes
    }

    pub fn max_cpu_ms(&self) -> Option<u64> {
        self.max_cpu_ms
    }

    pub fn declared_tools(&self) -> impl Iterator<Item = &str> {
        self.tools.iter().map(|s| s.as_str())
    }
}

/// Validate a plugin's implementation report against its declared capabilities
/// and mint a [`CapabilityGrant`] on success.
///
/// * every tool / event subscription / credential scope in `report` must appear
///   in `declared`, otherwise the corresponding `*Denied` / `Undeclared` error
///   is returned;
/// * `report.network` may not exceed `declared.network`;
/// * resource limits are intersected (report can only tighten, never widen).
pub fn validate(
    plugin_id: PluginId,
    declared: &CapabilityDecl,
    report: &CapabilityDecl,
) -> Result<CapabilityGrant> {
    let declared_tools: HashSet<&str> = declared.tools.iter().map(|s| s.as_str()).collect();
    for t in &report.tools {
        if !declared_tools.contains(t.as_str()) {
            return Err(PluginError::Undeclared(format!("tool `{t}`")));
        }
    }

    let declared_events: HashSet<&str> = declared
        .event_subscriptions
        .iter()
        .map(|s| s.as_str())
        .collect();
    for e in &report.event_subscriptions {
        if !declared_events.contains(e.as_str()) {
            return Err(PluginError::Undeclared(format!("event `{e}`")));
        }
    }

    let declared_scopes: HashSet<&str> = declared
        .credential_scopes
        .iter()
        .map(|s| s.as_str())
        .collect();
    for s in &report.credential_scopes {
        if !declared_scopes.contains(s.as_str()) {
            return Err(PluginError::Undeclared(format!("credential scope `{s}`")));
        }
    }

    if report.network && !declared.network {
        return Err(PluginError::Undeclared("network".into()));
    }

    Ok(CapabilityGrant {
        plugin_id,
        tools: report.tools.iter().cloned().collect(),
        event_subscriptions: report.event_subscriptions.iter().cloned().collect(),
        credential_scopes: report.credential_scopes.iter().cloned().collect(),
        network: report.network,
        max_memory_bytes: intersect_limit(declared.max_memory_bytes, report.max_memory_bytes),
        max_cpu_ms: intersect_limit(declared.max_cpu_ms, report.max_cpu_ms),
    })
}

/// Combine two optional limits by taking the stricter (smaller) bound; if only
/// one side is set, it wins; if neither, `None`.
fn intersect_limit(declared: Option<u64>, report: Option<u64>) -> Option<u64> {
    match (declared, report) {
        (Some(d), Some(r)) => Some(d.min(r)),
        (Some(d), None) => Some(d),
        (None, Some(r)) => Some(r),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decl(tools: &[&str], events: &[&str], scopes: &[&str], network: bool) -> CapabilityDecl {
        CapabilityDecl {
            tools: tools.iter().map(|s| s.to_string()).collect(),
            event_subscriptions: events.iter().map(|s| s.to_string()).collect(),
            credential_scopes: scopes.iter().map(|s| s.to_string()).collect(),
            network,
            max_memory_bytes: None,
            max_cpu_ms: None,
        }
    }

    #[test]
    fn consistent_report_is_granted() {
        let declared = decl(&["echo"], &["tool/call@1"], &["api"], false);
        let report = decl(&["echo"], &["tool/call@1"], &["api"], false);
        let grant = validate(PluginId::new(), &declared, &report).unwrap();
        assert!(grant.allows_tool("echo"));
        assert!(grant.allows_event("tool/call@1"));
        assert!(grant.allows_scope("api"));
        assert!(!grant.allows_tool("rm"));
    }

    #[test]
    fn undeclared_tool_is_rejected() {
        let declared = decl(&["echo"], &[], &[], false);
        let report = decl(&["echo", "secret"], &[], &[], false);
        let err = validate(PluginId::new(), &declared, &report).unwrap_err();
        assert!(matches!(err, PluginError::Undeclared(_)), "{err}");
    }

    #[test]
    fn undeclared_scope_and_network_are_rejected() {
        let declared = decl(&[], &[], &[], false);
        let scope_report = decl(&[], &[], &["vault"], false);
        assert!(validate(PluginId::new(), &declared, &scope_report).is_err());
        let net_report = decl(&[], &[], &[], true);
        assert!(validate(PluginId::new(), &declared, &net_report).is_err());
    }

    #[test]
    fn resource_limits_are_intersected() {
        let mut declared = decl(&[], &[], &[], false);
        declared.max_memory_bytes = Some(1024);
        declared.max_cpu_ms = Some(500);
        let mut report = declared.clone();
        report.max_memory_bytes = Some(512); // tighter
        report.max_cpu_ms = Some(900); // looser — must be clamped to declared
        let grant = validate(PluginId::new(), &declared, &report).unwrap();
        assert_eq!(grant.max_memory_bytes(), Some(512));
        assert_eq!(grant.max_cpu_ms(), Some(500));
    }
}
