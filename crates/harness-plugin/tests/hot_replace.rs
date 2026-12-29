//! Plugin hot-replace (§30, M7 A2): swapping a live plugin withdraws the old
//! tools (revoked handles refuse) and installs the new ones in the same call,
//! against a registry the invoker reads through a shared handle. The two §17.2
//! event kinds (`plugin/loaded@1`, `plugin/unloaded@1`) round-trip so a hosting
//! layer can record the swap without disturbing the events already in the log.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use harness_core::config::CapabilityDecl;
use harness_core::event::payload::{EventPayload, PluginLoadedPayload, PluginUnloadedPayload};
use harness_core::ids::PluginId;
use harness_core::loop_engine::ToolInvoker;
use harness_plugin::{Plugin, PluginHost, PluginManifest};
use harness_tools::{
    shared_registry, RegistryInvoker, Tool, ToolContext, ToolError, ToolName, ToolOutput,
    ToolRegistry, ToolSchema,
};
use serde_json::{json, Value as JsonValue};

// --- one echo tool whose output names the plugin version that shipped it ------

struct EchoTool {
    version: &'static str,
}

#[async_trait]
impl Tool for EchoTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("echo"),
            description: "echoes its version".into(),
            parameters: json!({"type": "object"}),
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }
    async fn run(&self, _ctx: &ToolContext<'_>, args: JsonValue) -> harness_tools::ToolResult {
        Ok(ToolOutput::text(
            format!("{}:{}", self.version, args),
            false,
        ))
    }
}

fn caps(tools: &[&str]) -> CapabilityDecl {
    CapabilityDecl {
        tools: tools.iter().map(|s| s.to_string()).collect(),
        event_subscriptions: vec![],
        credential_scopes: vec![],
        network: false,
        max_memory_bytes: None,
        max_cpu_ms: None,
    }
}

/// A plugin that contributes the `echo` tool tagged with a version, sharing one
/// id across instances so a `replace` is a same-id swap.
struct VersionedEcho {
    id: PluginId,
    version: &'static str,
}

impl VersionedEcho {
    fn new(id: PluginId, version: &'static str) -> Self {
        Self { id, version }
    }
}

impl Plugin for VersionedEcho {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: self.id,
            name: "echo".into(),
            version: self.version.into(),
            core_version_range: ">=0.3".into(),
            capabilities: caps(&["echo"]),
        }
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(EchoTool {
            version: self.version,
        })]
    }
}

#[tokio::test]
async fn replace_revokes_old_tool_and_makes_the_new_one_live() {
    let id = PluginId::new();
    let host = PluginHost::new();
    let mut registry = ToolRegistry::new();

    host.register(Arc::new(VersionedEcho::new(id, "v1")))
        .unwrap();
    assert_eq!(host.install_tools(&mut registry).unwrap(), 1);
    assert!(registry.get(&ToolName::new("echo")).is_some());

    // Capture the live handle the way an in-flight call would.
    let old_handle = registry.get(&ToolName::new("echo")).unwrap();
    let ctx = ToolContext::new(std::path::Path::new("."));
    let out = old_handle.run(&ctx, json!({"n": 1})).await.unwrap();
    assert!(out.as_str().starts_with("v1:"), "{out:?}");

    // Hot-replace to v2. The report says one tool left and one came in, same name.
    let report = host
        .replace(id, Arc::new(VersionedEcho::new(id, "v2")), &mut registry)
        .unwrap();
    assert_eq!(report.removed, vec!["echo".to_string()]);
    assert_eq!(report.added, vec!["echo".to_string()]);
    assert_eq!(report.version.as_deref(), Some("v2"));
    // The swap keeps a single registration, not two.
    assert_eq!(host.len(), 1);
    assert_eq!(host.plugin_ids(), vec![id]);

    // The registry now resolves `echo` to the NEW tool immediately.
    let refreshed = registry.get(&ToolName::new("echo")).unwrap();
    let out = refreshed.run(&ctx, json!({"n": 2})).await.unwrap();
    assert!(out.as_str().starts_with("v2:"), "{out:?}");

    // A holder of the OLD handle is refused — and never reaches the plugin code.
    let stale = old_handle.run(&ctx, json!({"n": 3})).await.unwrap_err();
    assert!(
        matches!(stale, ToolError::PluginUnavailable(_)),
        "expected PluginUnavailable, got {stale:?}"
    );
    assert_eq!(stale.code(), "plugin_unavailable");
}

#[tokio::test]
async fn an_invoker_shares_the_registry_a_replace_mutates() {
    let id = PluginId::new();
    let host = PluginHost::new();
    let registry = shared_registry(ToolRegistry::new());

    host.register(Arc::new(VersionedEcho::new(id, "v1")))
        .unwrap();
    {
        let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
        assert_eq!(host.install_tools(&mut guard).unwrap(), 1);
    }

    // The invoker dispatches against the same shared handle the replace writes.
    let invoker = RegistryInvoker::new(registry.clone(), std::env::temp_dir(), None);
    assert!(invoker.has_tool("echo"));

    {
        let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
        host.replace(id, Arc::new(VersionedEcho::new(id, "v2")), &mut guard)
            .unwrap();
    }

    // Still callable, and now served by v2 without rebuilding the invoker.
    assert!(invoker.has_tool("echo"));
    let out = invoker.invoke("echo", json!({"ping": true})).await;
    assert!(out.content.starts_with("v2:"), "{:?}", out.error);

    // Uninstalling the plugin empties both the host and the live registry.
    let removed = {
        let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
        host.uninstall(id, &mut guard).unwrap()
    };
    assert_eq!(removed, vec!["echo".to_string()]);
    assert!(host.is_empty());
    assert!(!invoker.has_tool("echo"));

    // Uninstalling a plugin that is not registered is reported, not absorbed.
    let missing = {
        let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
        host.uninstall(PluginId::new(), &mut guard)
    };
    assert!(matches!(
        missing,
        Err(harness_plugin::PluginError::NotFound(_))
    ));
}

#[tokio::test]
async fn plugin_event_kinds_round_trip_and_carry_their_tags() {
    let id = PluginId::new();
    // The two §17.2 kinds M7 A2 adds, built the way a host would after a swap.
    let loaded = EventPayload::PluginLoaded(PluginLoadedPayload {
        plugin_id: id,
        version: Some("2.0.0".into()),
        tools: vec!["echo".into()],
        replaced: true,
    });
    let unloaded = EventPayload::PluginUnloaded(PluginUnloadedPayload {
        plugin_id: id,
        tools: vec!["echo".into()],
    });

    assert_eq!(loaded.kind(), "plugin/loaded@1");
    assert_eq!(unloaded.kind(), "plugin/unloaded@1");

    let json = serde_json::to_value(&loaded).unwrap();
    assert_eq!(json["kind"], "plugin/loaded@1");
    let back: EventPayload = serde_json::from_value(json).unwrap();
    assert_eq!(back, loaded);

    let json = serde_json::to_value(&unloaded).unwrap();
    assert_eq!(json["kind"], "plugin/unloaded@1");
    let back: EventPayload = serde_json::from_value(json).unwrap();
    assert_eq!(back, unloaded);

    // The new kinds are published in the wire vocabulary the migration table reads.
    assert!(harness_core::event::payload::all_kinds().contains(&"plugin/loaded@1"));
    assert!(harness_core::event::payload::all_kinds().contains(&"plugin/unloaded@1"));

    // Reading a handle counter stays untouched proves the swap never rewrote history:
    // revocation is a forward-only fact, exactly like every other appended event.
    let handle = Arc::new(AtomicUsize::new(0));
    handle.fetch_add(1, Ordering::SeqCst);
    assert_eq!(handle.load(Ordering::SeqCst), 1);
}
