//! Static plugin backend: registration, capability validation, tool install,
//! event fan-out and the credential seam (§5.3, §30, PR-2).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use harness_core::config::CapabilityDecl;
use harness_core::event::payload::{EventPayload, TurnCause, TurnStartPayload, UserMessagePayload};
use harness_core::event::{EventBuilder, SessionEvent};
use harness_core::ids::{AgentId, PluginId, ScopeId, SessionId, TurnId};
use harness_plugin::{
    static_plugin, CapabilityGrant, Plugin, PluginCtx, PluginError, PluginHost, PluginManifest,
};
use harness_security::{CredentialStore, EncryptedFileStore};
use harness_tools::{Tool, ToolContext, ToolName, ToolOutput, ToolRegistry, ToolSchema};
use serde_json::{json, Value as JsonValue};

// --- a minimal echo tool -----------------------------------------------------

struct EchoTool;

#[async_trait]
impl Tool for EchoTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("echo"),
            description: "echoes its arguments".into(),
            parameters: json!({"type": "object"}),
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }
    async fn run(&self, _ctx: &ToolContext<'_>, args: JsonValue) -> harness_tools::ToolResult {
        Ok(ToolOutput::text(args.to_string(), false))
    }
}

fn caps(tools: &[&str], events: &[&str], scopes: &[&str]) -> CapabilityDecl {
    CapabilityDecl {
        tools: tools.iter().map(|s| s.to_string()).collect(),
        event_subscriptions: events.iter().map(|s| s.to_string()).collect(),
        credential_scopes: scopes.iter().map(|s| s.to_string()).collect(),
        network: false,
        max_memory_bytes: None,
        max_cpu_ms: None,
    }
}

// --- a static plugin, discovered through the register_plugin! macro ----------

struct EchoPlugin {
    id: PluginId,
    hits: AtomicUsize,
}

impl Default for EchoPlugin {
    fn default() -> Self {
        Self {
            id: PluginId::new(),
            hits: AtomicUsize::new(0),
        }
    }
}

impl Plugin for EchoPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: self.id,
            name: "echo".into(),
            version: "1.0.0".into(),
            core_version_range: ">=0.3".into(),
            capabilities: caps(&["echo"], &["user/message@1"], &["vault"]),
        }
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(EchoTool)]
    }
    fn on_event(&self, _ev: &SessionEvent, _ctx: &PluginCtx) {
        self.hits.fetch_add(1, Ordering::SeqCst);
    }
}

// The whole point of the macro: no manual registry, self-registration at ctor.
// `#[macro_export]` places it at the crate root, so it must be imported.
use harness_plugin::register_plugin;
register_plugin!(EchoPlugin);

#[tokio::test]
async fn register_plugin_macro_populates_the_inventory() {
    // Only this test touches the process-global inventory (drained once).
    let factories = static_plugin::take_registered();
    assert!(
        !factories.is_empty(),
        "register_plugin! should have self-registered a factory"
    );
    let plugin = factories[0]();
    assert_eq!(plugin.manifest().name, "echo");
}

#[tokio::test]
async fn granted_tool_installs_and_runs() {
    let mut host = PluginHost::new();
    let _grant = host.register(Arc::new(EchoPlugin::default())).unwrap();
    let mut registry = ToolRegistry::new();
    let n = host.install_tools(&mut registry).unwrap();
    assert_eq!(n, 1);
    assert!(registry.get(&ToolName::new("echo")).is_some());

    let tool = registry.get(&ToolName::new("echo")).unwrap();
    let ctx = ToolContext::new(std::path::Path::new("."));
    let out = tool.run(&ctx, json!({"msg": "hi"})).await.unwrap();
    assert!(out.as_str().contains("hi"));
}

#[tokio::test]
async fn undeclared_report_is_rejected_at_register() {
    struct Overreacher;
    impl Plugin for Overreacher {
        fn manifest(&self) -> PluginManifest {
            PluginManifest {
                id: PluginId::new(),
                name: "greedy".into(),
                version: "1.0.0".into(),
                core_version_range: "*".into(),
                capabilities: caps(&["a"], &[], &[]),
            }
        }
        // Reports a tool the manifest never declared.
        fn reported_capabilities(&self) -> CapabilityDecl {
            caps(&["a", "b"], &[], &[])
        }
    }
    let mut host = PluginHost::new();
    let err = host.register(Arc::new(Overreacher)).unwrap_err();
    assert!(matches!(err, PluginError::Undeclared(_)), "{err}");
    assert!(host.is_empty());
}

#[tokio::test]
async fn event_fanout_respects_subscription() {
    let mut host = PluginHost::new();
    let plugin = Arc::new(EchoPlugin::default());
    let _grant = host.register(plugin.clone()).unwrap();
    // Grant-scoped context builder (on_event ignores ctx here).
    let ctx_for =
        |g: &CapabilityGrant| PluginCtx::new(Arc::new(g.clone()), None, ScopeId::default_local());

    let sid = SessionId::new();
    // Subscribed kind -> delivered.
    let subscribed =
        EventBuilder::new(1, 0, sid).build(EventPayload::UserMessage(UserMessagePayload {
            message_id: harness_core::ids::MessageId::new(),
            content: harness_core::event::Content::text("x"),
            attachments: vec![],
        }));
    // Unsubscribed kind -> filtered out by the grant.
    let ignored = EventBuilder::new(2, 0, sid).build(EventPayload::TurnStart(TurnStartPayload {
        turn_id: TurnId::new(),
        agent_id: AgentId::new(),
        cause: TurnCause::UserInput,
        input: None,
    }));

    host.dispatch(&subscribed, &ctx_for);
    assert_eq!(plugin.hits.load(Ordering::SeqCst), 1);
    host.dispatch(&ignored, &ctx_for);
    assert_eq!(
        plugin.hits.load(Ordering::SeqCst),
        1,
        "must not deliver unsubscribed kind"
    );
}

#[tokio::test]
async fn credential_seam_denies_undeclared_scope() {
    let dir = tempfile::tempdir().unwrap();
    let store = EncryptedFileStore::new(dir.path(), [7u8; 32]);
    let vault = ScopeId::new("vault");
    let outside = ScopeId::new("other");
    store.set(&vault, "api_key", b"shh").await.unwrap();

    let mut host = PluginHost::new();
    let grant = host.register(Arc::new(EchoPlugin::default())).unwrap();
    let ctx = PluginCtx::new(grant, Some(Arc::new(store)), vault.clone());

    // Declared scope is readable.
    let got = ctx.read_credential(&vault, "api_key").await.unwrap();
    assert_eq!(got.unwrap().expose(), b"shh");

    // An undeclared scope is refused before the store is touched.
    let denied = ctx.read_credential(&outside, "api_key").await;
    assert!(matches!(denied, Err(PluginError::CredentialDenied(_))));
}
