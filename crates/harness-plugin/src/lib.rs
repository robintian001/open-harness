//! Replaceable plugin host (§5.3, §30).
//!
//! Two backends share one model:
//! * **static** — a Rust [`Plugin`] built into the binary, discovered through
//!   the [`register_plugin!`] macro;
//! * **wasm** — a `.wasm` component run under wasmtime (behind the `wasm`
//!   feature, PR-3).
//!
//! Either way a plugin declares capabilities in a [`PluginManifest`]; the
//! [`PluginHost`] validates the implementation report against the declaration
//! and mints a [`CapabilityGrant`] that gates every later seam — which tools get
//! installed, which events are fanned out, and which credential scopes the
//! plugin may read.

pub mod capability;
pub mod error;
pub mod manifest;
pub mod plugin_tool;
pub mod static_plugin;

#[cfg(feature = "wasm")]
pub mod wasm;

#[cfg(feature = "wasm")]
pub use wasm::WasmPlugin;

pub use capability::{validate, CapabilityGrant};
pub use error::{PluginError, Result};
pub use manifest::PluginManifest;
pub use plugin_tool::GrantedTool;

use std::sync::Arc;

use harness_core::config::CapabilityDecl;
use harness_core::event::{EventPayload, SessionEvent};
use harness_core::event_bus::EventBus;
use harness_core::ids::ScopeId;
use harness_security::{CredentialStore, SecretBytes};
use harness_tools::{Tool, ToolRegistry};
use tokio::task::JoinHandle;

/// Re-exported so `register_plugin!` can emit a `#[ctor]` initializer without
/// forcing downstream crates to depend on `ctor` themselves.
pub use ctor::ctor as __ctor;

/// A plugin: declares a manifest, may contribute tools, and is notified of
/// events it subscribed to.
///
/// Implementations must be cheap to share (`Send + Sync`) because the host hands
/// the same instance to the event dispatcher and the tool pipeline.
pub trait Plugin: Send + Sync {
    /// The declared capability contract.
    fn manifest(&self) -> PluginManifest;

    /// Tools this plugin contributes. Default: none (event-only plugins).
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }

    /// The capabilities this implementation actually uses, as reported at
    /// registration. Defaults to what the manifest declares; override to report
    /// a *subset* (the host rejects anything exceeding the declaration).
    fn reported_capabilities(&self) -> CapabilityDecl {
        self.manifest().capabilities
    }

    /// React to a live event the plugin subscribed to. `ctx` carries the grant
    /// and the credential seam. Default: no-op.
    fn on_event(&self, _ev: &SessionEvent, _ctx: &PluginCtx) {}
}

/// Per-plugin handle handed to [`Plugin::on_event`] and available to tool code:
/// the effective grant plus the guarded credential / bus seams.
#[derive(Clone)]
pub struct PluginCtx {
    grant: Arc<CapabilityGrant>,
    credentials: Option<Arc<dyn CredentialStore>>,
    scope: ScopeId,
}

impl PluginCtx {
    pub fn new(
        grant: Arc<CapabilityGrant>,
        credentials: Option<Arc<dyn CredentialStore>>,
        scope: ScopeId,
    ) -> Self {
        Self {
            grant,
            credentials,
            scope,
        }
    }

    pub fn grant(&self) -> &CapabilityGrant {
        &self.grant
    }

    pub fn scope(&self) -> &ScopeId {
        &self.scope
    }

    /// Read a credential only if the grant covers `scope`; otherwise deny
    /// without touching the store (§13 red line — a plugin never sees a scope
    /// it did not declare).
    pub async fn read_credential(&self, scope: &ScopeId, key: &str) -> Result<Option<SecretBytes>> {
        if !self.grant.allows_scope(scope.as_str()) {
            return Err(PluginError::CredentialDenied(scope.to_string()));
        }
        match &self.credentials {
            Some(store) => store
                .get(scope, key)
                .await
                .map_err(|e| PluginError::Other(e.to_string())),
            None => Ok(None),
        }
    }
}

/// A registered plugin paired with its validated grant.
struct Registered {
    plugin: Arc<dyn Plugin>,
    grant: Arc<CapabilityGrant>,
}

/// The plugin host: registration table + fan-out wiring.
#[derive(Default)]
pub struct PluginHost {
    registered: Vec<Registered>,
}

impl PluginHost {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validate `plugin`'s report against its manifest and, on success, record
    /// it with the minted grant. A report exceeding the declaration is rejected
    /// and the plugin is not registered.
    pub fn register(&mut self, plugin: Arc<dyn Plugin>) -> Result<Arc<CapabilityGrant>> {
        let manifest = plugin.manifest();
        let grant = Arc::new(validate(
            manifest.id,
            &manifest.capabilities,
            &plugin.reported_capabilities(),
        )?);
        self.registered.push(Registered {
            plugin,
            grant: grant.clone(),
        });
        Ok(grant)
    }

    /// Install every registered plugin's tools into `registry`, each wrapped in
    /// a [`GrantedTool`] so the grant is re-checked per call. A tool the plugin
    /// did not declare is skipped with an error surfaced to the caller.
    pub fn install_tools(&self, registry: &mut ToolRegistry) -> Result<usize> {
        let mut installed = 0usize;
        for r in &self.registered {
            for tool in r.plugin.tools() {
                let name = tool.schema().name.to_string();
                if !r.grant.allows_tool(&name) {
                    return Err(PluginError::ToolDenied(name));
                }
                registry
                    .register(Arc::new(GrantedTool::new(tool, r.grant.clone())))
                    .map_err(|e| PluginError::Other(e.to_string()))?;
                installed += 1;
            }
        }
        Ok(installed)
    }

    pub fn len(&self) -> usize {
        self.registered.len()
    }
    pub fn is_empty(&self) -> bool {
        self.registered.is_empty()
    }

    /// Ids of every registered plugin, in registration order.
    pub fn plugin_ids(&self) -> Vec<harness_core::ids::PluginId> {
        self.registered.iter().map(|r| r.grant.plugin_id).collect()
    }

    /// Dispatch a single event to every plugin whose grant subscribes to its
    /// kind. Public so a host (or tests) can drive fan-out without a live bus.
    pub fn dispatch(
        &self,
        ev: &SessionEvent,
        ctx_for: &(dyn Fn(&CapabilityGrant) -> PluginCtx + '_),
    ) {
        let kind = ev.payload.kind();
        for r in &self.registered {
            if r.grant.allows_event(kind) {
                let ctx = ctx_for(&r.grant);
                r.plugin.on_event(ev, &ctx);
            }
        }
    }

    /// Spawn a task that subscribes to `bus` and invokes each plugin's
    /// `on_event` for the kinds its grant allows. Slow subscribers lose
    /// intermediate events (broadcast semantics), which never corrupts the log.
    pub fn start_dispatcher(
        self: Arc<Self>,
        bus: EventBus,
        credentials: Option<Arc<dyn CredentialStore>>,
        scope: ScopeId,
    ) -> JoinHandle<()> {
        let mut rx = bus.subscribe();
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        let kind = payload_kind(&ev.payload);
                        for r in self.registered.iter() {
                            if r.grant.allows_event(kind) {
                                let ctx = PluginCtx::new(
                                    r.grant.clone(),
                                    credentials.clone(),
                                    scope.clone(),
                                );
                                r.plugin.on_event(&ev, &ctx);
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    // Lagged: skip missed events, keep consuming (§5.1 best-effort).
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                }
            }
        })
    }
}

fn payload_kind(payload: &EventPayload) -> &'static str {
    payload.kind()
}

/// Register a static plugin at program start.
///
/// The plugin type must implement [`Plugin`] and [`Default`]. Place the macro at
/// module scope; each expansion self-registers a factory via `#[ctor]`, and the
/// [`PluginHost`] can later pull them with [`static_plugin::take_registered`].
///
/// ```ignore
/// struct EchoPlugin;
/// impl Plugin for EchoPlugin { /* ... */ }
/// register_plugin!(EchoPlugin);
/// ```
#[macro_export]
macro_rules! register_plugin {
    ($ty:ty) => {
        const _: () = {
            #[$crate::__ctor(unsafe)]
            fn __harness_register_plugin() {
                $crate::static_plugin::register_factory(|| {
                    ::std::sync::Arc::new(<$ty as ::std::default::Default>::default())
                        as ::std::sync::Arc<dyn $crate::Plugin>
                });
            }
        };
    };
    ($ty:ty, $factory:expr) => {
        const _: () = {
            #[$crate::__ctor(unsafe)]
            fn __harness_register_plugin() {
                $crate::static_plugin::register_factory($factory);
            }
        };
    };
}
