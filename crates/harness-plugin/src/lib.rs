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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use harness_core::config::CapabilityDecl;
use harness_core::event::{EventPayload, SessionEvent};
use harness_core::event_bus::EventBus;
use harness_core::ids::{PluginId, ScopeId};
use harness_security::{CredentialStore, SecretBytes};
use harness_tools::{Tool, ToolName, ToolRegistry};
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

/// A registered plugin paired with its validated grant, plus the record of what
/// `install_tools` put into the live registry so it can be withdrawn later.
struct Registered {
    plugin: Arc<dyn Plugin>,
    grant: Arc<CapabilityGrant>,
    /// Revocation handles for the tools this plugin currently has installed. A
    /// uninstall/replace flips each one so any outstanding holder refuses (§30 M7 A2).
    revocations: Vec<Arc<AtomicBool>>,
    /// Names of those installed tools, to withdraw them from the registry.
    tool_names: Vec<String>,
}

/// What a [`PluginHost::replace`] changed, handed back so the hosting layer can
/// record the two §17.2 events (`plugin/unloaded@1` for `removed`, then
/// `plugin/loaded@1` for `added`) with the session and seq it owns. The host
/// itself keeps no durable log — the registry swap and the revocation flags are
/// its whole effect.
pub struct ReplaceReport {
    /// Grant minted for the incoming plugin.
    pub grant: Arc<CapabilityGrant>,
    /// Tools the outgoing plugin had installed, now withdrawn.
    pub removed: Vec<String>,
    /// Tools the incoming plugin installed, in place of the old ones.
    pub added: Vec<String>,
    /// The incoming manifest's declared version.
    pub version: Option<String>,
}

/// The plugin host: registration table + fan-out wiring.
///
/// The table sits behind a `std::sync::RwLock` so a host can register, install,
/// replace and uninstall plugins at runtime (§30, M7 A2). Every public method
/// borrows `&self` — a `PluginHost` can live inside an `Arc` and still be edited.
pub struct PluginHost {
    registered: RwLock<Vec<Registered>>,
}

impl Default for PluginHost {
    fn default() -> Self {
        Self {
            registered: RwLock::new(Vec::new()),
        }
    }
}

impl PluginHost {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validate `plugin`'s report against its manifest and, on success, record
    /// it with the minted grant. A report exceeding the declaration is rejected
    /// and the plugin is not registered.
    pub fn register(&self, plugin: Arc<dyn Plugin>) -> Result<Arc<CapabilityGrant>> {
        let manifest = plugin.manifest();
        let grant = Arc::new(validate(
            manifest.id,
            &manifest.capabilities,
            &plugin.reported_capabilities(),
        )?);
        self.registered
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(Registered {
                plugin,
                grant: grant.clone(),
                revocations: Vec::new(),
                tool_names: Vec::new(),
            });
        Ok(grant)
    }

    /// Install one plugin's tools, wrapping each in a [`GrantedTool`] whose
    /// revocation handle is recorded under the matching registration. A tool the
    /// plugin did not declare is a hard error, and the already-installed tools of
    /// this plugin stay revoked-and-removed so a failed install leaves no partial
    /// grant-backed surface.
    fn install_for(
        &self,
        plugin: &Arc<dyn Plugin>,
        grant: &Arc<CapabilityGrant>,
        registry: &mut ToolRegistry,
    ) -> Result<usize> {
        let mut handles: Vec<Arc<AtomicBool>> = Vec::new();
        let mut names: Vec<String> = Vec::new();
        for tool in plugin.tools() {
            let name = tool.schema().name.to_string();
            if !grant.allows_tool(&name) {
                // Undo what this call already registered, then report the denial.
                for h in &handles {
                    h.store(true, Ordering::SeqCst);
                }
                for n in &names {
                    registry.remove(&ToolName::new(n.clone()));
                }
                return Err(PluginError::ToolDenied(name));
            }
            let granted = GrantedTool::new(tool, grant.clone());
            handles.push(granted.revocation());
            names.push(name);
            registry
                .register(Arc::new(granted))
                .map_err(|e| PluginError::Other(e.to_string()))?;
        }
        let count = names.len();
        let mut reg = self.registered.write().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = reg.iter_mut().rev().find(|r| Arc::ptr_eq(&r.grant, grant)) {
            r.revocations.extend(handles);
            r.tool_names.extend(names);
        }
        Ok(count)
    }

    /// Install every registered plugin's tools into `registry`, each wrapped in a
    /// [`GrantedTool`] so the grant is re-checked per call and the handle can be
    /// revoked by a later [`uninstall`](Self::uninstall) /
    /// [`replace`](Self::replace).
    pub fn install_tools(&self, registry: &mut ToolRegistry) -> Result<usize> {
        // Snapshot the (plugin, grant) pairs under a short read lock so the write
        // lock `install_for` takes below cannot deadlock against it.
        let pairs: Vec<(Arc<dyn Plugin>, Arc<CapabilityGrant>)> = self
            .registered
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|r| (r.plugin.clone(), r.grant.clone()))
            .collect();
        let mut installed = 0usize;
        for (plugin, grant) in &pairs {
            installed += self.install_for(plugin, grant, registry)?;
        }
        Ok(installed)
    }

    /// Withdraw `plugin_id`'s tools: flip its revocation handles so any live
    /// holder refuses, remove its entries from `registry`, and drop the
    /// registration. Returns the tool names removed. A tool a caller captured
    /// before the removal still runs only to return
    /// [`ToolError::PluginUnavailable`](harness_tools::ToolError::PluginUnavailable)
    /// — the log's history is untouched (§17.1 append-only).
    pub fn uninstall(
        &self,
        plugin_id: PluginId,
        registry: &mut ToolRegistry,
    ) -> Result<Vec<String>> {
        let removed = {
            let mut reg = self.registered.write().unwrap_or_else(|e| e.into_inner());
            reg.iter()
                .position(|r| r.grant.plugin_id == plugin_id)
                .map(|i| reg.remove(i))
        };
        let r = removed.ok_or_else(|| PluginError::NotFound(plugin_id.to_string()))?;
        for h in &r.revocations {
            h.store(true, Ordering::SeqCst);
        }
        for n in &r.tool_names {
            registry.remove(&ToolName::new(n.clone()));
        }
        Ok(r.tool_names)
    }

    /// Swap `plugin_id`'s implementation for `plugin` at runtime (§30 hot-replace).
    ///
    /// The outgoing plugin's tools are revoked and removed first; the incoming
    /// plugin's are then installed under a freshly validated grant. A tool that
    /// keeps the same name is therefore live again immediately, while any handle
    /// to the *old* tool reads as withdrawn. `plugin`'s manifest id must equal
    /// `plugin_id`.
    pub fn replace(
        &self,
        plugin_id: PluginId,
        plugin: Arc<dyn Plugin>,
        registry: &mut ToolRegistry,
    ) -> Result<ReplaceReport> {
        let manifest = plugin.manifest();
        if manifest.id != plugin_id {
            return Err(PluginError::Other(format!(
                "replace: incoming plugin id {} does not match the id being replaced ({plugin_id})",
                manifest.id
            )));
        }
        let grant = Arc::new(validate(
            manifest.id,
            &manifest.capabilities,
            &plugin.reported_capabilities(),
        )?);
        // Withdraw the old tools (tolerating a plugin registered but never installed).
        let removed = match self.uninstall(plugin_id, registry) {
            Ok(names) => names,
            Err(PluginError::NotFound(_)) => Vec::new(),
            Err(e) => return Err(e),
        };
        self.registered
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(Registered {
                plugin: plugin.clone(),
                grant: grant.clone(),
                revocations: Vec::new(),
                tool_names: Vec::new(),
            });
        self.install_for(&plugin, &grant, registry)?;
        let added = self
            .registered
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .rev()
            .find(|r| Arc::ptr_eq(&r.grant, &grant))
            .map(|r| r.tool_names.clone())
            .unwrap_or_default();
        Ok(ReplaceReport {
            grant,
            removed,
            added,
            version: Some(manifest.version.clone()),
        })
    }

    pub fn len(&self) -> usize {
        self.registered
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Ids of every registered plugin, in registration order.
    pub fn plugin_ids(&self) -> Vec<PluginId> {
        self.registered
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|r| r.grant.plugin_id)
            .collect()
    }

    /// Dispatch a single event to every plugin whose grant subscribes to its
    /// kind. Public so a host (or tests) can drive fan-out without a live bus.
    pub fn dispatch(
        &self,
        ev: &SessionEvent,
        ctx_for: &(dyn Fn(&CapabilityGrant) -> PluginCtx + '_),
    ) {
        let kind = ev.payload.kind();
        let pairs: Vec<(Arc<dyn Plugin>, Arc<CapabilityGrant>)> = self
            .registered
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|r| (r.plugin.clone(), r.grant.clone()))
            .collect();
        for (plugin, grant) in &pairs {
            if grant.allows_event(kind) {
                let ctx = ctx_for(grant);
                plugin.on_event(ev, &ctx);
            }
        }
    }

    /// Spawn a task that subscribes to `bus` and invokes each plugin's
    /// `on_event` for the kinds its grant allows. Slow subscribers lose
    /// intermediate events (broadcast semantics), which never corrupts the log.
    ///
    /// The registration table is re-read on every event, so a plugin installed or
    /// uninstalled after the dispatcher starts is picked up without restarting it.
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
                        let pairs: Vec<(Arc<dyn Plugin>, Arc<CapabilityGrant>)> = self
                            .registered
                            .read()
                            .unwrap_or_else(|e| e.into_inner())
                            .iter()
                            .map(|r| (r.plugin.clone(), r.grant.clone()))
                            .collect();
                        for (plugin, grant) in pairs {
                            if grant.allows_event(kind) {
                                let ctx = PluginCtx::new(grant, credentials.clone(), scope.clone());
                                plugin.on_event(&ev, &ctx);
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
