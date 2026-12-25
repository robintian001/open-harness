//! wasmtime component host (§30, M4 PR-3), compiled only behind the `wasm`
//! feature so the default build never links the runtime.
//!
//! A [`WasmPlugin`] compiles a `.wasm` component against the `harness:plugin`
//! world, instantiates it in a resource-limited [`Store`] (memory cap via
//! [`StoreLimitsBuilder`], CPU cap via epoch interruption), and drives its
//! lifecycle: read `manifest`, run `setup` (during which the guest's
//! `register-tool` / `subscribe` calls are checked against the plugin's
//! [`CapabilityGrant`] — anything undeclared is refused at the boundary), then
//! expose each granted tool as an [`harness_tools::Tool`] whose `run` calls the
//! guest's `run-tool`, isolating any trap into an execution error.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use harness_core::ids::ScopeId;
use harness_security::{secret_mask, CredentialStore};
use harness_tools::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};
use serde_json::Value as JsonValue;
use wasmtime::component::{Component, HasSelf, Linker};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder};

use crate::capability::CapabilityGrant;
use crate::error::{PluginError, Result};

// Generate the host bindings for the `harness-plugin` world from the WIT file.
// This runs at compile time and needs no wasm toolchain.
mod bindings {
    wasmtime::component::bindgen!({
        path: "wit/harness-plugin.wit",
        world: "harness-plugin",
    });
}

use bindings::harness::plugin::host::Host as HostImports;
use bindings::HarnessPlugin;

/// A tool declaration captured from the guest during `setup`.
#[derive(Debug, Clone)]
pub struct DeclaredTool {
    pub name: String,
    pub description: String,
    pub parameters_json: String,
    pub dangerous: bool,
    pub network: bool,
}

/// An event the guest published through `host.emit-event` (recorded so the host
/// layer / tests can observe it; live bus fan-out of arbitrary plugin events is
/// wired by the caller via [`WasmPlugin::take_emitted`]).
#[derive(Debug, Clone)]
pub struct EmittedEvent {
    pub kind: String,
    pub payload_json: String,
}

/// Host state threaded through the component. The generated imports receive
/// `&mut self`, so we accumulate registration calls directly here.
pub struct PluginState {
    grant: Arc<CapabilityGrant>,
    credentials: Option<Arc<dyn CredentialStore>>,
    /// Captured runtime handle so a guest `read-credential` (sync import) can
    /// drive the async [`CredentialStore`] from a blocking thread.
    handle: Option<tokio::runtime::Handle>,
    #[allow(dead_code)]
    scope: ScopeId,
    limits: StoreLimits,
    tools: Vec<DeclaredTool>,
    subscriptions: Vec<String>,
    emitted: Vec<EmittedEvent>,
}

impl PluginState {
    fn new(
        grant: Arc<CapabilityGrant>,
        credentials: Option<Arc<dyn CredentialStore>>,
        scope: ScopeId,
        limits: StoreLimits,
    ) -> Self {
        Self {
            grant,
            credentials,
            handle: tokio::runtime::Handle::try_current().ok(),
            scope,
            limits,
            tools: Vec::new(),
            subscriptions: Vec::new(),
            emitted: Vec::new(),
        }
    }
}

impl HostImports for PluginState {
    fn read_credential(
        &mut self,
        scope: String,
        key: String,
    ) -> std::result::Result<Option<Vec<u8>>, String> {
        // Grant check happens before the store is ever touched (§13 red line).
        if !self.grant.allows_scope(&scope) {
            return Err("denied".into());
        }
        let store = match self.credentials.as_ref() {
            Some(s) => s.clone(),
            None => return Ok(None),
        };
        // The guest names this string, so it is untrusted input: a tenant path
        // that cannot parse must not reach the store as a partition key (§27).
        let scope_id = ScopeId::parse(&scope).map_err(|_| "invalid scope".to_string())?;
        let handle = self
            .handle
            .clone()
            .ok_or_else(|| "no tokio runtime to read credentials".to_string())?;
        // We are on a blocking thread (spawn_blocking / block_in_place); driving
        // the async store through the captured handle is safe there.
        let val = handle
            .block_on(store.get(&scope_id, &key))
            .map_err(|e| e.to_string())?;
        Ok(val.map(|s| s.expose().to_vec()))
    }

    fn emit_event(
        &mut self,
        kind: String,
        payload_json: String,
    ) -> std::result::Result<(), String> {
        // Kind gate first: a plugin cannot publish an event it did not declare.
        if !self.grant.allows_event(&kind) {
            return Err("denied".into());
        }
        self.emitted.push(EmittedEvent { kind, payload_json });
        Ok(())
    }

    fn log(&mut self, level: String, message: String) {
        let masked = secret_mask(&message);
        match level.as_str() {
            "error" => tracing::error!(target: "plugin", "{masked}"),
            "warn" => tracing::warn!(target: "plugin", "{masked}"),
            "debug" => tracing::debug!(target: "plugin", "{masked}"),
            _ => tracing::info!(target: "plugin", "{masked}"),
        }
    }

    fn register_tool(
        &mut self,
        name: String,
        description: String,
        parameters_json: String,
        dangerous: bool,
        network: bool,
    ) -> std::result::Result<(), String> {
        // "undeclared means denied": a component cannot expose a tool the grant
        // does not cover, nor use network it was not granted.
        if !self.grant.allows_tool(&name) {
            return Err(format!("tool `{name}` not declared"));
        }
        if network && !self.grant.network() {
            return Err("network not granted".into());
        }
        self.tools.push(DeclaredTool {
            name,
            description,
            parameters_json,
            dangerous,
            network,
        });
        Ok(())
    }

    fn subscribe(&mut self, kind: String) -> std::result::Result<(), String> {
        if !self.grant.allows_event(&kind) {
            return Err(format!("event `{kind}` not declared"));
        }
        self.subscriptions.push(kind);
        Ok(())
    }
}

/// A loaded, instantiated wasm plugin whose store survives across tool calls.
///
/// The [`Store`] and [`HarnessPlugin`] are kept together behind one lock: every
/// guest call needs `&mut Store`, and the guest's synchronous imports (log /
/// emit / credential) run under that same lock, so a single mutex is both
/// correct and deadlock-free.
pub struct WasmPlugin {
    inner: Arc<Mutex<(Store<PluginState>, HarnessPlugin)>>,
}

/// Build an [`Engine`] with component-model + epoch interruption enabled.
fn make_engine() -> Result<Engine> {
    let mut cfg = Config::new();
    cfg.wasm_component_model(true);
    cfg.epoch_interruption(true);
    Engine::new(&cfg).map_err(|e| PluginError::Wasm(e.to_string()))
}

impl WasmPlugin {
    /// Compile + instantiate a component and run `manifest` then `setup`.
    pub fn load(
        bytes: &[u8],
        grant: Arc<CapabilityGrant>,
        credentials: Option<Arc<dyn CredentialStore>>,
        scope: ScopeId,
    ) -> Result<Self> {
        let max_cpu_ms = grant.max_cpu_ms();
        let engine = make_engine()?;
        let component =
            Component::new(&engine, bytes).map_err(|e| PluginError::Wasm(e.to_string()))?;

        let mut builder = StoreLimitsBuilder::new();
        if let Some(max) = grant.max_memory_bytes() {
            builder = builder.memory_size(max as usize);
        }
        let limits = builder.build();

        let state = PluginState::new(grant, credentials, scope, limits);
        let mut store = Store::new(&engine, state);
        store.limiter(|s| &mut s.limits);
        // CPU cap: a deadline of 1 plus a per-`ms` epoch ticker traps a runaway
        // guest; without a cap the store never yields a deadline.
        if let Some(ms) = max_cpu_ms {
            store.set_epoch_deadline(1);
            let ticker = engine.clone();
            std::thread::spawn(move || loop {
                std::thread::sleep(std::time::Duration::from_millis(ms.max(1)));
                ticker.increment_epoch();
            });
        } else {
            store.set_epoch_deadline(u64::MAX);
        }

        let mut linker: Linker<PluginState> = Linker::new(&engine);
        HarnessPlugin::add_to_linker::<PluginState, HasSelf<PluginState>>(&mut linker, |s| s)
            .map_err(|e| PluginError::Wasm(e.to_string()))?;

        let plugin = HarnessPlugin::instantiate(&mut store, &component, &linker)
            .map_err(|e| PluginError::Wasm(e.to_string()))?;

        let me = Self {
            inner: Arc::new(Mutex::new((store, plugin))),
        };

        // Drive the lifecycle: manifest (well-formedness) then setup (fills the
        // host-side tool / subscription tables through the imports).
        {
            let mut guard = me.inner.lock().unwrap();
            let (store, plugin) = &mut *guard;
            plugin
                .call_manifest(&mut *store)
                .map_err(|e| PluginError::Wasm(e.to_string()))?;
            plugin
                .call_setup(&mut *store)
                .map_err(|e| PluginError::Execution(e.to_string()))?;
        }
        Ok(me)
    }

    /// The tools the guest registered during `setup` (already grant-validated).
    pub fn declared_tools(&self) -> Vec<String> {
        let guard = self.inner.lock().unwrap();
        guard
            .0
            .data()
            .tools
            .iter()
            .map(|t| t.name.clone())
            .collect()
    }

    /// Full declarations (schema included) for wiring into a [`ToolRegistry`].
    pub fn tool_declarations(&self) -> Vec<DeclaredTool> {
        let guard = self.inner.lock().unwrap();
        guard.0.data().tools.clone()
    }

    /// The event kinds the guest subscribed to.
    pub fn subscriptions(&self) -> Vec<String> {
        let guard = self.inner.lock().unwrap();
        guard.0.data().subscriptions.clone()
    }

    /// Drain events the guest published via `emit-event` since the last call.
    pub fn take_emitted(&self) -> Vec<EmittedEvent> {
        let mut guard = self.inner.lock().unwrap();
        std::mem::take(&mut guard.0.data_mut().emitted)
    }

    /// Invoke the guest's `run-tool`, isolating a trap into a [`PluginError`]
    /// rather than letting it crash the surrounding loop (§30 error isolation).
    /// Public so a host (or a test) can drive a tool without a wrapper.
    pub fn call_tool(&self, name: &str, args_json: &str) -> Result<String> {
        let mut guard = self.inner.lock().unwrap();
        let (store, plugin) = &mut *guard;
        let out = plugin
            .call_run_tool(&mut *store, name, args_json)
            .map_err(|e| PluginError::Execution(e.to_string()))?;
        out.map_err(PluginError::Execution)
    }

    /// Deliver an event the guest subscribed to.
    pub fn deliver_event(&self, kind: &str, event_json: &str) -> Result<()> {
        let mut guard = self.inner.lock().unwrap();
        let (store, plugin) = &mut *guard;
        plugin
            .call_on_event(&mut *store, kind, event_json)
            .map_err(|e| PluginError::Execution(e.to_string()))?;
        Ok(())
    }

    /// Bridge: build a [`harness_tools::Tool`] for a granted declaration.
    pub fn tool(self: &Arc<Self>, declared: DeclaredTool) -> Arc<dyn Tool> {
        Arc::new(WasmTool {
            host: self.clone(),
            declared,
        })
    }

    /// Every declared tool, ready to install into a registry.
    pub fn tools(self: &Arc<Self>) -> Vec<Arc<dyn Tool>> {
        self.tool_declarations()
            .into_iter()
            .map(|d| self.tool(d))
            .collect()
    }
}

/// A plugin tool that runs by invoking the component's `run-tool` export.
struct WasmTool {
    host: Arc<WasmPlugin>,
    declared: DeclaredTool,
}

#[async_trait]
impl Tool for WasmTool {
    fn schema(&self) -> ToolSchema {
        let parameters: JsonValue = serde_json::from_str(&self.declared.parameters_json)
            .unwrap_or_else(|_| JsonValue::Object(Default::default()));
        ToolSchema {
            name: harness_tools::ToolName::new(self.declared.name.clone()),
            description: self.declared.description.clone(),
            parameters,
            dangerous: self.declared.dangerous,
            needs_sandbox: false,
            network: self.declared.network,
        }
    }

    async fn run(&self, _ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let name = self.declared.name.clone();
        let args_json = args.to_string();
        // Run the guest off the async executor: it blocks on the store lock and
        // may drive the async credential store, so it belongs on a blocking
        // thread, not the worker.
        let host = self.host.clone();
        let out = tokio::task::spawn_blocking(move || host.call_tool(&name, &args_json))
            .await
            .map_err(|e| ToolError::Other(format!("join error: {e}")))
            .and_then(|r| r.map_err(|e| ToolError::Other(e.to_string())))?;
        Ok(ToolOutput::text(out, false))
    }
}
