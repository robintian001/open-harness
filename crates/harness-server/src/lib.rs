//! `harness-server` — the cross-process L2 channel: JSON-RPC 2.0 over a
//! WebSocket (§24, M3).
//!
//! A single [`ServerState`] (built by [`ServerBuilder`]) wires the runtime —
//! [`SessionManager`], [`AgentLoop`], [`EventBus`], tool [`RegistryInvoker`]
//! and [`ApprovalEngine`] — behind an axum router that exposes one `/ws`
//! upgrade route. Each connection authenticates, then runs a request loop;
//! streaming methods push `session/event` / `session/delta` notifications back
//! over the same socket (§5.4).

pub mod auth;
pub mod handlers;
pub mod rpc;
pub mod state;
pub mod ws;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value as JsonValue};
use tokio::task::JoinHandle;

use harness_context::ContextWiring;
use harness_core::checkpoint::{CheckpointStatus, CheckpointStore, InMemoryCheckpointStore};
use harness_core::config::{ApprovalPolicy, HarnessConfig, LlmProviderKind, SecurityConfig};
use harness_core::error::{CoreError, Result};
use harness_core::event_bus::EventBus;
use harness_core::llm::LlmAdapter;
use harness_core::loop_engine::AgentLoop;
use harness_core::persist::{InMemoryPersistence, SessionPersistence};
use harness_core::session::manager::SessionManager;
use harness_persist::SqlitePersistence;
use harness_security::{ApprovalEngine, ApprovalRule};
use harness_tools::{registry_for, shared_registry, Pipeline, RegistryInvoker};

// M8-A: orchestration tool adapters. Registered after the loop is built so the
// coordinator can share the same engine handle the RPC layer serves — a
// sub-agent turn goes through the exact `AgentLoop`, tool pipeline, and event
// bus as a normal `session/send`, so its events replay identically.
use harness_orchestration::{
    subagent::SubAgentCoordinator, tools::register_orchestration_tools_with_orchestrator,
};
use tokio_util::sync::CancellationToken;

/// Build the server's approval engine from `[security]` plus the read-only tool
/// names derived from the live registry (`ToolRegistry::read_only_names`, which
/// reflects each tool's own `Tool::read_only` declaration — there is no hardcoded
/// tool-name list here). The config default policy is authoritative; when it is
/// `RequireConfirm` we seed `AutoAllow` rules for exactly those read-only tools so
/// a filesystem read no longer raises a confirmation card, while writes and command
/// execution stay gated. An explicit `AutoAllow`/`Deny` default is honored verbatim
/// (no rules injected), so operators keep full control.
fn build_approval_engine(security: &SecurityConfig, read_only_tools: &[String]) -> ApprovalEngine {
    let timeout = Duration::from_secs(security.approval_timeout_secs);
    let rules: Vec<ApprovalRule> = if security.approval == ApprovalPolicy::RequireConfirm {
        read_only_tools
            .iter()
            .map(|tool| ApprovalRule {
                tool_pattern: tool.clone(),
                policy: ApprovalPolicy::AutoAllow,
                timeout_secs: 0,
            })
            .collect()
    } else {
        Vec::new()
    };
    ApprovalEngine::new(rules, security.approval, timeout)
}

pub use state::ServerState;

/// Assemble a [`ServerState`] from a loaded configuration plus the few pieces a
/// caller must supply (an LLM adapter and a persistence backend). Everything
/// else — bus, sandbox, pipeline, approval gate — follows the config.
pub struct ServerBuilder {
    config: HarnessConfig,
    adapter: Option<Arc<dyn LlmAdapter>>,
    store: Option<Arc<dyn SessionPersistence>>,
    /// §14.3 registry. Left unset, the build reuses the event backend's own table
    /// (`SqlitePersistence`) and falls back to a process-local registry otherwise.
    checkpoint_store: Option<Arc<dyn CheckpointStore>>,
    /// §33: override what executes a gate command. Left unset, the build uses
    /// `ShellGateRunner` on the pipeline's own sandbox; a test injects a stub so the
    /// contract asserts on the adjudication rather than on this machine's toolchain.
    gate_runner: Option<Arc<dyn harness_core::gate::GateRunner>>,
    /// §34: override what continues a replay branch. Left unset, the build wraps the server's
    /// own [`AgentLoop`] (`handlers::replay::LoopReplayRunner`) so both sides of a fork come
    /// from one runtime; a test injects a scripted runner to fix the branch's steps.
    replay_runner: Option<Arc<dyn harness_core::replay::ReplayRunner>>,
    token: Option<String>,
}

impl ServerBuilder {
    pub fn new(config: HarnessConfig) -> Self {
        Self {
            config,
            adapter: None,
            store: None,
            checkpoint_store: None,
            gate_runner: None,
            replay_runner: None,
            token: None,
        }
    }

    pub fn adapter(mut self, adapter: Arc<dyn LlmAdapter>) -> Self {
        self.adapter = Some(adapter);
        self
    }

    pub fn store(mut self, store: Arc<dyn SessionPersistence>) -> Self {
        self.store = Some(store);
        self
    }

    /// Override where armed checkpoints live (§22.1). A backend that keeps no
    /// checkpoint table would otherwise lose them across a restart.
    pub fn checkpoint_store(mut self, store: Arc<dyn CheckpointStore>) -> Self {
        self.checkpoint_store = Some(store);
        self
    }

    pub fn token(mut self, token: Option<String>) -> Self {
        self.token = token;
        self
    }

    /// §33: bind the gate runner (see [`ServerBuilder::gate_runner`]).
    pub fn gate_runner(mut self, runner: Arc<dyn harness_core::gate::GateRunner>) -> Self {
        self.gate_runner = Some(runner);
        self
    }

    /// §34: bind the replay runner (see [`ServerBuilder::replay_runner`]).
    pub fn replay_runner(mut self, runner: Arc<dyn harness_core::replay::ReplayRunner>) -> Self {
        self.replay_runner = Some(runner);
        self
    }

    pub async fn build(self) -> Result<Arc<ServerState>> {
        let cfg = Arc::new(self.config);

        let store: Arc<dyn SessionPersistence> = match self.store {
            Some(s) => s,
            None => match harness_core::config::StorageBackend::parse(cfg.session.backend.as_str())
            {
                Some(harness_core::config::StorageBackend::Memory) => {
                    Arc::new(InMemoryPersistence::new())
                }
                _ => Arc::new(SqlitePersistence::open(&cfg.session.db_path).await?),
            },
        };

        // §14.3: prefer the registry that lives on the event backend's own pool, so an
        // anchor and the log it points at cannot disagree. A backend without one (the
        // in-memory store) gets a process-local registry — armed checkpoints then
        // survive the turn but not the restart, which is what its §15.2 says.
        let checkpoints: Arc<dyn CheckpointStore> = match self.checkpoint_store {
            Some(c) => c,
            None => store
                .checkpoint_store()
                .unwrap_or_else(|| Arc::new(InMemoryCheckpointStore::new())),
        };

        let adapter: Arc<dyn LlmAdapter> = match self.adapter {
            Some(a) => a,
            None => match cfg.llm.provider {
                LlmProviderKind::Mock => pick_mock_adapter(cfg.llm.mock_write),
                LlmProviderKind::OpenAi => harness_llm::build_adapter(&cfg.llm)
                    .map_err(|e| CoreError::Config(e.to_string()))?,
            },
        };

        // One shared bus so every hosted session fans out through a single point.
        let bus = Arc::new(EventBus::with_default_capacity());
        let wiring = Arc::new(ContextWiring::for_config(&cfg));
        // §27: `[auth].default_scope` is operator input (TOML / `--set` / env) and
        // every scope-less connection lands on it, so a malformed value fails the
        // build instead of silently creating a partition the tree rules rank
        // unpredictably.
        let default_scope = cfg
            .auth
            .parsed_default_scope()
            .map_err(|e| CoreError::Config(e.to_string()))?;
        // §18: assembled before the store moves into the manager.
        let obs = observability(&cfg, &store);
        let manager = Arc::new(
            SessionManager::with_bus(store.clone(), bus.clone())
                .with_compaction_resolver(wiring.resolver())
                // §16: a session a connection mints belongs to that connection's
                // tenant, not to `local/default`; the manager's default covers the
                // scope-less paths, and `[auth].scope_tree` decides whether a parent
                // tenant also sees its descendants (§27).
                .with_tenancy(default_scope.clone(), cfg.auth.scope_tree)
                // §32: `[attribution]` budgets reach every session this manager opens,
                // so the index limits are a server setting rather than a default each
                // embedder has to remember to apply.
                .with_attribution(cfg.attribution.clone())
                // §33: the same reasoning for `[gate]` — the levels advertised, the
                // commands each level runs and whether the bars intercept are server
                // settings, and `gate/run` on a session opened without them would
                // otherwise answer from `GateConfig::default()`.
                .with_gate(cfg.gate.clone()),
        );

        // Build the tool registry first so the approval engine can derive its
        // read-only exemptions from each tool's own `Tool::read_only` declaration
        // (§13) instead of a hardcoded name list. The gate mirrors the config default
        // policy (timeout maps to Deny inside the pipeline); under the RequireConfirm
        // default this auto-allows the filesystem readers to spare the UI an approval
        // card on every read, while writes and execution stay gated.
        let tool_defs = registry_for(&cfg);
        let approval = Arc::new(build_approval_engine(
            &cfg.security,
            &tool_defs.read_only_names(),
        ));

        let registry = shared_registry(tool_defs);
        let sandbox = harness_sandbox::build(&cfg.sandbox, cfg.workspace.clone()).await;
        // §33: the gate runner shares the pipeline's sandbox rather than building its
        // own, so a command `[sandbox]` will not allow for `bash` is refused for
        // `gate/run` too — "门禁 = CI 微化" only holds if the gate runs inside the same
        // box. Cloned before the sandbox moves into the pipeline below.
        let gates: Arc<dyn harness_core::gate::GateRunner> = match self.gate_runner {
            Some(r) => r,
            None => Arc::new(harness_tools::ShellGateRunner::new(
                Arc::clone(&sandbox),
                cfg.workspace.clone(),
            )),
        };
        let pipeline = Pipeline::new(cfg.workspace.clone())
            .with_sandbox_config(cfg.sandbox.clone())
            .with_capabilities(&cfg.tools)
            .with_retry(cfg.retry.clone())
            .with_sandbox(sandbox)
            .with_approval(approval.clone())
            .with_event_bus(bus.clone())
            // §23 stage 6: the pipeline computes the hunks; the loop turns them into
            // `file/change@1`. Off, tools report no changes and every attribution
            // read answers 1012 rather than guessing (§32).
            .with_attribution(cfg.attribution.enabled);
        let invoker = Arc::new(RegistryInvoker::with_pipeline(registry.clone(), pipeline));
        // Every appended event funnels through the bus, so one subscriber there is
        // the whole `harness.events.append_total` / tool / compaction accounting
        // (§18) — `harness-core` records nothing itself.
        if cfg.telemetry.enabled {
            spawn_metrics_pump(bus.clone(), obs.metrics.clone(), manager.clone());
        }

        // §11 / M7 B4: assemble the live skill registry. Filesystem skills are re-scanned
        // each start so the file on disk stays authoritative (never persisted); skills a
        // plugin shipped are re-seeded from the durable store so an install survives the
        // restart that would otherwise drop it. The one handle feeds both the loop's
        // injection stage below and the `skill/*` RPCs — a toggle is visible to the very
        // next turn. Discovery reads only the filesystem; it opens no socket (§11 zero-outbound).
        let skill_store = store.skill_store();
        let mut skill_registry = harness_core::skill::SkillRegistry::new();
        for skill in
            harness_core::skill::discover_with_config(&cfg.skills, &cfg.workspace, &default_scope)
                .skills
        {
            skill_registry.insert(skill);
        }
        if let Some(ss) = skill_store.as_ref() {
            match ss.list_all().await {
                Ok(rows) => {
                    for skill in rows {
                        skill_registry.insert(skill);
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "skill store unreadable; plugin skills skipped at build")
                }
            }
        }
        let skills = harness_core::skill::shared_skill_registry(skill_registry);

        let engine = Arc::new(
            wiring
                .apply_to(AgentLoop::new(
                    adapter,
                    invoker.clone() as Arc<dyn harness_core::loop_engine::ToolInvoker>,
                    &cfg.llm,
                ))
                .with_tool_concurrency(cfg.max_tool_concurrency())
                .with_retry(cfg.retry.clone())
                // §11 / M7 B3/B4: the loop injects the enabled skills into the system prompt
                // and tags a completed `SkillTool` call with `skill/invoked@1`. Same handle
                // the `skill/*` RPCs mutate, so a `skill/toggle` shows up on the next turn.
                .with_skills(skills.clone())
                // §18: `harness.token.*` is the one instrument whose numbers only
                // the loop has, so the server's own metrics handle is injected.
                .with_usage_sink(std::sync::Arc::new(obs.metrics.clone())),
        );

        // M8-A: the coordinator shares this server's engine + manager, so a
        // sub-agent turn lands on the same event bus and persistence path as
        // any other session. Registration itself is deferred below, once the
        // ServerState exists and we can hand the task tools a resolver for
        // the per-session `Orchestrator` map. Cancellation: Phase 1 uses a
        // process-lifetime token so a spawn is only aborted by the parent
        // session dropping; a follow-up threads the per-turn token from
        // `session/send` into the tool call.
        let coordinator = Arc::new(SubAgentCoordinator::new(
            manager.clone(),
            engine.clone(),
            cfg.orchestration.clone(),
        ));

        // §34: by default a branch continues through the very loop that serves trunk turns,
        // so a diff shows the instruction's effect and nothing else. A host that needs a
        // reproducible branch (a test, an offline replay) substitutes its own runner.
        let replays: Arc<dyn harness_core::replay::ReplayRunner> = match self.replay_runner {
            Some(r) => r,
            None => Arc::new(handlers::replay::LoopReplayRunner::new(engine.clone())),
        };

        // §11 / M7 A5: the self-update state machine, wired to the store's manifest
        // queue when the backend keeps one. Building it opens no socket — the fetcher
        // only connects once `[update].enabled` and a `check`/`apply` runs, so a stock
        // server with updates off is inert exactly like the CLI (§11 zero-outbound).
        let updater = store.update_store().map(|queue| {
            Arc::new(harness_update::Updater::new(
                cfg.update.clone(),
                queue,
                Arc::new(harness_update::HttpFetcher::new()),
            ))
        });

        let state = Arc::new(ServerState {
            config: cfg,
            manager,
            bus,
            engine,
            replays,
            registry,
            invoker,
            gates,
            approval,
            token: self.token,
            default_scope,
            checkpoints,
            watches: Mutex::new(HashMap::new()),
            orchestrators: Mutex::new(HashMap::new()),
            audit: obs.audit,
            audit_reader: obs.audit_reader,
            metrics: obs.metrics,
            telemetry: obs.pipeline,
            updater,
            skills,
            skill_store,
            // §P0-2: lifecycle state. Fresh instance is neither draining nor busy;
            // the shutdown watch starts `false` and `bind`'s graceful-shutdown
            // future resolves when it flips.
            draining: std::sync::atomic::AtomicBool::new(false),
            active_turns: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            shutdown: tokio::sync::watch::Sender::new(false),
        });

        // M8-A: register orchestration tools against the live state. The
        // task tools need a `Weak<ServerState>` so they can look up the
        // per-session `Orchestrator` (lazily, via `state.orchestrator`) on
        // each call without creating an ownership cycle back through the
        // registry that holds them.
        {
            let resolver: Arc<dyn harness_orchestration::SessionOrchestratorResolver> =
                Arc::new(ServerOrchestratorResolver(Arc::downgrade(&state)));
            let mut reg = state.registry.write().unwrap_or_else(|e| e.into_inner());
            register_orchestration_tools_with_orchestrator(
                &mut reg,
                coordinator,
                CancellationToken::new(),
                Some(resolver),
            );
        }

        Ok(warm_pending_checkpoints(state).await)
    }
}

/// M8-A: bridges an in-loop tool call to `ServerState::orchestrator`.
/// Holds a `Weak` so the registry the state owns can be torn down with the
/// state — a resolver that outlived the state would have no map to consult.
/// A tool call racing a shutdown sees `resolve()` fail with `CoreError::
/// Internal`, which the pipeline renders as an ordinary tool error the model
/// can retry on the next turn.
struct ServerOrchestratorResolver(std::sync::Weak<ServerState>);

#[async_trait::async_trait]
impl harness_orchestration::SessionOrchestratorResolver for ServerOrchestratorResolver {
    async fn resolve(
        &self,
        session_id: harness_core::ids::SessionId,
    ) -> harness_orchestration::Result<Arc<harness_orchestration::Orchestrator>> {
        let state = self.0.upgrade().ok_or_else(|| {
            harness_orchestration::OrchestrationError::Other("server state dropped".into())
        })?;
        let session = state.manager.get(session_id).await?.ok_or_else(|| {
            harness_orchestration::OrchestrationError::NotFound(format!("session {session_id}"))
        })?;
        Ok(state.orchestrator(session))
    }
}

/// §18: the host side of observability, assembled once per server.
///
/// The audit sink is the store's own chain when `[telemetry].audit_enabled` is on
/// and there is one to reach; otherwise a null sink, so the handlers never branch.
/// The metrics come from a pipeline bound to this server rather than the global
/// provider, which is what lets a test assert on the counters it caused — and the
/// pipeline itself has to stay alive, because dropping it would drop the meter
/// provider its instruments report into.
struct Observability {
    audit: Arc<dyn harness_core::audit::AuditSink>,
    audit_reader: Option<Arc<dyn harness_core::audit::AuditReader>>,
    metrics: harness_telemetry::metrics::Metrics,
    pipeline: Option<Arc<harness_telemetry::TelemetryPipeline>>,
}

fn observability(cfg: &HarnessConfig, store: &Arc<dyn SessionPersistence>) -> Observability {
    let audit: Arc<dyn harness_core::audit::AuditSink> = if cfg.telemetry.audit_enabled {
        store
            .audit_sink()
            .unwrap_or_else(|| Arc::new(harness_core::audit::NullAuditSink))
    } else {
        Arc::new(harness_core::audit::NullAuditSink)
    };
    // §18 / M7 C1: the read half is only offered when audit is on and the backend
    // actually keeps a durable chain; otherwise `None` and the RPCs report unavailable.
    let audit_reader = if cfg.telemetry.audit_enabled {
        store.audit_reader()
    } else {
        None
    };
    let pipeline = match harness_telemetry::TelemetryPipeline::from_config(cfg) {
        Ok(p) => Some(Arc::new(p)),
        Err(e) => {
            // A bad `[telemetry]` section must not stop the server from serving: the
            // pipeline is how data leaves the process, so falling back to an
            // in-process meter is the conservative answer.
            tracing::error!(error = %e, "telemetry pipeline disabled; using in-process meters");
            None
        }
    };
    // A pipeline only aggregates what it exports, so `enabled = true` with no
    // `otlp_endpoint` yields instruments that record into nothing. Falling back to
    // the process-wide provider keeps a host that installed a collector (a test with
    // an in-memory pipeline, an embedding product) measuring something real (§29).
    let metrics = match &pipeline {
        Some(p) if p.is_exporting() => p.metrics(),
        _ => harness_telemetry::metrics::Metrics::global(),
    };
    Observability {
        audit,
        audit_reader,
        metrics,
        pipeline,
    }
}

/// Drain the bus into the metric instruments until the bus closes with its
/// server. A lagged receiver skips ahead rather than stopping: losing counters is
/// acceptable, losing the request path is not (§18).
///
/// The same task samples the session cache, because `harness.sessions.active` is a
/// gauge of how many handles *this* process holds — a number no single RPC reply
/// tells the truth about (§18).
fn spawn_metrics_pump(
    bus: Arc<EventBus>,
    metrics: harness_telemetry::metrics::Metrics,
    manager: Arc<SessionManager>,
) {
    tokio::spawn(async move {
        let mut rx = bus.subscribe();
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            tokio::select! {
                got = rx.recv() => match got {
                    Ok(ev) => {
                        metrics.record_event(&ev);
                        metrics.set_sessions_active(manager.cached().await as u64);
                    }
                    // A slow pump must not stop: skip the backlog and keep counting.
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                },
                _ = tick.tick() => {
                    metrics.set_sessions_active(manager.cached().await as u64);
                }
            }
        }
    });
}

/// §15.2 step 5: hand every still-armed checkpoint back to the loop's watch before
/// the first request is served, so a restart resumes the gates a human had set.
///
/// An anchor whose event is gone — crash recovery truncated the tail behind the last
/// committed turn (§15.2 step 1) — can never be last in the log again, so it is
/// cleared rather than left to park some future turn forever.
async fn warm_pending_checkpoints(state: Arc<ServerState>) -> Arc<ServerState> {
    let armed = match state.checkpoints.list_armed(None).await {
        Ok(armed) => armed,
        Err(e) => {
            tracing::warn!(error = %e, "checkpoint prewarm skipped");
            return state;
        }
    };
    for cp in armed {
        let resolved = state
            .manager
            .store()
            .resolve_event(cp.session_id, cp.at_event_id)
            .await
            .ok()
            .flatten();
        if resolved.is_some() {
            state.watch(cp.session_id).arm(cp);
        } else {
            tracing::warn!(
                checkpoint = %cp.id,
                session = %cp.session_id,
                anchor = %cp.at_event_id,
                "checkpoint anchor is no longer in the log; clearing it (§15.2)"
            );
            if let Err(e) = state
                .checkpoints
                .set_checkpoint_status(cp.id, CheckpointStatus::Cleared)
                .await
            {
                tracing::warn!(error = %e, "could not clear a stale checkpoint");
            }
        }
    }
    state
}

/// The axum router: a single WebSocket upgrade endpoint, a JWT mint route, a
/// plain liveness route (`/health`, `/healthz`) a load balancer can probe without
/// speaking JSON-RPC, and a readiness route (`/readyz`) that drops the instance out
/// of rotation while draining or when the backing store is unreachable (§P0-2).
pub fn router(state: Arc<ServerState>) -> Router {
    Router::new()
        .route("/ws", get(ws::route))
        .route("/auth/token", post(issue_token_http))
        .route("/health", get(health_http))
        .route("/healthz", get(health_http))
        .route("/readyz", get(ready_http))
        .with_state(state)
}

async fn health_http() -> &'static str {
    "ok"
}

/// §P0-2: readiness probe. 200 while not draining and the store answers its ping;
/// 503 otherwise, so an orchestrator stops sending new work to a draining or
/// wedged instance rather than opening a turn that cannot persist.
async fn ready_http(State(state): State<Arc<ServerState>>) -> (StatusCode, &'static str) {
    if state.ready().await {
        (StatusCode::OK, "ok")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

/// Mint a signed access token (§24.3, M5). The request is guarded by the
/// operator's bootstrap secret (`--token` / `ServerState::token`) when one is
/// configured, so it is not an open token farm; the JWT itself is signed per
/// `[auth]`. Returns 503 when no signing key is available.
async fn issue_token_http(
    State(state): State<Arc<ServerState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<JsonValue>,
) -> (StatusCode, Json<JsonValue>) {
    if let Some(expected) = &state.token {
        let presented = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        if presented != Some(expected.as_str()) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "invalid bootstrap token"})),
            );
        }
    }
    let subject = body
        .get("subject")
        .and_then(|v| v.as_str())
        .unwrap_or_else(|| state.config.auth.default_scope.as_str());
    let scope = body.get("scope").and_then(|v| v.as_str());
    match auth::sign_token(&state.config.auth, subject, scope) {
        Ok((access_token, expires_in)) => (
            StatusCode::OK,
            Json(json!({
                "access_token": access_token,
                "token_type": "Bearer",
                "expires_in": expires_in,
            })),
        ),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error": e}))),
    }
}

/// Bind the router on `addr` and spawn the accept loop, returning the resolved
/// local address (useful with port 0 in tests) and the server task handle.
///
/// §P0-2: the accept loop runs under `with_graceful_shutdown` wired to the state's
/// shutdown watch, so `state.close_connections()` stops new connections and lets
/// in-flight request and WebSocket futures wind down before the task returns.
pub async fn bind(
    state: Arc<ServerState>,
    addr: SocketAddr,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local = listener.local_addr()?;
    let mut shutdown_rx = state.shutdown.subscribe();
    let handle = tokio::spawn(async move {
        let graceful = async move {
            // Resolves when close_connections() flips the watch to true.
            let _ = shutdown_rx.changed().await;
        };
        if let Err(e) = axum::serve(listener, router(state))
            .with_graceful_shutdown(graceful)
            .await
        {
            tracing::error!(error = %e, "harness-server stopped");
        }
    });
    Ok((local, handle))
}

/// §32 demo switch: assemble the mock adapter for `llm.provider = mock`. With
/// `mock_write` on, a turn goes through `fs.write` so the pipeline emits a real
/// `file/change@1` the UI can attribute; off (the default) keeps the read-only
/// mock that never touches the workspace, so the shipped behaviour is unchanged.
fn pick_mock_adapter(mock_write: bool) -> Arc<dyn LlmAdapter> {
    if mock_write {
        // A root-level path so the write needs no pre-existing parent dir: the
        // mock must actually land bytes for the pipeline to diff and emit
        // `file/change@1` (`fs.write` refuses a missing parent unless `mkdirp`).
        harness_llm::mock_fs_write(
            "attributed.md",
            "written by the harness mock\nsecond line\n",
        )
    } else {
        harness_llm::mock_fs_read("README.md", "(mock reply)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use harness_core::chat::ChatMessage;
    use harness_core::ids::ModelId;
    use harness_llm::{ChatChunk, ChatRequest};

    /// §13 product default: under `RequireConfirm` the read-only builtins run
    /// without an approval card (so the UI is not gated on every `fs.read`),
    /// while mutating/sandboxed tools still require confirmation and the pending
    /// count proves no approval was raised for the reads. The exemptions are derived
    /// from each tool's own `Tool::read_only`, not a hardcoded list.
    #[test]
    fn read_only_tools_skip_confirmation_but_writes_still_gate() {
        use harness_security::ApprovalDecision;
        let security = SecurityConfig {
            approval: ApprovalPolicy::RequireConfirm,
            approval_timeout_secs: 30,
            ..Default::default()
        };
        let registry = harness_tools::default_registry();
        let engine = build_approval_engine(&security, &registry.read_only_names());
        assert_eq!(engine.evaluate("fs.read").decision, ApprovalDecision::Allow);
        assert_eq!(engine.evaluate("fs.list").decision, ApprovalDecision::Allow);
        assert_eq!(engine.evaluate("fs.grep").decision, ApprovalDecision::Allow);
        assert!(
            engine.pending().is_empty(),
            "a read must not raise a pending approval"
        );
        assert!(matches!(
            engine.evaluate("fs.write").decision,
            ApprovalDecision::RequireConfirm(_)
        ));
        assert!(matches!(
            engine.evaluate("verify.run").decision,
            ApprovalDecision::RequireConfirm(_)
        ));
        assert_eq!(engine.pending().len(), 2, "the two mutating tools gated");
    }

    /// The read-only exemption surface is owned by the tools themselves: exactly the
    /// three filesystem readers declare `Tool::read_only`, and nothing that mutates
    /// (fs.write, verify.run) does. This is the single source of truth the server
    /// derives its `AutoAllow` rules from.
    #[test]
    fn only_the_filesystem_readers_declare_read_only() {
        let registry = harness_tools::default_registry();
        assert_eq!(
            registry.read_only_names(),
            vec![
                "fs.grep".to_string(),
                "fs.list".to_string(),
                "fs.read".to_string(),
            ],
            "read-only set must be fs.read/fs.list/fs.grep (sorted); writes/verify stay gated"
        );
    }

    /// The read-only auto-allow is seeded only for the `RequireConfirm` default;
    /// an explicit `Deny` policy stays authoritative and still denies reads.
    #[test]
    fn deny_default_is_honored_verbatim() {
        use harness_security::ApprovalDecision;
        let deny = SecurityConfig {
            approval: ApprovalPolicy::Deny,
            ..Default::default()
        };
        let read_only = vec!["fs.read".to_string()];
        assert_eq!(
            build_approval_engine(&deny, &read_only)
                .evaluate("fs.read")
                .decision,
            ApprovalDecision::Deny
        );
    }

    /// Drive the first turn of a freshly assembled mock adapter and return its chunks.
    async fn first_turn(adapter: &Arc<dyn LlmAdapter>) -> Vec<ChatChunk> {
        let req = ChatRequest::new(
            ModelId::new("mock"),
            vec![ChatMessage::user("hi")],
            Vec::new(),
        );
        adapter
            .chat_stream(req)
            .await
            .unwrap()
            .take(5)
            .map(|c| c.unwrap())
            .collect::<Vec<_>>()
            .await
    }

    /// §32: with `mock_write` on the assembled adapter's turn goes through `fs.write`.
    #[tokio::test]
    async fn mock_write_picks_the_write_scenario_adapter() {
        let chunks = first_turn(&pick_mock_adapter(true)).await;
        assert!(
            chunks
                .iter()
                .any(|c| matches!(c, ChatChunk::ToolCallStart { name, .. } if name == "fs.write")),
            "mock_write=true must assemble an adapter whose turn calls fs.write"
        );
    }

    /// The default (off) keeps the read-only scenario, so the shipped mock is unchanged.
    #[tokio::test]
    async fn mock_write_off_keeps_the_read_scenario_adapter() {
        let chunks = first_turn(&pick_mock_adapter(false)).await;
        assert!(
            chunks
                .iter()
                .any(|c| matches!(c, ChatChunk::ToolCallStart { name, .. } if name == "fs.read")),
            "the default mock must still assemble the read-only scenario"
        );
    }

    #[tokio::test]
    async fn builder_assembles_a_usable_state_with_in_memory_store() {
        let cfg = HarnessConfig::default();
        let state = ServerBuilder::new(cfg)
            .store(Arc::new(InMemoryPersistence::new()))
            .adapter(harness_llm::mock_fs_read("README.md", "hi"))
            .build()
            .await
            .unwrap();
        assert_eq!(
            state
                .registry
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            9
        ); // fs.read/write/list/grep + bash (default surface) + verify.run (§8.3) + agent.spawn + task.create/transit (M8-A)
        assert!(state.approval.pending().is_empty());
        // Router builds without a listener.
        let _ = router(state);
    }

    /// §P0-2: an in-memory, mock-adapter state for the lifecycle tests. The in-memory
    /// store answers `ping` with the trait default, so readiness tracks only the
    /// draining flag here — which is exactly what these tests drive.
    async fn lifecycle_state() -> Arc<ServerState> {
        ServerBuilder::new(HarnessConfig::default())
            .store(Arc::new(InMemoryPersistence::new()))
            .adapter(harness_llm::mock_fs_read("README.md", "hi"))
            .build()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn readyz_is_ok_then_503_once_draining() {
        let state = lifecycle_state().await;
        let (code, _) = ready_http(State(state.clone())).await;
        assert_eq!(code, StatusCode::OK, "a fresh, reachable instance is ready");
        // Soft drain flips readiness so a load balancer routes away (§P0-2).
        state.start_draining();
        let (code, _) = ready_http(State(state.clone())).await;
        assert_eq!(
            code,
            StatusCode::SERVICE_UNAVAILABLE,
            "a draining instance leaves rotation"
        );
    }

    #[tokio::test]
    async fn turn_guard_tracks_active_turns() {
        let state = lifecycle_state().await;
        assert_eq!(state.active_turn_count(), 0);
        let guard = state.turn_guard();
        assert_eq!(state.active_turn_count(), 1, "a held guard counts one turn");
        drop(guard);
        assert_eq!(
            state.active_turn_count(),
            0,
            "dropping the guard releases the count (RAII)"
        );
    }

    #[tokio::test]
    async fn send_refuses_while_draining() {
        let state = lifecycle_state().await;
        state.start_draining();
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let notifier = handlers::Notifier::new(tx);
        let res = handlers::session::send(
            &state,
            &state.default_scope,
            &notifier,
            json!({"session_id": "irrelevant", "text": "hi"}),
        )
        .await;
        let err = res.expect_err("a draining server refuses a new turn before any work");
        assert_eq!(err.code, harness_core::error::codes::BUSY);
    }
}
