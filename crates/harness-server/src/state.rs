//! Shared server state handed to every request handler (§5.3).
//!
//! One [`ServerState`] is built at startup and cloned into each connection
//! task. Everything in it is `Arc`-shared so a WebSocket message loop can
//! reach the runtime without locks beyond what the runtime already uses.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use harness_core::audit::{AuditReader, AuditSink, NullAuditSink};
use harness_core::checkpoint::{CheckpointStore, CheckpointWatch};
use harness_core::config::HarnessConfig;
use harness_core::event_bus::EventBus;
use harness_core::gate::GateRunner;
use harness_core::ids::{AgentId, ScopeId, SessionId};
use harness_core::loop_engine::AgentLoop;
use harness_core::replay::ReplayRunner;
use harness_core::session::manager::SessionManager;
use harness_core::skill::{SharedSkillRegistry, SkillStore};
use harness_core::Session;
use harness_orchestration::Orchestrator;
use harness_security::ApprovalEngine;
use harness_telemetry::metrics::Metrics;
use harness_tools::{RegistryInvoker, SharedRegistry};

pub struct ServerState {
    pub config: Arc<HarnessConfig>,
    pub manager: Arc<SessionManager>,
    /// The manager's fan-out bus, kept here so `event/subscribe` handlers
    /// clone a receiver without walking back through the manager.
    pub bus: Arc<EventBus>,
    pub engine: Arc<AgentLoop>,
    /// §34: what continues a forked branch. The builder binds it to [`Self::engine`], so the
    /// trunk and its replay branches are produced by one runtime with one tool pipeline —
    /// which is the only reason a `replay/diff` is a comparison rather than two unrelated
    /// traces. A host injects a scripted runner to make the branch deterministic.
    pub replays: Arc<dyn ReplayRunner>,
    pub registry: SharedRegistry,
    /// The tool pipeline owner, so `tools/call` can drive it directly without
    /// going through the agent loop's step logic (§24 `tools/call`).
    pub invoker: Arc<RegistryInvoker>,
    /// §33: what actually executes a gate command. The server binds it to
    /// `harness_tools::ShellGateRunner` over the *same* sandbox the tool pipeline runs
    /// in, so `gate/run` cannot reach outside the box `bash` is confined to. A host
    /// with no runner gets one that refuses loudly rather than reporting a pass.
    pub gates: Arc<dyn GateRunner>,
    /// Approval gate. `approval/respond` resolves its pending map; the tool
    /// pipeline blocks on the same map during a turn.
    pub approval: Arc<ApprovalEngine>,
    /// `None` disables auth (local dev). Otherwise every connection must
    /// present this token in its first frame (§24.3, M3 token-only).
    pub token: Option<String>,
    /// `[auth].default_scope`, validated once at build (§27). Scope-less
    /// connections — the legacy handshake, and any token whose claims carry
    /// neither `scope` nor a usable `sub` — land here, so it is resolved at
    /// startup rather than being re-trusted per connection (§16).
    pub default_scope: ScopeId,
    /// §14.3: the armed anchors, durable so a restart can re-arm them (§15.2
    /// step 5). Shares the event backend's pool when that backend has a registry.
    pub checkpoints: Arc<dyn CheckpointStore>,
    /// Per-session in-process half of §22.1: the running turn consults its watch
    /// before every append, and `checkpoint/release` wakes it through the same
    /// handle. Created on first use, so a session that never sets a checkpoint pays
    /// nothing — and every connection to one session shares the watch that is
    /// parking the turn, which is what makes 1011 observable.
    pub watches: Mutex<HashMap<SessionId, Arc<CheckpointWatch>>>,
    /// §14 / §24.1: the live intent (§14.1) and task (§14.2) projections, one per
    /// session. The durable record is the event stream the `Orchestrator` appends
    /// (`intent/version@1`, `task/state@1`); this map only keeps the in-process read
    /// table the `intent/*` / `task/*` RPCs answer from alive across requests. Built
    /// on first use, so a session that never names an intent pays nothing.
    pub orchestrators: Mutex<HashMap<SessionId, Arc<Orchestrator>>>,
    /// §18: where the audit rows go. A [`NullAuditSink`] when
    /// `[telemetry].audit_enabled = false` or the backend keeps no audit table,
    /// so the handlers stay unconditional and the decision lives in one place.
    pub audit: Arc<dyn AuditSink>,
    /// §18 / M7 C1: the read half of the audit chain, reached by `audit/list` /
    /// `audit/verify`. `None` when the backend keeps no durable audit table (a
    /// memory store) or audit is off, so those RPCs answer `available: false`
    /// rather than inventing a chain.
    pub audit_reader: Option<Arc<dyn AuditReader>>,
    /// §18: the host-side metrics. Bound to the pipeline this server built, not to
    /// whatever happens to be installed globally.
    pub metrics: Metrics,
    /// The provider behind [`Self::metrics`], kept alive for the state's lifetime.
    /// `None` only when the config could not build one.
    pub telemetry: Option<Arc<harness_telemetry::TelemetryPipeline>>,
    /// §11 / §24.1 (M7 A5): the self-update state machine the `update/*` RPCs drive.
    /// `None` when the persistence backend keeps no manifest queue
    /// (`SessionPersistence::update_store()` is `None`), so those handlers answer
    /// 1013 rather than fabricating a store. Building it never opens a socket — the
    /// fetcher only connects when `[update].enabled` and a `check`/`apply` runs.
    pub updater: Option<Arc<harness_update::Updater>>,
    /// §11 / §24.1 (M7 B4): the live skill registry the agent loop injects from and
    /// the `skill/*` RPCs read and mutate. Built at startup from the filesystem scan
    /// (`[skills]`) plus the plugin-shipped rows re-seeded from [`Self::skill_store`],
    /// so a restart reproduces the previous set. Shared with the loop (`with_skills`).
    pub skills: SharedSkillRegistry,
    /// §11 / §24.1 (M7 B4): the durable plugin-skill queue `skill/install` seeds from
    /// and `skill/toggle` persists through. `None` when the backend keeps no `skills`
    /// table, in which case `install` reports it cannot reach a store rather than
    /// fabricating one.
    pub skill_store: Option<Arc<dyn SkillStore>>,
    /// §P0-2: soft drain flag. Set when a shutdown signal arrives; `/readyz` then
    /// answers 503 and `session/send` refuses, so an orchestrator stops routing new
    /// work here while turns already running get their grace window to finish.
    pub draining: AtomicBool,
    /// Turns currently executing in this process. The drain waits for this to reach
    /// zero (bounded by `[server].shutdown_grace_secs`) before closing sockets.
    pub active_turns: Arc<AtomicUsize>,
    /// Hard-close notifier, fired once the drain window ends (or immediately when the
    /// grace is 0). The WS connection loops select on it to tear down, and `bind`'
    /// `axum::serve` uses it as the graceful-shutdown signal so the accept loop stops
    /// taking new connections too.
    pub shutdown: watch::Sender<bool>,
}

impl ServerState {
    pub fn token_required(&self) -> bool {
        self.token.is_some()
    }

    /// A state whose observability surfaces are inert, for tests and embedders
    /// that build a [`ServerState`] without [`crate::ServerBuilder`].
    pub fn audit_stub() -> Arc<dyn AuditSink> {
        Arc::new(NullAuditSink)
    }

    /// The watch a turn of `session` runs under, creating it if needed.
    pub fn watch(&self, session: SessionId) -> Arc<CheckpointWatch> {
        let mut map = self.watches.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(session)
                .or_insert_with(|| Arc::new(CheckpointWatch::new())),
        )
    }

    /// §14.1 / §14.2: the intent/task store for `session`, creating it on first use.
    /// The caller has already resolved and scope-checked the session handle, so the
    /// orchestrator inherits that tenant — a foreign caller never reaches this map
    /// with someone else's session (§16). The `team_id` is a fresh handle because the
    /// intent/task group reads only the two stores, never the team roster (§14.3).
    pub fn orchestrator(&self, session: Arc<Session>) -> Arc<Orchestrator> {
        let id = session.id();
        let scope = session.scope();
        let mut map = self.orchestrators.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(id)
                .or_insert_with(|| Arc::new(Orchestrator::new(session, AgentId::new(), scope))),
        )
    }

    /// §P0-2: whether a drain has begun. Read by `session/send` (to refuse) and
    /// `/readyz` (to report 503).
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// §P0-2: begin the soft drain — refuse new turns and go not-ready — without
    /// yet closing sockets, so in-flight work keeps its connection.
    pub fn start_draining(&self) {
        self.draining.store(true, Ordering::Release);
    }

    /// §P0-2: end the drain and wind everything down. Marks draining (idempotent) and
    /// signals the accept loop and every WS connection to close. Called once the
    /// grace window has elapsed or the process is stopping with no drain.
    pub fn close_connections(&self) {
        self.start_draining();
        let _ = self.shutdown.send(true);
    }

    /// §P0-2: readiness for `/readyz` — not draining and the store answers its ping.
    /// A wedged pool therefore drops this instance out of rotation instead of
    /// accepting a turn it cannot persist.
    pub async fn ready(&self) -> bool {
        !self.is_draining() && self.manager.store().ping().await.is_ok()
    }

    /// How many turns are in flight right now; the drain polls this to quiescence.
    pub fn active_turn_count(&self) -> usize {
        self.active_turns.load(Ordering::Acquire)
    }

    /// §P0-2: take a guard counting one in-flight turn. The spawned turn moves it in;
    /// dropping it (normal end, early return or panic) releases the count, which is
    /// what lets the drain observe quiescence rather than guessing on a timer alone.
    pub fn turn_guard(&self) -> TurnGuard {
        self.active_turns.fetch_add(1, Ordering::AcqRel);
        TurnGuard(self.active_turns.clone())
    }
}

/// §P0-2: RAII decrement for [`ServerState::active_turns`].
pub struct TurnGuard(Arc<AtomicUsize>);

impl Drop for TurnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
