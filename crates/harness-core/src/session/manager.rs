//! Session registry over a persistence backend (§5.4, §7-2 multi-session).
//!
//! M1 keyed sessions by directory files; M2 keys them by the backend, so
//! `list()` reports what SQLite knows rather than scanning for `*.jsonl`. The
//! map only holds *open* handles (their live event channels), which is why it
//! is behind a `tokio::sync::Mutex` and never held across a store call.
//!
//! From M6 the manager is also tenancy-aware (§16): a session keeps the scope it
//! was created under, the `*_in` entry points refuse to hand a handle to a
//! tenant that cannot reach it, and the persisted row — not the caller's ask —
//! is authoritative for that scope.

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{CoreError, Result};
use crate::event_bus::EventBus;
use crate::ids::{ScopeId, SessionId};
use crate::persist::{RecoveryReport, SessionMeta, SessionPersistence};
use crate::session::{CompactionResolver, Session};

pub struct SessionManager {
    store: Arc<dyn SessionPersistence>,
    compaction: Option<Arc<dyn CompactionResolver>>,
    /// Shared fan-out bus so a server can subscribe once and receive events
    /// from every session it hosts (§5.1, §16 broadcast partition).
    bus: Arc<EventBus>,
    /// Tenant the scope-less entry points (`open` / `create` / `get`) fall back
    /// to, wired from `[auth].default_scope` by a hosting server (§16).
    default_scope: ScopeId,
    /// `[auth].scope_tree`: whether an ancestor scope may reach its descendants
    /// (§27). Off keeps the M3/M5 exact-match rule.
    scope_tree: bool,
    /// §32 / §29 `[attribution]`: the budgets handed to every session opened here, so
    /// the lookup budget and the per-file cap are an operator decision rather than a
    /// compiled-in constant.
    attribution: crate::config::AttributionConfig,
    /// §33 / §29 `[gate]`: the commands, levels and enforcement flag every session opened
    /// here runs its verifications under.
    gate: crate::config::GateConfig,
    open: tokio::sync::Mutex<HashMap<SessionId, Arc<Session>>>,
}

impl SessionManager {
    pub fn new(store: Arc<dyn SessionPersistence>) -> Self {
        Self {
            store,
            compaction: None,
            bus: Arc::new(EventBus::with_default_capacity()),
            default_scope: ScopeId::default_local(),
            scope_tree: false,
            attribution: crate::config::AttributionConfig::default(),
            gate: crate::config::GateConfig::default(),
            open: tokio::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Build a manager over a caller-supplied [`EventBus`], letting several
    /// managers (or a server and its sessions) share one broadcast point.
    pub fn with_bus(store: Arc<dyn SessionPersistence>, bus: Arc<EventBus>) -> Self {
        Self {
            store,
            compaction: None,
            bus,
            default_scope: ScopeId::default_local(),
            scope_tree: false,
            attribution: crate::config::AttributionConfig::default(),
            gate: crate::config::GateConfig::default(),
            open: tokio::sync::Mutex::new(HashMap::new()),
        }
    }

    /// The shared event bus every session opened here publishes onto.
    pub fn event_bus(&self) -> &Arc<EventBus> {
        &self.bus
    }

    pub fn store(&self) -> &Arc<dyn SessionPersistence> {
        &self.store
    }

    /// Where sessions are persisted (CLI header / `session list`).
    pub fn location(&self) -> String {
        self.store.location()
    }

    /// Attach a spill-store resolver used to replay `compaction/apply@1`
    /// (§12). Applies to sessions opened afterwards.
    pub fn with_compaction_resolver(mut self, resolver: Arc<dyn CompactionResolver>) -> Self {
        self.compaction = Some(resolver);
        self
    }

    /// Set the manager's tenancy (§16): the scope new sessions default to, and
    /// whether ancestor scopes may reach descendant sessions (`[auth].scope_tree`,
    /// §27). Same builder style as [`SessionManager::with_compaction_resolver`].
    pub fn with_tenancy(mut self, default_scope: ScopeId, scope_tree: bool) -> Self {
        self.default_scope = default_scope;
        self.scope_tree = scope_tree;
        self
    }

    /// §32: give sessions opened here these attribution budgets. Like
    /// [`SessionManager::with_compaction_resolver`], it applies to sessions opened
    /// afterwards, which for a server means all of them.
    pub fn with_attribution(mut self, cfg: crate::config::AttributionConfig) -> Self {
        self.attribution = cfg;
        self
    }

    /// The attribution budgets this manager hands out (§32).
    pub fn attribution(&self) -> &crate::config::AttributionConfig {
        &self.attribution
    }

    /// §33: give sessions opened here these gate budgets. Applies to sessions opened
    /// afterwards, which for a server means all of them.
    pub fn with_gate(mut self, cfg: crate::config::GateConfig) -> Self {
        self.gate = cfg;
        self
    }

    /// The `[gate]` config this manager hands out (§33).
    pub fn gate(&self) -> &crate::config::GateConfig {
        &self.gate
    }

    /// Tenant used when a caller does not name one.
    pub fn default_scope(&self) -> &ScopeId {
        &self.default_scope
    }

    /// Whether scope-tree visibility is enabled (§27).
    pub fn scope_tree(&self) -> bool {
        self.scope_tree
    }

    /// Open an existing session or register a new one under the default tenant,
    /// reusing the in-process handle if it is already cached.
    pub async fn open(&self, id: SessionId) -> Result<Arc<Session>> {
        self.open_in(id, &self.default_scope.clone()).await
    }

    /// Mint a fresh session id and open it under the default tenant.
    pub async fn create(&self) -> Result<Arc<Session>> {
        self.create_in(&self.default_scope.clone()).await
    }

    /// Mint a fresh session owned by `scope` (§16 scoped-create).
    pub async fn create_in(&self, scope: &ScopeId) -> Result<Arc<Session>> {
        self.open_in(SessionId::new(), scope).await
    }

    /// Open `id` as seen by a connection holding `conn` (§16).
    ///
    /// A session's tenant is fixed when it is created, so the persisted row wins
    /// over the caller's ask: asking to open an existing `org/a` session as
    /// `org/b` must not silently relabel it. `Session::open*` calls the
    /// idempotent `ensure_session`, which would otherwise leave the handle's
    /// scope disagreeing with the row behind it. A cached handle is gated too —
    /// the cache is shared across tenants.
    pub async fn open_in(&self, id: SessionId, conn: &ScopeId) -> Result<Arc<Session>> {
        // Clone out of the map first: the lock must not span a store call.
        let cached = self.open.lock().await.get(&id).cloned();
        if let Some(existing) = cached {
            self.reachable(conn, &existing.scope())?;
            return Ok(existing);
        }

        let existing = self.store.meta(id).await?;
        let scope = match &existing {
            Some(meta) => {
                self.reachable(conn, &meta.scope)?;
                meta.scope.clone()
            }
            // Unknown id: it belongs to the tenant that asked for it.
            None => conn.clone(),
        };
        let reopening = existing.is_some();

        let mut session =
            Session::open_with_bus(self.store.clone(), id, scope, self.bus.clone()).await?;
        if let Some(resolver) = self.compaction.clone() {
            session = session.with_compaction_resolver(resolver);
        }
        // §32: the budgets are applied before anything is recorded, so the per-file cap
        // the operator asked for is the cap the first block already sits under.
        session = session.with_attribution_config(self.attribution.clone());
        // §33: same ordering rule — the config the operator asked for is the config the
        // first verification of this process runs under.
        session = session.with_gate_config(self.gate.clone());
        // §15.2 step 3: a session this process is reopening rather than creating gets
        // its attribution index back from the checkpoint watermark, so `attribution/lookup`
        // is answered from the live projection instead of re-reading the table per query.
        // Failing here is logged and ignored: the read path still falls back to the
        // persisted rows, so attribution can never make a session unopenable.
        if reopening && self.attribution.enabled {
            if let Err(e) = session.rebuild_attribution().await {
                tracing::warn!(
                    session = %id,
                    "attribution rebuild at open failed (§15.2 step 3): {e}"
                );
            }
        }
        // §33: a reopened session has to remember which bars were already cleared, or a
        // task that passed L1 before the restart could start again without one. Rows
        // first, then the log; a failure only costs the live shortcut, since
        // `gate/status` and `gate/list` still read the table directly.
        if reopening && self.gate.enabled {
            if let Err(e) = session.rebuild_gates().await {
                tracing::warn!(
                    session = %id,
                    "gate rebuild at open failed (§15.2 step 3): {e}"
                );
            }
        }
        let session = Arc::new(session);
        self.open.lock().await.insert(id, session.clone());
        Ok(session)
    }

    /// Cached handle if this process has the session open, otherwise `None`.
    pub async fn get(&self, id: SessionId) -> Result<Option<Arc<Session>>> {
        self.get_in(id, &self.default_scope.clone()).await
    }

    /// How many session handles this process holds open right now — the number
    /// behind §18's `harness.sessions.active`, which the host reads rather than
    /// infers from the requests it happened to serve.
    pub async fn cached(&self) -> usize {
        self.open.lock().await.len()
    }

    /// [`SessionManager::get`] scoped to one connection's tenant (§16). A session
    /// that exists under an unreachable tenant is an error rather than a miss, so
    /// the caller answers `SCOPE_DENIED` instead of pretending it is gone.
    pub async fn get_in(&self, id: SessionId, conn: &ScopeId) -> Result<Option<Arc<Session>>> {
        let cached = self.open.lock().await.get(&id).cloned();
        if let Some(existing) = cached {
            self.reachable(conn, &existing.scope())?;
            return Ok(Some(existing));
        }
        match self.store.meta(id).await? {
            Some(meta) => {
                self.reachable(conn, &meta.scope)?;
                Ok(Some(self.open_in(id, conn).await?))
            }
            None => Ok(None),
        }
    }

    /// Every session the backend knows about, oldest first.
    pub async fn list(&self) -> Result<Vec<SessionMeta>> {
        self.store.list_sessions().await
    }

    /// Sessions visible to `conn` under this manager's tenancy rule (§16).
    pub async fn list_in(&self, conn: &ScopeId) -> Result<Vec<SessionMeta>> {
        self.store
            .list_sessions_visible(conn, self.scope_tree)
            .await
    }

    /// §15.2 crash recovery, run once at startup.
    pub async fn recover(&self) -> Result<RecoveryReport> {
        let report = self.store.recover().await?;
        // Any handle cached before recovery may hold a stale projection.
        self.open.lock().await.clear();
        Ok(report)
    }

    /// Ask the turn running *in this process* for `id` to stop (§22 cancel
    /// edge). Only a cached handle can own an in-flight turn, so a session that
    /// was never opened here has nothing to cancel and reports `false`.
    /// Abandoned turns from a crash are a different job — see
    /// [`SessionManager::recover`].
    pub async fn cancel(&self, id: SessionId) -> Result<bool> {
        let handle = self.open.lock().await.get(&id).cloned();
        Ok(handle.is_some_and(|session| session.cancel()))
    }

    /// JSONL export of one session (§24 `session/export`), sealed with a
    /// `session/end-seed@1` frame (§17.2).
    ///
    /// Goes through a handle because the seal states the history the stream derives.
    /// A session this process cannot open — unknown id, foreign tenant — has no
    /// handle to ask, and falls back to the raw backend export, which is what the
    /// callers that already rejected such a session would have returned anyway.
    pub async fn export_jsonl(&self, id: SessionId) -> Result<Vec<u8>> {
        match self.get(id).await? {
            Some(session) => session.export_jsonl().await,
            None => self.store.export_jsonl(id).await,
        }
    }

    /// §16 gate: may `conn` reach a session held in `target`? Off-tree this is
    /// strict equality; with `[auth].scope_tree` an ancestor passes too (§27).
    fn reachable(&self, conn: &ScopeId, target: &ScopeId) -> Result<()> {
        if conn.can_access(target, self.scope_tree) {
            Ok(())
        } else {
            Err(CoreError::ScopeDenied(format!(
                "{conn} cannot reach a session in {target}"
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persist::InMemoryPersistence;

    fn manager() -> SessionManager {
        SessionManager::new(Arc::new(InMemoryPersistence::new()))
    }

    #[tokio::test]
    async fn open_caches_one_handle_per_session() {
        let mgr = manager();
        let id = SessionId::new();
        let a = mgr.open(id).await.unwrap();
        let b = mgr.open(id).await.unwrap();
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[tokio::test]
    async fn list_reports_persisted_sessions() {
        let mgr = manager();
        let id1 = mgr.create().await.unwrap();
        let id2 = mgr.create().await.unwrap();
        // A session only shows up once it has been registered with the store.
        let ids: Vec<SessionId> = mgr
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.session_id)
            .collect();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&id1.id()));
        assert!(ids.contains(&id2.id()));
    }

    #[tokio::test]
    async fn get_returns_none_for_unknown_session() {
        let mgr = manager();
        assert!(mgr.get(SessionId::new()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn recover_clears_cached_handles() {
        let mgr = manager();
        let id = mgr.create().await.unwrap().id();
        assert!(!mgr.open.lock().await.is_empty());
        let report = mgr.recover().await.unwrap();
        assert_eq!(report, RecoveryReport::default());
        assert!(mgr.open.lock().await.is_empty());
        // The session is still registered in the backend.
        assert!(mgr.get(id).await.unwrap().is_some());
    }

    // --- M6: scoped-create / tenancy (§16, §27) ---------------------------

    fn tenanted(store: Arc<dyn SessionPersistence>, scope: &str, tree: bool) -> SessionManager {
        SessionManager::new(store).with_tenancy(ScopeId::new(scope), tree)
    }

    /// `Arc<Session>` is not `Debug`, so `Result::unwrap_err` is unavailable on
    /// the scoped entry points; pull the error out by hand.
    fn expect_err<T>(r: Result<T>) -> CoreError {
        match r {
            Ok(_) => panic!("expected a scope denial"),
            Err(e) => e,
        }
    }

    #[tokio::test]
    async fn create_defaults_to_the_manager_tenant() {
        let mgr = tenanted(Arc::new(InMemoryPersistence::new()), "org/team-a", false);
        let session = mgr.create().await.unwrap();
        assert_eq!(session.scope(), ScopeId::new("org/team-a"));
        assert_eq!(
            mgr.list().await.unwrap()[0].scope,
            ScopeId::new("org/team-a")
        );
    }

    #[tokio::test]
    async fn create_in_lands_in_the_requested_tenant() {
        let mgr = manager();
        let session = mgr.create_in(&ScopeId::new("org/team-b")).await.unwrap();
        assert_eq!(session.scope(), ScopeId::new("org/team-b"));
        // ... and it is what the backend recorded.
        let meta = mgr.store().meta(session.id()).await.unwrap().unwrap();
        assert_eq!(meta.scope, ScopeId::new("org/team-b"));
    }

    #[tokio::test]
    async fn reopening_keeps_the_persisted_scope() {
        let store = Arc::new(InMemoryPersistence::new());
        let id = tenanted(store.clone(), "org/a", false)
            .create()
            .await
            .unwrap()
            .id();

        // A manager rooted elsewhere must not relabel the row it is reopening;
        // `ensure_session` is idempotent, so without this the handle would
        // disagree with the persisted scope and defeat the §16 gate.
        let reopened = tenanted(store, "local/default", false)
            .open_in(id, &ScopeId::new("org/a"))
            .await
            .unwrap();
        assert_eq!(reopened.scope(), ScopeId::new("org/a"));
    }

    #[tokio::test]
    async fn cross_tenant_open_and_get_are_denied() {
        let store = Arc::new(InMemoryPersistence::new());
        let mgr = tenanted(store, "org/a", false);
        let id = mgr.create().await.unwrap().id();
        let foreign = ScopeId::new("org/b");

        let err = expect_err(mgr.open_in(id, &foreign).await);
        assert!(matches!(err, CoreError::ScopeDenied(_)), "{err}");
        let err = expect_err(mgr.get_in(id, &foreign).await);
        assert!(matches!(err, CoreError::ScopeDenied(_)), "{err}");
        // An unknown id is still a miss, not a denial.
        assert!(mgr
            .get_in(SessionId::new(), &foreign)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn cached_handles_are_gated_like_fresh_ones() {
        let mgr = manager();
        let tenant = ScopeId::new("org/a");
        let id = mgr.create_in(&tenant).await.unwrap().id();
        // Warm the shared cache as tenant a ...
        assert_eq!(mgr.open_in(id, &tenant).await.unwrap().scope(), tenant);
        // ... then reach for it as somebody else: the cache must not leak.
        let err = expect_err(mgr.open_in(id, &ScopeId::new("org/b")).await);
        assert!(matches!(err, CoreError::ScopeDenied(_)), "{err}");
    }

    #[tokio::test]
    async fn tree_mode_lets_an_ancestor_reach_a_descendant() {
        let store = Arc::new(InMemoryPersistence::new());
        let child = ScopeId::new("org/team-a");
        let id = tenanted(store.clone(), "org/other", false)
            .create_in(&child)
            .await
            .unwrap()
            .id();
        let parent = ScopeId::new("org");

        // Off: an ancestor is just another tenant.
        let strict = tenanted(store.clone(), "org", false);
        assert!(matches!(
            expect_err(strict.open_in(id, &parent).await),
            CoreError::ScopeDenied(_)
        ));

        // On: the ancestor reaches down, but a sibling still cannot.
        let treed = tenanted(store, "org", true);
        assert_eq!(treed.open_in(id, &parent).await.unwrap().scope(), child);
        assert!(matches!(
            expect_err(treed.open_in(id, &ScopeId::new("orgx")).await),
            CoreError::ScopeDenied(_)
        ));
    }

    #[tokio::test]
    async fn list_in_filters_by_the_visibility_rule() {
        let store = Arc::new(InMemoryPersistence::new());
        let mgr = SessionManager::new(store);
        for scope in ["org", "org/team-a", "org/team-b", "other"] {
            mgr.create_in(&ScopeId::new(scope)).await.unwrap();
        }
        let ids = |metas: Vec<SessionMeta>| {
            metas
                .iter()
                .map(|m| m.scope.as_str().to_string())
                .collect::<Vec<_>>()
        };

        // Default manager: exact match only.
        assert_eq!(
            ids(mgr.list_in(&ScopeId::new("org")).await.unwrap()),
            ["org"]
        );
        // With the tree on, `org` also sees its two descendants and nothing of
        // `other`. `list()` itself stays unfiltered for admin paths.
        let treed = mgr.with_tenancy(ScopeId::new("org"), true);
        assert_eq!(
            ids(treed.list_in(&ScopeId::new("org")).await.unwrap()),
            ["org", "org/team-a", "org/team-b"]
        );
        assert_eq!(treed.list().await.unwrap().len(), 4);
    }

    /// §15.2 step 3, wired: a session reopened by a manager that never saw its turns
    /// comes back with a warm attribution index, so `attribution/lookup` is answered
    /// from the live projection rather than only by the cold-table fallback.
    #[tokio::test]
    async fn reopening_a_session_restores_its_attribution_index() {
        use crate::attribution::{ChangeHunk, LineRange};
        use crate::event::EventPayload;
        use std::path::Path;

        let store = Arc::new(InMemoryPersistence::new());
        let id = SessionId::new();
        let session = SessionManager::new(store.clone())
            .open_in(id, &ScopeId::default_local())
            .await
            .unwrap();
        let mut payloads = session.plan_changes(&[ChangeHunk {
            file: std::path::PathBuf::from("src/reopened.rs"),
            old_range: LineRange::new(1, 1),
            new_range: LineRange::new(1, 2),
        }]);
        assert_eq!(
            payloads.len(),
            1,
            "an enabled recorder must plan one payload"
        );
        let ev = session
            .append(EventPayload::FileChange(payloads.pop().unwrap()))
            .await
            .unwrap();
        session.record_file_change(&ev).await.unwrap();
        assert_eq!(session.changes().len(), 1);
        drop(session);

        // A second manager over the same backend: this process never ran the tool.
        let reopened = SessionManager::new(store)
            .open_in(id, &ScopeId::default_local())
            .await
            .unwrap();
        assert_eq!(
            reopened.changes().len(),
            1,
            "open did not rebuild the index from the watermark (§15.2 step 3)"
        );
        assert_eq!(
            reopened
                .attribution_lookup(Path::new("src/reopened.rs"), 1)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}
