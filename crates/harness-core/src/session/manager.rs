//! Session registry over a persistence backend (§5.4, §7-2 multi-session).
//!
//! M1 keyed sessions by directory files; M2 keys them by the backend, so
//! `list()` reports what SQLite knows rather than scanning for `*.jsonl`. The
//! map only holds *open* handles (their live event channels), which is why it
//! is behind a `tokio::sync::Mutex` and never held across a store call.

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::Result;
use crate::ids::{ScopeId, SessionId};
use crate::persist::{RecoveryReport, SessionMeta, SessionPersistence};
use crate::session::{CompactionResolver, Session};

pub struct SessionManager {
    store: Arc<dyn SessionPersistence>,
    compaction: Option<Arc<dyn CompactionResolver>>,
    open: tokio::sync::Mutex<HashMap<SessionId, Arc<Session>>>,
}

impl SessionManager {
    pub fn new(store: Arc<dyn SessionPersistence>) -> Self {
        Self {
            store,
            compaction: None,
            open: tokio::sync::Mutex::new(HashMap::new()),
        }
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

    /// Open an existing session or register a new one, reusing the in-process
    /// handle if it is already cached.
    pub async fn open(&self, id: SessionId) -> Result<Arc<Session>> {
        if let Some(existing) = self.open.lock().await.get(&id) {
            return Ok(existing.clone());
        }
        let mut session = Session::open(self.store.clone(), id, ScopeId::default_local()).await?;
        if let Some(resolver) = self.compaction.clone() {
            session = session.with_compaction_resolver(resolver);
        }
        let session = Arc::new(session);
        self.open.lock().await.insert(id, session.clone());
        Ok(session)
    }

    /// Mint a fresh session id and open it.
    pub async fn create(&self) -> Result<Arc<Session>> {
        self.open(SessionId::new()).await
    }

    /// Cached handle if this process has the session open, otherwise `None`.
    pub async fn get(&self, id: SessionId) -> Result<Option<Arc<Session>>> {
        if let Some(existing) = self.open.lock().await.get(&id) {
            return Ok(Some(existing.clone()));
        }
        match self.store.meta(id).await? {
            Some(_) => Ok(Some(self.open(id).await?)),
            None => Ok(None),
        }
    }

    /// Every session the backend knows about, oldest first.
    pub async fn list(&self) -> Result<Vec<SessionMeta>> {
        self.store.list_sessions().await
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

    /// JSONL export of one session (§24 `session/export`).
    pub async fn export_jsonl(&self, id: SessionId) -> Result<Vec<u8>> {
        self.store.export_jsonl(id).await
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
}
