//! In-memory registry of open `SessionLog`s.
//!
//! M1 keeps sessions in a `HashMap<SessionId, Arc<SessionLog>>` guarded by a
//! `std::sync::Mutex`. Multi-process durability is deferred to
//! `harness-persist` (M2).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::error::{CoreError, Result};
use crate::ids::SessionId;
use crate::session::SessionLog;

pub struct SessionManager {
    dir: PathBuf,
    sessions: Mutex<HashMap<SessionId, Arc<SessionLog>>>,
}

impl SessionManager {
    pub fn new(dir: impl AsRef<Path>) -> Self {
        Self {
            dir: dir.as_ref().to_path_buf(),
            sessions: Mutex::new(HashMap::new()),
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn path_for(&self, id: SessionId) -> PathBuf {
        self.dir.join(format!("{id}.jsonl"))
    }

    /// Open an existing session (or create a new one) and register it.
    pub fn open(&self, id: SessionId) -> Result<Arc<SessionLog>> {
        if let Some(existing) = self.sessions.lock().unwrap().get(&id) {
            return Ok(existing.clone());
        }
        let path = self.path_for(id);
        std::fs::create_dir_all(&self.dir)?;
        let (log, _) = SessionLog::open(path, id)?;
        let arc = Arc::new(log);
        self.sessions.lock().unwrap().insert(id, arc.clone());
        Ok(arc)
    }

    pub fn get(&self, id: SessionId) -> Option<Arc<SessionLog>> {
        self.sessions.lock().unwrap().get(&id).cloned()
    }

    pub fn list(&self) -> Result<Vec<SessionId>> {
        if !self.dir.exists() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            let p = entry.path();
            if p.extension().and_then(|s| s.to_str()) != Some("jsonl") {
                continue;
            }
            let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or_default();
            match stem.parse::<SessionId>() {
                Ok(id) => out.push(id),
                Err(_) => return Err(CoreError::Config(format!("bad session file name: {stem}"))),
            }
        }
        out.sort_by_key(|id| id.to_string());
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn open_creates_file_and_caches_handle() {
        let dir = tempdir().unwrap();
        let mgr = SessionManager::new(dir.path());
        let id = SessionId::new();
        let a = mgr.open(id).unwrap();
        let b = mgr.open(id).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert!(mgr.path_for(id).exists());
    }

    #[test]
    fn list_returns_session_ids_by_stem() {
        let dir = tempdir().unwrap();
        let mgr = SessionManager::new(dir.path());
        let id1 = SessionId::new();
        let id2 = SessionId::new();
        mgr.open(id1).unwrap();
        mgr.open(id2).unwrap();
        let ids = mgr.list().unwrap();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&id1));
        assert!(ids.contains(&id2));
    }
}
