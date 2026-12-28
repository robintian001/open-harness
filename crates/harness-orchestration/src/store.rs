//! Intent (§14.1) and Task (§14.2) state + in-process stores.
//!
//! These are read projections; the durable record is the event stream the
//! [`crate::Orchestrator`] appends (`intent/version@1`, `task/state@1`), so a
//! replay rebuilds them. An intent version is immutable once written — a revise
//! appends a *new* version and freezes the old one, never edits history.

use std::collections::HashMap;

use harness_core::event::payload::{
    IntentSource, IntentVersionPayload, TaskStatePayload, TaskStatus,
};
use harness_core::ids::{ActorId, AgentId, IntentId, IntentVersion, SessionId, TaskId};

use crate::error::{OrchestrationError, Result};

/// One immutable intent revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntentRevision {
    pub version: IntentVersion,
    pub statement: String,
    pub supersedes: Option<IntentVersion>,
    pub source: IntentSource,
}

/// An intent and its full, append-only revision history (§14.1).
#[derive(Debug, Clone)]
pub struct Intent {
    pub id: IntentId,
    pub revisions: Vec<IntentRevision>,
}

impl Intent {
    /// The newest (freshest) version, if any.
    pub fn head(&self) -> Option<&IntentRevision> {
        self.revisions.last()
    }
}

/// In-process intent table.
#[derive(Default)]
pub struct IntentStore {
    intents: HashMap<IntentId, Intent>,
}

impl IntentStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.intents.len()
    }
    pub fn is_empty(&self) -> bool {
        self.intents.is_empty()
    }

    pub fn get(&self, id: IntentId) -> Option<&Intent> {
        self.intents.get(&id)
    }

    /// Every intent, ordered by id so a caller sees the same list twice. Like the
    /// task table this is a projection of the log (§14), and an unordered map walk
    /// would make a panel's list jitter between polls for no reason.
    pub fn list(&self) -> Vec<Intent> {
        let mut all: Vec<Intent> = self.intents.values().cloned().collect();
        all.sort_by_key(|i| i.id.to_string());
        all
    }

    /// Create a v1 intent; returns the intent id and the `intent/version@1`
    /// payload to record.
    pub fn create(
        &mut self,
        statement: impl Into<String>,
        source: IntentSource,
    ) -> (IntentId, IntentVersionPayload) {
        let id = IntentId::new();
        let version = IntentVersion::new(1);
        let revision = IntentRevision {
            version,
            statement: statement.into(),
            supersedes: None,
            source,
        };
        self.intents.insert(
            id,
            Intent {
                id,
                revisions: vec![revision.clone()],
            },
        );
        (
            id,
            IntentVersionPayload {
                intent_id: id,
                version,
                supersedes: None,
                source,
            },
        )
    }

    /// Append a new revision superseding the current head. The prior revision is
    /// left untouched (immutable).
    pub fn revise(
        &mut self,
        id: IntentId,
        statement: impl Into<String>,
        source: IntentSource,
    ) -> Result<IntentVersionPayload> {
        let intent = self
            .intents
            .get_mut(&id)
            .ok_or(OrchestrationError::NotFound(format!("intent {id}")))?;
        let prev = intent
            .head()
            .expect("intent always has >= 1 revision")
            .version;
        let version = IntentVersion::new(prev.get() + 1);
        let revision = IntentRevision {
            version,
            statement: statement.into(),
            supersedes: Some(prev),
            source,
        };
        intent.revisions.push(revision.clone());
        Ok(IntentVersionPayload {
            intent_id: id,
            version,
            supersedes: Some(prev),
            source,
        })
    }
}

/// A unit of work bound (optionally) to a session and an intent (§14.2).
#[derive(Debug, Clone)]
pub struct Task {
    pub id: TaskId,
    pub title: String,
    pub status: TaskStatus,
    pub assignee: Option<AgentId>,
    pub session_id: Option<SessionId>,
    pub intent_id: Option<IntentId>,
}

/// In-process task table with a legal-transition check.
#[derive(Default)]
pub struct TaskStore {
    tasks: HashMap<TaskId, Task>,
}

impl TaskStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.tasks.len()
    }
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    pub fn get(&self, id: TaskId) -> Option<&Task> {
        self.tasks.get(&id)
    }

    /// Every registered task, ordered by title then id so a caller sees the same list twice.
    /// The table is a projection of the log (§14), so an unordered map walk would make a
    /// panel's list jitter between polls for no reason.
    pub fn list(&self) -> Vec<Task> {
        let mut all: Vec<Task> = self.tasks.values().cloned().collect();
        all.sort_by(|a, b| {
            a.title
                .cmp(&b.title)
                .then_with(|| a.id.to_string().cmp(&b.id.to_string()))
        });
        all
    }

    /// Register a new pending task. No event is emitted for creation; the first
    /// transition records the state change.
    pub fn create(
        &mut self,
        title: impl Into<String>,
        intent_id: Option<IntentId>,
        session_id: Option<SessionId>,
    ) -> TaskId {
        let id = TaskId::new();
        self.tasks.insert(
            id,
            Task {
                id,
                title: title.into(),
                status: TaskStatus::Pending,
                assignee: None,
                session_id,
                intent_id,
            },
        );
        id
    }

    pub fn set_assignee(&mut self, id: TaskId, agent: AgentId) -> Result<()> {
        let t = self
            .tasks
            .get_mut(&id)
            .ok_or(OrchestrationError::NotFound(format!("task {id}")))?;
        t.assignee = Some(agent);
        Ok(())
    }

    /// Move a task to `to`, returning the `task/state@1` payload. Terminal
    /// states (`done` / `dropped`) reject further transitions.
    pub fn transit(
        &mut self,
        id: TaskId,
        to: TaskStatus,
        reason: Option<String>,
        actor: ActorId,
    ) -> Result<TaskStatePayload> {
        let t = self
            .tasks
            .get_mut(&id)
            .ok_or(OrchestrationError::NotFound(format!("task {id}")))?;
        let from = t.status;
        if is_terminal(from) {
            return Err(OrchestrationError::InvalidTransition(format!(
                "task {id} is already {from:?}"
            )));
        }
        t.status = to;
        Ok(TaskStatePayload {
            task_id: id,
            from,
            to,
            reason,
            actor,
        })
    }
}

fn is_terminal(s: TaskStatus) -> bool {
    matches!(s, TaskStatus::Done | TaskStatus::Dropped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intent_versions_increment_and_freeze() {
        let mut store = IntentStore::new();
        let (id, v1) = store.create("do X", IntentSource::UserEdit);
        assert_eq!(v1.version.get(), 1);
        assert!(v1.supersedes.is_none());

        let v2 = store
            .revise(id, "do X, then Y", IntentSource::ApprovalReject)
            .unwrap();
        assert_eq!(v2.version.get(), 2);
        assert_eq!(v2.supersedes, Some(IntentVersion::new(1)));

        // v1 is unchanged (immutable history).
        let intent = store.get(id).unwrap();
        assert_eq!(intent.revisions[0].statement, "do X");
        assert_eq!(intent.revisions.len(), 2);
    }

    #[test]
    fn task_transitions_and_terminal_guard() {
        let mut store = TaskStore::new();
        let id = store.create("ship", None, None);
        let actor = ActorId::new();
        assert_eq!(
            store
                .transit(id, TaskStatus::Running, None, actor)
                .unwrap()
                .to,
            TaskStatus::Running
        );
        store
            .transit(id, TaskStatus::Done, Some("ok".into()), actor)
            .unwrap();
        // A done task cannot move again.
        assert!(matches!(
            store.transit(id, TaskStatus::Running, None, actor),
            Err(OrchestrationError::InvalidTransition(_))
        ));
    }
}
