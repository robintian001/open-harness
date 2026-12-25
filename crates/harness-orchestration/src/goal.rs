//! Goal state machine (§14, §17.3, M4 PR-6).
//!
//! A goal outlives a single turn: it is `Active` while being pursued, may be
//! `Blocked` (waiting on approval / a dependency / the concurrency cap), returns
//! to `Active`, and finishes at a terminal `Done` or `Dropped`. Every change is a
//! `goal/state@1` session event, so re-opening a goal is just a fold over the
//! log — a replayed stream rebuilds exactly the live status (§15 recovery).

use std::collections::HashMap;

use harness_core::event::payload::{EventPayload, GoalStatePayload, GoalStatus};
use harness_core::event::SessionEvent;
use harness_core::ids::GoalId;
use tokio::sync::Mutex;

use crate::error::{OrchestrationError, Result};
use std::sync::Arc;

use harness_core::session::Session;

/// A tracked goal and its current status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Goal {
    pub id: GoalId,
    pub statement: String,
    pub status: GoalStatus,
}

/// Legal transitions: `Active → {Blocked, Done, Dropped}`,
/// `Blocked → {Active, Dropped}`; `Done` / `Dropped` are terminal.
pub fn can_transition(from: GoalStatus, to: GoalStatus) -> bool {
    use GoalStatus::*;
    match from {
        Active => matches!(to, Blocked | Done | Dropped),
        Blocked => matches!(to, Active | Dropped),
        Done | Dropped => false,
    }
}

/// In-process goal table (a projection rebuilt from `goal/state@1` events).
#[derive(Default)]
pub struct GoalStore {
    goals: HashMap<GoalId, Goal>,
}

impl GoalStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.goals.len()
    }
    pub fn is_empty(&self) -> bool {
        self.goals.is_empty()
    }

    pub fn get(&self, id: GoalId) -> Option<&Goal> {
        self.goals.get(&id)
    }

    /// Every tracked goal, for reporting.
    pub fn all(&self) -> Vec<Goal> {
        self.goals.values().cloned().collect()
    }

    pub fn status(&self, id: GoalId) -> Option<GoalStatus> {
        self.goals.get(&id).map(|g| g.status)
    }

    /// Register a brand-new active goal; returns the payload to record.
    pub fn create(&mut self, id: GoalId, statement: impl Into<String>) -> GoalStatePayload {
        let statement = statement.into();
        let payload = GoalStatePayload {
            goal_id: id,
            from: GoalStatus::Active,
            to: GoalStatus::Active,
            reason: Some("created".into()),
        };
        self.goals.insert(
            id,
            Goal {
                id,
                statement,
                status: GoalStatus::Active,
            },
        );
        payload
    }

    /// Move a goal to `to`, validating the state machine. Emits nothing itself —
    /// the [`GoalTracker`] records the returned payload.
    pub fn transit(
        &mut self,
        id: GoalId,
        to: GoalStatus,
        reason: Option<String>,
    ) -> Result<GoalStatePayload> {
        let goal = self
            .goals
            .get_mut(&id)
            .ok_or(OrchestrationError::NotFound(format!("goal {id}")))?;
        let from = goal.status;
        if !can_transition(from, to) {
            return Err(OrchestrationError::InvalidTransition(format!(
                "goal {id}: {from:?} → {to:?}"
            )));
        }
        goal.status = to;
        Ok(GoalStatePayload {
            goal_id: id,
            from,
            to,
            reason,
        })
    }

    /// Fold one replayed `goal/state@1` payload into the table (§15 recovery).
    pub fn apply(&mut self, payload: &GoalStatePayload) {
        let entry = self.goals.entry(payload.goal_id).or_insert_with(|| Goal {
            id: payload.goal_id,
            statement: String::new(),
            status: payload.to,
        });
        entry.status = payload.to;
    }

    /// Rebuild a store purely from a recorded event stream.
    pub fn rebuild(events: &[SessionEvent]) -> Self {
        let mut store = Self::new();
        for ev in events {
            if let EventPayload::GoalState(p) = &ev.payload {
                store.apply(p);
            }
        }
        store
    }
}

/// A [`GoalStore`] bound to a session that durably records every transition.
pub struct GoalTracker {
    session: Arc<Session>,
    store: Mutex<GoalStore>,
}

impl GoalTracker {
    pub fn new(session: Arc<Session>) -> Self {
        Self {
            session,
            store: Mutex::new(GoalStore::new()),
        }
    }

    /// Re-open a tracker whose state is rebuilt from the session's event log.
    pub async fn recover(session: Arc<Session>) -> Result<Self> {
        let events = session.read_all().await?;
        Ok(Self {
            session,
            store: Mutex::new(GoalStore::rebuild(&events)),
        })
    }

    pub async fn create(&self, statement: impl Into<String>) -> Result<(GoalId, GoalStatePayload)> {
        let id = GoalId::new();
        let payload = self.store.lock().await.create(id, statement);
        self.session
            .append(EventPayload::GoalState(payload.clone()))
            .await?;
        Ok((id, payload))
    }

    pub async fn transit(
        &self,
        id: GoalId,
        to: GoalStatus,
        reason: Option<String>,
    ) -> Result<GoalStatePayload> {
        let payload = self.store.lock().await.transit(id, to, reason)?;
        self.session
            .append(EventPayload::GoalState(payload.clone()))
            .await?;
        Ok(payload)
    }

    pub async fn status(&self, id: GoalId) -> Option<GoalStatus> {
        self.store.lock().await.status(id)
    }

    /// Every goal currently tracked (live or recovered from the log).
    pub async fn all(&self) -> Vec<Goal> {
        self.store.lock().await.all()
    }
}
