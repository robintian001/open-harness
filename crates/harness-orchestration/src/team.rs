//! Agent teams (§14, M4 PR-5): member registry, role assignment and per-agent
//! inboxes for delegated work.
//!
//! A team is addressed by an [`AgentId`] (`team_id`) and scoped by a [`ScopeId`]
//! (§16). Members declare a role; the team hands tasks to a member through its
//! inbox (an unbounded MPSC) and collects results back. `assign` produces the
//! `team/assign@1` payload the [`crate::Orchestrator`] records.

use std::collections::HashMap;

use harness_core::event::payload::TeamAssignPayload;
use harness_core::ids::{AgentId, ScopeId, TaskId};
use tokio::sync::mpsc;

use crate::error::{OrchestrationError, Result};
use crate::store::Task;

/// A delegated work item placed in a member's inbox.
#[derive(Debug, Clone)]
pub struct WorkItem {
    pub task: Task,
    /// Optional free-form instruction accompanying the task.
    pub brief: String,
}

/// One registered team member.
#[derive(Debug, Clone)]
pub struct TeamMember {
    pub id: AgentId,
    pub role: String,
}

/// A registered team: members + their inboxes (§14).
pub struct AgentTeam {
    team_id: AgentId,
    scope: ScopeId,
    members: HashMap<AgentId, TeamMember>,
    senders: HashMap<AgentId, mpsc::UnboundedSender<WorkItem>>,
    receivers: HashMap<AgentId, mpsc::UnboundedReceiver<WorkItem>>,
}

impl AgentTeam {
    pub fn new(team_id: AgentId, scope: ScopeId) -> Self {
        Self {
            team_id,
            scope,
            members: HashMap::new(),
            senders: HashMap::new(),
            receivers: HashMap::new(),
        }
    }

    pub fn team_id(&self) -> AgentId {
        self.team_id
    }
    pub fn scope(&self) -> &ScopeId {
        &self.scope
    }

    /// Register a member with a role. Idempotent by id (re-registering updates
    /// the role and keeps the existing inbox).
    pub fn register(&mut self, id: AgentId, role: impl Into<String>) {
        let role = role.into();
        self.members.insert(
            id,
            TeamMember {
                id,
                role: role.clone(),
            },
        );
        if let std::collections::hash_map::Entry::Vacant(e) = self.senders.entry(id) {
            let (tx, rx) = mpsc::unbounded_channel();
            e.insert(tx);
            self.receivers.insert(id, rx);
        }
    }

    pub fn members(&self) -> Vec<TeamMember> {
        self.members.values().cloned().collect()
    }

    pub fn has_member(&self, id: AgentId) -> bool {
        self.members.contains_key(&id)
    }

    /// Assign `member` a role (and optionally a task), queueing `item` in its
    /// inbox. Returns the `team/assign@1` payload to record. Unknown members are
    /// rejected.
    pub fn assign(
        &mut self,
        member: AgentId,
        role: impl Into<String>,
        task_id: Option<TaskId>,
        item: WorkItem,
    ) -> Result<TeamAssignPayload> {
        let member_entry = self
            .members
            .get_mut(&member)
            .ok_or(OrchestrationError::NotFound(format!("member {member}")))?;
        member_entry.role = role.into();
        let role = member_entry.role.clone();
        let tx = self
            .senders
            .get(&member)
            .expect("registered member always has a sender");
        tx.send(item)
            .map_err(|_| OrchestrationError::Other("member inbox closed".into()))?;
        Ok(TeamAssignPayload {
            team_id: self.team_id,
            member_id: member,
            role,
            task_id,
        })
    }

    /// Take the next queued item for `member`, if any (non-blocking).
    pub fn poll(&mut self, member: AgentId) -> Option<WorkItem> {
        self.receivers
            .get_mut(&member)
            .and_then(|rx| rx.try_recv().ok())
    }

    /// Drain every currently queued item for `member`.
    pub fn drain(&mut self, member: AgentId) -> Vec<WorkItem> {
        let mut out = Vec::new();
        if let Some(rx) = self.receivers.get_mut(&member) {
            while let Ok(w) = rx.try_recv() {
                out.push(w);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::event::payload::TaskStatus;
    use harness_core::ids::SessionId;

    fn item(title: &str) -> WorkItem {
        WorkItem {
            task: Task {
                id: TaskId::new(),
                title: title.into(),
                status: TaskStatus::Pending,
                assignee: None,
                session_id: Some(SessionId::new()),
                intent_id: None,
            },
            brief: format!("please {title}"),
        }
    }

    #[test]
    fn assign_queues_into_member_inbox() {
        let mut team = AgentTeam::new(AgentId::new(), ScopeId::default_local());
        let member = AgentId::new();
        team.register(member, "reviewer");

        let payload = team
            .assign(member, "reviewer", None, item("review PR"))
            .unwrap();
        assert_eq!(payload.member_id, member);
        assert_eq!(payload.role, "reviewer");

        let got = team.poll(member).expect("queued item");
        assert_eq!(got.task.title, "review PR");
    }

    #[test]
    fn assign_unknown_member_is_rejected() {
        let mut team = AgentTeam::new(AgentId::new(), ScopeId::default_local());
        let err = team
            .assign(AgentId::new(), "x", None, item("nope"))
            .unwrap_err();
        assert!(matches!(err, OrchestrationError::NotFound(_)), "{err}");
    }
}
