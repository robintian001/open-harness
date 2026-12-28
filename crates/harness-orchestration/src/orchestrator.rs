//! The [`Orchestrator`] (§14, M4 PR-5): teams + Intent/Task wired to a session.
//!
//! [`crate::store`] and [`crate::team`] hold synchronous, in-process state and
//! hand back the exact payload a state change implies. The orchestrator's job is
//! to *record* those payloads as typed session events — `intent/version@1`,
//! `task/state@1`, `team/assign@1` — so the same append-only log that drives a
//! normal conversation also replays orchestration activity and fans it out on the
//! shared bus. The stores are guarded by an async lock only long enough to mutate
//! and extract the payload; the `await` on `append` happens after the guard is
//! dropped, so event writes never hold the state lock.
//!
//! The orchestrator is also the only producer of §17.1 attribution: creating or
//! revising an intent and transiting a task stamp the bound [`Session`]'s
//! attribution slot, so every later event on that session — including the turns the
//! agents run next — carries the `task_id` / `intent_version` the §32 attribution
//! view reads back. An append failure is propagated, never swallowed.

use std::sync::Arc;

use harness_core::event::payload::{
    EventPayload, IntentSource, IntentVersionPayload, TaskStatePayload, TaskStatus,
    TeamAssignPayload,
};
use harness_core::ids::{ActorId, AgentId, IntentId, ScopeId, TaskId};
use harness_core::session::Session;
use tokio::sync::Mutex;

use crate::error::Result;
use crate::store::{Intent, IntentStore, Task, TaskStore};
use crate::team::{AgentTeam, TeamMember, WorkItem};

/// A team + intent/task tables bound to one recording session.
pub struct Orchestrator {
    pub(crate) session: Arc<Session>,
    pub(crate) team: Mutex<AgentTeam>,
    pub(crate) intents: Mutex<IntentStore>,
    pub(crate) tasks: Mutex<TaskStore>,
}

impl Orchestrator {
    pub fn new(session: Arc<Session>, team_id: AgentId, scope: ScopeId) -> Self {
        Self {
            session,
            team: Mutex::new(AgentTeam::new(team_id, scope)),
            intents: Mutex::new(IntentStore::new()),
            tasks: Mutex::new(TaskStore::new()),
        }
    }

    pub fn session(&self) -> &Arc<Session> {
        &self.session
    }

    pub async fn team_id(&self) -> AgentId {
        self.team.lock().await.team_id()
    }

    // ---- Team membership / assignment -------------------------------------

    /// Register a team member with a role.
    pub async fn register_member(&self, id: AgentId, role: impl Into<String> + Send) {
        self.team.lock().await.register(id, role);
    }

    pub async fn members(&self) -> Vec<TeamMember> {
        self.team.lock().await.members()
    }

    /// Assign `member` a role and queue `item` in its inbox, recording a
    /// `team/assign@1` event.
    pub async fn assign(
        &self,
        member: AgentId,
        role: impl Into<String> + Send,
        task_id: Option<TaskId>,
        item: WorkItem,
    ) -> Result<TeamAssignPayload> {
        let payload = self.team.lock().await.assign(member, role, task_id, item)?;
        // An assignment names the task it serves, and the work that follows runs
        // under that task (§32).
        if let Some(task) = task_id {
            self.session.set_attribution(Some(task), None);
        }
        self.session
            .append(EventPayload::TeamAssign(payload.clone()))
            .await?;
        Ok(payload)
    }

    /// Take the next queued work item for `member` (non-blocking).
    pub async fn poll(&self, member: AgentId) -> Option<WorkItem> {
        self.team.lock().await.poll(member)
    }

    /// Drain every queued work item for `member`.
    pub async fn drain(&self, member: AgentId) -> Vec<WorkItem> {
        self.team.lock().await.drain(member)
    }

    // ---- Intent -----------------------------------------------------------

    /// Create a v1 intent and record `intent/version@1`.
    ///
    /// The event write is part of the contract: a session that cannot record the
    /// intent has not agreed to it, so the error is propagated rather than dropped.
    pub async fn create_intent(
        &self,
        statement: impl Into<String> + Send,
        source: IntentSource,
    ) -> Result<(IntentId, IntentVersionPayload)> {
        let (id, payload) = self.intents.lock().await.create(statement, source);
        self.session
            .set_attribution(None, Some((id, payload.version)));
        self.session
            .append(EventPayload::IntentVersioned(payload.clone()))
            .await?;
        Ok((id, payload))
    }

    /// Append a new superseding intent version and record `intent/version@1`.
    pub async fn revise_intent(
        &self,
        id: IntentId,
        statement: impl Into<String> + Send,
        source: IntentSource,
    ) -> Result<IntentVersionPayload> {
        let payload = self.intents.lock().await.revise(id, statement, source)?;
        self.session
            .set_attribution(None, Some((id, payload.version)));
        self.session
            .append(EventPayload::IntentVersioned(payload.clone()))
            .await?;
        Ok(payload)
    }

    pub async fn intent(&self, id: IntentId) -> Option<Intent> {
        self.intents.lock().await.get(id).cloned()
    }

    /// Every intent this session has agreed to, newest-creation order stable by id (§14.1).
    pub async fn list_intents(&self) -> Vec<Intent> {
        self.intents.lock().await.list()
    }

    // ---- Task -------------------------------------------------------------

    /// Register a pending task (bound to the orchestrator's session). No event
    /// is written at creation; the first transition records it.
    pub async fn create_task(
        &self,
        title: impl Into<String> + Send,
        intent_id: Option<IntentId>,
    ) -> TaskId {
        self.tasks
            .lock()
            .await
            .create(title, intent_id, Some(self.session.id()))
    }

    pub async fn task(&self, id: TaskId) -> Option<Task> {
        self.tasks.lock().await.get(id).cloned()
    }

    /// Every registered task for this session, title-then-id ordered (§14.2).
    pub async fn list_tasks(&self) -> Vec<Task> {
        self.tasks.lock().await.list()
    }

    /// §14: name the agent that owns `task` in the task table.
    ///
    /// Distinct from [`Orchestrator::assign`], which queues work for a member and records
    /// `team/assign@1`: this is the ownership the §33 regression hand-off reads, so it has to
    /// be set even for a task nobody has been handed a brief for yet.
    pub async fn assign_task(&self, task: TaskId, agent: AgentId) -> Result<()> {
        self.tasks.lock().await.set_assignee(task, agent)
    }

    /// Move a task to `to`, recording `task/state@1` with actor / reason.
    ///
    /// The transition also stamps the session's attribution slot with this task and
    /// the intent version it was cut from, so the turns that follow are attributable
    /// without the caller repeating the ids (§32).
    ///
    /// §33: moving *into* `running` is the gate's interception point. An upstream bar that is
    /// not green is refused here with `CoreError::TaskGateUnmet` (wire **1009**) before the
    /// task table changes, so a blocked task stays `pending` and no `task/state@1` claims a
    /// start that the gates forbid. With `[gate].dependency_enforcement = false` the bars are
    /// still recorded and reported (§19's "仅记录不拦截") and every start goes through.
    pub async fn transit_task(
        &self,
        id: TaskId,
        to: TaskStatus,
        reason: Option<String>,
        actor: ActorId,
    ) -> Result<TaskStatePayload> {
        if to == TaskStatus::Running {
            self.session.gates().require_can_start(id)?;
        }
        let (payload, intent_id) = {
            let mut tasks = self.tasks.lock().await;
            let payload = tasks.transit(id, to, reason, actor)?;
            (payload, tasks.get(id).and_then(|t| t.intent_id))
        };
        // Resolved before the append, so the slot is right for this event and for
        // everything the session writes afterwards (§32).
        let intent = match intent_id {
            Some(iid) => self
                .intents
                .lock()
                .await
                .get(iid)
                .and_then(|i| i.head())
                .map(|r| (iid, r.version)),
            None => None,
        };
        self.session.set_attribution(Some(id), intent);
        self.session
            .append(EventPayload::TaskState(payload.clone()))
            .await?;
        Ok(payload)
    }
}
