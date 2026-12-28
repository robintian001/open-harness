//! §33: the gate bars that hang on the task DAG, and the regression feed-back loop.
//!
//! The *decision* lives in `harness-core` — `GateLedger::require_can_start`
//! (`harness-core/src/gate.rs`) is the only place 1009 is worded, so the core path, this
//! path and the RPC path cannot drift into three different sentences. What orchestration
//! owns is the other half of §33:
//!
//!   * **the edges**. A [`TaskDependency`] is a statement about the DAG, and the DAG lives
//!     here, so [`Orchestrator::require_gate`] is where a bar is attached. Like every other
//!     piece of this crate the stores are projections of the session log — but no event kind
//!     carries an edge (§17.3 has none), so bars are re-attached after a reopen, the way
//!     §15.2 step 5 re-arms checkpoints. `require_gate` is idempotent, so replaying the calls
//!     that attached them costs nothing.
//!   * **the interception**. §33's rule is "前置不过 L1，下游不允许开始" — a rule about
//!     *starting* work, so it is enforced on the `pending → running` transition, before the
//!     task table is touched: a blocked task stays pending and its log stays honest.
//!   * **the feed-back**. A red run is not only a verdict; §33 turns it into a regression
//!     task handed back to whoever owned the failing one.

use harness_core::error::CoreError;
use harness_core::event::payload::{GateVerdict, TaskStatus};
use harness_core::gate::{
    GateKind, GateLevel, GateRecorder, GateReport, GateRunner, TaskDependency, VerificationRun,
};
use harness_core::ids::{ActorId, TaskId};
use harness_core::session::Session;

use crate::error::{OrchestrationError, Result};
use crate::orchestrator::Orchestrator;
use crate::store::Task;
use crate::team::WorkItem;

/// The task title §33 gives a regression: short, and naming the bar that stayed red.
fn regression_title(run: &VerificationRun) -> String {
    let named = run
        .failures
        .first()
        .map(|f| f.test.clone())
        .unwrap_or_else(|| format!("gate {} {}", run.level, run.kind));
    format!("regression: {named}")
}

/// The brief §33 hands back to the agent: the failure itself, not a pointer to a row.
fn regression_brief(run: &VerificationRun) -> String {
    match (run.failures.first(), run.exit_code) {
        (Some(f), _) => format!(
            "{}: {} ({} failed runs to clear)",
            f.test, f.message, run.level
        ),
        (None, Some(code)) => format!("gate {} {} exited {code}", run.level, run.kind),
        (None, None) => format!("gate {} {} did not complete", run.level, run.kind),
    }
}

/// §33's block check for a caller holding only a [`Session`]: one spelling of the message,
/// whether the task DAG is nearby or not.
pub fn require_can_start(session: &Session, task: TaskId) -> std::result::Result<(), CoreError> {
    session.gates().require_can_start(task)
}

impl Orchestrator {
    /// The gate ledger of the session this orchestrator records on (§33).
    pub fn gates(&self) -> &GateRecorder {
        self.session().gates()
    }

    /// §33: attach a gate bar to a DAG edge — `dependent` may not start until `requires`
    /// has a green run at `gate`.
    ///
    /// Both tasks have to exist and the edge may not point at itself: a bar nobody owns
    /// would block forever, and the 1009 sentence would name a task no caller can look up.
    /// Registering the same bar twice is a no-op (§15.2's re-attach path calls these again).
    pub async fn require_gate(
        &self,
        dependent: TaskId,
        requires: TaskId,
        gate: GateLevel,
    ) -> Result<()> {
        if dependent == requires {
            return Err(OrchestrationError::InvalidTransition(format!(
                "task {dependent} cannot gate itself"
            )));
        }
        let tasks = self.tasks.lock().await;
        for id in [dependent, requires] {
            if tasks.get(id).is_none() {
                return Err(OrchestrationError::NotFound(format!(
                    "task {id} named by a gate bar"
                )));
            }
        }
        drop(tasks);
        self.session().gates().depend(TaskDependency {
            task_id: dependent,
            requires,
            gate,
        });
        Ok(())
    }

    /// The bars on `task`'s incoming edges, in registration order.
    pub async fn gate_bars(&self, task: TaskId) -> Vec<TaskDependency> {
        self.session().gates().blockers(task)
    }

    /// §33: the regression tasks fed back so far, ordered. A panel reads this to show that a
    /// red gate was not merely recorded but became work.
    pub async fn regressions(&self) -> Vec<Task> {
        self.tasks
            .lock()
            .await
            .list()
            .into_iter()
            .filter(|task| task.is_regression())
            .collect()
    }

    /// §33 / §24.2 **1009**: the bar keeping `task` from starting, if one is unmet.
    ///
    /// A read, not a decision — [`Orchestrator::transit_task`] refuses the same start. It
    /// exists so a panel can show "waiting on task X's L1" without attempting the move.
    pub async fn gate_blocker(&self, task: TaskId) -> Option<TaskDependency> {
        self.session().gates().unmet(task)
    }

    /// §33: run `level` for `task`, then close the loop the design asks for — every red run
    /// becomes a regression task, assigned to whoever owned the failing one and queued back
    /// to them with the failure in its brief.
    ///
    /// The follow-up *verification* row (`regression_of`, §33's event-level half) is written
    /// by the core session; this is the task-level half of the same loop, the half that lets
    /// an agent be fed the failure instead of only being told about it. With
    /// `[gate].failure_generates_regression` off, the core writes no follow-up row and this
    /// still feeds back the task — the two switches are independent on purpose: one budgets
    /// verification runs, the other decides whether anybody is told.
    pub async fn run_gate(
        &self,
        task: TaskId,
        level: GateLevel,
        kinds: Option<&[GateKind]>,
        runner: &dyn GateRunner,
    ) -> Result<GateReport> {
        let report = self
            .session()
            .run_gate(task, level, kinds, runner)
            .await
            .map_err(OrchestrationError::Core)?;
        if report.verdict() == GateVerdict::Failed {
            for run in report
                .runs
                .iter()
                .filter(|run| run.verdict() == Some(GateVerdict::Failed))
            {
                self.spawn_regression(run).await?;
            }
        }
        Ok(report)
    }

    /// §33's 回归喂回 at the task level: register the regression, hand it back to the owner
    /// of the task whose gate ran red, and record its `task/state@1`.
    ///
    /// The new task inherits the failed task's intent, so the fix is attributable to the same
    /// agreement (§32) that produced the failure. It carries **no bars of its own** — the fix
    /// must not be blocked by the very gate it exists to clear — and it starts as soon as it
    /// is registered, so the hand-off is on the log rather than implied by a row. A caller who
    /// wants the regression gated again attaches that edge afterwards with
    /// [`Orchestrator::require_gate`].
    pub async fn spawn_regression(&self, failed: &VerificationRun) -> Result<TaskId> {
        let (intent_id, owner) = {
            let tasks = self.tasks.lock().await;
            let source = tasks.get(failed.task_id);
            (
                source.and_then(|t| t.intent_id),
                source.and_then(|t| t.assignee),
            )
        };
        let id = self.create_task(regression_title(failed), intent_id).await;
        if let Some(agent) = owner {
            self.tasks.lock().await.set_assignee(id, agent)?;
            let task = self
                .task(id)
                .await
                .expect("the regression task was just registered");
            // The owner gets the work back with the failure in the brief: §33's 喂回 agent
            // 修复, not merely a row saying something once failed.
            self.assign(
                agent,
                "regression",
                Some(id),
                WorkItem {
                    task,
                    brief: regression_brief(failed),
                },
            )
            .await?;
        }
        // Recorded as running: a regression nobody started would leave the loop open with no
        // event to point at, and §19's contract is about the recorded hand-off.
        self.transit_task(
            id,
            TaskStatus::Running,
            Some(format!(
                "regression for gate {} {} of task {}",
                failed.level, failed.kind, failed.task_id
            )),
            ActorId::new(),
        )
        .await?;
        Ok(id)
    }
}

impl Task {
    /// Whether this task exists to re-check a failed gate (§33's 回归任务).
    pub fn is_regression(&self) -> bool {
        self.title.starts_with("regression: ")
    }
}
