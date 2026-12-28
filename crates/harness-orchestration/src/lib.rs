//! Multi-agent orchestration (§14, §30, M4).
//!
//! Layers on top of `harness-core`: sub-agents ([`subagent`]), agent teams and
//! Intent/Task state (PR-5), workflow DAGs and the goal state machine (PR-6).
//! Orchestration never invents its own event log — every lifecycle step is a
//! typed `harness-core` session event, so sub-agent / team / workflow activity
//! replays and fans out through the same bus as ordinary turns.

pub mod error;
/// §33: gate bars on the task DAG, the 1009 interception point, the regression feed-back.
pub mod gate;
pub mod goal;
pub mod orchestrator;
pub mod store;
pub mod subagent;
pub mod team;
pub mod workflow;

pub use error::{OrchestrationError, Result};
pub use gate::require_can_start;
pub use goal::{Goal, GoalStore, GoalTracker};
pub use orchestrator::Orchestrator;
pub use store::{Intent, IntentRevision, IntentStore, Task, TaskStore};
pub use subagent::{SubAgentCoordinator, SubAgentResult};
pub use team::{AgentTeam, TeamMember, WorkItem};
pub use workflow::{Phase, PhaseKind, PhaseRunner, Workflow, WorkflowSpec};
