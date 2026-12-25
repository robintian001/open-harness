//! Multi-agent orchestration (§14, §30, M4).
//!
//! Layers on top of `harness-core`: sub-agents ([`subagent`]), agent teams and
//! Intent/Task state (PR-5), workflow DAGs and the goal state machine (PR-6).
//! Orchestration never invents its own event log — every lifecycle step is a
//! typed `harness-core` session event, so sub-agent / team / workflow activity
//! replays and fans out through the same bus as ordinary turns.

pub mod error;
pub mod subagent;

pub use error::{OrchestrationError, Result};
pub use subagent::{SubAgentCoordinator, SubAgentResult};
