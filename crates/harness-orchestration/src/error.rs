//! Orchestration errors (§14).

use harness_core::error::CoreError;
use harness_core::loop_engine::LoopError;
use thiserror::Error;

/// Everything that can go wrong while forking / spawning / coordinating agents.
#[derive(Debug, Error)]
pub enum OrchestrationError {
    /// A sub-agent would exceed the configured nesting limit (§14 depth guard).
    #[error("sub-agent depth {depth} exceeds max {max}")]
    DepthExceeded { depth: u32, max: u32 },
    /// Too many agents running at once for the configured concurrency cap.
    #[error("concurrent agent limit reached (max {max})")]
    ConcurrencyExceeded { max: usize },
    /// A session / event-log failure surfaced from the core.
    #[error(transparent)]
    Core(#[from] CoreError),
    /// The sub-agent's turn failed at the loop level.
    #[error(transparent)]
    Loop(#[from] LoopError),
    /// A referenced team member / task / workflow node does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// A workflow / task transition violates a state invariant (§14).
    #[error("invalid transition: {0}")]
    InvalidTransition(String),
    /// Anything else.
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, OrchestrationError>;
