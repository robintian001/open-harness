//! `harness-core` — event model, session log, agent loop state machine.
//!
//! See `docs/harness-rust-architecture.md` §3, §17, §22.

pub mod chat;
pub mod config;
pub mod error;
pub mod event;
pub mod ids;
pub mod llm;
pub mod loop_engine;
pub mod session;

pub use chat::{ChatMessage, Role};
pub use config::{HarnessConfig, LlmConfig, LlmProviderKind, SessionConfig, ToolConfig};
pub use error::{codes, CoreError, ErrorInfo, FrameError, Result};
pub use event::{
    decode_line, encode_line, Content, EventBuilder, EventPayload, SessionEvent, MAX_FRAME_LEN,
};
pub use ids::{
    AgentId, BranchId, ContentRef, EventId, IntentId, IntentVersion, MessageId, ModelId, ScopeId,
    SeedRef, SessionId, StepId, TaskId, ToolCallId, TurnId,
};
pub use session::manager::SessionManager;
pub use session::{events_to_history, SessionLog};
