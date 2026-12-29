//! `harness-core` — event model, session store contract, agent loop state machine.
//!
//! See `docs/harness-rust-architecture.md` §3, §5.4, §15, §17, §22.

pub mod attribution;
pub mod audit;
pub mod chat;
pub mod checkpoint;
pub mod config;
pub mod context;
pub mod error;
pub mod event;
pub mod event_bus;
pub mod gate;
pub mod hooks;
pub mod ids;
pub mod llm;
pub mod loop_engine;
pub mod observability;
pub mod persist;
pub mod replay;
pub mod session;
pub mod skill;
pub mod update;

pub use attribution::{
    AttributionCheckpoint, AttributionError, AttributionIndex, AttributionRecorder,
    AttributionStore, ChangeBlock, ChangeFile, ChangeHunk, InMemoryAttributionStore, LineRange,
};
pub use audit::{AuditEntry, AuditSink, MemoryAuditSink, NullAuditSink};
pub use chat::{ChatMessage, Role};
pub use checkpoint::{
    Checkpoint, CheckpointStatus, CheckpointStore, CheckpointWatch, InMemoryCheckpointStore,
    ReleaseDirective,
};
pub use config::{
    ApprovalPolicy, AttributionConfig, CompactionPolicy, ContextConfig, GateCommand, GateConfig,
    HarnessConfig, LlmConfig, LlmProviderKind, ReplayConfig, SecurityConfig, SessionConfig,
    SkillsConfig, ToolConfig, UpdateChannel, UpdateConfig,
};
pub use context::{
    estimate_history_tokens, Budget, CharRatioEstimator, Compaction, CompactionPlan,
    TokenEstimator, UsageTracker,
};
pub use error::{codes, CoreError, ErrorInfo, FrameError, Result};
pub use event::{
    decode_line, encode_line, Content, EventBuilder, EventPayload, SessionEvent, MAX_FRAME_LEN,
};
pub use event_bus::{EventBus, ScopeSubscriber};
pub use gate::{
    run_batch, summary, CommandSpec, GateError, GateKind, GateLedger, GateLevel, GateOutcome,
    GateRecorder, GateReport, GateRunner, GateStore, InMemoryGateStore, StubCall, StubGateRunner,
    TaskDependency, TestFailure, VerificationRun, VerificationStatus,
};
pub use hooks::{Hook, HookContext, HookOutcome, HookPoint, HookRegistry};
pub use ids::{
    ActorId, AgentId, ApprovalId, AuditId, BranchId, ChangeId, CheckpointId, CompactionId,
    ContentRef, EventId, GoalId, IntentId, IntentVersion, MessageId, ModelId, PluginId, ReplayId,
    ScopeId, SeedRef, SessionId, SkillId, StepId, TaskId, ToolCallId, TurnId, VerificationId,
    WorkflowId,
};
pub use observability::{NoUsageSink, UsageSink};
pub use persist::{
    EventDraft, InMemoryPersistence, Projection, RecoveryReport, SessionMeta, SessionPersistence,
    SessionStatus,
};
pub use replay::{
    promoted_branches, visible_to, BranchDiff, BranchStep, InMemoryReplayStore,
    InMemorySnapshotStore, ReplayEngine, ReplayRecord, ReplayRequest, ReplayResult, ReplayRunner,
    ReplaySnapshot, ReplayStatus, ReplayStore, SnapshotState, SnapshotStore, MAIN_BRANCH,
};
pub use session::manager::SessionManager;
pub use session::{
    events_to_history, events_to_history_provenance, is_end_seed, split_end_seed,
    CompactionResolver, Session, TurnGuard,
};
pub use skill::{
    shared_skill_registry, InMemorySkillStore, SharedSkillRegistry, Skill, SkillError, SkillMeta,
    SkillRegistry, SkillSource, SkillStore,
};
pub use update::{InMemoryUpdateStore, ManifestStatus, UpdateManifestRecord, UpdateManifestStore};
