//! Errors and the wire-level `ErrorInfo` shape used inside event payloads
//! (§17.2 field convention). RPC error codes (§24.2) are defined here as
//! constants so both event payloads and RPC replies share the same numbering.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ids::ScopeId;

/// Wire-level error info carried by `turn/end`, `assistant/attempt`, etc.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct ErrorInfo {
    pub code: i64,
    pub message: String,
    pub retryable: bool,
}

impl ErrorInfo {
    pub fn new(code: i64, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code,
            message: message.into(),
            retryable,
        }
    }
}

/// RPC / event error code constants (§24.2).
pub mod codes {
    pub const SESSION_NOT_FOUND: i64 = 1001;
    pub const UNAUTHORIZED: i64 = 1002;
    pub const SCOPE_DENIED: i64 = 1003;
    pub const APPROVAL_REQUIRED: i64 = 1004;
    /// Also serves as `TOOL_CAPABILITY_DENIED` (§24.2 collapses both).
    pub const TOOL_NOT_FOUND: i64 = 1005;
    pub const BUDGET_EXCEEDED: i64 = 1006;
    pub const BUSY: i64 = 1007;
    pub const INTENT_VERSION_STALE: i64 = 1008;
    pub const TASK_GATE_UNMET: i64 = 1009;
    pub const REPLAY_READONLY: i64 = 1010;
    pub const CHECKPOINT_WAITING: i64 = 1011;
    pub const ATTRIBUTION_MISS: i64 = 1012;
    /// §11 / §24.2 (M7 A5): the self-update flow could not run — `[update].enabled`
    /// is off, no signing key is configured, or the durable manifest queue is
    /// unreachable. An operator/config condition, not a per-turn adjudication.
    pub const UPDATE_UNAVAILABLE: i64 = 1013;
    /// §11 / §24.2 (M7 B4): no skill is registered under the requested id (or it is
    /// not reachable from the caller's scope). Distinct from 1005, which is a missing
    /// *tool* — a skill that never loaded and a tool the registry lacks are different
    /// answers a panel must not collapse.
    pub const SKILL_NOT_FOUND: i64 = 1014;
    /// §11 / §24.2 (M7 B4): an action was refused by a skill's own authority — the
    /// `SkillMeta::allowed_tools` closed set rejecting a tool the skill may not drive
    /// (§13 red line). A per-skill adjudication, so it is not 1003 (tenant) nor 1005
    /// (no such tool).
    pub const SKILL_DENIED: i64 = 1015;
    /// Storage-layer failures, including a turn closed by crash recovery
    /// (§15.2). Not part of the §24.2 RPC table; kept out of the 10xx
    /// attribution range collision by using the persistence block.
    pub const PERSISTENCE_INTERRUPTED: i64 = 2001;
    pub const PERSISTENCE_BACKEND: i64 = 2002;
    /// Upstream model failure carried by `assistant/attempt@1` and
    /// `turn/end@1`. Not in the §24.2 RPC table: the code describes the
    /// provider, not the harness.
    pub const LLM_PROVIDER: i64 = 3001;
    /// The turn was stopped by the caller (§22 cancel edge).
    pub const TURN_CANCELLED: i64 = 3002;
}

/// Errors raised by the scope tree (§16, §27): a malformed path at a trust
/// boundary, or an access attempt across tenants.
#[derive(Debug, Error)]
pub enum ScopeError {
    #[error("invalid scope: {0}")]
    Invalid(String),
    #[error("scope denied: {owner} cannot reach {target}")]
    Denied { owner: ScopeId, target: ScopeId },
}

/// Errors raised by the JSONL frame codec (§17.1 length prefix + checksum).
#[derive(Debug, Error)]
pub enum FrameError {
    #[error("io error while reading frame: {0}")]
    Io(#[from] std::io::Error),
    #[error("frame header truncated (need 8 bytes for length + crc)")]
    HeaderTruncated,
    #[error("frame payload truncated (declared {declared} bytes, got {got})")]
    PayloadTruncated { declared: usize, got: usize },
    #[error("frame checksum mismatch: expected {expected:08x}, actual {actual:08x}")]
    ChecksumMismatch { expected: u32, actual: u32 },
    #[error("frame payload exceeds MAX_FRAME_LEN ({0} bytes)")]
    TooLarge(usize),
    #[error("frame is not terminated by \\n")]
    MissingNewline,
    #[error("invalid JSON in frame: {0}")]
    InvalidJson(#[from] serde_json::Error),
}

/// Crate-wide error type used by `harness-core` public APIs.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("config error: {0}")]
    Config(String),
    #[error("session not found: {0}")]
    SessionNotFound(String),
    #[error("unknown tool: {0}")]
    UnknownTool(String),
    #[error("busy: a turn is already running in this session")]
    Busy,
    #[error("persistence error: {0}")]
    Persistence(String),
    /// Cross-tenant refusal (§16). Carries no new wire code: RPC maps it to the
    /// existing `SCOPE_DENIED` (1003, §24.2).
    #[error("scope denied: {0}")]
    ScopeDenied(String),
    /// A turn is suspended on an armed checkpoint (§22.1), so the session cannot
    /// take another one. Maps to `CHECKPOINT_WAITING` (1011, §24.2) — and takes
    /// precedence over `Busy` (1007) on the send path, which is what makes 1011
    /// reachable at all.
    #[error("checkpoint waiting: {0}")]
    CheckpointWaiting(String),
    /// No checkpoint with that id (§14.3). Not an RPC code of its own: mapped to
    /// invalid-params by the server.
    #[error("checkpoint not found: {0}")]
    CheckpointNotFound(String),
    /// An event identity does not resolve in the session (§14.3 anchor, §32
    /// attribution, §34 replay). Mapped to invalid-params, not a new code.
    #[error("event not found: {0}")]
    EventNotFound(String),
    /// No change block covers that `(file, line)` (§32 attribution). Maps to
    /// `ATTRIBUTION_MISS` (1012, §24.2) — a real answer to "who changed this
    /// line", not a failure to answer it, which is why it has its own code.
    #[error("attribution miss: {0}")]
    AttributionMiss(String),
    /// The attribution index rejected a block: an inverted range, or a
    /// `supersedes` link to a change this session never recorded (§32). Not an
    /// RPC code of its own; the server reports it as a bad request.
    #[error("attribution error: {0}")]
    Attribution(String),
    /// A task may not start because an upstream task has no passed run at the level
    /// its DAG edge names (§33). Maps to `TASK_GATE_UNMET` (1009, §24.2), and is
    /// spelled by exactly one function — `GateLedger::require_can_start` — so the
    /// core, orchestration and RPC paths cannot drift into three sentences.
    #[error("task gate unmet: {0}")]
    TaskGateUnmet(String),
    /// No verification run / task by that id is known to this session (§33). Also
    /// 1009: §24.2 collapses `TASK_NOT_FOUND` and `TASK_GATE_UNMET` into one code,
    /// because both answers mean "the orchestration you are addressing is not here".
    #[error("task not found: {0}")]
    TaskNotFound(String),
    /// The gate runner itself failed — no runner wired, a command that could not
    /// start. Not a red light (§33 distinguishes a failing command from a harness that
    /// cannot run one), and not an RPC code of its own.
    #[error("gate error: {0}")]
    Gate(String),
    /// A replay could not be expressed: an empty instruction, an unknown `replay_id`, a
    /// branch that is not finished, a branch over its event budget (§34). Not an RPC code
    /// of its own — the server reports those as invalid-params, because the request asked
    /// for something this session cannot do.
    #[error("replay error: {0}")]
    Replay(String),
    /// A write was attempted through a branch handle that has not been promoted (§34
    /// 「分支默认只读，提升后才可写」). Maps to `REPLAY_READONLY` (1010, §24.2), and is
    /// spelled by exactly one function — [`Session::ensure_writable`](crate::Session::ensure_writable)
    /// — so a refused `session/send`, `tools/call` and turn claim all quote the same
    /// sentence. Like 1009 it is an adjudication, not a failure of the harness.
    #[error("replay branch is read-only: {0}")]
    ReplayReadonly(String),
    /// `intent/update` named a base version that is behind the intent's current head (§14.1
    /// 「intent 版本单调、旧版不可编辑」). Maps to `INTENT_VERSION_STALE` (1008, §24.2): a
    /// revise is appended against the head, so a caller holding a stale version would silently
    /// fork the intent chain — the refusal makes them re-read first. This is the code's only
    /// production point; nothing else in §24.2 emits it.
    #[error("intent version stale: {0}")]
    IntentVersionStale(String),
}

pub type Result<T, E = CoreError> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_info_serializes_with_expected_shape() {
        let e = ErrorInfo::new(codes::SESSION_NOT_FOUND, "not found", false);
        let v = serde_json::to_value(&e).unwrap();
        assert_eq!(v["code"], 1001);
        assert_eq!(v["message"], "not found");
        assert_eq!(v["retryable"], false);
    }
}
