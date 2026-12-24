//! Errors and the wire-level `ErrorInfo` shape used inside event payloads
//! (§17.2 field convention). RPC error codes (§24.2) are defined here as
//! constants so both event payloads and RPC replies share the same numbering.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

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

/// RPC / event error code constants (subset for M1; §24.2).
pub mod codes {
    pub const SESSION_NOT_FOUND: i64 = 1001;
    pub const UNAUTHORIZED: i64 = 1002;
    pub const SCOPE_DENIED: i64 = 1003;
    pub const APPROVAL_REQUIRED: i64 = 1004;
    pub const TOOL_NOT_FOUND: i64 = 1005;
    pub const BUDGET_EXCEEDED: i64 = 1006;
    pub const BUSY: i64 = 1007;
    // 1008–1012 land with §31.3-⑤ consumers.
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
