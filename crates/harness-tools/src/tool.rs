//! Tool trait + schema + context types (see architecture §5, §28).
//!
//! M1 keeps the surface minimal: `Tool::run` returns a text blob and a
//! `truncated` flag; structured / binary output lands with the sandbox work
//! in §5.2.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use thiserror::Error;

use crate::registry::ToolName;

/// JSON-Schema describing a tool's arguments, embedded verbatim in the
/// `tools[]` field sent to the LLM.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct ToolSchema {
    pub name: ToolName,
    pub description: String,
    /// JSON Schema for `arguments`.
    pub parameters: JsonValue,
    /// Reserved for §5.2 sandbox preparation; M1 always `false`.
    #[serde(default)]
    pub dangerous: bool,
    #[serde(default)]
    pub needs_sandbox: bool,
    /// Capability hint for §13 approval — M1 ignores.
    #[serde(default)]
    pub network: bool,
}

/// Per-invocation execution context handed to `Tool::run`.
pub struct ToolContext<'a> {
    pub workspace_root: &'a Path,
    /// Optional per-tool scratch dir under `.harness/tool-scratch/<call_id>`.
    pub scratch_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolOutput {
    Text { content: String, truncated: bool },
}

impl ToolOutput {
    pub fn text(content: impl Into<String>, truncated: bool) -> Self {
        ToolOutput::Text {
            content: content.into(),
            truncated,
        }
    }
    pub fn as_str(&self) -> &str {
        match self {
            ToolOutput::Text { content, .. } => content.as_str(),
        }
    }
}

#[derive(Debug, Error)]
pub enum ToolError {
    #[error("invalid arguments: {0}")]
    InvalidArguments(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("path escapes workspace root")]
    PathEscapesRoot,
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("tool execution failed: {0}")]
    Other(String),
}

pub type ToolResult = Result<ToolOutput, ToolError>;

/// A runnable tool. Implementations must be `Send + Sync` so the registry can
/// be shared across concurrent sessions in later milestones.
#[async_trait]
pub trait Tool: Send + Sync {
    fn schema(&self) -> ToolSchema;
    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult;
}
