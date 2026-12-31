//! Tool trait + schema + context types (see architecture §5, §28).
//!
//! `Tool::run` returns a text blob and a `truncated` flag. §5.2 landed with M2,
//! so a tool now also receives the execution boundary it is allowed to use.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use harness_core::event_bus::EventBus;
use harness_core::ids::SessionId;
use harness_sandbox::SandboxSpec;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use thiserror::Error;

use crate::registry::ToolName;
use harness_sandbox::Sandbox;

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
    /// Capability hint for §13 approval — M2 uses it to deny by default.
    #[serde(default)]
    pub network: bool,
}

/// Per-invocation execution context handed to `Tool::run`.
pub struct ToolContext<'a> {
    pub workspace_root: &'a Path,
    /// Optional per-tool scratch dir under `.harness/tool-scratch/<call_id>`.
    pub scratch_dir: Option<PathBuf>,
    /// The §5.2 boundary a dangerous tool must run behind. `None` means the
    /// host wired no sandbox, and such a tool has to refuse instead of
    /// executing bare.
    pub sandbox: Option<&'a Arc<dyn Sandbox>>,
    /// Limits resolved by the §23 `sandbox_prepare` stage. A tool that runs
    /// anything outside the process inherits these instead of picking its own.
    pub sandbox_spec: SandboxSpec,
    /// Live fan-out bus the §23 approval stage publishes `approval/*` events
    /// onto (§5.1, §13). `None` when the host wires no event stream.
    pub event_bus: Option<&'a EventBus>,
    /// M8-A: the session that owns this tool call, when the caller knows one.
    /// `Some` on the loop-dispatched path (`RegistryInvoker::invoke_in` and
    /// `run_tool_with_session`), `None` for a bare `invoke` (a plugin hot-replace
    /// probe, a tools/list-driven manual call). Orchestration tools use it to
    /// reach the parent session's `Orchestrator`; most builtins ignore it.
    pub session_id: Option<SessionId>,
}

impl<'a> ToolContext<'a> {
    pub fn new(workspace_root: &'a Path) -> Self {
        Self {
            workspace_root,
            scratch_dir: None,
            sandbox: None,
            sandbox_spec: SandboxSpec::default(),
            event_bus: None,
            session_id: None,
        }
    }

    pub fn sandboxed(workspace_root: &'a Path, sandbox: &'a Arc<dyn Sandbox>) -> Self {
        Self {
            sandbox: Some(sandbox),
            ..Self::new(workspace_root)
        }
    }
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
    /// The §23 `execute` stage may re-issue a call that hit this (§7-2).
    /// `partial` keeps whatever the command printed before it ran out of time:
    /// a truncated build log is still information (§12).
    #[error("timed out after {ms} ms")]
    TimedOut { ms: u64, partial: String },
    /// The sandbox itself failed (missing backend, spawn or mount error).
    #[error("sandbox failure: {0}")]
    Sandbox(String),
    /// A plugin-supplied tool whose owning plugin was unloaded or hot-replaced
    /// out from under a holder of the old handle (§30, M7 A2). Distinct from an
    /// execution failure: the tool was withdrawn, not broken, so it is never
    /// retried and never reaches the plugin's code.
    #[error("plugin unavailable: {0}")]
    PluginUnavailable(String),
    #[error("tool execution failed: {0}")]
    Other(String),
}

impl ToolError {
    /// The message handed to the model: the failure plus any partial output.
    pub fn detail(&self) -> String {
        match self {
            ToolError::TimedOut { ms, partial } if !partial.is_empty() => {
                format!("timed out after {ms} ms; partial output:\n{partial}")
            }
            other => other.to_string(),
        }
    }

    /// Transient enough that the `execute` stage should try again (§23).
    pub fn retryable(&self) -> bool {
        match self {
            ToolError::TimedOut { .. } => true,
            ToolError::Io(e) => matches!(
                e.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
            ),
            _ => false,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            ToolError::InvalidArguments(_) => "invalid_arguments",
            ToolError::Io(_) => "io",
            ToolError::PathEscapesRoot => "path_escapes_root",
            ToolError::Serde(_) => "serde",
            ToolError::TimedOut { .. } => "timed_out",
            ToolError::Sandbox(_) => "sandbox",
            ToolError::PluginUnavailable(_) => "plugin_unavailable",
            ToolError::Other(_) => "other",
        }
    }
}

pub type ToolResult = Result<ToolOutput, ToolError>;

/// A runnable tool. Implementations must be `Send + Sync` so the registry can
/// be shared across concurrent sessions in later milestones.
#[async_trait]
pub trait Tool: Send + Sync {
    fn schema(&self) -> ToolSchema;
    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult;

    /// §32: the workspace-relative paths this call is expected to write, when the tool
    /// can say. The `post_process` stage snapshots exactly these on both sides of
    /// `execute` and diffs them, so declaring a path is what makes `fs.write`
    /// attributable without reading the whole tree. The default is "nothing", which is
    /// also the honest answer for a read-only tool.
    fn touched_paths(&self, _args: &JsonValue, _ctx: &ToolContext<'_>) -> Vec<PathBuf> {
        Vec::new()
    }

    /// §32: true when the call may write anywhere in the workspace and therefore cannot
    /// declare its targets, so the pipeline has to compare a bounded tree snapshot
    /// instead ([`crate::diff::snapshot_workspace`]). A tool that only reads must stay
    /// `false`, or every call pays for two walks.
    fn writes_anywhere(&self) -> bool {
        false
    }

    /// §13: true when the call only reads workspace/system state and produces no side
    /// effects. The server reads this off the live tool registry to auto-allow such
    /// tools under a `RequireConfirm` default, so an operator is not gated on every
    /// filesystem read while writes and command execution still raise a card. The
    /// single source of truth is the tool itself: renaming or adding a read-only tool
    /// cannot silently drift from a hardcoded name list. Default `false` is the
    /// conservative answer, so a tool that does not opt in stays approval-gated and
    /// unknown plugin/MCP tools never self-exempt.
    fn read_only(&self) -> bool {
        false
    }
}
