//! Tool execution pipeline (§23 minimum subset).
//!
//! M1 stages:
//!   dispatch → validate → execute → record
//!
//! Skipped stages (capability, approval, sandbox_prepare, post_process) land
//! with M2/M3. The pipeline is intentionally synchronous per call so unit
//! tests stay cheap; the loop engine awaits each tool call before moving on.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use serde_json::Value as JsonValue;
use thiserror::Error;

use crate::registry::{ToolName, ToolRegistry};
use crate::tool::{ToolContext, ToolError, ToolOutput};

/// Outcome of a pipeline run. `ToolRecord` is what the loop appends as
/// `tool/result@1`.
#[derive(Debug, Clone)]
pub struct ToolRecord {
    pub tool_name: ToolName,
    pub duration_ms: u32,
    pub output: ToolOutput,
    pub status: ToolStatus,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolStatus {
    Ok,
    Error,
}

#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("tool not registered: {0}")]
    UnknownTool(String),
    #[error("arguments failed validation: {0}")]
    Validation(String),
    #[error("execution error: {0}")]
    Execution(#[from] ToolError),
}

/// M1 pipeline: locate the tool, sanity-check the arguments are a JSON
/// object, run it, and package the outcome as a `ToolRecord`.
pub async fn run(
    registry: &ToolRegistry,
    workspace_root: &Path,
    name: &ToolName,
    arguments: JsonValue,
) -> Result<ToolRecord, PipelineError> {
    // 1. dispatch
    let tool: Arc<dyn crate::tool::Tool> = registry
        .get(name)
        .ok_or_else(|| PipelineError::UnknownTool(name.to_string()))?;

    // 2. validate: M1 only requires arguments to be a JSON object (OpenAI
    // tool-call schema is object-typed). Deeper JSON-Schema validation
    // arrives with the full §23 pipeline.
    if !arguments.is_object() {
        return Err(PipelineError::Validation(
            "arguments must be a JSON object".into(),
        ));
    }

    // 3. execute
    let ctx = ToolContext {
        workspace_root,
        scratch_dir: None,
    };
    let started = Instant::now();
    let result = tool.run(&ctx, arguments).await;
    let duration_ms = started.elapsed().as_millis() as u32;

    // 4. record
    match result {
        Ok(output) => Ok(ToolRecord {
            tool_name: name.clone(),
            duration_ms,
            output,
            status: ToolStatus::Ok,
            error: None,
        }),
        Err(e) => Ok(ToolRecord {
            tool_name: name.clone(),
            duration_ms,
            output: ToolOutput::text(format!("error: {e}"), false),
            status: ToolStatus::Error,
            error: Some(e.to_string()),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtin::FsReadTool;
    use crate::registry::ToolRegistry;

    use serde_json::json;
    use std::io::Write;
    use tempfile::tempdir;

    #[tokio::test]
    async fn unknown_tool_returns_error() {
        let r = ToolRegistry::new();
        let err = run(&r, Path::new("."), &ToolName::new("no.such"), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PipelineError::UnknownTool(_)));
    }

    #[tokio::test]
    async fn non_object_arguments_are_rejected() {
        let mut r = ToolRegistry::new();
        r.register(Arc::new(FsReadTool::new())).unwrap();
        let err = run(&r, Path::new("."), &ToolName::new("fs.read"), json!("str"))
            .await
            .unwrap_err();
        assert!(matches!(err, PipelineError::Validation(_)));
    }

    #[tokio::test]
    async fn fs_read_success_returns_file_text() {
        let dir = tempdir().unwrap();
        let mut f = std::fs::File::create(dir.path().join("a.txt")).unwrap();
        f.write_all(b"hello").unwrap();
        drop(f);
        let mut r = ToolRegistry::new();
        r.register(Arc::new(FsReadTool::new())).unwrap();
        let rec = run(
            &r,
            dir.path(),
            &ToolName::new("fs.read"),
            json!({"path": "a.txt"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok);
        assert_eq!(rec.output.as_str(), "hello");
    }

    #[tokio::test]
    async fn fs_read_missing_file_records_error_status() {
        let dir = tempdir().unwrap();
        let mut r = ToolRegistry::new();
        r.register(Arc::new(FsReadTool::new())).unwrap();
        let rec = run(
            &r,
            dir.path(),
            &ToolName::new("fs.read"),
            json!({"path": "nope.txt"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Error);
        assert!(rec.error.is_some());
    }
}
