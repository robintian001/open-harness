//! `bash` — run a shell command behind the §5.2 sandbox.
//!
//! This tool never executes anything by itself: it builds a [`SandboxSpec`] from
//! the pipeline's prepared limits and hands it to the wired backend. With no
//! backend, or when the backend reports it cannot sandbox here, the call fails —
//! running the command bare is not an option, which is why `bash` is also off by
//! default until §13 approval lands (M3).

use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use harness_sandbox::SandboxSpec;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::builtin::fs_read::resolve_within;
use crate::registry::ToolName;
use crate::tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};

/// Longest a model may ask a command to run.
pub const MAX_TIMEOUT_MS: u64 = 10 * 60 * 1000;

#[derive(Debug, Deserialize)]
struct Args {
    command: String,
    /// Working directory, relative to the workspace root.
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

pub struct BashTool;

impl BashTool {
    pub fn new() -> Self {
        Self
    }

    /// argv for one command line. A real shell is the point of this tool, so the
    /// command string goes to it verbatim rather than being split here.
    fn argv(command: &str) -> Vec<String> {
        #[cfg(windows)]
        {
            vec!["cmd".to_string(), "/C".to_string(), command.to_string()]
        }
        #[cfg(not(windows))]
        {
            vec!["/bin/sh".to_string(), "-c".to_string(), command.to_string()]
        }
    }

    /// Resolve the arguments into a spec on top of what `sandbox_prepare`
    /// provided. Split out so the policy is testable without a backend.
    fn spec_for(ctx: &ToolContext<'_>, args: &Args) -> Result<SandboxSpec, ToolError> {
        let root = ctx.workspace_root.canonicalize().map_err(ToolError::Io)?;
        let cwd = match &args.cwd {
            // A caller-supplied directory has to satisfy the same prefix promise
            // the file tools make (§5.2).
            Some(rel) => resolve_within(ctx.workspace_root, Path::new(rel))?,
            None => root.clone(),
        };
        if !cwd.is_dir() {
            return Err(ToolError::InvalidArguments(format!(
                "working directory does not exist: {}",
                cwd.display()
            )));
        }
        // The pipeline resolved the budget; a command may only shorten it.
        let budget = ctx.sandbox_spec.timeout;
        let timeout = match args.timeout_ms {
            Some(ms) => Duration::from_millis(ms.clamp(1, MAX_TIMEOUT_MS)).min(budget),
            None => budget,
        };
        let mut spec = SandboxSpec {
            argv: Self::argv(&args.command),
            cwd,
            timeout,
            ..ctx.sandbox_spec.clone()
        };
        if spec.writable_paths.is_empty() {
            spec.writable_paths.push(root);
        }
        Ok(spec)
    }
}

impl Default for BashTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for BashTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("bash"),
            description: "Run a shell command in the workspace through the sandbox".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "Command line passed to the shell."
                    },
                    "cwd": {
                        "type": "string",
                        "description": "Working directory relative to the workspace root."
                    },
                    "timeout_ms": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_TIMEOUT_MS,
                        "description": "Kill the command after this long (default: the sandbox limit)."
                    }
                },
                "required": ["command"],
                "additionalProperties": false
            }),
            // §5.2 + §13: needs a boundary, and stays off until it is authorised.
            dangerous: true,
            needs_sandbox: true,
            network: false,
        }
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let parsed: Args =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        if parsed.command.trim().is_empty() {
            return Err(ToolError::InvalidArguments("command is empty".into()));
        }
        let Some(sandbox) = ctx.sandbox else {
            return Err(ToolError::Other("sandbox unavailable".into()));
        };
        let spec = Self::spec_for(ctx, &parsed)?;
        let budget = spec.timeout;

        let out = sandbox
            .run(spec)
            .await
            .map_err(|e| ToolError::Sandbox(e.to_string()))?;

        if out.timed_out {
            // Retryable: a command that was slow under load may finish on a
            // second attempt (§23 `execute`).
            return Err(ToolError::TimedOut {
                ms: budget.as_millis() as u64,
                partial: out.combined(),
            });
        }

        let mut text = String::new();
        if !out.stdout.is_empty() {
            text.push_str(&out.stdout);
            if !text.ends_with('\n') {
                text.push('\n');
            }
        }
        if !out.stderr.is_empty() {
            text.push_str("stderr:\n");
            text.push_str(&out.stderr);
            if !text.ends_with('\n') {
                text.push('\n');
            }
        }
        match out.exit_code {
            Some(0) => {}
            Some(code) => text.push_str(&format!("exit code: {code}\n")),
            None => text.push_str("exit code: killed by signal\n"),
        }
        if text.trim().is_empty() {
            text = "(no output)".into();
        }
        // A failing command is information, not a pipeline failure: the exit code
        // is in the text so the model can react to it (§23).
        Ok(ToolOutput::text(text, out.truncated))
    }

    /// §32: a shell can rewrite anything under the workspace, so it cannot declare its
    /// targets and the pipeline compares a bounded tree snapshot around the call
    /// instead. A command whose writes land outside the mounted workspace — a sandbox
    /// with its own filesystem, or a path under `$HOME` — yields no hunks, which is the
    /// honest answer rather than a guess.
    fn writes_anywhere(&self) -> bool {
        true
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use harness_sandbox::{LocalSandbox, Sandbox};
    use serde_json::json;
    use std::sync::Arc;

    fn ctx_with<'a>(root: &'a Path, sandbox: &'a Arc<dyn Sandbox>) -> ToolContext<'a> {
        let spec = SandboxSpec {
            cwd: root.to_path_buf(),
            writable_paths: vec![root.to_path_buf()],
            timeout: Duration::from_secs(20),
            ..SandboxSpec::default()
        };
        ToolContext {
            workspace_root: root,
            scratch_dir: None,
            sandbox: Some(sandbox),
            sandbox_spec: spec,
            event_bus: None,
            session_id: None,
        }
    }

    #[tokio::test]
    async fn runs_in_the_workspace_and_reports_what_the_command_printed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("x.txt"), b"1\n2\n3\n").unwrap();
        let sandbox: Arc<dyn Sandbox> = Arc::new(LocalSandbox::new(dir.path()));
        let out = BashTool::new()
            .run(
                &ctx_with(dir.path(), &sandbox),
                json!({"command": "wc -l < x.txt"}),
            )
            .await
            .unwrap();
        assert_eq!(out.as_str().trim(), "3");
    }

    #[tokio::test]
    async fn a_failing_command_still_returns_its_output_and_code() {
        let dir = tempfile::tempdir().unwrap();
        let sandbox: Arc<dyn Sandbox> = Arc::new(LocalSandbox::new(dir.path()));
        let out = BashTool::new()
            .run(
                &ctx_with(dir.path(), &sandbox),
                json!({"command": "echo out; echo err >&2; exit 3"}),
            )
            .await
            .unwrap();
        assert!(out.as_str().contains("out"), "{}", out.as_str());
        assert!(out.as_str().contains("err"), "{}", out.as_str());
        assert!(out.as_str().contains("exit code: 3"), "{}", out.as_str());
    }

    #[tokio::test]
    async fn writes_land_in_the_workspace() {
        let dir = tempfile::tempdir().unwrap();
        let sandbox: Arc<dyn Sandbox> = Arc::new(LocalSandbox::new(dir.path()));
        BashTool::new()
            .run(
                &ctx_with(dir.path(), &sandbox),
                json!({"command": "printf made > built.txt"}),
            )
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("built.txt")).unwrap(),
            "made"
        );
    }

    #[tokio::test]
    async fn a_command_that_overruns_its_time_is_a_retryable_failure() {
        let dir = tempfile::tempdir().unwrap();
        let sandbox: Arc<dyn Sandbox> = Arc::new(LocalSandbox::new(dir.path()));
        let err = BashTool::new()
            .run(
                &ctx_with(dir.path(), &sandbox),
                json!({"command": "echo starting; sleep 10", "timeout_ms": 300}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::TimedOut { .. }), "{err}");
        assert!(err.retryable(), "a timeout must be retryable (§23)");
        assert!(err.detail().contains("starting"), "{}", err.detail());
    }

    #[tokio::test]
    async fn without_a_backend_the_tool_refuses_to_run() {
        let dir = tempfile::tempdir().unwrap();
        let mut bare = ToolContext::new(dir.path());
        bare.sandbox_spec.cwd = dir.path().to_path_buf();
        let err = BashTool::new()
            .run(&bare, json!({"command": "touch nope"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Other(_)), "{err}");
        assert_eq!(
            err.to_string(),
            "tool execution failed: sandbox unavailable"
        );
        assert!(!dir.path().join("nope").exists());
    }

    #[tokio::test]
    async fn an_empty_command_is_not_sent_to_the_shell() {
        let dir = tempfile::tempdir().unwrap();
        let sandbox: Arc<dyn Sandbox> = Arc::new(LocalSandbox::new(dir.path()));
        let err = BashTool::new()
            .run(&ctx_with(dir.path(), &sandbox), json!({"command": "   "}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)), "{err}");
    }

    #[test]
    fn the_resolved_spec_shortens_but_never_lengthens_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        let args = Args {
            command: "true".into(),
            cwd: None,
            timeout_ms: Some(60_000),
        };
        let spec = SandboxSpec {
            cwd: dir.path().to_path_buf(),
            writable_paths: vec![dir.path().to_path_buf()],
            timeout: Duration::from_secs(5),
            ..SandboxSpec::default()
        };
        let ctx = ToolContext {
            workspace_root: dir.path(),
            scratch_dir: None,
            sandbox: None,
            sandbox_spec: spec,
            event_bus: None,
            session_id: None,
        };
        let resolved = BashTool::spec_for(&ctx, &args).unwrap();
        assert_eq!(resolved.timeout, Duration::from_secs(5));
        assert_eq!(resolved.writable_paths, vec![dir.path().to_path_buf()]);
        assert_eq!(resolved.argv.last().unwrap(), "true");
    }

    #[test]
    fn a_working_directory_outside_the_workspace_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let args = Args {
            command: "pwd".into(),
            cwd: Some("../etc".into()),
            timeout_ms: None,
        };
        let ctx = ToolContext {
            workspace_root: dir.path(),
            scratch_dir: None,
            sandbox: None,
            sandbox_spec: SandboxSpec::default().cwd(dir.path().to_path_buf()),
            event_bus: None,
            session_id: None,
        };
        let err = BashTool::spec_for(&ctx, &args).unwrap_err();
        assert!(matches!(err, ToolError::PathEscapesRoot), "{err}");
    }
}
