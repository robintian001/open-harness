//! The always-available backend: a restricted child process (§5.2).
//!
//! This is the weakest boundary and is honest about it. It pins the working
//! directory inside the workspace, hands the child a stripped environment,
//! kills it when the timeout expires and caps what it can print. It cannot
//! stop an arbitrary command from writing elsewhere on the filesystem or from
//! opening a socket — that is what [`crate::BwrapSandbox`] is for, and why the
//! bash tool stays off by default until approval lands (§13, M3).

use std::path::{Path, PathBuf};
use std::process::Stdio;

use async_trait::async_trait;
use tokio::process::Command;

use crate::exec::supervise;
use crate::types::{
    resolve_env, sanitize_within, Sandbox, SandboxError, SandboxOutput, SandboxResult, SandboxSpec,
};
use harness_core::config::SandboxConfig;

/// Restricted local execution, available on every platform.
#[derive(Debug, Clone)]
pub struct LocalSandbox {
    workspace: PathBuf,
    env_passthrough: Vec<String>,
}

impl LocalSandbox {
    pub fn new(workspace: impl Into<PathBuf>) -> Self {
        Self {
            workspace: workspace.into(),
            env_passthrough: Vec::new(),
        }
    }

    pub fn from_config(cfg: &SandboxConfig, workspace: impl Into<PathBuf>) -> Self {
        Self {
            workspace: workspace.into(),
            env_passthrough: cfg.env_passthrough.clone(),
        }
    }

    /// Variables beyond [`crate::types::ENV_ALLOWLIST`] copied into the child.
    pub fn with_env_passthrough(mut self, names: Vec<String>) -> Self {
        self.env_passthrough = names;
        self
    }

    pub fn workspace(&self) -> &Path {
        &self.workspace
    }

    /// Build the child command. Kept separate from [`Sandbox::run`] so the
    /// policy it encodes is readable and testable.
    pub(crate) fn prepare(&self, spec: &SandboxSpec) -> SandboxResult<Command> {
        let spec = sanitize_within(&self.workspace, spec)?;
        let mut cmd = Command::new(&spec.argv[0]);
        cmd.args(&spec.argv[1..]);
        cmd.current_dir(&spec.cwd);
        cmd.env_clear();
        for (key, value) in resolve_env(&spec, &self.env_passthrough) {
            cmd.env(key, value);
        }
        cmd.stdin(Stdio::null());
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        // A cancelled turn drops the future; the child must not outlive it.
        cmd.kill_on_drop(true);
        Ok(cmd)
    }
}

#[async_trait]
impl Sandbox for LocalSandbox {
    fn name(&self) -> &'static str {
        "local"
    }

    async fn run(&self, spec: SandboxSpec) -> SandboxResult<SandboxOutput> {
        let timeout = spec.timeout;
        let max_output_bytes = spec.max_output_bytes;
        let mut cmd = self.prepare(&spec)?;
        let child = cmd
            .spawn()
            .map_err(|e| SandboxError::Spawn(format!("{}: {e}", spec.argv[0])))?;
        supervise(child, timeout, max_output_bytes).await
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::Duration;

    fn spec(command: &str, ws: &Path) -> SandboxSpec {
        SandboxSpec::shell(command)
            .cwd(ws.to_path_buf())
            .writable(ws.to_path_buf())
            .timeout(Duration::from_secs(10))
    }

    #[tokio::test]
    async fn a_plain_command_reports_stdout_and_its_exit_code() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let out = sb.run(spec("echo pinned", ws.path())).await.unwrap();
        assert!(out.success(), "{out:?}");
        assert_eq!(out.stdout.trim(), "pinned");
        assert!(!out.truncated);
    }

    #[tokio::test]
    async fn a_failing_command_keeps_its_exit_code_and_stderr() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let out = sb
            .run(spec("echo bad >&2; exit 7", ws.path()))
            .await
            .unwrap();
        assert_eq!(out.exit_code, Some(7));
        assert_eq!(out.stderr.trim(), "bad");
        assert!(!out.timed_out);
    }

    #[tokio::test]
    async fn an_empty_argv_is_rejected_before_spawning() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let err = sb.run(SandboxSpec::new(vec![])).await.unwrap_err();
        assert!(matches!(err, SandboxError::EmptyCommand), "{err}");
    }

    #[tokio::test]
    async fn a_missing_working_directory_is_not_reported_as_an_escape() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let err = sb
            .run(spec("echo hi", ws.path()).cwd(ws.path().join("nope")))
            .await
            .unwrap_err();
        assert!(matches!(err, SandboxError::InvalidCwd(_)), "{err}");
    }
}
