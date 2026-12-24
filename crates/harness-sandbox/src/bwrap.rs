//! Bubblewrap backend (Linux, §5.2).
//!
//! The whole filesystem is bind-mounted read-only, only the paths the spec
//! lists are made writable, `/tmp` is a fresh tmpfs, and the network namespace
//! is dropped unless the caller asks for it. Because the command runs in a new
//! pid namespace with `--die-with-parent`, anything it backgrounds dies with
//! the sandbox instead of lingering on the host.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use tokio::process::Command;
use tokio::sync::OnceCell;

use crate::exec::supervise;
use crate::types::{
    resolve_env, sanitize_within, Sandbox, SandboxError, SandboxOutput, SandboxResult, SandboxSpec,
};
use harness_core::config::SandboxConfig;

const BINARY: &str = "bwrap";
/// A probe must be quick: `build()` falls back to the local backend.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
static USABLE: OnceCell<bool> = OnceCell::const_new();

/// The real boundary on Linux.
#[derive(Debug, Clone)]
pub struct BwrapSandbox {
    workspace: PathBuf,
    env_passthrough: Vec<String>,
}

impl BwrapSandbox {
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

    pub fn with_env_passthrough(mut self, names: Vec<String>) -> Self {
        self.env_passthrough = names;
        self
    }

    pub fn workspace(&self) -> &Path {
        &self.workspace
    }

    /// Is a usable bubblewrap here?
    ///
    /// Checks the binary *and* runs a throwaway sandbox, because a present
    /// `bwrap` still cannot work when the host refuses nested user namespaces
    /// (this crate's own CI runs inside a container). The answer is cached.
    pub async fn available() -> bool {
        *USABLE.get_or_init(probe).await
    }

    fn args_for(&self, spec: &SandboxSpec) -> Vec<String> {
        let env = resolve_env(spec, &self.env_passthrough);
        bwrap_args(spec, &env)
    }
}

/// Translate a spec into bubblewrap flags.
///
/// Split out of [`Sandbox::run`] so the mapping is testable without an
/// installed bubblewrap — which is the common case on CI runners.
pub fn bwrap_args(spec: &SandboxSpec, env: &[(String, String)]) -> Vec<String> {
    let mut args: Vec<String> = vec![
        // Everything exists, nothing changes unless it is on the bind list.
        "--ro-bind".into(),
        "/".into(),
        "/".into(),
        "--dev".into(),
        "/dev".into(),
        "--proc".into(),
        "/proc".into(),
        "--tmpfs".into(),
        "/tmp".into(),
    ];
    for path in &spec.writable_paths {
        args.push("--bind".into());
        args.push(path.display().to_string());
        args.push(path.display().to_string());
    }
    args.push("--unshare-all".into());
    if spec.network {
        // After --unshare-all, so it re-opens only the network namespace.
        args.push("--share-net".into());
    }
    args.push("--die-with-parent".into());
    // No controlling terminal to inject keystrokes through.
    args.push("--new-session".into());
    args.push("--clearenv".into());
    for (key, value) in env {
        args.push("--setenv".into());
        args.push(key.clone());
        args.push(value.clone());
    }
    args.push("--chdir".into());
    args.push(spec.cwd.display().to_string());
    args.push("--".into());
    args.extend(spec.argv.iter().cloned());
    args
}

#[async_trait]
impl Sandbox for BwrapSandbox {
    fn name(&self) -> &'static str {
        "bwrap"
    }

    async fn run(&self, spec: SandboxSpec) -> SandboxResult<SandboxOutput> {
        if !Self::available().await {
            return Err(SandboxError::BackendUnavailable(
                "bubblewrap is missing or cannot create namespaces here".into(),
            ));
        }
        let timeout = spec.timeout;
        let max_output_bytes = spec.max_output_bytes;
        let spec = sanitize_within(&self.workspace, &spec)?;
        let args = self.args_for(&spec);
        let mut cmd = Command::new(BINARY);
        cmd.args(&args);
        // bwrap reads no input; a command that expects a tty just fails fast.
        cmd.stdin(Stdio::null());
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd.kill_on_drop(true);
        let child = cmd
            .spawn()
            .map_err(|e| SandboxError::Spawn(format!("{BINARY}: {e}")))?;
        supervise(child, timeout, max_output_bytes).await
    }
}

/// `bwrap --version`, then one throwaway sandbox.
async fn probe() -> bool {
    if !matches!(run_probe(&["--version".to_string()]).await, Some(Ok(()))) {
        return false;
    }
    // The flags are the ones `bwrap_args` emits for a minimal spec, so a host
    // that allows --version but blocks unprivileged user namespaces is caught.
    let canary = [
        "--ro-bind",
        "/",
        "/",
        "--dev",
        "/dev",
        "--proc",
        "/proc",
        "--tmpfs",
        "/tmp",
        "--unshare-all",
        "--die-with-parent",
        "--clearenv",
        "--",
        "/bin/sh",
        "-c",
        "exit 0",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect::<Vec<String>>();
    match run_probe(&canary).await {
        Some(Ok(())) => true,
        Some(Err(why)) => {
            tracing::debug!(reason = %why, "bubblewrap cannot sandbox a trivial command here");
            false
        }
        None => false,
    }
}

/// `Err` carries whatever the backend printed, for the debug log.
async fn run_probe(args: &[String]) -> Option<Result<(), String>> {
    let mut cmd = Command::new(BINARY);
    cmd.args(args);
    // Nothing is read and nothing is written, so no pipe can wedge the probe.
    cmd.stdin(Stdio::null());
    cmd.stdout(Stdio::null());
    cmd.stderr(Stdio::piped());
    cmd.kill_on_drop(true);
    let child = match cmd.spawn() {
        Ok(child) => child,
        // bwrap is not installed.
        Err(_) => return None,
    };
    match tokio::time::timeout(PROBE_TIMEOUT, child.wait_with_output()).await {
        Ok(Ok(output)) if output.status.success() => Some(Ok(())),
        Ok(Ok(output)) => Some(Err(String::from_utf8_lossy(&output.stderr)
            .trim()
            .to_string())),
        // Timed out or unwaitable: unusable, and `kill_on_drop` cleaned up.
        Ok(Err(e)) => Some(Err(e.to_string())),
        Err(_elapsed) => Some(Err("probe timed out".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn spec() -> SandboxSpec {
        SandboxSpec::new(vec!["/bin/sh".into(), "-c".into(), "true".into()])
            .cwd(PathBuf::from("/ws"))
            .writable(PathBuf::from("/ws/out"))
            .timeout(Duration::from_millis(500))
    }

    #[test]
    fn a_disabled_network_still_shares_nothing() {
        let args = bwrap_args(&spec(), &[("PATH".into(), "/bin".into())]);
        let joined = args.join(" ");
        assert!(joined.contains("--ro-bind / /"), "{joined}");
        assert!(joined.contains("--unshare-all"), "{joined}");
        assert!(!joined.contains("--share-net"), "{joined}");
        assert!(joined.contains("--die-with-parent"), "{joined}");
    }

    #[test]
    fn an_enabled_network_reopens_only_the_network_namespace() {
        let args = bwrap_args(&spec().network(true), &[]);
        let joined = args.join(" ");
        assert!(joined.contains("--unshare-all --share-net"), "{joined}");
        // --share-net must come after --unshare-all to have any effect.
        assert!(
            args.iter().position(|a| a == "--share-net").unwrap()
                > args.iter().position(|a| a == "--unshare-all").unwrap(),
            "{joined}"
        );
    }

    #[test]
    fn only_listed_paths_are_writable_and_the_command_follows_a_separator() {
        let args = bwrap_args(&spec(), &[]);
        let text = args.join(" ");
        assert!(text.contains("--bind /ws/out /ws/out"), "{text}");
        assert!(!text.contains("--bind /etc"), "{text}");
        let dash = args.iter().rposition(|a| a == "--").unwrap();
        assert_eq!(&args[dash + 1..], &["/bin/sh", "-c", "true"]);
        assert!(args[..dash].contains(&"--chdir".to_string()));
        assert_eq!(args[dash - 1], "/ws");
    }

    #[test]
    fn the_child_environment_is_the_resolved_one_not_the_host_s() {
        let args = bwrap_args(&spec(), &[("PATH".into(), "/bin".into())]);
        let text = args.join(" ");
        assert!(text.contains("--clearenv"), "{text}");
        assert!(text.contains("--setenv PATH /bin"), "{text}");
    }

    #[tokio::test]
    async fn a_missing_backend_reports_unavailable_instead_of_running_anyway() {
        // On a host without usable bubblewrap the backend must refuse rather
        // than quietly behave like the local one (§5.2).
        if BwrapSandbox::available().await {
            return;
        }
        let sb = BwrapSandbox::new("/");
        let err = sb.run(spec()).await.unwrap_err();
        assert!(matches!(err, SandboxError::BackendUnavailable(_)), "{err}");
    }
}
