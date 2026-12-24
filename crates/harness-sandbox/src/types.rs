//! The execution boundary contract (§5.2).
//!
//! A sandbox runs one argv under a pinned working directory and a set of
//! limits. Backends differ in how much of that they can actually enforce:
//! [`crate::LocalSandbox`] only narrows the view it hands the child (env,
//! cwd, timeout, output caps) while [`crate::BwrapSandbox`] additionally
//! denies writes outside `writable_paths` and drops network access.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use thiserror::Error;

pub type SandboxResult<T> = Result<T, SandboxError>;

#[derive(Debug, Error)]
pub enum SandboxError {
    /// The backend cannot be used here (missing binary, no user
    /// namespaces). Callers fall back to a weaker boundary and warn.
    #[error("sandbox backend unavailable: {0}")]
    BackendUnavailable(String),
    #[error("failed to spawn the sandboxed command: {0}")]
    Spawn(String),
    #[error("sandbox I/O error: {0}")]
    Io(String),
    /// A path in the spec tried to leave the workspace — the one boundary the
    /// harness enforces on every backend (§5.2 red line).
    #[error("path escapes the workspace: {0}")]
    PathOutsideWorkspace(String),
    #[error("invalid working directory: {0}")]
    InvalidCwd(String),
    #[error("no command to run")]
    EmptyCommand,
}

/// One request to run a command behind a sandbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxSpec {
    /// Program plus arguments, executed directly (no host shell unless the
    /// caller asks for one via [`SandboxSpec::shell`]).
    pub argv: Vec<String>,
    pub cwd: PathBuf,
    /// Variables the caller adds on top of the allowlist.
    pub env: Vec<(String, String)>,
    pub timeout: Duration,
    /// Per-stream cap; anything past it is dropped and flagged (§12 pruning).
    pub max_output_bytes: usize,
    /// Directories the command may write to. Backends that cannot enforce
    /// this still reject paths outside the workspace.
    pub writable_paths: Vec<PathBuf>,
    pub network: bool,
}

impl Default for SandboxSpec {
    fn default() -> Self {
        Self {
            argv: Vec::new(),
            cwd: PathBuf::from("."),
            env: Vec::new(),
            timeout: Duration::from_secs(60),
            max_output_bytes: 64 * 1024,
            writable_paths: Vec::new(),
            network: false,
        }
    }
}

impl SandboxSpec {
    pub fn new(argv: Vec<String>) -> Self {
        Self {
            argv,
            ..Default::default()
        }
    }

    /// Run `command` through the platform shell.
    pub fn shell(command: impl Into<String>) -> Self {
        let command = command.into();
        #[cfg(windows)]
        let argv = vec!["cmd".to_string(), "/C".to_string(), command];
        #[cfg(not(windows))]
        let argv = vec!["/bin/sh".to_string(), "-c".to_string(), command];
        Self::new(argv)
    }

    pub fn cwd(mut self, path: impl Into<PathBuf>) -> Self {
        self.cwd = path.into();
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn max_output_bytes(mut self, n: usize) -> Self {
        self.max_output_bytes = n;
        self
    }

    pub fn writable(mut self, path: impl Into<PathBuf>) -> Self {
        self.writable_paths.push(path.into());
        self
    }

    pub fn network(mut self, on: bool) -> Self {
        self.network = on;
        self
    }

    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }
}

/// What a sandboxed run produced.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SandboxOutput {
    pub stdout: String,
    pub stderr: String,
    /// `None` when the process was killed and reported no status.
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub truncated: bool,
}

impl SandboxOutput {
    pub fn success(&self) -> bool {
        !self.timed_out && self.exit_code == Some(0)
    }

    /// Both streams, stderr after stdout, for tool results.
    pub fn combined(&self) -> String {
        if self.stderr.is_empty() {
            self.stdout.clone()
        } else if self.stdout.is_empty() {
            self.stderr.clone()
        } else {
            format!("{}{}", self.stdout, self.stderr)
        }
    }
}

#[async_trait]
pub trait Sandbox: Send + Sync {
    /// Stable backend name, recorded in events and shown by `tools list`.
    fn name(&self) -> &'static str;

    async fn run(&self, spec: SandboxSpec) -> SandboxResult<SandboxOutput>;
}

/// Variables the child always sees. Everything else is stripped so a sandboxed
/// command cannot pick up credentials from the harness process (§5.2).
pub const ENV_ALLOWLIST: [&str; 3] = ["PATH", "HOME", "LANG"];

/// Resolve the child environment: allowlist, then explicit passthrough, then
/// the caller's own additions (last write wins).
pub fn resolve_env(spec: &SandboxSpec, passthrough: &[String]) -> Vec<(String, String)> {
    let mut picked: BTreeMap<String, String> = BTreeMap::new();
    for name in ENV_ALLOWLIST
        .into_iter()
        .chain(passthrough.iter().map(|s| s.as_str()))
    {
        if let Ok(value) = std::env::var(name) {
            picked.insert((*name).to_string(), value);
        }
    }
    for (key, value) in &spec.env {
        picked.insert(key.clone(), value.clone());
    }
    picked.into_iter().collect()
}

/// Canonicalise `path` and prove it stays inside `workspace`.
///
/// Resolution walks up to the nearest existing ancestor before following
/// symlinks, so a not-yet-created file under the workspace is accepted while a
/// link pointing out of it is not.
pub fn ensure_within(workspace: &Path, path: &Path) -> SandboxResult<PathBuf> {
    let root = workspace.canonicalize().map_err(|e| {
        SandboxError::Io(format!("workspace {} unreadable: {e}", workspace.display()))
    })?;
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        root.join(path)
    };
    let resolved = resolve_links(&candidate);
    if resolved.starts_with(&root) {
        Ok(resolved)
    } else {
        Err(SandboxError::PathOutsideWorkspace(format!(
            "{} (workspace is {})",
            resolved.display(),
            root.display()
        )))
    }
}

fn resolve_links(path: &Path) -> PathBuf {
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut cursor = path.to_path_buf();
    loop {
        if let Ok(existing) = cursor.canonicalize() {
            let mut out = existing;
            for name in tail.iter().rev() {
                out.push(name);
            }
            return out;
        }
        match cursor.file_name() {
            Some(name) => tail.push(name.to_os_string()),
            None => return path.to_path_buf(),
        }
        match cursor.parent() {
            Some(parent) => cursor = parent.to_path_buf(),
            None => return path.to_path_buf(),
        }
    }
}

/// Validate a spec against the workspace root and return it with resolved
/// paths. Both backends run the same checks, so a spec accepted locally is also
/// expressible under bubblewrap and failures surface once, early.
pub fn sanitize_within(workspace: &Path, spec: &SandboxSpec) -> SandboxResult<SandboxSpec> {
    if spec.argv.is_empty() || spec.argv[0].trim().is_empty() {
        return Err(SandboxError::EmptyCommand);
    }
    let cwd = ensure_within(workspace, &spec.cwd)?;
    if !cwd.is_dir() {
        return Err(SandboxError::InvalidCwd(format!(
            "{} is not a directory",
            cwd.display()
        )));
    }
    let mut out = spec.clone();
    out.cwd = cwd;
    out.writable_paths = Vec::with_capacity(spec.writable_paths.len());
    for path in &spec.writable_paths {
        let resolved = ensure_within(workspace, path)?;
        // Bubblewrap bind-mounts a writable path over the read-only root, which
        // fails when the target does not exist; saying so here is clearer than
        // passing the mount error through.
        if !resolved.is_dir() {
            return Err(SandboxError::Io(format!(
                "writable path is not an existing directory: {}",
                resolved.display()
            )));
        }
        out.writable_paths.push(resolved);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn a_symlink_out_of_the_workspace_is_not_within_it() {
        let ws = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret"), b"no").unwrap();
        std::os::unix::fs::symlink(outside.path(), ws.path().join("escape")).unwrap();

        let err = ensure_within(ws.path(), &ws.path().join("escape/secret")).unwrap_err();
        assert!(
            matches!(err, SandboxError::PathOutsideWorkspace(_)),
            "{err}"
        );
        // The same helper still accepts paths that do not exist yet.
        assert!(ensure_within(ws.path(), &ws.path().join("new/dir.txt")).is_ok());
    }

    #[test]
    fn a_spec_naming_no_program_is_rejected_before_any_path_check() {
        let ws = tempfile::tempdir().unwrap();
        let err = sanitize_within(ws.path(), &SandboxSpec::new(vec![])).unwrap_err();
        assert!(matches!(err, SandboxError::EmptyCommand), "{err}");
    }

    #[test]
    fn a_writable_path_must_be_a_directory_inside_the_workspace() {
        let ws = tempfile::tempdir().unwrap();
        let base = SandboxSpec::new(vec!["/bin/true".to_string()]).cwd(ws.path().to_path_buf());
        let err = sanitize_within(
            ws.path(),
            &base
                .clone()
                .writable(tempfile::tempdir().unwrap().path().join("gone")),
        )
        .unwrap_err();
        assert!(
            matches!(err, SandboxError::PathOutsideWorkspace(_)),
            "{err}"
        );
        std::fs::create_dir(ws.path().join("build")).unwrap();
        std::fs::write(ws.path().join("afile"), b"x").unwrap();
        let err = sanitize_within(ws.path(), &base.clone().writable(ws.path().join("missing")))
            .unwrap_err();
        assert!(matches!(err, SandboxError::Io(_)), "{err}");
        let err = sanitize_within(ws.path(), &base.writable(ws.path().join("afile"))).unwrap_err();
        assert!(matches!(err, SandboxError::Io(_)), "{err}");
    }

    #[test]
    fn a_relative_path_resolves_against_the_workspace() {
        let ws = tempfile::tempdir().unwrap();
        let resolved = ensure_within(ws.path(), Path::new("sub/a.txt")).unwrap();
        assert_eq!(
            resolved,
            ws.path().canonicalize().unwrap().join("sub/a.txt")
        );
    }

    #[test]
    fn caller_env_wins_over_the_allowlist() {
        std::env::set_var("HARNESS_TEST_ALLOWED", "from-host");
        let spec = SandboxSpec::default().env("PATH", "/only/here");
        let env = resolve_env(&spec, &["HARNESS_TEST_ALLOWED".to_string()]);
        let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
        assert_eq!(get("PATH").as_deref(), Some("/only/here"));
        assert_eq!(get("HARNESS_TEST_ALLOWED").as_deref(), Some("from-host"));
        assert_eq!(get("HARNESS_TEST_NOT_LISTED"), None);
        std::env::remove_var("HARNESS_TEST_ALLOWED");
    }
}
