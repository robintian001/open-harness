//! `harness-sandbox` — the execution boundary for dangerous tools (§5.2).
//!
//! The `Sandbox` contract lives here (§3); `harness-core` only carries the
//! `SandboxConfig` selection knobs so consumers can build a backend without
//! pulling in an implementation crate. This crate provides the backends:
//!   * [`LocalSandbox`] — restricted child process: pinned cwd, env allowlist,
//!     timeout, output caps. Available on every platform.
//!   * [`BwrapSandbox`] — bubblewrap on Linux (read-only root, bind-list
//!     writables, `--unshare-net` by default); selected at runtime, and
//!     [`build`] falls back to `local` with a warning when it is unusable.
//!
//! Windows job objects and macOS seatbelt land after M2 (§5.2).

use std::path::PathBuf;
use std::sync::Arc;

use harness_core::config::{SandboxBackend, SandboxConfig};

mod bwrap;
mod exec;
mod local;
mod types;

pub use bwrap::{bwrap_args, BwrapSandbox};
pub use local::LocalSandbox;
pub use types::{
    ensure_within, resolve_env, sanitize_within, Sandbox, SandboxError, SandboxOutput,
    SandboxResult, SandboxSpec, ENV_ALLOWLIST,
};

/// Pick the backend the configuration asks for (§5.2).
///
/// `Auto` is the only variant that may downgrade: when bubblewrap is missing
/// or the host forbids namespaces, the caller still gets a sandbox, plus a
/// warning that the boundary is weaker than configured. An explicit `Bwrap`
/// never pretends to be `Local` — its `run` reports
/// [`SandboxError::BackendUnavailable`] instead.
pub async fn build(cfg: &SandboxConfig, workspace: impl Into<PathBuf>) -> Arc<dyn Sandbox> {
    let workspace = workspace.into();
    match cfg.backend {
        SandboxBackend::Local => Arc::new(LocalSandbox::from_config(cfg, workspace)),
        SandboxBackend::Bwrap => Arc::new(BwrapSandbox::from_config(cfg, workspace)),
        SandboxBackend::Auto => {
            if cfg!(target_os = "linux") && BwrapSandbox::available().await {
                Arc::new(BwrapSandbox::from_config(cfg, workspace))
            } else {
                tracing::warn!(
                    backend = cfg.backend.as_str(),
                    workspace = %workspace.display(),
                    "bubblewrap unavailable, running tools behind the restricted local backend"
                );
                Arc::new(LocalSandbox::from_config(cfg, workspace))
            }
        }
    }
}

/// The backend [`build`] would select, without constructing it. Used by
/// `tools list` to show what a command would actually run behind.
pub async fn describe(cfg: &SandboxConfig) -> &'static str {
    match cfg.backend {
        SandboxBackend::Local => "local",
        SandboxBackend::Bwrap => {
            if cfg!(target_os = "linux") && BwrapSandbox::available().await {
                "bwrap"
            } else {
                "bwrap (unavailable)"
            }
        }
        SandboxBackend::Auto => {
            if cfg!(target_os = "linux") && BwrapSandbox::available().await {
                "bwrap"
            } else {
                "local"
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn auto_prefers_bwrap_when_it_works_and_local_otherwise() {
        let ws = tempfile::tempdir().unwrap();
        let cfg = SandboxConfig {
            backend: SandboxBackend::Auto,
            ..Default::default()
        };
        let sb = build(&cfg, ws.path()).await;
        let expected = if BwrapSandbox::available().await {
            "bwrap"
        } else {
            "local"
        };
        assert_eq!(sb.name(), expected);
        // Whatever was picked, a trivial command still runs through it.
        let out = sb
            .run(
                SandboxSpec::shell("echo via-backend")
                    .cwd(ws.path().to_path_buf())
                    .writable(ws.path().to_path_buf())
                    .timeout(Duration::from_secs(20)),
            )
            .await
            .unwrap();
        assert_eq!(out.stdout.trim(), "via-backend");
    }

    #[tokio::test]
    async fn an_explicit_local_backend_never_reports_bwrap() {
        let cfg = SandboxConfig {
            backend: SandboxBackend::Local,
            ..Default::default()
        };
        assert_eq!(build(&cfg, "/").await.name(), "local");
        assert_eq!(describe(&cfg).await, "local");
    }
}
