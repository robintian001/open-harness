//! `harness-sandbox` — the execution boundary for dangerous tools (§5.2).
//!
//! The `Sandbox` contract lives here (§3); `harness-core` only carries the
//! `SandboxConfig` selection knobs so consumers can build a backend without
//! pulling in an implementation crate. This crate provides the backends:
//!   * `local` — restricted child process: pinned cwd, env allowlist, timeout,
//!     output caps. Available on every platform.
//!   * `bwrap` — bubblewrap on Linux (read-only root, bind-list writables,
//!     optional `--unshare-net`); selected at runtime, falls back to `local`
//!     when the binary is absent.
//!
//! Windows job objects and macOS seatbelt land after M2 (§5.2).
