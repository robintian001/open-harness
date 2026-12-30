//! Built-in tools. `fs.read` / `fs.write` / `fs.list` / `fs.grep` ship enabled;
//! `bash` exists but has to be switched on and given a sandbox (§5.2, §13).

pub mod bash;
pub mod fs_grep;
pub mod fs_list;
pub mod fs_read;
pub mod fs_write;

pub use bash::BashTool;
pub use fs_grep::FsGrepTool;
pub use fs_list::FsListTool;
pub use fs_read::FsReadTool;
pub use fs_write::FsWriteTool;

/// Directory names that dominate a repository's size and never help a
/// tree walk: version-control metadata, build output, dependency/vendor
/// trees, and the runtime's own state dir. Shared by `fs.list` and `fs.grep`
/// so both draw the same noise line (§12, §28).
pub(crate) const EXCLUDED_DIRS: &[&str] = &[".git", "target", "node_modules", "dist", ".harness"];

/// True when a bare directory component name is one of the excluded trees.
pub(crate) fn is_noise_dir(name: &str) -> bool {
    EXCLUDED_DIRS.contains(&name)
}

/// Best-effort, deliberately narrow likely-secret matcher used by the
/// `protect_sensitive_paths` guard (§13 defense-in-depth). It keys off bare
/// file/component names for shapes that are almost always credentials and
/// almost never ordinary source (env files, key/cert material, ssh private
/// keys, credential stores). It is intentionally NOT a security boundary — a
/// renamed or nested secret slips through — so it stays conservative to avoid
/// refusing legitimate reads (e.g. a `token.rs` source file is not flagged).
pub(crate) fn is_sensitive_name(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    let base = n.rsplit('/').next().unwrap_or(&n);
    if base == ".env" || base.starts_with(".env.") {
        return true;
    }
    const SENSITIVE_EXACT: &[&str] = &[
        ".git-credentials",
        ".npmrc",
        ".netrc",
        ".htpasswd",
        "credentials.json",
        "service-account.json",
    ];
    if SENSITIVE_EXACT.contains(&base) {
        return true;
    }
    const SENSITIVE_SUFFIX: &[&str] = &[
        ".pem",
        ".key",
        ".p12",
        ".pfx",
        ".der",
        ".keystore",
        ".jks",
        ".kdbx",
    ];
    if SENSITIVE_SUFFIX.iter().any(|s| base.ends_with(s)) {
        return true;
    }
    // OpenSSH private keys ship without an extension and use an `id_` prefix.
    const SSH_PREFIX: &[&str] = &["id_rsa", "id_dsa", "id_ecdsa", "id_ed25519"];
    SSH_PREFIX.iter().any(|p| base.starts_with(p))
}
