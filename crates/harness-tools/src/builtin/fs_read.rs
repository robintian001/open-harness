//! `fs.read` — read a UTF-8 text file inside the workspace root.
//!
//! The §5.2 guarantee for reads is the workspace prefix: any path that
//! canonicalizes outside `ctx.workspace_root` is rejected before it is opened.

use std::path::{Component, Path, PathBuf};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::builtin::is_sensitive_name;
use crate::registry::ToolName;
use crate::tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};

/// Hard ceiling on bytes returned per call (§17 tool output size).
pub const MAX_OUTPUT_BYTES: usize = 1024 * 1024;

#[derive(Debug, Deserialize)]
struct Args {
    path: String,
    /// Optional byte cap; clamped to `MAX_OUTPUT_BYTES`.
    #[serde(default)]
    max_bytes: Option<usize>,
}

pub struct FsReadTool {
    /// When true, refuse to read likely-secret files (§13 best-effort).
    protect_sensitive: bool,
}

impl FsReadTool {
    pub fn new() -> Self {
        Self {
            protect_sensitive: true,
        }
    }
    /// Build with the sensitive-path guard on or off, mirroring
    /// `SecurityConfig.protect_sensitive_paths`.
    pub fn with_sensitive_protection(protect: bool) -> Self {
        Self {
            protect_sensitive: protect,
        }
    }
}

impl Default for FsReadTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for FsReadTool {
    fn read_only(&self) -> bool {
        true
    }

    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("fs.read"),
            description: "Read a UTF-8 text file from the workspace. Paths are workspace-relative; bound large files with max_bytes. Likely-secret files (.env*, *.pem, *.key, ssh private keys, credential stores) are refused unless the operator disables [security] protect_sensitive_paths.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Path relative to the workspace root. Absolute paths and '..' segments are rejected."
                    },
                    "max_bytes": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_OUTPUT_BYTES,
                        "description": "Byte cap to read (default 1 MiB, hard max 1 MiB). For a large file you only need the start of, set a small value (e.g. 4096) to read just the head and save context; anything past the cap is returned flagged as truncated, so raise it only when you truly need more."
                    }
                },
                "required": ["path"],
                "additionalProperties": false
            }),
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let parsed: Args =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let requested = parsed.path.clone();
        if self.protect_sensitive
            && is_sensitive_name(
                Path::new(&requested)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or(&requested),
            )
        {
            return Err(ToolError::Other(format!(
                "path is protected (may hold secrets): {requested}"
            )));
        }
        let resolved = resolve_within(ctx.workspace_root, Path::new(&parsed.path))?;
        let cap = parsed
            .max_bytes
            .unwrap_or(MAX_OUTPUT_BYTES)
            .min(MAX_OUTPUT_BYTES);

        let bytes = match std::fs::read(&resolved) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(ToolError::InvalidArguments(format!(
                    "file not found: {requested}"
                )))
            }
            Err(e) => return Err(ToolError::Io(e)),
        };
        let truncated = bytes.len() > cap;
        let slice = if truncated { &bytes[..cap] } else { &bytes[..] };
        let text = String::from_utf8_lossy(slice).into_owned();
        Ok(ToolOutput::text(text, truncated))
    }
}

/// Reject paths containing `..` at any segment, canonicalize the joined
/// result, and require it to be a descendant of `root`. Returns the
/// canonicalized path.
///
/// Shared by the file tools: every one of them promises the same prefix (§5.2).
pub(crate) fn resolve_within(root: &Path, rel: &Path) -> Result<PathBuf, ToolError> {
    if rel.is_absolute() {
        return Err(ToolError::PathEscapesRoot);
    }
    for c in rel.components() {
        if matches!(c, Component::ParentDir) {
            return Err(ToolError::PathEscapesRoot);
        }
    }
    let joined = root.join(rel);
    let canonical_root = root.canonicalize()?;
    let canonical = match joined.canonicalize() {
        Ok(p) => p,
        // A missing leaf inside a valid workspace still needs the prefix
        // check; construct a best-effort canonical path so `fs::read` can
        // surface a proper NotFound error to the caller.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let fallback = canonical_root.join(rel);
            // Reject symlink-via-parent escapes by re-checking that the
            // textual path still sits under the root.
            if !fallback.starts_with(&canonical_root) {
                return Err(ToolError::PathEscapesRoot);
            }
            fallback
        }
        Err(e) => return Err(ToolError::Io(e)),
    };
    if !canonical.starts_with(&canonical_root) {
        return Err(ToolError::PathEscapesRoot);
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::tempdir;

    fn ctx(root: &Path) -> ToolContext<'_> {
        ToolContext::new(root)
    }

    #[tokio::test]
    async fn reads_relative_file_inside_root() {
        let dir = tempdir().unwrap();
        let mut f = std::fs::File::create(dir.path().join("hello.txt")).unwrap();
        f.write_all(b"hi from fs.read").unwrap();
        drop(f);
        let tool = FsReadTool::new();
        let out = tool
            .run(&ctx(dir.path()), json!({"path": "hello.txt"}))
            .await
            .unwrap();
        assert_eq!(out.as_str(), "hi from fs.read");
    }

    #[tokio::test]
    async fn parent_dir_escape_is_rejected() {
        let dir = tempdir().unwrap();
        let tool = FsReadTool::new();
        let err = tool
            .run(&ctx(dir.path()), json!({"path": "../etc/passwd"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::PathEscapesRoot));
    }

    #[tokio::test]
    async fn absolute_path_is_rejected() {
        let dir = tempdir().unwrap();
        let tool = FsReadTool::new();
        let err = tool
            .run(&ctx(dir.path()), json!({"path": "/etc/passwd"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::PathEscapesRoot));
    }

    #[tokio::test]
    async fn truncated_flag_set_when_over_max_bytes() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("big.txt"), vec![b'a'; 1000]).unwrap();
        let tool = FsReadTool::new();
        let out = tool
            .run(
                &ctx(dir.path()),
                json!({"path": "big.txt", "max_bytes": 10}),
            )
            .await
            .unwrap();
        match out {
            ToolOutput::Text { content, truncated } => {
                assert_eq!(content.len(), 10);
                assert!(truncated);
            }
        }
    }

    #[tokio::test]
    async fn missing_file_reports_invalid_arguments() {
        let dir = tempdir().unwrap();
        let tool = FsReadTool::new();
        let err = tool
            .run(&ctx(dir.path()), json!({"path": "nope.txt"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)));
    }

    #[tokio::test]
    async fn missing_path_argument_is_rejected() {
        let dir = tempdir().unwrap();
        let tool = FsReadTool::new();
        let err = tool.run(&ctx(dir.path()), json!({})).await.unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)));
    }

    #[tokio::test]
    async fn a_sensitive_file_is_refused_by_default() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join(".env.local"), b"OPENAI_API_KEY=sk-secret").unwrap();
        let err = FsReadTool::new()
            .run(&ctx(dir.path()), json!({"path": ".env.local"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Other(_)), "{err}");
        assert!(err.to_string().contains("protected"), "{err}");
    }

    #[tokio::test]
    async fn a_sensitive_file_reads_when_the_guard_is_off() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("server.pem"), b"CERT").unwrap();
        let out = FsReadTool::with_sensitive_protection(false)
            .run(&ctx(dir.path()), json!({"path": "server.pem"}))
            .await
            .unwrap();
        assert_eq!(out.as_str(), "CERT");
    }

    #[tokio::test]
    async fn an_ordinary_source_file_is_never_blocked() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("token.rs"), b"pub struct Token;").unwrap();
        let out = FsReadTool::new()
            .run(&ctx(dir.path()), json!({"path": "token.rs"}))
            .await
            .unwrap();
        assert_eq!(out.as_str(), "pub struct Token;");
    }
}
