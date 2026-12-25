//! `fs.write` — create or overwrite a text file inside the workspace (§7-2).
//!
//! Same prefix promise as `fs.read`: `resolve_within` runs before any write, so
//! `..`, absolute paths and symlinks that point out of the workspace are refused.
//! Writing is not marked dangerous because it cannot execute anything; the
//! blast radius is the workspace itself, which is what the harness owns.

use std::io::Write;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::builtin::fs_read::resolve_within;
use crate::registry::ToolName;
use crate::tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};

/// Largest accepted payload for one call.
pub const MAX_WRITE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct Args {
    path: String,
    content: String,
    /// Append instead of truncating.
    #[serde(default)]
    append: bool,
    /// Create missing parent directories.
    #[serde(default)]
    mkdirp: bool,
}

pub struct FsWriteTool;

impl FsWriteTool {
    pub fn new() -> Self {
        Self
    }
}

impl Default for FsWriteTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for FsWriteTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("fs.write"),
            description: "Write a UTF-8 text file inside the workspace".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Path relative to the workspace root."
                    },
                    "content": {
                        "type": "string",
                        "description": "Full file contents (or the tail, with append)."
                    },
                    "append": {
                        "type": "boolean",
                        "description": "Append to the file instead of replacing it."
                    },
                    "mkdirp": {
                        "type": "boolean",
                        "description": "Create missing parent directories."
                    }
                },
                "required": ["path", "content"],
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
        let resolved = resolve_within(ctx.workspace_root, Path::new(&parsed.path))?;
        let bytes = parsed.content.as_bytes();
        if bytes.len() > MAX_WRITE_BYTES {
            return Err(ToolError::InvalidArguments(format!(
                "content is {} bytes, the limit is {MAX_WRITE_BYTES}",
                bytes.len()
            )));
        }
        if let Some(parent) = resolved.parent() {
            if !parent.exists() {
                if !parsed.mkdirp {
                    return Err(ToolError::InvalidArguments(format!(
                        "parent directory does not exist: {} (pass mkdirp to create it)",
                        parent.display()
                    )));
                }
                std::fs::create_dir_all(parent)?;
            }
        }

        let written = bytes.len();
        if parsed.append {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(&resolved)?;
            f.write_all(bytes)?;
            f.flush()?;
        } else {
            // Atomic-ish replace: write beside then rename, so a crash mid-write
            // cannot leave a truncated file where the model expected the old one.
            let tmp =
                resolved.with_extension(format!("harness-tmp-{}", uuid::Uuid::new_v4().simple()));
            {
                let mut f = std::fs::File::create(&tmp)?;
                f.write_all(bytes)?;
                f.flush()?;
                f.sync_all()?;
            }
            if let Err(e) = std::fs::rename(&tmp, &resolved) {
                let _ = std::fs::remove_file(&tmp);
                return Err(ToolError::Io(e));
            }
        }
        Ok(ToolOutput::text(
            format!(
                "{} {} bytes to {}",
                if parsed.append { "appended" } else { "wrote" },
                written,
                requested
            ),
            false,
        ))
    }

    /// §32: the one file this call writes, in the spelling the caller used.
    ///
    /// A path `run` would refuse (`..`, absolute) is not declared either, so an
    /// attempted escape is reported as changing nothing rather than watched for.
    fn touched_paths(&self, args: &JsonValue, _ctx: &ToolContext<'_>) -> Vec<PathBuf> {
        let Some(raw) = args.get("path").and_then(JsonValue::as_str) else {
            return Vec::new();
        };
        let rel = Path::new(raw);
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Vec::new();
        }
        vec![rel.to_path_buf()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn creates_a_file_inside_the_workspace() {
        let dir = tempfile::tempdir().unwrap();
        let tool = FsWriteTool::new();
        let out = tool
            .run(
                &ToolContext::new(dir.path()),
                json!({"path": "notes.txt", "content": "first line\n"}),
            )
            .await
            .unwrap();
        assert!(out.as_str().contains("wrote"), "{out:?}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("notes.txt")).unwrap(),
            "first line\n"
        );
    }

    #[tokio::test]
    async fn append_adds_to_what_is_already_there() {
        let dir = tempfile::tempdir().unwrap();
        let tool = FsWriteTool::new();
        let ctx = ToolContext::new(dir.path());
        tool.run(&ctx, json!({"path": "a.txt", "content": "1"}))
            .await
            .unwrap();
        tool.run(
            &ctx,
            json!({"path": "a.txt", "content": "2", "append": true}),
        )
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("a.txt")).unwrap(),
            "12"
        );
    }

    #[tokio::test]
    async fn an_existing_file_is_replaced_not_merged() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), b"long old contents").unwrap();
        let tool = FsWriteTool::new();
        tool.run(
            &ToolContext::new(dir.path()),
            json!({"path": "a.txt", "content": "x"}),
        )
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("a.txt")).unwrap(),
            "x"
        );
        // The scratch file used for the atomic rename is gone.
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains("harness-tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    #[tokio::test]
    async fn nested_paths_need_an_explicit_mkdirp() {
        let dir = tempfile::tempdir().unwrap();
        let tool = FsWriteTool::new();
        let ctx = ToolContext::new(dir.path());
        let args = json!({"path": "deep/nested/a.txt", "content": "x"});
        let err = tool.run(&ctx, args.clone()).await.unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)), "{err}");
        tool.run(
            &ctx,
            json!({"path": "deep/nested/a.txt", "content": "x", "mkdirp": true}),
        )
        .await
        .unwrap();
        assert!(dir.path().join("deep/nested/a.txt").exists());
    }

    #[tokio::test]
    async fn a_path_leaving_the_workspace_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let tool = FsWriteTool::new();
        let ctx = ToolContext::new(dir.path());
        let err = tool
            .run(&ctx, json!({"path": "../escaped.txt", "content": "x"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::PathEscapesRoot), "{err}");
        let err = tool
            .run(&ctx, json!({"path": "/etc/escaped", "content": "x"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::PathEscapesRoot), "{err}");
    }

    #[tokio::test]
    async fn missing_content_is_a_validation_failure() {
        let dir = tempfile::tempdir().unwrap();
        let tool = FsWriteTool::new();
        let err = tool
            .run(&ToolContext::new(dir.path()), json!({"path": "a.txt"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)), "{err}");
    }
}
