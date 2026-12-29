//! `fs.list` — enumerate a directory inside the workspace.
//!
//! Output is one entry per line, `type  size  path`, sorted so a replay sees the
//! same text regardless of the filesystem's iteration order.

use std::path::PathBuf;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::builtin::fs_read::resolve_within;
use crate::registry::ToolName;
use crate::tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};

/// Entries returned per call.
pub const DEFAULT_LIMIT: usize = 300;
/// How deep `recursive` walks.
pub const MAX_DEPTH: usize = 4;

#[derive(Debug, Deserialize)]
struct Args {
    /// Directory to list; the workspace root when omitted.
    #[serde(default)]
    path: Option<String>,
    /// Walk subdirectories as well.
    #[serde(default)]
    recursive: bool,
    #[serde(default)]
    limit: Option<usize>,
}

pub struct FsListTool;

impl FsListTool {
    pub fn new() -> Self {
        Self
    }
}

impl Default for FsListTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for FsListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("fs.list"),
            description: "List files and directories inside the workspace. Use this instead of guessing paths; set recursive=true to locate a file by name across the tree.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Directory relative to the workspace root (default: the root). Narrow it to a subfolder to avoid truncation."
                    },
                    "recursive": {
                        "type": "boolean",
                        "description": "Walk subdirectories too (bounded to 4 levels deep). Turn it on to find a file whose path you do not know, instead of reading candidates one by one."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Max entries to return (default 300; no hard ceiling). If the output ends with '(truncated at N entries)', raise this or narrow 'path' to see the rest."
                    }
                },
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
        let requested = parsed.path.clone().unwrap_or_default();
        let rel = if requested.is_empty() {
            PathBuf::from(".")
        } else {
            PathBuf::from(&requested)
        };
        let root = resolve_within(ctx.workspace_root, &rel)?;
        if !root.is_dir() {
            return Err(ToolError::InvalidArguments(format!(
                "not a directory: {requested}"
            )));
        }
        let limit = parsed.limit.unwrap_or(DEFAULT_LIMIT).max(1);

        let mut entries: Vec<(String, char, u64)> = Vec::new();
        let mut queue: Vec<(PathBuf, usize)> = vec![(root.clone(), 0)];
        let mut overflowed = false;
        while let Some((dir, depth)) = queue.pop() {
            let read = match std::fs::read_dir(&dir) {
                Ok(r) => r,
                // A directory we cannot open is worth reporting, not fatal: the
                // model asked to list a tree, not to audit permissions.
                Err(e) => {
                    entries.push((format!("{}: {e}", dir.display()), 'e', 0));
                    continue;
                }
            };
            let mut files = Vec::new();
            for entry in read.flatten() {
                let path = entry.path();
                let meta = std::fs::symlink_metadata(&path).ok();
                let is_dir = meta.as_ref().map(|m| m.is_dir()).unwrap_or(false);
                let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
                let kind = if is_dir {
                    'd'
                } else if entry.file_type().map(|t| t.is_symlink()).unwrap_or(false) {
                    'l'
                } else {
                    'f'
                };
                files.push((path, is_dir, kind, size));
            }
            // Depth-first ordering does not matter because the whole listing is
            // sorted below; sorting here keeps the queue deterministic.
            files.sort_by(|a, b| a.0.cmp(&b.0));
            for (path, is_dir, kind, size) in files {
                if entries.len() >= limit {
                    overflowed = true;
                    break;
                }
                let shown = match path.strip_prefix(ctx.workspace_root) {
                    Ok(rel) => rel.display().to_string(),
                    Err(_) => path.display().to_string(),
                };
                entries.push((shown, kind, size));
                if is_dir && parsed.recursive && depth < MAX_DEPTH {
                    queue.push((path, depth + 1));
                }
            }
            if overflowed {
                break;
            }
        }
        entries.sort();

        let mut text = String::new();
        for (path, kind, size) in &entries {
            text.push_str(&format!("{kind} {size:>8}  {path}\n"));
        }
        if text.is_empty() {
            text = format!("(empty: {requested})");
        }
        if overflowed {
            text.push_str(&format!("(truncated at {limit} entries)"));
        }
        Ok(ToolOutput::text(text, overflowed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("b.txt"), b"12345").unwrap();
        std::fs::write(dir.path().join("a.txt"), b"1").unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/c.txt"), b"xyz").unwrap();
        dir
    }

    #[tokio::test]
    async fn lists_the_root_sorted_with_types_and_sizes() {
        let dir = fixture();
        let out = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({}))
            .await
            .unwrap();
        let lines: Vec<&str> = out.as_str().lines().collect();
        assert_eq!(lines.len(), 3, "{lines:?}");
        // Sorted by path, so a.txt precedes b.txt precedes sub.
        assert!(lines[0].ends_with("a.txt"), "{}", lines[0]);
        assert!(lines[1].ends_with("b.txt"), "{}", lines[1]);
        assert!(lines[0].starts_with('f'), "{}", lines[0]);
        assert!(lines[2].starts_with('d'), "{}", lines[2]);
        assert!(lines[1].contains("5"), "{}", lines[1]);
    }

    #[tokio::test]
    async fn recursive_walks_into_subdirectories() {
        let dir = fixture();
        let out = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({"recursive": true}))
            .await
            .unwrap();
        assert!(out.as_str().contains("sub/c.txt"), "{}", out.as_str());
    }

    #[tokio::test]
    async fn a_single_directory_can_be_listed() {
        let dir = fixture();
        let out = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({"path": "sub"}))
            .await
            .unwrap();
        assert_eq!(out.as_str().lines().count(), 1);
        assert!(out.as_str().contains("c.txt"));
    }

    #[tokio::test]
    async fn a_limit_flags_truncation() {
        let dir = fixture();
        let out = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({"limit": 1}))
            .await
            .unwrap();
        assert_eq!(out.as_str().lines().count(), 2, "{}", out.as_str());
        match out {
            ToolOutput::Text { truncated, .. } => assert!(truncated),
        }
    }

    #[tokio::test]
    async fn escaping_the_workspace_is_refused() {
        let dir = fixture();
        let err = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({"path": ".."}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::PathEscapesRoot), "{err}");
    }

    #[tokio::test]
    async fn a_file_where_a_directory_was_asked_is_an_argument_error() {
        let dir = fixture();
        let err = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({"path": "a.txt"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)), "{err}");
    }
}
