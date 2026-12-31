//! `fs.list` — enumerate a directory inside the workspace.
//!
//! Output is one entry per line, `type  size  path`, sorted so a replay sees the
//! same text regardless of the filesystem's iteration order.

use std::path::PathBuf;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::builtin::fs_read::resolve_within;
use crate::builtin::{is_noise_dir, is_sensitive_name};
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

pub struct FsListTool {
    /// When true, a recursive walk hides likely-secret files (§13 best-effort).
    protect_sensitive: bool,
}

impl FsListTool {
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

impl Default for FsListTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for FsListTool {
    fn read_only(&self) -> bool {
        true
    }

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
                        "description": "Walk subdirectories too (bounded to 4 levels deep). Turn it on to find a file whose path you do not know, instead of reading candidates one by one. A recursive walk skips '.git', 'target', 'node_modules', 'dist' and '.harness' to keep build/vendor noise out of context; list a directory non-recursively to see its entries verbatim."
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
                let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if parsed.recursive {
                    // Recursion is where a tree walk drowns in build/vendor
                    // output, so it is also where the noise and secret guards
                    // apply. A targeted (non-recursive) list stays verbatim.
                    if is_dir && is_noise_dir(name) {
                        continue;
                    }
                    if self.protect_sensitive && is_sensitive_name(name) {
                        continue;
                    }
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
        // The tool emits absolute paths with the host separator, so on Windows
        // the recursive child reads `sub\c.txt` (and may carry a `\\?\` verbatim
        // prefix); accept either separator so the assertion is platform-neutral.
        let text = out.as_str();
        assert!(
            text.contains("sub/c.txt") || text.contains("sub\\c.txt"),
            "{text}"
        );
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

    #[tokio::test]
    async fn a_recursive_walk_skips_noise_dirs() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("keep.txt"), b"x").unwrap();
        std::fs::create_dir(dir.path().join("node_modules")).unwrap();
        std::fs::write(dir.path().join("node_modules/dep.js"), b"y").unwrap();
        std::fs::create_dir(dir.path().join("target")).unwrap();
        std::fs::write(dir.path().join("target/build.o"), b"z").unwrap();

        let out = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({"recursive": true}))
            .await
            .unwrap();
        let listed = out.as_str();
        assert!(listed.contains("keep.txt"), "{listed}");
        assert!(!listed.contains("node_modules"), "{listed}");
        assert!(!listed.contains("target"), "{listed}");
        assert!(!listed.contains("dep.js"), "{listed}");

        // A targeted non-recursive list stays verbatim: the guard is only for
        // tree walks, so listing the noise dir directly still shows its files.
        let direct = FsListTool::new()
            .run(
                &ToolContext::new(dir.path()),
                json!({"path": "node_modules"}),
            )
            .await
            .unwrap();
        assert!(direct.as_str().contains("dep.js"), "{}", direct.as_str());
    }

    #[tokio::test]
    async fn a_recursive_walk_hides_sensitive_files_unless_disabled() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("main.rs"), b"x").unwrap();
        std::fs::create_dir(dir.path().join("config")).unwrap();
        std::fs::write(dir.path().join("config/.env.local"), b"SECRET=1").unwrap();

        let guarded = FsListTool::new()
            .run(&ToolContext::new(dir.path()), json!({"recursive": true}))
            .await
            .unwrap();
        assert!(guarded.as_str().contains("main.rs"), "{}", guarded.as_str());
        assert!(
            !guarded.as_str().contains(".env.local"),
            "{}",
            guarded.as_str()
        );

        // With the guard off (operator opted out) the same file is visible.
        let open = FsListTool::with_sensitive_protection(false)
            .run(&ToolContext::new(dir.path()), json!({"recursive": true}))
            .await
            .unwrap();
        assert!(open.as_str().contains(".env.local"), "{}", open.as_str());
    }
}
