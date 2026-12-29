//! `fs.grep` — search file contents by regular expression inside the workspace.
//!
//! The read-side companion to `fs.list`: instead of enumerating candidates and
//! reading them one by one, the model asks for the lines that match a pattern.
//! Output is one match per line, `path:line:text`, with files visited in sorted
//! order so a replay sees the same bytes regardless of filesystem iteration
//! order. Everything is bounded — result count, file size, search depth, and
//! per-line width — because a search that streams the whole tree into context is
//! a worse default than one that truncates and says so (§12, §28).

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use regex_lite::Regex;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::builtin::fs_read::resolve_within;
use crate::registry::ToolName;
use crate::tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};

/// Matching lines returned per call; extra matches flip `truncated`.
pub const DEFAULT_MAX_RESULTS: usize = 200;
/// Directories deeper than this are not searched (grep wants breadth, but
/// still has to stop somewhere short of the whole filesystem).
pub const MAX_SEARCH_DEPTH: usize = 8;
/// Files larger than this are skipped rather than pulled into memory.
pub const MAX_FILE_BYTES: u64 = 1024 * 1024;
/// A single matched line is clipped to this many bytes for the output.
pub const MAX_LINE_BYTES: usize = 240;
/// Bytes inspected at the head of a file to decide whether it is binary.
const BINARY_SNIFF_BYTES: usize = 8 * 1024;

/// Directory names never worth searching: version-control metadata, build
/// output, and dependency/vendor trees. Matching a bare component name keeps
/// the walk off the paths that dominate a repository's size.
const EXCLUDED_DIRS: &[&str] = &[".git", "target", "node_modules", "dist", ".harness"];

#[derive(Debug, Deserialize)]
struct Args {
    /// Regular expression (regex-lite syntax) to look for.
    pattern: String,
    /// File or directory to search; the workspace root when omitted.
    #[serde(default)]
    path: Option<String>,
    /// Cap on matching lines returned (default 200).
    #[serde(default)]
    max_results: Option<usize>,
    /// Case-insensitive matching (equivalent to a leading `(?i)`).
    #[serde(default)]
    case_insensitive: bool,
}

pub struct FsGrepTool;

impl FsGrepTool {
    pub fn new() -> Self {
        Self
    }
}

impl Default for FsGrepTool {
    fn default() -> Self {
        Self::new()
    }
}

impl FsGrepTool {
    /// Compile the caller's pattern, honouring the case-insensitive switch.
    fn build_regex(args: &Args) -> Result<Regex, ToolError> {
        let source = if args.case_insensitive && !args.pattern.starts_with("(?i)") {
            format!("(?i){}", args.pattern)
        } else {
            args.pattern.clone()
        };
        Regex::new(&source)
            .map_err(|e| ToolError::InvalidArguments(format!("invalid regex '{source}': {e}")))
    }

    /// Collect candidate files under `root`, skipping excluded directories and
    /// bounding depth. Returns workspace-relative display paths paired with the
    /// absolute path, sorted by the display path for determinism.
    fn collect_files(root: &Path) -> Vec<(String, PathBuf)> {
        let mut files: Vec<(String, PathBuf)> = Vec::new();
        let mut stack: Vec<(PathBuf, usize)> = vec![(root.to_path_buf(), 0)];
        while let Some((dir, depth)) = stack.pop() {
            let read = match std::fs::read_dir(&dir) {
                Ok(r) => r,
                // An unreadable directory is skipped silently: grep is a search,
                // not a permissions audit, and a noisy error line would crowd
                // out the actual matches.
                Err(_) => continue,
            };
            for entry in read.flatten() {
                let path = entry.path();
                let is_dir = path.is_dir();
                if is_dir {
                    if depth >= MAX_SEARCH_DEPTH {
                        continue;
                    }
                    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
                    if EXCLUDED_DIRS.contains(&name) {
                        continue;
                    }
                    stack.push((path, depth + 1));
                } else if path.is_file() {
                    let shown = match path.strip_prefix(root) {
                        Ok(rel) => rel.display().to_string(),
                        Err(_) => path.display().to_string(),
                    };
                    files.push((shown, path));
                }
            }
        }
        files.sort();
        files
    }

    /// Clip a matched line to `MAX_LINE_BYTES` on a UTF-8 boundary, returning
    /// the slice and whether it was cut.
    fn clip_line(line: &str) -> (&str, bool) {
        if line.len() <= MAX_LINE_BYTES {
            (line, false)
        } else {
            let mut end = MAX_LINE_BYTES;
            while end > 0 && !line.is_char_boundary(end) {
                end -= 1;
            }
            (&line[..end], true)
        }
    }
}

#[async_trait]
impl Tool for FsGrepTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("fs.grep"),
            description: "Search file contents under the workspace with a regular expression. Use it to find where a symbol or string appears instead of reading files one by one.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "pattern": {
                        "type": "string",
                        "description": "Regular expression (regex-lite syntax) to match, e.g. 'fn\\s+main' or 'MAX_EVENTS'. Set case_insensitive rather than hand-rolling character classes."
                    },
                    "path": {
                        "type": "string",
                        "description": "File or directory to search, relative to the workspace root (default: the whole workspace). Narrow it to a crate/subfolder to cut noise; '.git', 'target', 'node_modules', 'dist' and '.harness' are always skipped."
                    },
                    "max_results": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Max matching lines to return (default 200). If the output ends with a truncation note, raise it or narrow 'path'/'pattern'."
                    },
                    "case_insensitive": {
                        "type": "boolean",
                        "description": "Match letters case-insensitively (default false)."
                    }
                },
                "required": ["pattern"],
                "additionalProperties": false
            }),
            // Read-only, workspace-bounded: no shell, no sandbox, no approvals.
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let parsed: Args =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        if parsed.pattern.is_empty() {
            return Err(ToolError::InvalidArguments("pattern is empty".into()));
        }
        let re = FsGrepTool::build_regex(&parsed)?;

        let requested = parsed.path.clone().unwrap_or_default();
        let rel = if requested.is_empty() {
            PathBuf::from(".")
        } else {
            PathBuf::from(&requested)
        };
        let target = resolve_within(ctx.workspace_root, &rel)?;
        if !target.exists() {
            return Err(ToolError::InvalidArguments(format!(
                "path not found: {requested}"
            )));
        }

        let limit = parsed.max_results.unwrap_or(DEFAULT_MAX_RESULTS).max(1);

        // A single file search keeps its own path; a directory search walks it.
        let candidates: Vec<(String, PathBuf)> = if target.is_file() {
            let shown = match target.strip_prefix(ctx.workspace_root) {
                Ok(r) => r.display().to_string(),
                Err(_) => target.display().to_string(),
            };
            vec![(shown, target.clone())]
        } else {
            FsGrepTool::collect_files(&target)
        };

        let mut text = String::new();
        let mut matches = 0usize;
        let mut skipped = 0usize;
        let mut truncated = false;

        for (shown, path) in &candidates {
            let meta = match std::fs::metadata(path) {
                Ok(m) => m,
                Err(_) => {
                    skipped += 1;
                    continue;
                }
            };
            if meta.len() > MAX_FILE_BYTES {
                skipped += 1;
                continue;
            }
            let bytes = match std::fs::read(path) {
                Ok(b) => b,
                Err(_) => {
                    skipped += 1;
                    continue;
                }
            };
            // Treat a NUL in the head as a binary file and move on rather than
            // dumping control characters into the model's context.
            if bytes[..bytes.len().min(BINARY_SNIFF_BYTES)].contains(&0) {
                skipped += 1;
                continue;
            }
            let body = String::from_utf8_lossy(&bytes);
            for (idx, raw) in body.lines().enumerate() {
                if !re.is_match(raw) {
                    continue;
                }
                if matches >= limit {
                    truncated = true;
                    break;
                }
                let (line, clipped) = FsGrepTool::clip_line(raw.trim_end_matches('\r'));
                let mark = if clipped { "\u{2026}" } else { "" };
                text.push_str(&format!("{shown}:{}:{line}{mark}\n", idx + 1));
                matches += 1;
            }
            if truncated {
                break;
            }
        }

        if text.is_empty() {
            let mut note = format!("(no matches for {:?})", parsed.pattern);
            if skipped > 0 {
                note.push_str(&format!("; {skipped} file(s) skipped as large/binary"));
            }
            return Ok(ToolOutput::text(note, false));
        }
        if truncated {
            text.push_str(&format!(
                "(truncated after {matches} matches; raise max_results or narrow path)\n"
            ));
        }
        if skipped > 0 {
            text.push_str(&format!("({skipped} file(s) skipped as large/binary)\n"));
        }
        Ok(ToolOutput::text(text, truncated))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    fn ctx(root: &Path) -> ToolContext<'_> {
        ToolContext::new(root)
    }

    #[tokio::test]
    async fn finds_match_with_path_and_line_number() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("a.txt"),
            "alpha\nbeta MAX_EVENTS here\ngamma\n",
        )
        .unwrap();
        let tool = FsGrepTool::new();
        let out = tool
            .run(&ctx(dir.path()), json!({"pattern": "MAX_EVENTS"}))
            .await
            .unwrap();
        assert_eq!(
            out.as_str(),
            "a.txt:2:beta MAX_EVENTS here\n",
            "match reported as path:line:text"
        );
    }

    #[tokio::test]
    async fn regex_syntax_is_supported() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("m.rs"), "fn main() {}\nfn other() {}\n").unwrap();
        let tool = FsGrepTool::new();
        let out = tool
            .run(&ctx(dir.path()), json!({"pattern": "fn\\s+main"}))
            .await
            .unwrap();
        assert!(out.as_str().contains("m.rs:1:fn main() {}"));
    }

    #[tokio::test]
    async fn case_insensitive_switch_matches() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("c.txt"), "Hello\nworld\n").unwrap();
        let tool = FsGrepTool::new();
        let out = tool
            .run(
                &ctx(dir.path()),
                json!({"pattern": "hello", "case_insensitive": true}),
            )
            .await
            .unwrap();
        assert_eq!(out.as_str(), "c.txt:1:Hello\n");
    }

    #[tokio::test]
    async fn max_results_truncates_and_flags() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("many.txt"), "hit\nhit\nhit\nhit\n").unwrap();
        let tool = FsGrepTool::new();
        let out = tool
            .run(
                &ctx(dir.path()),
                json!({"pattern": "hit", "max_results": 2}),
            )
            .await
            .unwrap();
        let s = out.as_str();
        assert_eq!(s.matches("hit\n").count(), 2, "only the cap is returned");
        assert!(s.contains("truncated after 2 matches"));
        assert!(matches!(
            out,
            ToolOutput::Text {
                truncated: true,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn invalid_regex_is_an_argument_error() {
        let dir = tempdir().unwrap();
        let tool = FsGrepTool::new();
        let err = tool
            .run(&ctx(dir.path()), json!({"pattern": "(unclosed"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)));
    }

    #[tokio::test]
    async fn parent_dir_escape_is_rejected() {
        let dir = tempdir().unwrap();
        let tool = FsGrepTool::new();
        let err = tool
            .run(
                &ctx(dir.path()),
                json!({"pattern": "x", "path": "../secrets"}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::PathEscapesRoot));
    }

    #[tokio::test]
    async fn binary_and_large_files_are_skipped() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("bin.dat"), b"\x00\x01binary needle\x00").unwrap();
        fs::write(dir.path().join("ok.txt"), "needle\n").unwrap();
        let tool = FsGrepTool::new();
        let out = tool
            .run(&ctx(dir.path()), json!({"pattern": "needle"}))
            .await
            .unwrap();
        let s = out.as_str();
        assert!(s.contains("ok.txt:1:needle"));
        assert!(!s.contains("bin.dat"));
        assert!(s.contains("1 file(s) skipped"));
    }

    #[tokio::test]
    async fn no_matches_reports_a_note() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "nothing here\n").unwrap();
        let tool = FsGrepTool::new();
        let out = tool
            .run(&ctx(dir.path()), json!({"pattern": "zzz"}))
            .await
            .unwrap();
        assert!(out.as_str().starts_with("(no matches for \"zzz\")"));
    }
}
