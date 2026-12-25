//! §32 / §23 `post_process`: the line diff that turns a tool call into change hunks.
//!
//! The attribution index (§32) does not store bare line numbers but *blocks*, and a
//! block's ranges only mean something relative to a file state. So the diff has to be
//! taken where both states are still in hand — around the `execute` stage, before the
//! next call rewrites the file. That is exactly what §23 puts in `post_process`, and it
//! is why this lives beside the pipeline rather than in `harness-core`: it needs the
//! workspace, which the core deliberately never sees.
//!
//! Nothing here writes an event. [`ChangeHunk`]s are handed to the loop, which asks
//! the session to plan the `file/change@1` payloads (§32) and appends them under the
//! `tool/result@1` that produced them.
//!
//! Cost is bounded on purpose ([`DiffLimits`]): attribution must not be the thing that
//! makes a tool call slow or hold a gigabyte of file text, so a file over the size cap,
//! a binary file or a tree over the file cap simply yields fewer hunks. A missing hunk
//! is a weaker answer to "who changed this line", never a wrong one.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::Value as JsonValue;
use similar::{DiffOp, DiffTag, TextDiff};

use harness_core::attribution::{ChangeHunk, LineRange};

use crate::tool::{Tool, ToolContext};

/// One file's content as the diff sees it: `None` when the file is absent, unreadable,
/// over the size cap or not UTF-8 text.
pub type FileState = Option<String>;

/// Before/after maps keyed by a workspace-relative path, ordered so a multi-file call
/// emits its hunks deterministically (§17.4 replay equality).
pub type FileMap = BTreeMap<PathBuf, FileState>;

/// How much of the workspace a snapshot is allowed to read.
#[derive(Debug, Clone)]
pub struct DiffLimits {
    /// Files larger than this are skipped rather than diffed: a build artefact is not
    /// what "who changed this line" is about, and reading it would cost more than the
    /// answer is worth.
    pub max_file_bytes: u64,
    /// Total content a single snapshot may hold, so a tree of many mid-sized files
    /// cannot turn one tool call into a gigabyte of reads. Files past it are unseen.
    pub max_total_bytes: u64,
    /// Upper bound on files visited by a workspace scan, so a stray `node_modules`
    /// cannot turn one `bash` call into a full-tree read.
    pub max_files: usize,
    /// Directories skipped by name at any depth.
    pub ignore_dirs: &'static [&'static str],
    /// Directories whose *contents* are ignored but which are still descended (none by
    /// default; kept so the policy is stated rather than hard-coded at the call site).
    pub skip_files: &'static [&'static str],
}

impl Default for DiffLimits {
    fn default() -> Self {
        Self {
            max_file_bytes: 1024 * 1024,
            max_total_bytes: 32 * 1024 * 1024,
            max_files: 4096,
            ignore_dirs: &[
                ".git",
                "target",
                "node_modules",
                "dist",
                "build",
                ".harness",
            ],
            skip_files: &[],
        }
    }
}

/// Read the named files (workspace-relative) into a snapshot.
pub fn snapshot_paths(root: &Path, rels: &[PathBuf]) -> FileMap {
    rels.iter()
        .map(|rel| (rel.clone(), read_text(&root.join(rel), u64::MAX)))
        .collect()
}

/// Walk the workspace and snapshot every text file within [`DiffLimits`].
///
/// Used by a tool that cannot declare what it will touch (`bash`), where the only way
/// to learn is to look at the tree on both sides of the call.
pub fn snapshot_workspace(root: &Path, limits: &DiffLimits) -> FileMap {
    let mut out = FileMap::new();
    let mut budget = limits.max_total_bytes;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let file_name = entry.file_name().to_string_lossy().to_string();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                if limits.ignore_dirs.contains(&file_name.as_str()) {
                    continue;
                }
                stack.push(path);
                continue;
            }
            if !file_type.is_file() || out.len() >= limits.max_files || budget == 0 {
                continue;
            }
            if limits.skip_files.contains(&file_name.as_str()) {
                continue;
            }
            let Ok(rel) = path.strip_prefix(root) else {
                continue;
            };
            let Ok(meta) = path.metadata() else { continue };
            let size = meta.len();
            if size > limits.max_file_bytes {
                continue;
            }
            if size > budget {
                // Out of read budget: stop taking content rather than half-read a file,
                // which would look like a truncation in the diff.
                budget = 0;
                continue;
            }
            budget -= size;
            out.insert(rel.to_path_buf(), read_text(&path, limits.max_file_bytes));
        }
    }
    out
}

/// Read a file as UTF-8 text, or `None` if there is no such file / it is too big / it
/// is not text. A truncated read is never mistaken for a whole file.
fn read_text(path: &Path, max_bytes: u64) -> FileState {
    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() > max_bytes {
        return None;
    }
    let bytes = std::fs::read(path).ok()?;
    String::from_utf8(bytes).ok()
}

/// The hunks that turn `before` into `after`, in file order (§32).
///
/// `None` on either side reads as "the file did not exist yet" / "the file is gone", so
/// a create and a delete both produce one hunk spanning the whole content instead of
/// being silently unattributable.
pub fn hunks_between(before: Option<&str>, after: Option<&str>) -> Vec<ChangeHunk> {
    if before == after {
        return Vec::new();
    }
    let empty = String::new();
    let old = before.unwrap_or(&empty);
    let new = after.unwrap_or(&empty);
    if old.is_empty() && new.is_empty() {
        // An empty file created or removed moves no line, so there is nothing to
        // attribute even though the file itself changed hands.
        return Vec::new();
    }
    let diff = TextDiff::from_lines(old, new);
    diff.grouped_ops(0)
        .into_iter()
        .filter(|group| group.iter().any(|op| op.tag() != DiffTag::Equal))
        .map(|group| {
            let (old_start, old_end, new_start, new_end) = group_bounds(&group);
            ChangeHunk {
                file: PathBuf::new(),
                old_range: range(old_start, old_end),
                new_range: range(new_start, new_end),
            }
        })
        .collect()
}

/// Bounds of one group of adjacent ops, in 0-based half-open coordinates.
fn group_bounds(group: &[DiffOp]) -> (usize, usize, usize, usize) {
    let first = group.first().expect("similar never yields an empty group");
    let last = group.last().expect("similar never yields an empty group");
    let o = first.old_range().start..last.old_range().end;
    let n = first.new_range().start..last.new_range().end;
    (o.start, o.end, n.start, n.end)
}

/// 0-based half-open → 1-based inclusive, keeping an empty span as an insertion marker
/// at the line it precedes (§32's `LineRange`).
fn range(start: usize, end: usize) -> LineRange {
    let start1 = start as u32 + 1;
    if end <= start {
        LineRange::empty_at(start1)
    } else {
        LineRange::new(start1, end as u32)
    }
}

/// Diff two snapshots: every path whose content differs contributes its hunks, with the
/// workspace-relative path attached (§32 stores paths relative to the workspace so the
/// answer survives a checkout elsewhere).
pub fn diff_snapshots(before: &FileMap, after: &FileMap, limits: &DiffLimits) -> Vec<ChangeHunk> {
    let mut out = Vec::new();
    for (rel, after_state) in after {
        let before_state = before.get(rel).cloned().unwrap_or(None);
        if before_state == *after_state {
            continue;
        }
        // A file that was and remains unreadable (binary, over the cap) has no
        // meaningful line ranges; recording one would invent an attribution.
        if before_state.is_none() && after_state.is_none() {
            continue;
        }
        if exceeds(after_state.as_deref(), limits) || exceeds(before_state.as_deref(), limits) {
            tracing::debug!(
                file = %rel.display(),
                "attribution skipped a file outside its diff limits"
            );
            continue;
        }
        out.extend(
            hunks_between(before_state.as_deref(), after_state.as_deref())
                .into_iter()
                .map(|mut h| {
                    h.file = rel.clone();
                    h
                }),
        );
    }
    out
}

/// Whether a side of the diff is too big to attribute.
///
/// A snapshot deliberately does not hold oversized files, so the guard is against a
/// caller that handed us a path snapshot with an uncapped read: a file may be a build
/// artefact that changed and is not worth a block, but a line range nobody can read must
/// not be turned into an invented attribution.
fn exceeds(text: Option<&str>, limits: &DiffLimits) -> bool {
    text.is_some_and(|t| t.len() as u64 > limits.max_file_bytes)
}

/// What one call's targets are, decided from the tool's own declaration (§32).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchMode {
    /// Attribution is off, or the tool neither declares paths nor writes anywhere.
    None,
    /// The tool said which files it writes: read exactly those.
    Declared,
    /// The tool can write anywhere (`bash`): compare a bounded walk of the tree.
    Tree,
}

/// The before/after pair for one tool call.
///
/// The before-state is taken *before* `execute` and the after-state after it, so a
/// retried call (§23) is attributed as one change rather than as several: what the
/// index needs to answer is which lines this call is responsible for now.
pub struct Watch {
    root: PathBuf,
    mode: WatchMode,
    declared: Vec<PathBuf>,
    before: FileMap,
}

impl Watch {
    /// Snapshot whatever this call is about to touch. Cheap when attribution is off:
    /// no read happens at all.
    pub fn plan(
        tool: &dyn Tool,
        ctx: &ToolContext<'_>,
        args: &JsonValue,
        limits: &DiffLimits,
        enabled: bool,
    ) -> Self {
        let declared = tool.touched_paths(args, ctx);
        let mode = if !enabled {
            WatchMode::None
        } else if !declared.is_empty() {
            WatchMode::Declared
        } else if tool.writes_anywhere() {
            WatchMode::Tree
        } else {
            WatchMode::None
        };
        let root = ctx.workspace_root.to_path_buf();
        let before = match mode {
            WatchMode::None => FileMap::new(),
            WatchMode::Declared => snapshot_paths(&root, &declared),
            WatchMode::Tree => snapshot_workspace(&root, limits),
        };
        Self {
            root,
            mode,
            declared,
            before,
        }
    }

    /// The hunks this call produced, empty when it watched nothing or wrote nothing.
    pub fn finish(&self, limits: &DiffLimits) -> Vec<ChangeHunk> {
        let after = match self.mode {
            WatchMode::None => return Vec::new(),
            WatchMode::Declared => snapshot_paths(&self.root, &self.declared),
            WatchMode::Tree => snapshot_workspace(&self.root, limits),
        };
        diff_snapshots(&self.before, &after, limits)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(file: &str, old: (u32, u32), new: (u32, u32)) -> ChangeHunk {
        ChangeHunk {
            file: PathBuf::from(file),
            old_range: LineRange::new(old.0, old.1),
            new_range: LineRange::new(new.0, new.1),
        }
    }

    #[test]
    fn an_unchanged_file_produces_no_hunk() {
        assert!(hunks_between(Some("a\nb\n"), Some("a\nb\n")).is_empty());
    }

    #[test]
    fn a_modified_line_is_one_hunk_spanning_that_line() {
        let hunks = hunks_between(Some("a\nb\nc\n"), Some("a\nB\nc\n"));
        assert_eq!(hunks.len(), 1, "{hunks:?}");
        assert_eq!(hunks[0].old_range, LineRange::new(2, 2));
        assert_eq!(hunks[0].new_range, LineRange::new(2, 2));
    }

    #[test]
    fn an_insertion_owns_new_lines_and_has_an_empty_old_span() {
        let hunks = hunks_between(Some("a\nb\n"), Some("a\nx\ny\nb\n"));
        assert_eq!(hunks.len(), 1, "{hunks:?}");
        // The insertion sits after old line 1, so it owns new lines 2..3 and no old
        // line at all — anchored where the new content begins.
        assert_eq!(hunks[0].old_range, LineRange::empty_at(2));
        assert_eq!(hunks[0].new_range, LineRange::new(2, 3));
    }

    #[test]
    fn a_deletion_owns_old_lines_and_has_an_empty_new_span() {
        let hunks = hunks_between(Some("a\nb\nc\n"), Some("a\nc\n"));
        assert_eq!(hunks.len(), 1, "{hunks:?}");
        assert_eq!(hunks[0].old_range, LineRange::new(2, 2));
        assert_eq!(hunks[0].new_range, LineRange::empty_at(2));
    }

    #[test]
    fn two_distant_changes_are_two_hunks() {
        let hunks = hunks_between(Some("a\nb\nc\nd\ne\n"), Some("A\nb\nc\nd\nE\n"));
        assert_eq!(hunks.len(), 2, "{hunks:?}");
        assert_eq!(hunks[0].new_range, LineRange::new(1, 1));
        assert_eq!(hunks[1].new_range, LineRange::new(5, 5));
    }

    #[test]
    fn a_created_file_is_attributed_whole() {
        let hunks = hunks_between(None, Some("a\nb\n"));
        assert_eq!(hunks.len(), 1, "{hunks:?}");
        assert_eq!(hunks[0].old_range, LineRange::empty_at(1));
        assert_eq!(hunks[0].new_range, LineRange::new(1, 2));
    }

    #[test]
    fn a_deleted_file_is_attributed_whole_too() {
        let hunks = hunks_between(Some("a\nb\n"), None);
        assert_eq!(hunks.len(), 1, "{hunks:?}");
        assert_eq!(hunks[0].old_range, LineRange::new(1, 2));
    }

    #[test]
    fn a_workspace_snapshot_sees_text_and_ignores_the_build_tree() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("keep.txt"), "one\n").unwrap();
        std::fs::create_dir_all(dir.path().join("target")).unwrap();
        std::fs::write(dir.path().join("target/ignore.txt"), "gone\n").unwrap();
        std::fs::write(dir.path().join("bin.dat"), [0xff, 0xfe, 0x00]).unwrap();
        let snap = snapshot_workspace(dir.path(), &DiffLimits::default());
        let mut names: Vec<String> = snap
            .keys()
            .map(|k| k.to_string_lossy().to_string())
            .collect();
        names.sort();
        assert_eq!(names, vec!["bin.dat".to_string(), "keep.txt".to_string()]);
        assert_eq!(snap[Path::new("keep.txt")].as_deref(), Some("one\n"));
        assert!(snap[Path::new("bin.dat")].is_none(), "binary stays unread");
    }

    #[test]
    fn a_declared_path_snapshot_keeps_absent_files_visible_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("there.txt"), b"x").unwrap();
        let snap = snapshot_paths(
            dir.path(),
            &[PathBuf::from("there.txt"), PathBuf::from("missing.txt")],
        );
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[Path::new("there.txt")].as_deref(), Some("x"));
        assert!(snap[Path::new("missing.txt")].is_none());
    }

    #[test]
    fn a_diff_carries_the_relative_path_it_came_from() {
        let mut before = FileMap::new();
        let mut after = FileMap::new();
        before.insert(PathBuf::from("src/a.rs"), Some("1\n2\n".to_string()));
        after.insert(PathBuf::from("src/a.rs"), Some("1\nX\n".to_string()));
        let hunks = diff_snapshots(&before, &after, &DiffLimits::default());
        assert_eq!(hunks, vec![h("src/a.rs", (2, 2), (2, 2))]);
    }

    #[test]
    fn a_file_beyond_the_cap_is_left_out_rather_than_invented() {
        let mut before = FileMap::new();
        let mut after = FileMap::new();
        let big = "x\n".repeat(4096);
        before.insert(PathBuf::from("big.txt"), Some(big.clone()));
        after.insert(PathBuf::from("big.txt"), Some(format!("{big}new\n")));
        let limits = DiffLimits {
            max_file_bytes: 64,
            ..Default::default()
        };
        assert!(diff_snapshots(&before, &after, &limits).is_empty());
    }

    #[test]
    fn a_workspace_snapshot_stops_at_its_total_byte_budget() {
        let dir = tempfile::tempdir().unwrap();
        for n in 0..4 {
            std::fs::write(dir.path().join(format!("f{n}.txt")), "x\n".repeat(64)).unwrap();
        }
        let limits = DiffLimits {
            max_total_bytes: 128,
            ..Default::default()
        };
        let snap = snapshot_workspace(dir.path(), &limits);
        assert!(snap.len() < 4, "{:?}", snap.keys());
        assert!(
            snap.values().all(|v| v.is_some()),
            "only whole files are kept"
        );
    }

    /// A tool that names its target is watched exactly there, and a call that writes
    /// nothing is attributed as writing nothing even though the file moved on disk.
    struct DeclaringTool;

    #[async_trait::async_trait]
    impl Tool for DeclaringTool {
        fn schema(&self) -> crate::tool::ToolSchema {
            crate::tool::ToolSchema {
                name: crate::registry::ToolName::new("test.declares"),
                description: "test".into(),
                parameters: serde_json::json!({"type": "object"}),
                dangerous: false,
                needs_sandbox: false,
                network: false,
            }
        }
        async fn run(&self, _ctx: &ToolContext<'_>, _args: JsonValue) -> crate::tool::ToolResult {
            Ok(crate::tool::ToolOutput::text("ok", false))
        }
        fn touched_paths(&self, _args: &JsonValue, _ctx: &ToolContext<'_>) -> Vec<PathBuf> {
            vec![PathBuf::from("note.txt")]
        }
    }

    /// A tool that writes anywhere forces the tree walk, which is how `bash` is seen.
    struct AnywhereTool;

    #[async_trait::async_trait]
    impl Tool for AnywhereTool {
        fn schema(&self) -> crate::tool::ToolSchema {
            crate::tool::ToolSchema {
                name: crate::registry::ToolName::new("test.anywhere"),
                description: "test".into(),
                parameters: serde_json::json!({"type": "object"}),
                dangerous: true,
                needs_sandbox: false,
                network: false,
            }
        }
        async fn run(&self, _ctx: &ToolContext<'_>, _args: JsonValue) -> crate::tool::ToolResult {
            Ok(crate::tool::ToolOutput::text("ok", false))
        }
        fn writes_anywhere(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn a_declared_watch_covers_only_the_paths_the_tool_named() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("note.txt"), "one\ntwo\n").unwrap();
        std::fs::write(dir.path().join("other.txt"), "one\n").unwrap();
        let ctx = ToolContext::new(dir.path());
        let watch = Watch::plan(
            &DeclaringTool,
            &ctx,
            &JsonValue::Null,
            &DiffLimits::default(),
            true,
        );
        // Something outside the declared set changing is not this call's doing.
        std::fs::write(dir.path().join("other.txt"), "changed\n").unwrap();
        std::fs::write(dir.path().join("note.txt"), "one\nTWO\n").unwrap();
        let hunks = watch.finish(&DiffLimits::default());
        assert_eq!(hunks.len(), 1, "{hunks:?}");
        assert_eq!(hunks[0].file, PathBuf::from("note.txt"));
        assert_eq!(hunks[0].new_range, LineRange::new(2, 2));
    }

    #[tokio::test]
    async fn a_disabled_watch_reads_nothing_at_all() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("note.txt"), "one\n").unwrap();
        let ctx = ToolContext::new(dir.path());
        let watch = Watch::plan(
            &AnywhereTool,
            &ctx,
            &JsonValue::Null,
            &DiffLimits::default(),
            false,
        );
        std::fs::write(dir.path().join("note.txt"), "two\n").unwrap();
        assert!(watch.finish(&DiffLimits::default()).is_empty());
    }

    #[tokio::test]
    async fn a_tree_watch_finds_a_file_the_tool_never_mentioned() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "1\n2\n").unwrap();
        let ctx = ToolContext::new(dir.path());
        let limits = DiffLimits::default();
        let watch = Watch::plan(&AnywhereTool, &ctx, &JsonValue::Null, &limits, true);
        std::fs::write(dir.path().join("b.txt"), "created by the shell\n").unwrap();
        std::fs::write(dir.path().join("a.txt"), "1\n2\n3\n").unwrap();
        let mut hunks = watch.finish(&limits);
        hunks.sort_by(|x, y| x.file.cmp(&y.file));
        assert_eq!(hunks.len(), 2, "{hunks:?}");
        assert_eq!(hunks[0].file, PathBuf::from("a.txt"));
        assert_eq!(hunks[0].new_range, LineRange::new(3, 3));
        assert_eq!(hunks[0].old_range, LineRange::empty_at(3));
        assert_eq!(hunks[1].file, PathBuf::from("b.txt"));
        assert_eq!(hunks[1].new_range, LineRange::new(1, 1));
    }
}
