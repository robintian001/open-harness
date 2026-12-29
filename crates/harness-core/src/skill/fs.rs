//! Filesystem skill discovery (§11, M7 B2).
//!
//! A *skill root* is a directory holding one level of `<root>/<name>/SKILL.md`.
//! The scan is deliberately non-recursive, matching the DSH `skill-filesystem`
//! semantics the plan pins: a `SKILL.md` buried below a skill directory is not a
//! skill. Roots are read in ascending priority, so a skill name defined in a
//! later root (project, then `override_paths`) supersedes the same name from an
//! earlier one (user). A file that cannot be parsed is recorded and skipped —
//! one broken `SKILL.md` must never hide its well-formed neighbours.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::config::SkillsConfig;
use crate::ids::ScopeId;
use crate::skill::{Skill, SkillMeta};

/// The file name every skill directory is expected to carry.
pub const SKILL_FILE: &str = "SKILL.md";

/// One `SKILL.md` that could not be loaded. Surfaced rather than swallowed so a
/// host can warn or print it; the discovery itself continues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadError {
    pub path: PathBuf,
    pub reason: String,
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path.display(), self.reason)
    }
}

/// The outcome of one discovery pass: the surviving skills (sorted by name) and
/// every file that was skipped, in scan order.
#[derive(Debug, Default, Clone)]
pub struct DiscoveryReport {
    pub skills: Vec<Skill>,
    pub errors: Vec<LoadError>,
}

impl DiscoveryReport {
    pub fn is_empty(&self) -> bool {
        self.skills.is_empty()
    }
}

/// Resolve the roots a config points at, in ascending priority: user, then
/// project, then `override_paths`. A later root wins a name clash, so project
/// overrides user and an explicit override overrides both. `workspace` fills the
/// project default; `$HOME` fills the user default. A resolved root that does not
/// exist on disk is still returned — scanning it is a silent no-op.
pub fn default_roots(cfg: &SkillsConfig, workspace: &Path) -> Vec<PathBuf> {
    let user = cfg.user_dir.clone().unwrap_or_else(|| {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("~"))
            .join(".harness")
            .join("skills")
    });
    let project = cfg
        .project_dir
        .clone()
        .unwrap_or_else(|| workspace.join(".harness").join("skills"));
    let mut roots = vec![user, project];
    roots.extend(cfg.override_paths.iter().cloned());
    roots
}

/// Discover skills across `roots`. Later roots override earlier ones by skill
/// name. The returned skills are sorted by name for a stable listing.
pub fn discover(roots: &[PathBuf], scope: &ScopeId) -> DiscoveryReport {
    let mut by_name: BTreeMap<String, Skill> = BTreeMap::new();
    let mut errors: Vec<LoadError> = Vec::new();
    for root in roots {
        scan_root(root, scope, &mut by_name, &mut errors);
    }
    DiscoveryReport {
        skills: by_name.into_values().collect(),
        errors,
    }
}

/// Resolve the config's roots and scan them, honouring the `enabled` switch: a
/// disabled config discovers nothing without touching the filesystem.
pub fn discover_with_config(
    cfg: &SkillsConfig,
    workspace: &Path,
    scope: &ScopeId,
) -> DiscoveryReport {
    if !cfg.enabled {
        return DiscoveryReport::default();
    }
    discover(&default_roots(cfg, workspace), scope)
}

/// Scan one root's immediate subdirectories for `SKILL.md`. Subdirectories are
/// visited in sorted order so a name clash inside a single root resolves
/// deterministically (the last by name wins) rather than by readdir order.
fn scan_root(
    root: &Path,
    scope: &ScopeId,
    by_name: &mut BTreeMap<String, Skill>,
    errors: &mut Vec<LoadError>,
) {
    let Ok(entries) = std::fs::read_dir(root) else {
        // A missing or unreadable root contributes nothing. This is not reported
        // as an error: the default user root rarely exists on a fresh machine,
        // and that is an ordinary empty discovery, not a failure.
        return;
    };
    let mut dirs: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    dirs.sort();
    for dir in dirs {
        let file = dir.join(SKILL_FILE);
        if !file.is_file() {
            continue;
        }
        match load_skill(&file, scope) {
            Ok(skill) => {
                by_name.insert(skill.name.clone(), skill);
            }
            Err(reason) => {
                tracing::warn!(path = %file.display(), %reason, "skill discovery: skipping unloadable SKILL.md");
                errors.push(LoadError { path: file, reason });
            }
        }
    }
}

/// Read and parse one `SKILL.md` into a filesystem-sourced [`Skill`].
fn load_skill(path: &Path, scope: &ScopeId) -> Result<Skill, String> {
    let content = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let (yaml, body) = split_frontmatter(&content)
        .ok_or_else(|| "missing or malformed `---` frontmatter fences".to_string())?;
    let meta = SkillMeta::from_yaml(&yaml).map_err(|e| e.to_string())?;
    Ok(Skill::from_filesystem(
        meta,
        body,
        path.to_path_buf(),
        scope.clone(),
    ))
}

/// Split a `SKILL.md` into its frontmatter YAML and Markdown body. The file must
/// open with a line that is exactly `---` and close the block with another such
/// line; anything after the closing fence is the body (leading blank line
/// dropped). A file with no opening fence, or an opening fence never closed, is
/// not a skill.
fn split_frontmatter(content: &str) -> Option<(String, String)> {
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
    let mut lines = content.lines();
    if lines.next()?.trim_end() != "---" {
        return None;
    }
    let mut yaml = String::new();
    let mut body = String::new();
    let mut closed = false;
    for line in lines {
        if closed {
            if !body.is_empty() {
                body.push('\n');
            }
            body.push_str(line);
        } else if line.trim_end() == "---" {
            closed = true;
        } else {
            yaml.push_str(line);
            yaml.push('\n');
        }
    }
    closed.then_some((yaml, body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SkillsConfig;
    use crate::ids::ScopeId;
    use std::fs;
    use tempfile::TempDir;

    /// Write `<root>/<dir>/SKILL.md` with the given raw contents.
    fn write_skill(root: &Path, dir: &str, contents: &str) -> PathBuf {
        let d = root.join(dir);
        fs::create_dir_all(&d).unwrap();
        let file = d.join(SKILL_FILE);
        fs::write(&file, contents).unwrap();
        file
    }

    const GOOD: &str = "---\nname: polish\ndescription: tidy prose\nallowed_tools: [fs.read, fs.write]\n---\n# Body\nDo the thing.\n";

    #[test]
    fn discovers_skills_from_a_root() {
        let root = TempDir::new().unwrap();
        write_skill(root.path(), "polish", GOOD);
        write_skill(
            root.path(),
            "summarize",
            "---\nname: summarize\ndescription: condense\n---\nshort body\n",
        );

        let report = discover(&[root.path().to_path_buf()], &ScopeId::default_local());
        assert!(
            report.errors.is_empty(),
            "unexpected errors: {:?}",
            report.errors
        );
        let names: Vec<&str> = report.skills.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["polish", "summarize"], "sorted by name");
        let polish = &report.skills[0];
        assert_eq!(
            polish.frontmatter.allowed_tools,
            vec!["fs.read", "fs.write"]
        );
        assert!(
            polish.body.contains("Do the thing."),
            "body after the fence"
        );
        assert!(matches!(
            polish.source,
            crate::skill::SkillSource::Filesystem(_)
        ));
    }

    #[test]
    fn missing_frontmatter_is_reported_not_dropped_silently() {
        let root = TempDir::new().unwrap();
        // No opening `---` fence at all.
        write_skill(root.path(), "bad", "# just markdown\nno frontmatter\n");
        // A valid sibling must still be discovered alongside the reported failure.
        write_skill(root.path(), "good", GOOD);

        let report = discover(&[root.path().to_path_buf()], &ScopeId::default_local());
        assert_eq!(report.skills.len(), 1, "only the good skill loads");
        assert_eq!(report.skills[0].name, "polish");
        assert_eq!(report.errors.len(), 1, "the bad one is reported");
        assert!(report.errors[0].path.ends_with(SKILL_FILE));
    }

    #[test]
    fn invalid_yaml_frontmatter_is_a_load_error() {
        let root = TempDir::new().unwrap();
        // Fence present, but the YAML body is malformed and the name is missing.
        write_skill(root.path(), "broken", "---\nname: [unclosed\n---\nbody\n");
        let report = discover(&[root.path().to_path_buf()], &ScopeId::default_local());
        assert!(report.skills.is_empty());
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
    }

    #[test]
    fn a_name_clash_is_resolved_by_later_root_priority() {
        let user = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        write_skill(
            user.path(),
            "polish",
            "---\nname: polish\ndescription: from user\n---\nuser body\n",
        );
        write_skill(
            project.path(),
            "polish",
            "---\nname: polish\ndescription: from project\n---\nproject body\n",
        );

        // Order matters: user first, project second, so project overrides.
        let report = discover(
            &[user.path().to_path_buf(), project.path().to_path_buf()],
            &ScopeId::default_local(),
        );
        assert_eq!(report.skills.len(), 1, "one skill name, not two");
        let polish = &report.skills[0];
        assert_eq!(polish.frontmatter.description, "from project");
        assert!(polish.body.contains("project body"));
        // The winning skill is the one that came from the project root, not user.
        let path = match &polish.source {
            crate::skill::SkillSource::Filesystem(p) => p.clone(),
            other => panic!("expected a filesystem source, got {other:?}"),
        };
        assert!(
            path.starts_with(project.path()),
            "winner should live under the project root: {path:?}"
        );
    }

    #[test]
    fn a_missing_root_is_an_empty_discovery_not_an_error() {
        let missing = Path::new("/nonexistent-harness-skill-root-xyz");
        let report = discover(&[missing.to_path_buf()], &ScopeId::default_local());
        assert!(report.skills.is_empty());
        assert!(
            report.errors.is_empty(),
            "a bare directory is not a load failure: {:?}",
            report.errors
        );
    }

    #[test]
    fn nested_skill_files_are_not_discovered() {
        let root = TempDir::new().unwrap();
        // `<root>/<dir>/SKILL.md` is a skill; a deeper one is not (§ non-recursive).
        write_skill(root.path(), "top", GOOD);
        write_skill(root.path(), "outer/deep", "---\nname: deep\n---\nx\n");
        let report = discover(&[root.path().to_path_buf()], &ScopeId::default_local());
        let names: Vec<&str> = report.skills.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["polish"],
            "only the immediate-level skill loads"
        );
    }

    #[test]
    fn default_roots_orders_user_then_project_then_override() {
        let cfg = SkillsConfig {
            enabled: true,
            user_dir: Some(PathBuf::from("/u")),
            project_dir: Some(PathBuf::from("/p")),
            override_paths: vec![PathBuf::from("/o1"), PathBuf::from("/o2")],
        };
        let roots = default_roots(&cfg, Path::new("/ws"));
        assert_eq!(
            roots,
            vec![
                PathBuf::from("/u"),
                PathBuf::from("/p"),
                PathBuf::from("/o1"),
                PathBuf::from("/o2")
            ]
        );
    }

    #[test]
    fn disabled_config_discovers_nothing() {
        let root = TempDir::new().unwrap();
        write_skill(root.path(), "polish", GOOD);
        let cfg = SkillsConfig {
            enabled: false,
            project_dir: Some(root.path().to_path_buf()),
            ..SkillsConfig::default()
        };
        let report = discover_with_config(&cfg, root.path(), &ScopeId::default_local());
        assert!(report.is_empty(), "an off switch must not touch the scan");
    }
}
