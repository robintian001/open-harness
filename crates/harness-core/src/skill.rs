//! Skills (§11, M7 B1): a first-class `Skill` abstraction over a `SKILL.md`
//! (YAML frontmatter + Markdown body), an in-process `SkillRegistry`, and the
//! wire model the discovery (B2), injection (B3) and RPC (B4) layers build on.
//!
//! A skill is *not* a plugin: it contributes prompt context and, from B3, a
//! `SkillTool` that runs through the §23 pipeline. Its identity is a
//! [`SkillId`]; its authority stays the capability grant, never this record.
//! Filesystem-sourced skills are discovered fresh each start (never persisted,
//! so on-disk edits stay authoritative); only plugin-sourced skills are stored,
//! in the `skills` table (migration V14), because their lifecycle is tied to a
//! plugin install rather than to a file a user can hand-edit.

use crate::error::Result;
use crate::ids::{PluginId, ScopeId, SkillId};
use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

/// §11 / M7 B2: filesystem discovery of `SKILL.md` roots.
pub mod fs;

pub use fs::{default_roots, discover, discover_with_config, DiscoveryReport, LoadError};

/// The YAML frontmatter of a `SKILL.md`. Flat on purpose: it is what the
/// injection stage (B3) reads to decide whether a skill may contribute a tool
/// and which events it subscribes to, so anything richer belongs in the body.
///
/// Unknown keys are tolerated (serde's default) so a skill authored for a newer
/// harness still loads; a missing `name` is the one hard error, since a skill
/// with no name cannot be addressed in a prompt or an approval card.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct SkillMeta {
    /// Human-readable name; the handle the prompt and approval surfaces use.
    pub name: String,
    /// One-line summary the model sees before deciding to invoke the skill.
    #[serde(default)]
    pub description: String,
    /// Tools the skill may drive. Enforced at the pipeline's capability stage
    /// (B3); an empty list means the skill requests a fresh grant per call.
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// Event kinds the skill subscribes to (plugin-style, §5.3); empty = none.
    #[serde(default)]
    pub subscribes: Vec<String>,
    /// Declared version, when the author carries one.
    #[serde(default)]
    pub version: Option<String>,
}

impl SkillMeta {
    /// Parse the frontmatter block of a `SKILL.md` (the text between the two
    /// leading `---` fences). Kept here rather than in the discovery layer so
    /// both the filesystem (B2) and plugin (B4) sources share one parser and one
    /// error type.
    pub fn from_yaml(yaml: &str) -> Result<Self, SkillError> {
        serde_yaml::from_str(yaml).map_err(|e| SkillError::Frontmatter(e.to_string()))
    }

    /// Round-trip to a frontmatter YAML block (no fences), for tests and for a
    /// plugin that ships a skill it wants persisted verbatim.
    pub fn to_yaml(&self) -> Result<String, SkillError> {
        serde_yaml::to_string(self).map_err(|e| SkillError::Frontmatter(e.to_string()))
    }

    /// §11 / M7 B3: whether the skill may drive `tool`. An empty `allowed_tools`
    /// declares no *extra* restriction (the global capability policy still
    /// applies), so it permits everything the harness would allow anyway; a
    /// non-empty list is a closed set the pipeline's capability stage enforces.
    pub fn permits_tool(&self, tool: &str) -> bool {
        self.allowed_tools.is_empty() || self.allowed_tools.iter().any(|t| t == tool)
    }
}

/// Where a skill came from. Filesystem skills are re-scanned each start;
/// plugin skills are recorded so a restart can rebuild the plugin-sourced set.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SkillSource {
    Filesystem(PathBuf),
    Plugin(PluginId),
}

/// A discovered or installed skill.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct Skill {
    pub id: SkillId,
    pub name: String,
    pub description: String,
    /// The Markdown body after the frontmatter — the instructions injected on
    /// demand (B3), kept out of the summary the prompt always carries.
    pub body: String,
    pub frontmatter: SkillMeta,
    pub scope: ScopeId,
    /// Whether the injection stage may offer this skill right now. Toggling is
    /// in-memory only (the `skill/toggle@1` event records it); it never writes
    /// the source file or the `skills` row's authority.
    pub enabled: bool,
    pub source: SkillSource,
}

impl Skill {
    /// Build a filesystem-sourced skill from its parsed frontmatter, body and
    /// path. The id is minted here so callers (a scanner) need not coordinate.
    pub fn from_filesystem(
        frontmatter: SkillMeta,
        body: impl Into<String>,
        path: PathBuf,
        scope: ScopeId,
    ) -> Self {
        let body = body.into();
        let name = frontmatter.name.clone();
        let description = frontmatter.description.clone();
        Self {
            id: SkillId::new(),
            name,
            description,
            body,
            frontmatter,
            scope,
            enabled: true,
            source: SkillSource::Filesystem(path),
        }
    }

    /// Build a plugin-sourced skill. The caller supplies the id so a plugin that
    /// ships the same skill across restarts keeps a stable identity.
    pub fn from_plugin(
        id: SkillId,
        frontmatter: SkillMeta,
        body: impl Into<String>,
        plugin: PluginId,
        scope: ScopeId,
    ) -> Self {
        let body = body.into();
        let name = frontmatter.name.clone();
        let description = frontmatter.description.clone();
        Self {
            id,
            name,
            description,
            body,
            frontmatter,
            scope,
            enabled: true,
            source: SkillSource::Plugin(plugin),
        }
    }

    /// True when this skill was contributed by `plugin`.
    pub fn from_plugin_id(&self, plugin: &PluginId) -> bool {
        matches!(&self.source, SkillSource::Plugin(p) if p == plugin)
    }
}

/// Errors surfaced by skill parsing. Registry operations themselves are
/// infallible (insert/remove/toggle report through their return values).
#[derive(Debug, thiserror::Error)]
pub enum SkillError {
    #[error("invalid skill frontmatter: {0}")]
    Frontmatter(String),
    #[error("skill not found: {0}")]
    NotFound(SkillId),
}

/// In-process skill set (§11). A plain map behind the caller's `RwLock`; the
/// scope-aware read paths apply §27's reach rule so one tenant never sees
/// another's skills even when they share a process.
#[derive(Debug, Default)]
pub struct SkillRegistry {
    skills: BTreeMap<SkillId, Skill>,
}

impl SkillRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or replace a skill, returning the previous entry under the id.
    pub fn insert(&mut self, skill: Skill) -> Option<Skill> {
        self.skills.insert(skill.id, skill)
    }

    pub fn remove(&mut self, id: SkillId) -> Option<Skill> {
        self.skills.remove(&id)
    }

    pub fn get(&self, id: SkillId) -> Option<&Skill> {
        self.skills.get(&id)
    }

    pub fn contains(&self, id: SkillId) -> bool {
        self.skills.contains_key(&id)
    }

    /// Flip a skill's `enabled` flag, returning the new state (or `None` if the
    /// id is not registered).
    pub fn toggle(&mut self, id: SkillId) -> Option<bool> {
        let skill = self.skills.get_mut(&id)?;
        skill.enabled = !skill.enabled;
        Some(skill.enabled)
    }

    /// Set `enabled` to an explicit value, returning the applied state.
    pub fn set_enabled(&mut self, id: SkillId, enabled: bool) -> Option<bool> {
        let skill = self.skills.get_mut(&id)?;
        skill.enabled = enabled;
        Some(skill.enabled)
    }

    /// Every skill, sorted by id for a stable listing.
    pub fn list(&self) -> Vec<&Skill> {
        self.skills.values().collect()
    }

    /// Skills reachable from `scope` (§27). With `tree` off this is exact-match
    /// (M3/M5 semantics); with it on, an ancestor scope sees its descendants.
    pub fn list_visible(&self, scope: &ScopeId, tree: bool) -> Vec<&Skill> {
        self.skills
            .values()
            .filter(|s| scope.can_access(&s.scope, tree))
            .collect()
    }

    /// Enabled skills reachable from `scope` — what the injection stage (B3)
    /// offers to the model.
    pub fn enabled_visible(&self, scope: &ScopeId, tree: bool) -> Vec<&Skill> {
        self.list_visible(scope, tree)
            .into_iter()
            .filter(|s| s.enabled)
            .collect()
    }

    pub fn len(&self) -> usize {
        self.skills.len()
    }

    pub fn is_empty(&self) -> bool {
        self.skills.is_empty()
    }

    /// §11 / M7 B3: the enabled skills, in id order — what the loop hands the
    /// model. The registry a session is given is already the scope-appropriate
    /// set (the host filters by §27 before wiring it), so this does no scope work.
    pub fn enabled(&self) -> Vec<&Skill> {
        self.skills.values().filter(|s| s.enabled).collect()
    }

    /// §11 / M7 B3: the enabled skill registered under `name`, used to recognise a
    /// `SkillTool` call so the loop can append `skill/invoked@1`. Names are not the
    /// primary key, so a first match in id order is returned.
    pub fn enabled_by_name(&self, name: &str) -> Option<&Skill> {
        self.skills.values().find(|s| s.enabled && s.name == name)
    }

    /// §11 / M7 B3: the block appended to the system prompt listing what the model
    /// may invoke. Only the one-line summaries ride here; the body is delivered on
    /// demand through the skill's `SkillTool`, so the always-present context stays
    /// within the §12 budget. `None` when no skill is enabled (inject nothing).
    pub fn prompt_section(&self) -> Option<String> {
        let enabled = self.enabled();
        if enabled.is_empty() {
            return None;
        }
        let mut s = String::from("You can invoke these skills to load specialised instructions:\n");
        for skill in enabled {
            let desc = skill.description.trim();
            if desc.is_empty() {
                s.push_str(&format!("- {}\n", skill.name));
            } else {
                s.push_str(&format!("- {}: {}\n", skill.name, desc));
            }
        }
        Some(s)
    }
}

/// The shared handle the loop, server and CLI read and mutate concurrently.
/// `std::sync::RwLock` (not tokio's) so the synchronous prompt-assembly path can
/// take a read lock without being `async`, mirroring how `harness-tools` shares
/// its registry after M7 A2.
pub type SharedSkillRegistry = Arc<RwLock<SkillRegistry>>;

/// Wrap a registry in the shared handle.
pub fn shared_skill_registry(registry: SkillRegistry) -> SharedSkillRegistry {
    Arc::new(RwLock::new(registry))
}

/// §11 / M7 B4: the durable set of *plugin-shipped* skills (migration V14).
///
/// Filesystem skills are deliberately absent from this contract: they are
/// re-scanned every start (`fs.rs`) so the file stays authoritative, and persisting
/// them would let a stale row mask a hand-edit. Only a skill whose lifecycle is
/// tied to a plugin install — the `skill/install` channel (B4 rides A2's hot
/// replace) — needs to outlive the process, so this store round-trips exactly the
/// `SkillSource::Plugin` set. Reconstructing a row yields a `Plugin`-sourced skill
/// (there is no path column to restore a filesystem origin from).
#[async_trait]
pub trait SkillStore: Send + Sync {
    /// Upsert a skill, idempotent on its id. A re-install of an identical plugin
    /// skill refreshes the row rather than duplicating it.
    async fn insert(&self, skill: &Skill) -> Result<()>;

    /// Drop one skill by id (a plugin uninstall removes each of its skills).
    async fn remove(&self, id: SkillId) -> Result<()>;

    /// Every skill shipped by `plugin`, in id order — what `skill/install` pulls
    /// into the live registry for one plugin reference.
    async fn list_by_plugin(&self, plugin: &PluginId) -> Result<Vec<Skill>>;

    /// Every persisted skill, in id order — what a restart re-seeds the registry
    /// with alongside a fresh filesystem scan.
    async fn list_all(&self) -> Result<Vec<Skill>>;

    /// Persist a skill's `enabled` flag so a toggle on a plugin skill survives the
    /// restart. A no-op when the id is not stored (a filesystem skill is toggled
    /// in-memory only, its `skill/toggle@1` event being the record).
    async fn set_enabled(&self, id: SkillId, enabled: bool) -> Result<()>;
}

/// The reference store on a map, mirroring [`crate::update::InMemoryUpdateStore`]:
/// the same idempotency the SQLite backend gives, without a database. Backs
/// `InMemoryPersistence` and lets a `skill/*` test drive install/toggle round-trips.
#[derive(Debug, Default)]
pub struct InMemorySkillStore {
    rows: Mutex<BTreeMap<SkillId, Skill>>,
}

impl InMemorySkillStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn snapshot(&self) -> Vec<Skill> {
        self.rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }
}

#[async_trait]
impl SkillStore for InMemorySkillStore {
    async fn insert(&self, skill: &Skill) -> Result<()> {
        self.rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(skill.id, skill.clone());
        Ok(())
    }

    async fn remove(&self, id: SkillId) -> Result<()> {
        self.rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        Ok(())
    }

    async fn list_by_plugin(&self, plugin: &PluginId) -> Result<Vec<Skill>> {
        Ok(self
            .snapshot()
            .into_iter()
            .filter(|s| s.from_plugin_id(plugin))
            .collect())
    }

    async fn list_all(&self) -> Result<Vec<Skill>> {
        Ok(self.snapshot())
    }

    async fn set_enabled(&self, id: SkillId, enabled: bool) -> Result<()> {
        if let Some(skill) = self
            .rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&id)
        {
            skill.enabled = enabled;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{PluginId, ScopeId, SkillId};

    fn meta(name: &str) -> SkillMeta {
        SkillMeta {
            name: name.to_string(),
            description: "d".into(),
            allowed_tools: vec!["fs.read".into()],
            subscribes: vec![],
            version: Some("1.0.0".into()),
        }
    }

    #[test]
    fn frontmatter_round_trips_through_yaml() {
        let m = meta("polish");
        let yaml = m.to_yaml().unwrap();
        let back = SkillMeta::from_yaml(&yaml).unwrap();
        assert_eq!(back, m, "frontmatter must survive a write/read cycle");
    }

    #[test]
    fn frontmatter_defaults_optional_fields_and_rejects_a_missing_name() {
        // Only `name` is required; the rest default, so a minimal skill loads.
        let m = SkillMeta::from_yaml("name: minimal\n").unwrap();
        assert_eq!(m.description, "");
        assert!(m.allowed_tools.is_empty());
        assert!(m.version.is_none());
        // A frontmatter with no name cannot be addressed → a load error, not a
        // silent empty skill.
        assert!(matches!(
            SkillMeta::from_yaml("description: no name here\n"),
            Err(SkillError::Frontmatter(_))
        ));
    }

    #[test]
    fn frontmatter_rejects_malformed_yaml_and_tolerates_unknown_keys() {
        // Broken YAML is reported, never folded into a bogus skill.
        assert!(SkillMeta::from_yaml("name: [unclosed\n").is_err());
        // A key this build does not know must not fail the load (forward-compat).
        let m = SkillMeta::from_yaml("name: future\nauthor: someone\n").unwrap();
        assert_eq!(m.name, "future");
    }

    #[test]
    fn filesystem_skills_mint_their_own_id_and_default_enabled() {
        let s = Skill::from_filesystem(
            meta("reader"),
            "# body",
            PathBuf::from("/ws/.harness/skills/reader/SKILL.md"),
            ScopeId::default_local(),
        );
        assert!(s.enabled, "a discovered skill starts enabled");
        assert!(matches!(s.source, SkillSource::Filesystem(_)));
        // Two skills built from the same frontmatter are distinct entities.
        let other = Skill::from_filesystem(
            meta("reader"),
            "# body",
            PathBuf::from("/home/.harness/skills/reader/SKILL.md"),
            ScopeId::default_local(),
        );
        assert_ne!(s.id, other.id);
    }

    #[test]
    fn plugin_skills_keep_the_id_their_plugin_supplied() {
        let plug = PluginId::new();
        let id = SkillId::new();
        let s = Skill::from_plugin(id, meta("shipped"), "body", plug, ScopeId::default_local());
        assert_eq!(s.id, id);
        assert!(s.from_plugin_id(&plug));
        assert!(!s.from_plugin_id(&PluginId::new()));
        assert!(matches!(s.source, SkillSource::Plugin(p) if p == plug));
    }

    #[test]
    fn registry_insert_get_remove_and_toggle() {
        let mut reg = SkillRegistry::new();
        let s =
            Skill::from_filesystem(meta("a"), "", PathBuf::from("/a"), ScopeId::default_local());
        let id = s.id;
        assert!(reg.insert(s).is_none(), "first insert has no predecessor");
        assert!(reg.contains(id));
        // Re-inserting under the same id returns the prior skill (a replace).
        let replacement = Skill {
            enabled: false,
            ..reg.get(id).unwrap().clone()
        };
        let prior = reg.insert(replacement).unwrap();
        assert!(prior.enabled, "the replaced copy still had enabled = true");
        assert!(!reg.get(id).unwrap().enabled);
        assert_eq!(reg.toggle(id), Some(true), "toggle flips back on");
        assert_eq!(reg.toggle(SkillId::new()), None, "unknown id is reported");
        assert_eq!(reg.remove(id).unwrap().id, id);
        assert!(reg.is_empty());
        assert_eq!(reg.remove(id).map(|_| ()), None, "removing twice is None");
    }

    #[test]
    fn scope_filtering_is_exact_by_default_and_hierarchical_with_the_tree() {
        let mut reg = SkillRegistry::new();
        let parent = ScopeId::new("acme/api");
        let child = ScopeId::new("acme/api/bot");
        let sibling = ScopeId::new("acme/apix");
        for scope in [&parent, &child, &sibling] {
            reg.insert(Skill::from_filesystem(
                meta("s"),
                "",
                PathBuf::from("/x"),
                scope.clone(),
            ));
        }
        // Exact-match (tree off): a caller only sees its own scope.
        assert_eq!(reg.list_visible(&parent, false).len(), 1);
        // Tree on: the parent reaches its descendant but never a sideways scope.
        let visible: Vec<&ScopeId> = reg
            .list_visible(&parent, true)
            .into_iter()
            .map(|s| &s.scope)
            .collect();
        assert!(visible.contains(&&parent));
        assert!(visible.contains(&&child));
        assert!(!visible.contains(&&sibling));
        // A child never sees upward.
        assert_eq!(reg.list_visible(&child, true).len(), 1);
    }

    #[test]
    fn enabled_visible_distinguishes_a_disabled_skill() {
        let mut reg = SkillRegistry::new();
        let scope = ScopeId::default_local();
        let on = Skill::from_filesystem(meta("on"), "", PathBuf::from("/on"), scope.clone());
        let mut off = Skill::from_filesystem(meta("off"), "", PathBuf::from("/off"), scope.clone());
        off.enabled = false;
        let on_id = on.id;
        reg.insert(on);
        reg.insert(off);
        let enabled = reg.enabled_visible(&scope, false);
        assert_eq!(enabled.len(), 1);
        assert_eq!(enabled[0].id, on_id);
        assert_eq!(reg.list().len(), 2, "the full list still counts both");
    }

    #[test]
    fn shared_registry_is_readable_and_writable_through_the_handle() {
        let reg = shared_skill_registry(SkillRegistry::new());
        let skill = Skill::from_filesystem(
            meta("shared"),
            "",
            PathBuf::from("/s"),
            ScopeId::default_local(),
        );
        let id = skill.id;
        reg.write().unwrap().insert(skill);
        assert_eq!(reg.read().unwrap().len(), 1);
        assert!(reg.read().unwrap().contains(id));
    }

    #[test]
    fn empty_allowed_tools_permits_anything_a_non_empty_list_is_closed() {
        // No declared set => the skill adds no restriction beyond global capability.
        let open = SkillMeta {
            name: "open".into(),
            allowed_tools: vec![],
            ..Default::default()
        };
        assert!(open.permits_tool("fs.write"));
        // A declared set is a hard allowlist the capability stage enforces (B3).
        let closed = SkillMeta {
            name: "reader".into(),
            allowed_tools: vec!["fs.read".into()],
            ..Default::default()
        };
        assert!(closed.permits_tool("fs.read"));
        assert!(!closed.permits_tool("bash"));
    }

    #[test]
    fn prompt_section_lists_only_enabled_skills_and_their_summaries() {
        let mut reg = SkillRegistry::new();
        let scope = ScopeId::default_local();
        let mut on = Skill::from_filesystem(
            SkillMeta {
                name: "polish".into(),
                description: "refine prose".into(),
                ..Default::default()
            },
            "SECRET BODY",
            PathBuf::from("/polish"),
            scope.clone(),
        );
        on.enabled = true;
        let mut off = on.clone();
        off.id = SkillId::new();
        off.name = "hidden".into();
        off.enabled = false;
        reg.insert(on);
        reg.insert(off);
        let section = reg.prompt_section().unwrap();
        assert!(section.contains("polish: refine prose"));
        // The body is delivered on demand via SkillTool, never in the always-present
        // summary (§12 budget).
        assert!(!section.contains("SECRET BODY"));
        assert!(
            !section.contains("hidden"),
            "a disabled skill is not advertised"
        );
        // And an all-disabled registry injects nothing.
        let mut empty = SkillRegistry::new();
        assert!(empty.prompt_section().is_none());
        let mut only_off = Skill::from_filesystem(
            SkillMeta {
                name: "off".into(),
                ..Default::default()
            },
            "",
            PathBuf::from("/off"),
            scope.clone(),
        );
        only_off.enabled = false;
        empty.insert(only_off);
        assert!(empty.prompt_section().is_none());
        assert!(empty.enabled_by_name("off").is_none());
    }

    #[test]
    fn enabled_by_name_finds_the_live_skill_for_invocation_tagging() {
        let mut reg = SkillRegistry::new();
        let scope = ScopeId::default_local();
        let s = Skill::from_filesystem(
            SkillMeta {
                name: "driver".into(),
                ..Default::default()
            },
            "body",
            PathBuf::from("/d"),
            scope.clone(),
        );
        let id = s.id;
        reg.insert(s);
        assert_eq!(reg.enabled_by_name("driver").unwrap().id, id);
        assert!(reg.enabled_by_name("nope").is_none());
        reg.set_enabled(id, false);
        assert!(
            reg.enabled_by_name("driver").is_none(),
            "a disabled skill must not be recognised as an invocation target"
        );
    }
}
