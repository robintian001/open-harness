//! `skill/*` methods (§11 / §24.1, M7 B4): `list` / `get` / `toggle` /
//! `install` / `uninstall`.
//!
//! These drive the live [`SkillRegistry`] held on [`ServerState::skills`], the same
//! registry the agent loop reads to build its skill prompt and to recognise a
//! `SkillTool` call. The RPC layer is the operator's hand on that registry over the
//! wire: read what is loaded (`list` / `get`), flip a skill's `enabled` flag
//! (`toggle`), and seed / withdraw the plugin-shipped set from the durable store
//! (`install` / `uninstall`).
//!
//! Like `update/*`, these handlers carry a [`ScopeId`] only to answer the §27
//! visibility rule (a caller sees the skills reachable from its own scope) and never
//! to locate a resource, and they **append no events** — there is no session to
//! append to; the durable `skill/*@1` record is written by the loop when a skill
//! actually runs, and `install`/`uninstall` persist through [`ServerState::skill_store`]
//! instead of the event log.
//!
//! Two §24.2 codes are unique to this group: **1014** `SkillNotFound` when an id is
//! not registered (or not visible to the caller), kept distinct from 1005 (a missing
//! *tool*); and **1015** `SkillDenied` when turning a skill on would hand it a tool
//! authority the operator has switched off — its non-empty `allowed_tools` closed set
//! names no tool the `[tools]` capability still permits. Enabling such a skill is
//! refused rather than silently loaded inert (§13 red line: a skill's own declared
//! authority, adjudicated per skill, is neither 1003 nor 1005).

use std::str::FromStr;

use harness_core::error::codes;
use harness_core::ids::{PluginId, ScopeId, SkillId};
use harness_core::skill::Skill;
use serde_json::{json, Value as Json};

use crate::handlers::session::core_err;
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// `skill/list` — every skill reachable from the caller's scope (§27), as a summary
/// (no body). A pure read of the live registry; touches no store, fetches nothing.
pub async fn list(state: &ServerState, scope: &ScopeId) -> Result<Json, ErrorObject> {
    let tree = state.config.auth.scope_tree;
    let guard = state.skills.read().unwrap_or_else(|e| e.into_inner());
    let skills: Vec<Json> = guard
        .list_visible(scope, tree)
        .into_iter()
        .map(summary)
        .collect();
    Ok(json!({ "skills": skills }))
}

/// `skill/get(skill_id)` — one skill in full, body and frontmatter included. Refused
/// 1014 when the id is not registered or is out of the caller's scope tree.
pub async fn get(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let id = skill_id_of(&params)?;
    let tree = state.config.auth.scope_tree;
    let guard = state.skills.read().unwrap_or_else(|e| e.into_inner());
    let skill = visible(&guard, id, scope, tree).ok_or_else(|| not_found(id))?;
    Ok(detail(skill))
}

/// `skill/toggle(skill_id, [enabled])` — flip (or set) a skill's `enabled` flag. It
/// changes only the live registry (and, for a plugin-sourced skill, the persisted
/// `enabled` column) — it never writes or removes the skill's file. Turning a skill
/// *on* whose entire `allowed_tools` set the operator has disabled is refused 1015.
pub async fn toggle(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let id = skill_id_of(&params)?;
    let tree = state.config.auth.scope_tree;
    let explicit = params.get("enabled").and_then(Json::as_bool);

    // Read phase: resolve visibility (1014) and the would-be state, then drop the
    // read guard before any mutation so the write lock below cannot deadlock and no
    // guard crosses the store `await`.
    let (source_is_plugin, next_enabled) = {
        let guard = state.skills.read().unwrap_or_else(|e| e.into_inner());
        let skill = visible(&guard, id, scope, tree).ok_or_else(|| not_found(id))?;
        let next = explicit.unwrap_or(!skill.enabled);
        (
            matches!(skill.source, harness_core::skill::SkillSource::Plugin(_)),
            next,
        )
    };

    if next_enabled {
        deny_if_inert(state, id, scope, tree)?;
    }

    let applied = {
        let mut guard = state.skills.write().unwrap_or_else(|e| e.into_inner());
        match explicit {
            Some(v) => guard.set_enabled(id, v),
            None => guard.toggle(id),
        }
    }
    .ok_or_else(|| not_found(id))?;

    // Persist the toggle only for a plugin-sourced skill; a filesystem skill stays
    // authoritative on disk and is re-scanned (with its file's `enabled`) next start.
    if source_is_plugin {
        if let Some(store) = state.skill_store.as_ref() {
            store.set_enabled(id, applied).await.map_err(core_err)?;
        }
    }
    Ok(json!({ "skill_id": id.to_string(), "enabled": applied }))
}

/// `skill/install(plugin_id)` — seed the live registry with the skills that plugin
/// shipped, read back from the durable store. It introduces no download: A2's plugin
/// hot-replace is what records those rows; this just promotes them into the running
/// set (idempotent — a re-install refreshes). Refused 1014 when the plugin ships no
/// skills this caller can reach.
pub async fn install(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let plugin = plugin_id_of(&params)?;
    let tree = state.config.auth.scope_tree;
    let store = state.skill_store.as_ref().ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INTERNAL_ERROR,
            "no skill store is wired on this backend",
        )
    })?;
    let rows = store.list_by_plugin(&plugin).await.map_err(core_err)?;
    let reachable: Vec<Skill> = rows
        .into_iter()
        .filter(|s| scope.can_access(&s.scope, tree))
        .collect();
    if reachable.is_empty() {
        return Err(ErrorObject::new(
            codes::SKILL_NOT_FOUND,
            format!("plugin {plugin} ships no skills reachable from this scope"),
        ));
    }
    let mut guard = state.skills.write().unwrap_or_else(|e| e.into_inner());
    let count = reachable.len();
    for skill in reachable {
        guard.insert(skill);
    }
    Ok(json!({ "plugin_id": plugin.to_string(), "installed": count }))
}

/// `skill/uninstall(plugin_id)` — the reverse of [`install`]: withdraw that plugin's
/// skills from the live registry and delete their durable rows (a plugin being removed
/// takes its skills with it). Filesystem skills share the id space but never carry a
/// `plugin_id`, so they are untouched.
pub async fn uninstall(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let plugin = plugin_id_of(&params)?;
    let tree = state.config.auth.scope_tree;

    let removed = {
        let mut guard = state.skills.write().unwrap_or_else(|e| e.into_inner());
        let ids: Vec<SkillId> = guard
            .list()
            .into_iter()
            .filter(|s| s.from_plugin_id(&plugin) && scope.can_access(&s.scope, tree))
            .map(|s| s.id)
            .collect();
        let n = ids.len();
        for id in ids {
            guard.remove(id);
        }
        n
    };

    if let Some(store) = state.skill_store.as_ref() {
        for skill in store.list_by_plugin(&plugin).await.map_err(core_err)? {
            store.remove(skill.id).await.map_err(core_err)?;
        }
    }
    Ok(json!({ "plugin_id": plugin.to_string(), "removed": removed }))
}

// ---- helpers --------------------------------------------------------------

/// The skill under `id` iff it is registered *and* reachable from `scope`.
fn visible<'g>(
    guard: &'g harness_core::skill::SkillRegistry,
    id: SkillId,
    scope: &ScopeId,
    tree: bool,
) -> Option<&'g Skill> {
    guard.get(id).filter(|s| scope.can_access(&s.scope, tree))
}

/// Refuse (1015) enabling a skill whose non-empty `allowed_tools` closed set names no
/// tool the live registry actually loads — the skill would be authorised to drive
/// nothing, so its declared authority is out of bounds. An empty set adds no
/// restriction (the global capability policy still applies per call), so it never
/// trips this gate (§13: a per-skill adjudication, distinct from 1003 / 1005).
fn deny_if_inert(
    state: &ServerState,
    id: SkillId,
    scope: &ScopeId,
    tree: bool,
) -> Result<(), ErrorObject> {
    let loaded: Vec<String> = state
        .registry
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .names()
        .into_iter()
        .map(|n| n.to_string())
        .collect();
    let guard = state.skills.read().unwrap_or_else(|e| e.into_inner());
    let skill = visible(&guard, id, scope, tree).ok_or_else(|| not_found(id))?;
    let allowed = &skill.frontmatter.allowed_tools;
    if !allowed.is_empty() && !allowed.iter().any(|t| loaded.iter().any(|n| n == t)) {
        return Err(ErrorObject::new(
            codes::SKILL_DENIED,
            format!(
                "skill '{}' is denied: its allowed_tools name no loaded tool (§13)",
                skill.name
            ),
        ));
    }
    Ok(())
}

fn skill_id_of(params: &Json) -> Result<SkillId, ErrorObject> {
    let raw = params
        .get("skill_id")
        .and_then(Json::as_str)
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "skill_id is required"))?;
    SkillId::from_str(raw)
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad skill id: {e}")))
}

fn plugin_id_of(params: &Json) -> Result<PluginId, ErrorObject> {
    let raw = params
        .get("plugin_id")
        .and_then(Json::as_str)
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "plugin_id is required"))?;
    PluginId::from_str(raw)
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad plugin id: {e}")))
}

fn not_found(id: SkillId) -> ErrorObject {
    ErrorObject::new(
        codes::SKILL_NOT_FOUND,
        format!("no skill {id} is visible to this scope"),
    )
}

fn summary(skill: &Skill) -> Json {
    json!({
        "id": skill.id.to_string(),
        "name": skill.name,
        "description": skill.description,
        "enabled": skill.enabled,
        "scope": skill.scope.as_str(),
        "source": source_json(skill),
    })
}

fn detail(skill: &Skill) -> Json {
    let mut obj = summary(skill).as_object().cloned().unwrap_or_default();
    obj.insert("body".into(), json!(skill.body));
    obj.insert(
        "frontmatter".into(),
        serde_json::to_value(&skill.frontmatter).unwrap_or(Json::Null),
    );
    Json::Object(obj)
}

fn source_json(skill: &Skill) -> Json {
    match &skill.source {
        harness_core::skill::SkillSource::Plugin(p) => {
            json!({ "kind": "plugin", "plugin_id": p.to_string() })
        }
        harness_core::skill::SkillSource::Filesystem(path) => {
            json!({ "kind": "filesystem", "path": path.display().to_string() })
        }
    }
}
