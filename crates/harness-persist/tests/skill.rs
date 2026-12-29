//! §11 / M7 B4: the durable `skills` table on SQLite.
//!
//! The table exists so a plugin-shipped skill survives the restart that would
//! otherwise strand it: `skill/install` records the row, and the next start re-seeds
//! the live `SkillRegistry` from it. Three claims are checked here:
//!
//!   * a written skill round-trips every field the row builder reads back (name,
//!     body, parsed frontmatter, scope, enabled) and always reconstructs as a
//!     `Plugin` source — the table has no path column;
//!   * `install` is idempotent: re-inserting the same `skill_id` refreshes columns
//!     rather than erroring, and a `list_by_plugin` groups only that plugin's rows;
//!   * the toggle and the withdraw persist — `set_enabled` sticks across a reopen,
//!     and `remove` (a plugin uninstall) drops exactly the target row.

use std::sync::Arc;

use harness_core::ids::{PluginId, ScopeId, SkillId};
use harness_core::persist::SessionPersistence;
use harness_core::skill::{Skill, SkillMeta};
use harness_persist::SqlitePersistence;

async fn store(dir: &std::path::Path) -> Arc<SqlitePersistence> {
    Arc::new(
        SqlitePersistence::open(dir.join("sessions.db"))
            .await
            .unwrap(),
    )
}

fn plugin_skill(id: SkillId, plugin: &PluginId, name: &str, enabled: bool) -> Skill {
    let meta = SkillMeta {
        name: name.to_string(),
        description: format!("{name} summary"),
        allowed_tools: vec!["read_file".into()],
        ..Default::default()
    };
    Skill {
        id,
        name: name.to_string(),
        description: meta.description.clone(),
        body: format!("# {name}\nbody text"),
        frontmatter: meta,
        scope: ScopeId::new("t1"),
        enabled,
        source: harness_core::skill::SkillSource::Plugin(*plugin),
    }
}

#[tokio::test]
async fn a_plugin_skill_round_trips_and_reconstructs_as_plugin_source() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(dir.path()).await;
    let q = s.skill_store().expect("sqlite keeps a skill table");

    let plugin = PluginId::new();
    let id = SkillId::new();
    q.insert(&plugin_skill(id, &plugin, "writer", true))
        .await
        .unwrap();

    let all = q.list_all().await.unwrap();
    assert_eq!(all.len(), 1);
    let got = &all[0];
    assert_eq!(got.id, id);
    assert_eq!(got.name, "writer");
    assert_eq!(got.description, "writer summary");
    assert_eq!(got.body, "# writer\nbody text");
    assert_eq!(got.frontmatter.allowed_tools, vec!["read_file".to_string()]);
    assert_eq!(got.scope.as_str(), "t1");
    assert!(got.enabled);
    assert!(
        got.from_plugin_id(&plugin),
        "a stored skill always reconstructs as Plugin source"
    );
}

#[tokio::test]
async fn install_is_idempotent_and_groups_by_plugin() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(dir.path()).await;
    let q = s.skill_store().expect("sqlite keeps a skill table");

    let plugin_a = PluginId::new();
    let plugin_b = PluginId::new();
    let shared = SkillId::new();

    q.insert(&plugin_skill(shared, &plugin_a, "first", true))
        .await
        .unwrap();
    // Re-install the same id (an updated body) must refresh, not error or duplicate.
    let mut refreshed = plugin_skill(shared, &plugin_a, "first", true);
    refreshed.body = "updated body".into();
    q.insert(&refreshed).await.unwrap();
    q.insert(&plugin_skill(SkillId::new(), &plugin_b, "other", true))
        .await
        .unwrap();

    let by_a = q.list_by_plugin(&plugin_a).await.unwrap();
    assert_eq!(
        by_a.len(),
        1,
        "a re-install refreshes rather than duplicates"
    );
    assert_eq!(by_a[0].body, "updated body");
    assert_eq!(q.list_all().await.unwrap().len(), 2);
}

#[tokio::test]
async fn toggle_persists_across_reopen_and_remove_withdraws() {
    let dir = tempfile::tempdir().unwrap();
    let id = SkillId::new();
    let plugin = PluginId::new();

    {
        let s = store(dir.path()).await;
        let q = s.skill_store().unwrap();
        q.insert(&plugin_skill(id, &plugin, "writer", true))
            .await
            .unwrap();
        q.set_enabled(id, false).await.unwrap();
    }

    // A fresh handle over the same file sees the persisted toggle.
    let s = store(dir.path()).await;
    let q = s.skill_store().unwrap();
    let got = q.list_all().await.unwrap().pop().unwrap();
    assert!(!got.enabled, "the operator's toggle survives a restart");

    // Uninstalling the plugin withdraws its skills.
    q.remove(id).await.unwrap();
    assert!(q.list_by_plugin(&plugin).await.unwrap().is_empty());
}
