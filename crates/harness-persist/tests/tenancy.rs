//! §16 tenant-visible session listing on the durable backend.
//!
//! `SessionPersistence::list_sessions_visible` ships a default implementation
//! that filters `list_sessions()` in memory. `harness-persist` overrides it with a
//! `WHERE` clause so a shared deployment does not scan every row, and this suite
//! pins the override to the §27 visibility rule:
//!
//!   * strict mode (`tree = false`) is byte-exact equality — nothing more;
//!   * tree mode matches on **segment** boundaries, so `org` reaches `org/team-a`
//!     and `org/team-a/bot` but never `orgx/team`;
//!   * the match is case- and metacharacter-blind: `org` must not swallow
//!     `Org/Team-A` (SQLite's `LIKE` would), and a `*` stored in a legacy row must
//!     not act as a pattern (SQLite `GLOB` has no escape for it).
//!
//! The last group is why the query is written with `substr`/`length`. The
//! equivalence test then compares the SQL path against the in-memory default over
//! the same fixture, so the two cannot drift.

use std::sync::Arc;

use harness_core::ids::{ScopeId, SessionId};
use harness_core::persist::{InMemoryPersistence, SessionMeta, SessionPersistence};
use harness_persist::SqlitePersistence;

/// Partitions that satisfy §27 parsing. `org/team-a` gets two sessions so a
/// multi-row partition is covered.
const SCOPES: &[(&str, usize)] = &[
    ("org", 1),
    ("org/team-a", 2),
    ("org/team-a/bot", 1),
    ("org/team_b", 1),
    ("org/teamXa", 1),
    ("org/wildcard", 1),
    ("orgx/team", 1),
    ("Org/Team-A", 1),
    ("other/team", 1),
];

/// Rows written before PR-2 enforced the §27 parsers at every boundary, i.e. the
/// durable store may legitimately hold these. `*` is the hazard: it is a wildcard
/// in `LIKE`/`GLOB` but must be an ordinary character in a tenant path.
const LEGACY_SCOPES: &[&str] = &["org/wild*", "org//empty-segment"];

fn scopes(meta: &[SessionMeta]) -> Vec<String> {
    let mut v: Vec<String> = meta.iter().map(|m| m.scope.to_string()).collect();
    v.sort();
    v
}

/// Same ordering as [`scopes`], for writing expectations by hand.
fn sorted(items: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = items.iter().map(|s| s.to_string()).collect();
    v.sort();
    v
}

/// Seed `store` with both fixtures.
async fn seed(store: &dyn SessionPersistence) {
    for (scope, count) in SCOPES {
        let scope = ScopeId::parse(scope).expect("fixture scope parses");
        for _ in 0..*count {
            store
                .ensure_session(SessionId::new(), scope.clone())
                .await
                .unwrap();
        }
    }
    for raw in LEGACY_SCOPES {
        store
            .ensure_session(SessionId::new(), ScopeId::new(*raw))
            .await
            .unwrap();
    }
}

async fn seeded(dir: &tempfile::TempDir) -> SqlitePersistence {
    let store = SqlitePersistence::open(dir.path().join("sessions.db"))
        .await
        .expect("open sqlite");
    seed(&store).await;
    store
}

async fn visible(store: &dyn SessionPersistence, query: &str, tree: bool) -> Vec<String> {
    let scope = ScopeId::parse(query).expect("query scope parses");
    scopes(&store.list_sessions_visible(&scope, tree).await.unwrap())
}

#[tokio::test]
async fn strict_mode_lists_only_the_exact_partition() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(&dir).await;

    assert_eq!(
        visible(&store, "org", false).await,
        vec!["org".to_string()],
        "tree off must not widen visibility to descendants (§16)"
    );
    assert_eq!(
        visible(&store, "org/team-a", false).await,
        sorted(&["org/team-a", "org/team-a"]),
        "both sessions of the caller's own partition are listed"
    );
    assert!(visible(&store, "missing/here", false).await.is_empty());
}

#[tokio::test]
async fn tree_mode_matches_segments_not_string_prefixes() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(&dir).await;

    let got = visible(&store, "org", true).await;
    assert_eq!(
        got,
        sorted(&[
            "org",
            "org/team-a",
            "org/team-a",
            "org/team-a/bot",
            "org/team_b",
            "org/teamXa",
            "org/wild*",
            "org/wildcard",
            "org//empty-segment",
        ]),
        "an ancestor sees every descendant segment of its own path (§27)"
    );
    for absent in ["orgx/team", "Org/Team-A", "other/team"] {
        assert!(
            !got.contains(&absent.to_string()),
            "{absent} is not under org"
        );
    }

    // One level down: `org/team-a` owns `org/team-a/bot`, not its look-alikes.
    assert_eq!(
        visible(&store, "org/team-a", true).await,
        sorted(&["org/team-a", "org/team-a", "org/team-a/bot"])
    );
    // A leaf partition sees exactly itself.
    assert_eq!(
        visible(&store, "org/team-a/bot", true).await,
        vec!["org/team-a/bot".to_string()]
    );
}

#[tokio::test]
async fn case_and_glob_metacharacters_do_not_widen_the_match() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(&dir).await;

    // `_` would be a single-character wildcard in LIKE, `*` in GLOB: neither may
    // make `org/wild*` or `org/team_b` reach a sibling partition.
    assert_eq!(
        visible(&store, "org/team_b", true).await,
        vec!["org/team_b".to_string()]
    );
    assert_eq!(
        visible(&store, "org/wildcard", true).await,
        vec!["org/wildcard".to_string()]
    );

    // Case is significant in §27 (byte paths), so the capitalised tenant stays out
    // of the lowercase one's view and vice versa. Note the fixture has no session
    // filed directly under `Org`.
    assert!(!visible(&store, "Org", true).await.contains(&"org".into()));
    assert_eq!(visible(&store, "Org", true).await, sorted(&["Org/Team-A"]));
    assert!(!visible(&store, "org", true).await.contains(&"Org".into()));
}

#[tokio::test]
async fn sql_override_agrees_with_the_default_filter() {
    let dir = tempfile::tempdir().unwrap();
    let sqlite: Arc<dyn SessionPersistence> = Arc::new(seeded(&dir).await);
    let memory: Arc<dyn SessionPersistence> = Arc::new(InMemoryPersistence::new());
    // `memory` keeps the trait's default in-memory filter, which is the contract
    // the SQL override has to reproduce — including on the legacy rows.
    seed(&*memory).await;

    let mut queries: Vec<&str> = SCOPES.iter().map(|(s, _)| *s).collect();
    queries.extend_from_slice(LEGACY_SCOPES);
    queries.extend_from_slice(&["org/team", "missing/x"]);

    for query in queries {
        let Ok(scope) = ScopeId::parse(query) else {
            continue; // legacy rows are not queryable by design; they only sit in the fixture
        };
        for tree in [false, true] {
            assert_eq!(
                scopes(&sqlite.list_sessions_visible(&scope, tree).await.unwrap()),
                scopes(&memory.list_sessions_visible(&scope, tree).await.unwrap()),
                "sqlite and the default filter disagree for {query} (tree={tree})"
            );
        }
    }
}
