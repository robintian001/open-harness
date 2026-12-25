//! §18 audit channel: the three claims the design rests on are that the chain
//! is continuous, that a row cannot be changed or removed without the chain
//! noticing, and that one tenant's chain says nothing about another's.
//!
//! The tamper tests drop the append-only *triggers* before rewriting a row. That
//! is deliberate: it is exactly the attacker the digest exists for — somebody
//! with the database file but not this crate — and it also proves the two
//! mechanisms are independent, since the guard rails fail closed while the hash
//! chain is what reports the damage.

use std::sync::Arc;

use harness_core::audit::{kinds, AuditEntry};
use harness_core::ids::ScopeId;
use harness_core::persist::SessionPersistence;
use harness_persist::audit::{AuditLog, GENESIS_HASH};
use harness_persist::SqlitePersistence;

fn scope(name: &str) -> ScopeId {
    ScopeId::new(name)
}

fn entry(scope: &str, kind: &str, actor: &str, n: i64) -> AuditEntry {
    AuditEntry::new(ScopeId::new(scope), actor, kind)
        .target(format!("ses_{n}"))
        .payload(serde_json::json!({"n": n}))
}

async fn log() -> (tempfile::TempDir, Arc<SqlitePersistence>, AuditLog) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqlitePersistence::open(dir.path().join("sessions.db"))
            .await
            .unwrap(),
    );
    let audit = store.audit_log();
    (dir, store, audit)
}

#[tokio::test]
async fn chain_is_continuous_and_starts_at_genesis() {
    let (_dir, _store, audit) = log().await;
    let mut prev = GENESIS_HASH.to_string();
    for n in 0..5 {
        let rec = audit
            .append(&entry("tenant/a", kinds::SESSION_START, "op", n))
            .await
            .unwrap();
        assert_eq!(
            rec.prev_hash, prev,
            "row {n} did not link to its predecessor"
        );
        assert_eq!(rec.hash.len(), 64, "digest is not a SHA-256 hex string");
        assert_ne!(rec.hash, rec.prev_hash);
        prev = rec.hash;
    }
    let status = audit.verify_chain(&scope("tenant/a")).await.unwrap();
    assert_eq!(status.rows, 5);
    assert!(status.ok, "{status:?}");
    assert_eq!(status.broken_at, None);
}

#[tokio::test]
async fn update_and_delete_are_refused_by_the_schema() {
    let (_dir, store, audit) = log().await;
    audit
        .append(&entry("tenant/a", kinds::TOOLS_CALL, "op", 1))
        .await
        .unwrap();
    let pool = store.pool().clone();

    let upd = sqlx::query("UPDATE audit SET actor = 'nobody'")
        .execute(&pool)
        .await;
    assert!(upd.is_err(), "a raw UPDATE slipped past the triggers");
    assert!(
        upd.unwrap_err().to_string().contains("append-only"),
        "wrong refusal reason"
    );
    let del = sqlx::query("DELETE FROM audit").execute(&pool).await;
    assert!(del.is_err(), "a raw DELETE slipped past the triggers");
}

#[tokio::test]
async fn editing_a_row_breaks_the_chain() {
    let (_dir, store, audit) = log().await;
    for n in 0..4 {
        audit
            .append(&entry("tenant/a", kinds::CHECKPOINT_SET, "op", n))
            .await
            .unwrap();
    }
    bypass_append_only(store.pool()).await;
    sqlx::query("UPDATE audit SET actor = 'forged' WHERE rowid = 3")
        .execute(store.pool())
        .await
        .unwrap();

    let status = audit.verify_chain(&scope("tenant/a")).await.unwrap();
    assert!(!status.ok);
    assert_eq!(status.broken_at, Some(2), "should fail on the edited row");
    assert!(status.reason.unwrap().contains("digest"));
}

#[tokio::test]
async fn deleting_a_row_breaks_the_link_to_the_predecessor() {
    let (_dir, store, audit) = log().await;
    for n in 0..4 {
        audit
            .append(&entry("tenant/a", kinds::SESSION_CANCEL, "op", n))
            .await
            .unwrap();
    }
    bypass_append_only(store.pool()).await;
    sqlx::query("DELETE FROM audit WHERE rowid = 2")
        .execute(store.pool())
        .await
        .unwrap();

    let status = audit.verify_chain(&scope("tenant/a")).await.unwrap();
    assert!(!status.ok);
    // The surviving rows still carry their original digests, so the first
    // complaint is that row 2 now points at genesis instead of at row 1.
    assert_eq!(status.broken_at, Some(1));
    assert!(status.reason.unwrap().contains("prev_hash"));
}

#[tokio::test]
async fn chains_are_isolated_per_scope() {
    let (_dir, store, audit) = log().await;
    for n in 0..3 {
        audit
            .append(&entry("tenant/a", kinds::SESSION_START, "alice", n))
            .await
            .unwrap();
        audit
            .append(&entry("tenant/b", kinds::SCOPE_DENIED, "mallory", n))
            .await
            .unwrap();
    }
    assert!(audit.verify_chain(&scope("tenant/a")).await.unwrap().ok);

    // Rewriting tenant/b must leave tenant/a verifiable — an operator proving
    // one tenant's history is not on the hook for another's.
    bypass_append_only(store.pool()).await;
    sqlx::query("UPDATE audit SET payload_json = '{}' WHERE scope = 'tenant/b' AND rowid = 4")
        .execute(store.pool())
        .await
        .unwrap();
    assert!(audit.verify_chain(&scope("tenant/a")).await.unwrap().ok);
    assert!(!audit.verify_chain(&scope("tenant/b")).await.unwrap().ok);
    assert!(
        audit.verify_chain(&scope("tenant/c")).await.unwrap().ok,
        "empty scope trivially verifies"
    );

    // B's head moved; A's did not.
    assert_ne!(
        audit.head(&scope("tenant/a")).await.unwrap(),
        audit.head(&scope("tenant/b")).await.unwrap()
    );
}

#[tokio::test]
async fn listing_filters_by_scope_and_kind() {
    let (_dir, _store, audit) = log().await;
    audit
        .append(&entry("tenant/a", kinds::CHECKPOINT_SET, "op", 1))
        .await
        .unwrap();
    audit
        .append(&entry("tenant/a", kinds::CHECKPOINT_RELEASE, "op", 2))
        .await
        .unwrap();
    audit
        .append(&entry("tenant/b", kinds::CHECKPOINT_SET, "op", 3))
        .await
        .unwrap();

    assert_eq!(audit.list(None, None, 10).await.unwrap().len(), 3);
    assert_eq!(
        audit
            .list(Some(&scope("tenant/a")), None, 10)
            .await
            .unwrap()
            .len(),
        2
    );
    let denied = audit
        .list(None, Some(kinds::CHECKPOINT_SET), 10)
        .await
        .unwrap();
    assert_eq!(denied.len(), 2);
    assert!(denied.iter().all(|r| r.kind == kinds::CHECKPOINT_SET));
    // Newest first, and `limit` is honoured.
    let first_page = audit.list(None, None, 1).await.unwrap();
    assert_eq!(first_page.len(), 1);
    assert_eq!(first_page[0].target, "ses_3");
}

#[tokio::test]
async fn verify_all_walks_every_scope_present() {
    let (_dir, _store, audit) = log().await;
    audit
        .append(&entry("tenant/a", kinds::SESSION_EXPORT, "op", 1))
        .await
        .unwrap();
    audit
        .append(&entry("tenant/b", kinds::APPROVAL_DECISION, "op", 2))
        .await
        .unwrap();
    let all = audit.verify_all().await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(all.iter().all(|s| s.ok));
    let mut names: Vec<&str> = all.iter().map(|s| s.scope.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["tenant/a", "tenant/b"]);
}

#[tokio::test]
async fn the_store_hands_the_chain_out_as_an_audit_sink() {
    let (_dir, store, _audit) = log().await;
    let sink: Arc<dyn harness_core::audit::AuditSink> = store.audit_sink().expect("sqlite has one");
    let other = harness_persist::InMemoryPersistence::new();
    sink.record(&entry("tenant/a", kinds::TOOLS_CALL, "op", 9))
        .await
        .unwrap();
    sink.record(&entry("tenant/a", kinds::TOOLS_CALL, "op", 10))
        .await
        .unwrap();
    // Read back through a second handle over the same database.
    let status = store
        .audit_log()
        .verify_chain(&scope("tenant/a"))
        .await
        .unwrap();
    assert_eq!(status.rows, 2);
    assert!(status.ok);
    assert!(
        other.audit_sink().is_none(),
        "the memory backend keeps no chain"
    );
}

/// Drop the append-only triggers, i.e. take the position of someone holding the
/// file without this crate.
async fn bypass_append_only(pool: &sqlx::SqlitePool) {
    sqlx::query("DROP TRIGGER IF EXISTS audit_no_update")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DROP TRIGGER IF EXISTS audit_no_delete")
        .execute(pool)
        .await
        .unwrap();
}
