//! §33 verification runs on the durable backend: the `verification_runs` table must say
//! what the `gate/result@1` events say, and it must keep saying it after a restart — which
//! is the only reason 1009 can be answered about a task whose upstream was gated by a
//! process that no longer exists.
//!
//! Four claims are checked here, then the §20 budgets:
//!
//!   * a written run reads back identical, argv and failures included, filed under its own
//!     branch and the session's scope (§27);
//!   * the table is **terminal-once** in SQL, not by convention: a late write cannot rewrite
//!     a verdict that was already reported;
//!   * rows do not leak across sessions or scopes;
//!   * and a cold session recovers the same verdicts from rows + log that the warm one
//!     made (`rebuild_gates`, §15.2's gate clause).

use std::sync::Arc;
use std::time::{Duration, Instant};

use harness_core::config::{GateCommand, GateConfig};
use harness_core::event::payload::{Content, EventPayload, GateVerdict, UserMessagePayload};
use harness_core::gate::{
    CommandSpec, GateKind, GateLevel, GateOutcome, GateStore, StubGateRunner, TestFailure,
    VerificationRun, VerificationStatus,
};
use harness_core::ids::{EventId, ScopeId, SessionId, TaskId, VerificationId};
use harness_core::persist::EventDraft;
use harness_core::session::Session;
use harness_persist::gate::SqliteGateStore;
use harness_persist::SqlitePersistence;

fn budget(release_ms: u64) -> Duration {
    // Same arrangement as `attribution_budgets`: the debug variant keeps the path covered
    // on every CI run, the release one is the number §20 promises.
    Duration::from_millis(if cfg!(debug_assertions) {
        release_ms * 20
    } else {
        release_ms
    })
}

async fn store() -> (tempfile::TempDir, Arc<SqlitePersistence>) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        SqlitePersistence::open(dir.path().join("sessions.db"))
            .await
            .unwrap(),
    );
    (dir, db)
}

fn run(session: SessionId, scope: &str, branch: &str, level: GateLevel) -> VerificationRun {
    let mut run = VerificationRun::open(
        session,
        ScopeId::new(scope),
        branch,
        TaskId::new(),
        EventId::new(),
        level,
        GateKind::Unit,
        CommandSpec::new(vec!["cargo".to_string(), "test".to_string()], 600),
    );
    run.apply(
        &GateOutcome::failed(
            vec![TestFailure::new("tests::late_write", "left == right")],
            Some(101),
            1_234,
        ),
        1_700_000_000_000,
    );
    run
}

#[tokio::test]
async fn a_written_run_reads_back_as_the_row_that_landed() {
    let (_dir, db) = store().await;
    let table = SqliteGateStore::from_pool(db.pool().clone());
    let session = SessionId::new();
    let written = run(session, "tenant/a", "main", GateLevel::L1);

    table.put_run(&written).await.unwrap();

    let read = table
        .get_run(session, written.id)
        .await
        .unwrap()
        .expect("the row is there");
    assert_eq!(read, written, "the table is a projection, not a summary");
    assert_eq!(
        read.command.argv,
        vec!["cargo".to_string(), "test".to_string()],
        "§33 stores the argv that ran, never a shell string"
    );
    assert_eq!(
        read.command.timeout_secs, 600,
        "the row keeps the budget the run was given, or a timeout reads as a hang"
    );
    assert_eq!(read.failures.len(), 1);
    assert_eq!(read.failures[0].message, "left == right");
    assert_eq!(read.exit_code, Some(101));
    assert_eq!(read.duration_ms, 1_234);
    assert_eq!(read.finished_at, Some(1_700_000_000_000));
    assert_eq!(read.branch, "main");

    // `latest` is the cross-restart read the adjudicator uses, so it has to agree with the
    // ledger's own notion of "newest" rather than with insertion luck.
    let newest = table
        .latest(session, written.task_id, GateLevel::L1)
        .await
        .unwrap()
        .expect("one run at L1");
    assert_eq!(newest.id, written.id);
    // A retry of the same bar mints a new id (§33's history is append-only).
    let mut later = written.clone();
    later.id = VerificationId::new();
    later.status = VerificationStatus::Passed;
    later.failures = Vec::new();
    table.put_run(&later).await.unwrap();
    let newest = table
        .latest(session, written.task_id, GateLevel::L1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        newest.id, later.id,
        "a second run of the same bar is a new row"
    );

    // `gate/list` is newest first (§24), and a filter the table does not hold is an empty
    // answer rather than somebody else's history.
    let listed = table
        .list_runs(session, Some(written.task_id), Some(GateLevel::L1), 10)
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].id, later.id);
    assert_eq!(listed[1].id, written.id);
    let all = table.list_runs(session, None, None, 10).await.unwrap();
    assert_eq!(all[0].id, later.id);
    assert_eq!(all.len(), 2);
    assert!(table
        .list_runs(session, Some(TaskId::new()), None, 10)
        .await
        .unwrap()
        .is_empty());
    assert!(table
        .list_runs(session, None, Some(GateLevel::L3), 10)
        .await
        .unwrap()
        .is_empty());
    // A limit smaller than the table still returns rows, never an empty answer.
    assert_eq!(
        table.list_runs(session, None, None, 1).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn a_late_write_cannot_rewrite_a_reported_verdict() {
    let (_dir, db) = store().await;
    let table = SqliteGateStore::from_pool(db.pool().clone());
    let session = SessionId::new();
    let closed = run(session, "tenant/a", "main", GateLevel::L2);
    table.put_run(&closed).await.unwrap();

    // Same id, different story: a retried `gate/run` must not be able to turn a red into a
    // green, because §33's history is append-only and a retry mints a new id.
    let mut rewritten = closed.clone();
    rewritten.status = VerificationStatus::Passed;
    rewritten.failures = Vec::new();
    rewritten.exit_code = Some(0);
    table.put_run(&rewritten).await.unwrap();
    let kept = table.get_run(session, closed.id).await.unwrap().unwrap();
    assert_eq!(kept.status, VerificationStatus::Failed);
    assert_eq!(kept.exit_code, Some(101));
    assert_eq!(kept.failures.len(), 1);

    // An open row *is* updatable — that is how a run closes itself.
    let mut open = run(session, "tenant/a", "main", GateLevel::L0);
    open.id = VerificationId::new();
    open.status = VerificationStatus::Pending;
    open.failures = Vec::new();
    table.put_run(&open).await.unwrap();
    let mut closed_open = run(session, "tenant/a", "main", GateLevel::L0);
    closed_open.id = open.id;
    closed_open.status = VerificationStatus::Skipped;
    table.put_run(&closed_open).await.unwrap();
    let landed = table.get_run(session, open.id).await.unwrap().unwrap();
    assert_eq!(landed.status, VerificationStatus::Skipped);
    assert_eq!(table.row_count(session).await.unwrap(), 2);
}

#[tokio::test]
async fn rows_do_not_leak_across_sessions_or_scopes() {
    let (_dir, db) = store().await;
    let table = SqliteGateStore::from_pool(db.pool().clone());
    let a = SessionId::new();
    let b = SessionId::new();
    let run_a = run(a, "tenant/a", "main", GateLevel::L1);
    let run_b = run(b, "tenant/b", "main", GateLevel::L1);
    table.put_run(&run_a).await.unwrap();
    table.put_run(&run_b).await.unwrap();

    // §27: the tenant rule is a predicate, so asking with the wrong session is a miss and
    // not a read of somebody else's history.
    assert!(table.get_run(b, run_a.id).await.unwrap().is_none());
    assert!(table.get_run(a, run_a.id).await.unwrap().is_some());
    assert_eq!(table.list_runs(a, None, None, 10).await.unwrap().len(), 1);
    assert_eq!(table.row_count(b).await.unwrap(), 1);

    let scope = ScopeId::new("tenant/a");
    let in_scope = table.runs_in_scope(a, &scope, 10).await.unwrap();
    assert_eq!(in_scope.len(), 1);
    assert!(table
        .runs_in_scope(a, &ScopeId::new("tenant/b"), 10)
        .await
        .unwrap()
        .is_empty());
}

/// Seed the one event a verification has to anchor on (§33: a run checks a change).
async fn seed(db: &Arc<SqlitePersistence>, id: SessionId, task: TaskId) -> Session {
    let s = Session::open(db.clone(), id, ScopeId::default_local())
        .await
        .unwrap();
    s.append_draft(
        EventPayload::UserMessage(UserMessagePayload {
            message_id: harness_core::ids::MessageId::new(),
            content: Content::text("change the code"),
            attachments: Vec::new(),
        }),
        &EventDraft {
            task_id: Some(task),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    s
}

fn cfg(levels: &[GateLevel]) -> GateConfig {
    GateConfig {
        levels: levels.to_vec(),
        per_level_commands: levels
            .iter()
            .copied()
            .map(|level| GateCommand::new(level, GateKind::Unit, &["cargo", "test"]))
            .collect(),
        ..GateConfig::default()
    }
}

#[tokio::test]
async fn a_cold_session_recovers_the_verdicts_the_warm_one_made() {
    let (_dir, db) = store().await;
    let session = SessionId::new();
    let task = TaskId::new();
    let s = seed(&db, session, task)
        .await
        .with_gate_config(cfg(&[GateLevel::L1]));
    let runner = StubGateRunner::failing(vec![TestFailure::new("tests::gate", "boom")]);
    let report = s
        .run_gate(task, GateLevel::L1, None, &runner)
        .await
        .unwrap();
    assert_eq!(report.verdict(), GateVerdict::Failed);
    let table = SqliteGateStore::from_pool(db.pool().clone());
    // One row per command run — plus §33's regression follow-up, which is durable too and
    // therefore makes the table longer than the report.
    let rows = table.list_runs(session, None, None, 10).await.unwrap();
    assert!(rows.len() >= report.runs.len());
    assert!(
        rows.iter()
            .any(|r| r.regression_of.is_some() && r.status == VerificationStatus::Pending),
        "a red run has to leave its follow-up behind for the next process"
    );
    for landed in &report.runs {
        let row = table.get_run(session, landed.id).await.unwrap().unwrap();
        assert_eq!(row.status, landed.status);
        assert_eq!(row.trace_event_id, landed.trace_event_id);
        assert_eq!(row.branch, landed.branch);
    }

    // A cold handle over the same file: nothing in memory, so only the table can answer.
    let cold = Session::open(db.clone(), session, ScopeId::default_local())
        .await
        .unwrap()
        .with_gate_config(cfg(&[GateLevel::L1]));
    assert_eq!(cold.rebuild_gates().await.unwrap(), rows.len());
    assert_eq!(
        cold.gates().status_of(task, GateLevel::L1),
        Some(VerificationStatus::Failed),
        "1009 has to be answerable after a restart, or the bar is decorative"
    );
    let history = cold
        .gate_history(Some(task), Some(GateLevel::L1), 5)
        .await
        .unwrap();
    assert_eq!(history.len(), rows.len());
    for run in &history {
        assert_eq!(
            run.verdict(),
            rows.iter()
                .find(|r| r.id == run.id)
                .and_then(|r| r.verdict()),
            "the recovered rows publish the same verdicts the events did"
        );
    }
}

/// §20 / §33 release budgets. `gate_l0_under_100ms` times the harness's share of an L0 run
/// — the seed append, the two writes per command (open then closed), the `gate/result@1`
/// events and the ledger bookkeeping. The command's own wall clock belongs to CI, which is
/// exactly why `[gate].per_level_commands` points at the same entry points; a gate that
/// costs 100 ms of harness time for a `cargo fmt --check` is the design's promise.
///
/// `gate_l1_startup_under_5s` covers the L1 budget's startup half only: reopening a session
/// that carries a full gate history must stay cheap (§15.2), since the run itself is the
/// workspace's build.
#[tokio::test]
async fn gate_l0_under_100ms() {
    let (_dir, db) = store().await;
    let session = SessionId::new();
    let task = TaskId::new();
    let s = seed(&db, session, task)
        .await
        .with_gate_config(cfg(&[GateLevel::L0]));
    let rounds = if cfg!(debug_assertions) { 3 } else { 100 };

    let started = Instant::now();
    for _ in 0..rounds {
        s.run_gate(task, GateLevel::L0, None, &StubGateRunner::passing())
            .await
            .unwrap();
    }
    let per_round = started.elapsed().div_f32(rounds as f32);

    let table = SqliteGateStore::from_pool(db.pool().clone());
    let rows = table.row_count(session).await.unwrap();
    eprintln!("gate l0: {per_round:?} per run, {rows} rows durable");
    assert!(
        rows >= rounds as u64,
        "every L0 round has to leave its row behind, or the budget measures nothing"
    );
    assert!(
        per_round < budget(100),
        "an L0 gate cost {per_round:?} of harness time (§20 budget: 100 ms)"
    );
}

#[tokio::test]
async fn gate_l1_startup_under_5s() {
    let (_dir, db) = store().await;
    let session = SessionId::new();
    let task = TaskId::new();
    let s = seed(&db, session, task)
        .await
        .with_gate_config(cfg(&[GateLevel::L1]));
    let runs = if cfg!(debug_assertions) { 50 } else { 2_000 };
    for _ in 0..runs {
        // A mix of verdicts: a rebuild that only ever sees green has not read the failures.
        let runner = StubGateRunner::failing(vec![TestFailure::new("tests::slow", "timeout")]);
        s.run_gate(task, GateLevel::L1, None, &runner)
            .await
            .unwrap();
    }
    let table = SqliteGateStore::from_pool(db.pool().clone());
    let rows = table.row_count(session).await.unwrap();

    let started = Instant::now();
    let cold = Session::open(db.clone(), session, ScopeId::default_local())
        .await
        .unwrap()
        .with_gate_config(cfg(&[GateLevel::L1]));
    let recovered = cold.rebuild_gates().await.unwrap();
    let elapsed = started.elapsed();

    eprintln!("gate l1 startup: {elapsed:?} to rebuild {recovered} runs ({rows} rows)");
    assert_eq!(recovered as u64, rows);
    assert_eq!(
        cold.gates().status_of(task, GateLevel::L1),
        Some(VerificationStatus::Failed),
        "the recovered ledger must still be able to block a dependent"
    );
    assert!(
        elapsed < budget(5_000),
        "reopening a session with {rows} gate rows took {elapsed:?} (§20 budget: 5 s)"
    );
}
