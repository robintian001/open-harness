//! §33 gate runner: L0–L3 verification, DAG-edge adjudication and the regression
//! feed-back loop.
//!
//! Three layers live here, split so the part that decides is testable without the
//! part that executes:
//!
//!   * [`VerificationRun`] / [`GateOutcome`] / [`GateRunner`] — what a run *is* and
//!     how it gets answered. The default implementation lives in `harness-tools`
//!     (`ShellGateRunner`, reusing the §5.2 sandbox rather than inventing an exec
//!     path); nothing in this module spawns a process, because `harness-core` does not
//!     depend on `harness-sandbox` and must not start to for this (§3's target layout
//!     vs. §36.2's actual one).
//!   * [`GateLedger`] — the adjudicator. It holds the runs and the `TaskDependency`
//!     edges and answers one question with one spelling of the 1009 message
//!     ([`GateLedger::require_can_start`]), which is why
//!     [`CoreError::TaskGateUnmet`] is never constructed anywhere else in the tree.
//!   * [`GateRecorder`] — the session-bound half: the ledger plus the durable
//!     [`GateStore`] mirror, written from the same place the `gate/result@1` event is
//!     appended, so the log stays the source of truth and the table stays rebuildable
//!     (§15.2, same arrangement as §32's change rows).
//!
//! "门禁 = CI 微化" (§33) is what the [`CommandSpec`] shape encodes: an argv, run in
//! the workspace with the sandbox's timeout, with no shell interpolation — the same
//! entry `.github/workflows/ci.yml` invokes, not a harness-specific paraphrase of it.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::future::join_all;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::config::{GateCommand, GateConfig};
use crate::error::{CoreError, Result};
use crate::event::payload::{EventPayload, GateResultPayload, GateVerdict};
use crate::event::SessionEvent;
use crate::ids::{EventId, ScopeId, SessionId, TaskId, VerificationId};
use crate::persist::now_ms;

/// §33 gate level, cheapest first: L0 syntax/format (ms) · L1 unit/types (s) ·
/// L2 integration/lint/security (min) · L3 human acceptance.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Serialize,
    Deserialize,
    JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum GateLevel {
    /// §33's cheapest level is where a session starts: nothing cheaper is worth gating.
    #[default]
    L0,
    L1,
    L2,
    L3,
}

impl GateLevel {
    pub const ALL: [GateLevel; 4] = [GateLevel::L0, GateLevel::L1, GateLevel::L2, GateLevel::L3];

    pub fn as_str(&self) -> &'static str {
        match self {
            GateLevel::L0 => "l0",
            GateLevel::L1 => "l1",
            GateLevel::L2 => "l2",
            GateLevel::L3 => "l3",
        }
    }

    /// Accepts every spelling a config, a CLI flag or a wire param can carry.
    pub fn parse(raw: &str) -> Option<GateLevel> {
        let s = raw.trim().to_lowercase();
        GateLevel::ALL.into_iter().find(|l| l.as_str() == s)
    }

    /// The next rung up, which is what a regression task re-verifies at (§33).
    pub fn next(&self) -> Option<GateLevel> {
        match self {
            GateLevel::L0 => Some(GateLevel::L1),
            GateLevel::L1 => Some(GateLevel::L2),
            GateLevel::L2 => Some(GateLevel::L3),
            GateLevel::L3 => None,
        }
    }
}

impl std::fmt::Display for GateLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for GateLevel {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        GateLevel::parse(s).ok_or_else(|| format!("unknown gate level: {s} (expected l0..l3)"))
    }
}

/// §33 `kind`: which family of verification a run belongs to. Carried by
/// `gate/result@1` so a panel can group L1's unit runs apart from an L1 security scan
/// without parsing the command.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    Serialize,
    Deserialize,
    JsonSchema,
    PartialOrd,
    Ord,
)]
#[serde(rename_all = "snake_case")]
pub enum GateKind {
    Syntax,
    /// The kind a caller that says "run L1" means: the project's own test command.
    #[default]
    Unit,
    Integration,
    Lint,
    Security,
    Manual,
}

impl GateKind {
    pub const ALL: [GateKind; 6] = [
        GateKind::Syntax,
        GateKind::Unit,
        GateKind::Integration,
        GateKind::Lint,
        GateKind::Security,
        GateKind::Manual,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            GateKind::Syntax => "syntax",
            GateKind::Unit => "unit",
            GateKind::Integration => "integration",
            GateKind::Lint => "lint",
            GateKind::Security => "security",
            GateKind::Manual => "manual",
        }
    }

    pub fn parse(raw: &str) -> Option<GateKind> {
        let s = raw.trim().to_lowercase();
        GateKind::ALL.into_iter().find(|k| k.as_str() == s)
    }
}

impl std::fmt::Display for GateKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for GateKind {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        GateKind::parse(s).ok_or_else(|| format!("unknown gate kind: {s}"))
    }
}

/// §33 `VerificationStatus`: where the run itself is, which is not the same question
/// as the §17.3 `verdict` (a run that never started has no verdict).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema, PartialOrd, Ord,
)]
#[serde(rename_all = "snake_case")]
pub enum VerificationStatus {
    Pending,
    Running,
    Passed,
    Failed,
    Skipped,
}

impl VerificationStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            VerificationStatus::Pending => "pending",
            VerificationStatus::Running => "running",
            VerificationStatus::Passed => "passed",
            VerificationStatus::Failed => "failed",
            VerificationStatus::Skipped => "skipped",
        }
    }

    pub fn parse(raw: &str) -> Option<VerificationStatus> {
        let s = raw.trim().to_lowercase();
        [
            VerificationStatus::Pending,
            VerificationStatus::Running,
            VerificationStatus::Passed,
            VerificationStatus::Failed,
            VerificationStatus::Skipped,
        ]
        .into_iter()
        .find(|v| v.as_str() == s)
    }

    /// The `verdict` this status publishes, or `None` while the run is still open —
    /// which is exactly when no `gate/result@1` may be written (§17.3 lists only
    /// passed / failed / skipped).
    pub fn verdict(self) -> Option<GateVerdict> {
        match self {
            VerificationStatus::Passed => Some(GateVerdict::Passed),
            VerificationStatus::Failed => Some(GateVerdict::Failed),
            VerificationStatus::Skipped => Some(GateVerdict::Skipped),
            VerificationStatus::Pending | VerificationStatus::Running => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        self.verdict().is_some()
    }
}

impl std::fmt::Display for VerificationStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// §33 `TestFailure { test, message }`, verbatim. A run that failed without naming a
/// test (a non-zero exit from `cargo fmt`, say) reports the command as the failing
/// test, so a consumer never has to guess whether an empty list means "passed" or
/// "nobody bothered".
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct TestFailure {
    pub test: String,
    pub message: String,
}

impl TestFailure {
    pub fn new(test: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            test: test.into(),
            message: message.into(),
        }
    }
}

/// §33 `CommandSpec`: the CI entry point, in argv form.
///
/// argv rather than a shell string, because "复用 CI 同一入口" only holds if the gate
/// runs the same program with the same arguments the workflow file does. Going through
/// a shell would also make `[sandbox]`'s command allowlist meaningless.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CommandSpec {
    /// `program` first, then its arguments.
    pub argv: Vec<String>,
    /// Working directory; `None` = the workspace the runner was built for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    /// Hard cap; a run that hits it is `failed` with a timeout failure (§33).
    pub timeout_secs: u64,
}

impl CommandSpec {
    /// One word per element, no shell metacharacter interpretation.
    pub fn new<I, S>(argv: I, timeout_secs: u64) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            argv: argv.into_iter().map(Into::into).collect(),
            cwd: None,
            timeout_secs,
        }
    }

    /// The `[gate]` entry for a level, with the section's timeout applied when the
    /// entry does not override it.
    pub fn from_command(cmd: &GateCommand, cfg: &GateConfig) -> Self {
        Self {
            argv: cmd.command.clone(),
            cwd: None,
            timeout_secs: cmd.timeout_secs.unwrap_or(cfg.timeout_secs),
        }
    }

    pub fn program(&self) -> Option<&str> {
        self.argv.first().map(String::as_str)
    }

    pub fn args(&self) -> &[String] {
        if self.argv.is_empty() {
            &[]
        } else {
            &self.argv[1..]
        }
    }

    pub fn is_empty(&self) -> bool {
        self.argv.is_empty()
    }

    /// What a panel and the audit row show: `cargo fmt --all --check`.
    pub fn display(&self) -> String {
        self.argv.join(" ")
    }
}

impl std::fmt::Display for CommandSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.display())
    }
}

/// One entry of `[gate].per_level_commands` as the planner resolves it: the kind it
/// verifies, the label the panel shows, and the argv with the section's timeout applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedRun {
    pub kind: GateKind,
    pub label: Option<String>,
    pub command: CommandSpec,
}

impl PlannedRun {
    /// What the run is called: the configured label, else the command itself.
    pub fn name(&self) -> String {
        self.label.clone().unwrap_or_else(|| self.command.display())
    }
}

/// §33 `TaskDependency`: a DAG edge that carries a gate bar. `task_id` may not enter
/// `running` until `requires` has a *passed* run at `gate`.
///
/// §33's sketch lists only `task_id` / `gate`, which cannot describe an edge on its
/// own — the upstream task is the other end, and §14's workflow graph is where it comes
/// from. Names stay as sketched for the two fields the sketch has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct TaskDependency {
    pub task_id: TaskId,
    pub requires: TaskId,
    pub gate: GateLevel,
}

impl TaskDependency {
    pub fn new(task_id: TaskId, requires: TaskId, gate: GateLevel) -> Self {
        Self {
            task_id,
            requires,
            gate,
        }
    }

    /// The §33 sentence in one line, for a panel or a log line.
    pub fn describe(&self) -> String {
        format!(
            "task {} needs task {} to pass gate {}",
            self.task_id, self.requires, self.gate
        )
    }
}

/// §33 `VerificationRun`.
///
/// Two fields depart from the sketch, both for the same reason — a run is a durable row
/// (§19 replay stability), not an in-process observation:
///   * `started_at` / `finished_at` are unix-ms, not `Instant`, which cannot be
///     serialised and means nothing to the next process to read the row;
///   * `session_id` / `scope` / `branch` join the row, since §27's tenant filter and
///     §34's branch filter are `WHERE` clauses rather than a caller's memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationRun {
    pub id: VerificationId,
    pub session_id: SessionId,
    pub scope: ScopeId,
    pub task_id: TaskId,
    /// The change this run verifies (§17.3): the newest `file/change@1` for the task,
    /// else the newest event of the session.
    pub trace_event_id: EventId,
    pub level: GateLevel,
    pub kind: GateKind,
    pub command: CommandSpec,
    pub status: VerificationStatus,
    pub failures: Vec<TestFailure>,
    /// A regression run points at the failure it exists to re-check (§33 闭环).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regression_of: Option<EventId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    pub duration_ms: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// §17.1's branch: a replay branch never inherits main's green lights.
    pub branch: String,
}

impl VerificationRun {
    /// A run that is about to be executed: `running`, no failures, clock started.
    ///
    /// Eight arguments because §33's `VerificationRun` row is eight fields, and a
    /// constructor that took a struct instead would just move the same list elsewhere.
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        session_id: SessionId,
        scope: ScopeId,
        branch: impl Into<String>,
        task_id: TaskId,
        trace_event_id: EventId,
        level: GateLevel,
        kind: GateKind,
        command: CommandSpec,
    ) -> Self {
        Self {
            id: VerificationId::new(),
            session_id,
            scope,
            task_id,
            trace_event_id,
            level,
            kind,
            command,
            status: VerificationStatus::Running,
            failures: Vec::new(),
            regression_of: None,
            started_at: Some(now_ms()),
            finished_at: None,
            duration_ms: 0,
            exit_code: None,
            branch: branch.into(),
        }
    }

    /// §33's `skipped` verdict with a real cause: the level is advertised but
    /// `[gate]` names no command for it (the stock config's L2/L3, for instance), so
    /// the gate answers "nothing was run" rather than inventing a pass.
    #[allow(clippy::too_many_arguments)]
    pub fn skipped(
        session_id: SessionId,
        scope: ScopeId,
        branch: impl Into<String>,
        task_id: TaskId,
        trace_event_id: EventId,
        level: GateLevel,
        kind: GateKind,
        reason: &str,
    ) -> Self {
        let at = now_ms();
        Self {
            id: VerificationId::new(),
            session_id,
            scope,
            task_id,
            trace_event_id,
            level,
            kind,
            command: CommandSpec::new(Vec::<String>::new(), 0),
            status: VerificationStatus::Skipped,
            failures: vec![TestFailure::new(format!("{level}/{kind}"), reason)],
            regression_of: None,
            started_at: Some(at),
            finished_at: Some(at),
            duration_ms: 0,
            exit_code: None,
            branch: branch.into(),
        }
    }

    /// A `pending` regression run (§33 回归喂回): recorded so the task has something to
    /// work on, not executed — and therefore never published as an event, since
    /// `gate/result@1` has no `pending` verdict.
    pub fn pending_regression(&self, command: CommandSpec) -> Self {
        Self {
            id: VerificationId::new(),
            session_id: self.session_id,
            scope: self.scope.clone(),
            task_id: self.task_id,
            trace_event_id: self.trace_event_id,
            level: self.level,
            kind: self.kind,
            command,
            status: VerificationStatus::Pending,
            failures: Vec::new(),
            regression_of: Some(self.trace_event_id),
            started_at: None,
            finished_at: None,
            duration_ms: 0,
            exit_code: None,
            branch: self.branch.clone(),
        }
    }

    /// Rebuild the row a landed `gate/result@1` states (§15.2's cold reader without a
    /// rows table — the log is the fact source, the table is its projection).
    ///
    /// Three fields are not in §17.3's payload, and each is recovered the same way:
    ///   * `trace_event_id` comes from the envelope's `parent_event_id`, because the
    ///     producer links a verification to the change it verifies (§17.1's parent rule).
    ///     A row without that link is **not** rebuilt: §33 makes the anchor required, and
    ///     inventing one would be worse than not answering.
    ///   * `command` / `exit_code` stay empty / unknown — the command lives on the run
    ///     row and the trace span, not in the folded log (§17.3's row lists neither).
    ///   * `started_at` is derived from the event's own `ts` minus the reported duration,
    ///     so a rebuilt run still shows a span, not a single instant.
    pub fn from_event(ev: &SessionEvent) -> Option<Self> {
        let EventPayload::GateResult(p) = &ev.payload else {
            return None;
        };
        let trace_event_id = ev.parent_event_id?;
        let status = match p.verdict {
            GateVerdict::Passed => VerificationStatus::Passed,
            GateVerdict::Failed => VerificationStatus::Failed,
            GateVerdict::Skipped => VerificationStatus::Skipped,
        };
        Some(Self {
            id: p.verification_id,
            session_id: ev.session_id,
            scope: ev.scope.clone(),
            task_id: p.task_id,
            trace_event_id,
            level: p.level,
            kind: p.kind,
            command: CommandSpec::new(Vec::<String>::new(), 0),
            status,
            failures: p.failures.clone(),
            regression_of: p.regression_of,
            started_at: Some(ev.ts.saturating_sub(i64::from(p.duration_ms))),
            finished_at: Some(ev.ts),
            duration_ms: p.duration_ms,
            exit_code: None,
            branch: ev.branch.as_str().to_string(),
        })
    }

    pub fn verdict(&self) -> Option<GateVerdict> {
        self.status.verdict()
    }

    pub fn is_terminal(&self) -> bool {
        self.status.is_terminal()
    }

    /// Close the run: the runner's verdict, its failures, the elapsed time.
    pub fn apply(&mut self, outcome: &GateOutcome, finished_at: i64) {
        self.status = match outcome.verdict {
            GateVerdict::Passed => VerificationStatus::Passed,
            GateVerdict::Failed => VerificationStatus::Failed,
            GateVerdict::Skipped => VerificationStatus::Skipped,
        };
        self.exit_code = outcome.exit_code;
        self.failures = outcome.failures.clone();
        self.finished_at = Some(finished_at);
        // The runner's own clock wins when it measured something: a sandbox that
        // reports a duration is a better witness than the caller's wall clock.
        self.duration_ms = if outcome.duration_ms > 0 {
            outcome.duration_ms
        } else {
            self.started_at
                .map(|s| (finished_at - s).max(0) as u32)
                .unwrap_or(0)
        };
    }

    /// The `gate/result@1` payload this run publishes (§17.3).
    pub fn to_payload(&self) -> GateResultPayload {
        GateResultPayload {
            verification_id: self.id,
            task_id: self.task_id,
            level: self.level,
            kind: self.kind,
            // A caller only ever asks for the payload of a closed run; an open one
            // reporting itself as skipped would be a lie, so it says passed-nothing
            // instead: the producers below call this after `apply` / `skipped`.
            verdict: self.verdict().unwrap_or(GateVerdict::Skipped),
            failures: self.failures.clone(),
            regression_of: self.regression_of,
            duration_ms: self.duration_ms,
        }
    }
}

/// What a [`GateRunner`] reports back for one run (§33).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateOutcome {
    pub verdict: GateVerdict,
    pub failures: Vec<TestFailure>,
    pub exit_code: Option<i32>,
    pub duration_ms: u32,
}

impl GateOutcome {
    pub fn passed(duration_ms: u32) -> Self {
        Self {
            verdict: GateVerdict::Passed,
            failures: Vec::new(),
            exit_code: Some(0),
            duration_ms,
        }
    }

    pub fn failed(failures: Vec<TestFailure>, exit_code: Option<i32>, duration_ms: u32) -> Self {
        Self {
            verdict: GateVerdict::Failed,
            failures,
            exit_code,
            duration_ms,
        }
    }

    pub fn skipped(reason: impl Into<String>, duration_ms: u32) -> Self {
        Self {
            verdict: GateVerdict::Skipped,
            failures: vec![TestFailure::new("gate", reason)],
            exit_code: None,
            duration_ms,
        }
    }
}

/// How a runner failed to answer, as distinct from a command that ran and failed
/// (§33: a gate that could not start is a harness fault, not a red light).
#[derive(Debug, Error)]
pub enum GateError {
    #[error("no gate runner wired: {0}")]
    Unavailable(String),
    #[error("gate command could not start: {0}")]
    Spawn(String),
    #[error("gate command timed out after {secs}s: {command}")]
    Timeout { secs: u64, command: String },
    #[error("gate runner error: {0}")]
    Other(String),
}

impl From<GateError> for CoreError {
    fn from(e: GateError) -> Self {
        CoreError::Gate(e.to_string())
    }
}

/// §33 `GateRunner`. The one place a gate reaches outside the harness; the default
/// implementation is `harness-tools`' `ShellGateRunner` over the §5.2 sandbox.
#[async_trait]
pub trait GateRunner: Send + Sync {
    async fn run(&self, run: &VerificationRun) -> std::result::Result<GateOutcome, GateError>;
}

/// The deterministic runner: answers from a scripted list and never touches the
/// machine. This is what §19's adjudication contract and §20's budgets run against —
/// a gate test that shelled out to `cargo` would measure the toolchain rather than the
/// adjudicator (§20 measures "L1 启动开销", explicitly not the test body).
#[derive(Debug, Clone, Default)]
pub struct StubGateRunner {
    scripted: Arc<Mutex<VecDeque<GateOutcome>>>,
    fallback: Arc<Mutex<Option<GateOutcome>>>,
    calls: Arc<Mutex<Vec<StubCall>>>,
}

/// What the stub remembers being asked: enough for a test to prove the gate ran the
/// configured argv rather than a paraphrase of it (§33).
pub type StubCall = (TaskId, GateLevel, GateKind, String);

impl StubGateRunner {
    /// Every run passes.
    pub fn passing() -> Self {
        Self::with_fallback(GateOutcome::passed(1))
    }

    /// Every run fails with `failures`.
    pub fn failing(failures: Vec<TestFailure>) -> Self {
        Self::with_fallback(GateOutcome::failed(failures, Some(1), 1))
    }

    pub fn with_fallback(outcome: GateOutcome) -> Self {
        Self {
            fallback: Arc::new(Mutex::new(Some(outcome))),
            ..Self::default()
        }
    }

    /// Answer `outcomes` in order, then fall back to passing.
    pub fn scripted(outcomes: Vec<GateOutcome>) -> Self {
        Self {
            scripted: Arc::new(Mutex::new(outcomes.into())),
            fallback: Arc::new(Mutex::new(Some(GateOutcome::passed(1)))),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// `(task, level, kind, command)` per call, in call order — what a test asserts to
    /// prove the gate ran the CI entry rather than a paraphrase of it.
    pub fn calls(&self) -> Vec<StubCall> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn call_count(&self) -> usize {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    fn next_outcome(&self) -> GateOutcome {
        let scripted_next = self
            .scripted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front();
        if let Some(outcome) = scripted_next {
            return outcome;
        }
        self.fallback
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_else(|| GateOutcome::passed(0))
    }
}

#[async_trait]
impl GateRunner for StubGateRunner {
    async fn run(&self, run: &VerificationRun) -> std::result::Result<GateOutcome, GateError> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).push((
            run.task_id,
            run.level,
            run.kind,
            run.command.display(),
        ));
        Ok(self.next_outcome())
    }
}

/// The durable `verification_runs` table (§33, implemented in `harness-persist`).
///
/// Rows are keyed by session and carry their own scope, so §27's tenant rule is a
/// `WHERE` clause rather than a convention, exactly as in §32's change table.
#[async_trait]
pub trait GateStore: Send + Sync {
    /// Write one run. Idempotent on `id`, and **terminal-once**: a row that already
    /// reports a verdict keeps it, so re-running an old `verification_id` cannot
    /// rewrite history — a second attempt mints a new id instead.
    async fn put_run(&self, run: &VerificationRun) -> Result<()>;

    async fn get_run(
        &self,
        session: SessionId,
        id: VerificationId,
    ) -> Result<Option<VerificationRun>>;

    /// Runs for a session, newest first, optionally filtered by task / level.
    async fn list_runs(
        &self,
        session: SessionId,
        task: Option<TaskId>,
        level: Option<GateLevel>,
        limit: u32,
    ) -> Result<Vec<VerificationRun>>;

    /// The newest run of `task` at `level` — the row the adjudicator reads across a
    /// restart, which is why it is a trait method rather than a `list_runs` filter.
    async fn latest(
        &self,
        session: SessionId,
        task: TaskId,
        level: GateLevel,
    ) -> Result<Option<VerificationRun>>;
}

/// The reference store on a vector, mirroring
/// [`InMemoryAttributionStore`](crate::attribution::InMemoryAttributionStore): same
/// idempotency and ordering contract, no disk.
#[derive(Debug, Default)]
pub struct InMemoryGateStore {
    rows: Mutex<Vec<VerificationRun>>,
}

impl InMemoryGateStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.guard().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, Vec<VerificationRun>> {
        self.rows.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[async_trait]
impl GateStore for InMemoryGateStore {
    async fn put_run(&self, run: &VerificationRun) -> Result<()> {
        let mut rows = self.guard();
        // Terminal-once: an open run may be replaced by its own closing write, a
        // closed one may not be touched.
        if let Some(existing) = rows.iter_mut().find(|r| r.id == run.id) {
            if existing.is_terminal() {
                return Ok(());
            }
            *existing = run.clone();
            return Ok(());
        }
        rows.push(run.clone());
        Ok(())
    }

    async fn get_run(
        &self,
        session: SessionId,
        id: VerificationId,
    ) -> Result<Option<VerificationRun>> {
        Ok(self
            .guard()
            .iter()
            .find(|r| r.id == id && r.session_id == session)
            .cloned())
    }

    async fn list_runs(
        &self,
        session: SessionId,
        task: Option<TaskId>,
        level: Option<GateLevel>,
        limit: u32,
    ) -> Result<Vec<VerificationRun>> {
        Ok(self
            .guard()
            .iter()
            .rev()
            .filter(|r| r.session_id == session)
            .filter(|r| task.is_none_or(|t| r.task_id == t))
            .filter(|r| level.is_none_or(|l| r.level == l))
            .take(limit.max(1) as usize)
            .cloned()
            .collect())
    }

    async fn latest(
        &self,
        session: SessionId,
        task: TaskId,
        level: GateLevel,
    ) -> Result<Option<VerificationRun>> {
        Ok(self
            .guard()
            .iter()
            .rev()
            .find(|r| r.session_id == session && r.task_id == task && r.level == level)
            .cloned())
    }
}

/// §33 依赖裁决: the runs and edges one session knows about, and the only place 1009 is
/// worded.
///
/// Pure and synchronous on purpose: the adjudication must be testable without a runner,
/// a store or a clock, and §19's contract is about the decision rather than the command.
#[derive(Debug, Clone)]
pub struct GateLedger {
    cfg: GateConfig,
    edges: Vec<TaskDependency>,
    runs: Vec<VerificationRun>,
}

impl Default for GateLedger {
    fn default() -> Self {
        Self::new(GateConfig::default())
    }
}

impl GateLedger {
    pub fn new(cfg: GateConfig) -> Self {
        Self {
            cfg,
            edges: Vec::new(),
            runs: Vec::new(),
        }
    }

    pub fn config(&self) -> &GateConfig {
        &self.cfg
    }

    /// Attach a gate bar to a DAG edge. Idempotent: the same edge twice is one bar.
    pub fn depend(&mut self, dep: TaskDependency) -> bool {
        if self.edges.contains(&dep) {
            return false;
        }
        self.edges.push(dep);
        true
    }

    pub fn edges(&self) -> &[TaskDependency] {
        &self.edges
    }

    /// Every bar that must be cleared before `task` may start.
    pub fn blockers(&self, task: TaskId) -> Vec<TaskDependency> {
        self.edges
            .iter()
            .copied()
            .filter(|e| e.task_id == task)
            .collect()
    }

    /// Insert or replace a run, keeping first-seen order (the log's order, which is
    /// what a replay sees).
    pub fn record(&mut self, run: VerificationRun) {
        match self.runs.iter_mut().find(|r| r.id == run.id) {
            Some(existing) if existing.is_terminal() && !run.is_terminal() => {}
            Some(existing) => *existing = run,
            None => self.runs.push(run),
        }
    }

    pub fn runs(&self) -> &[VerificationRun] {
        &self.runs
    }

    pub fn runs_for(&self, task: TaskId) -> Vec<VerificationRun> {
        self.runs
            .iter()
            .filter(|r| r.task_id == task)
            .cloned()
            .collect()
    }

    pub fn get(&self, id: VerificationId) -> Option<&VerificationRun> {
        self.runs.iter().find(|r| r.id == id)
    }

    /// The newest row of `task` at `level`, open or closed — what a panel lists.
    pub fn latest_of(&self, task: TaskId, level: GateLevel) -> Option<&VerificationRun> {
        self.runs
            .iter()
            .rev()
            .find(|r| r.task_id == task && r.level == level)
    }

    /// The level's standing: the newest **closed** run of each kind at that level, rolled
    /// up — `Passed` only when every kind's verdict is green.
    ///
    /// Two rules hide in here. A `pending`/`running` row is not a verdict: §33's loop
    /// opens a follow-up for a red run, and letting that row stand for the level would
    /// make a restarted session report "pending" where the recorded verdict is "failed".
    /// And a level is not one command: `[gate].per_level_commands` can put `cargo test`
    /// and `cargo clippy` at L1 together, so "the newest run" alone would let a green
    /// clippy erase a red test — the roll-up is the worst verdict any kind holds, the
    /// same reading [`GateReport::verdict`] gives one call.
    pub fn status_of(&self, task: TaskId, level: GateLevel) -> Option<VerificationStatus> {
        let mut newest: HashMap<GateKind, VerificationStatus> = HashMap::new();
        for run in self
            .runs
            .iter()
            .filter(|r| r.task_id == task && r.level == level && r.is_terminal())
        {
            // Later wins: the ledger keeps first-seen (log) order.
            newest.insert(run.kind, run.status);
        }
        if newest.is_empty() {
            return None;
        }
        if newest.values().any(|s| *s == VerificationStatus::Failed) {
            return Some(VerificationStatus::Failed);
        }
        if newest.values().any(|s| *s == VerificationStatus::Skipped) {
            return Some(VerificationStatus::Skipped);
        }
        Some(VerificationStatus::Passed)
    }

    pub fn passed(&self, task: TaskId, level: GateLevel) -> bool {
        self.status_of(task, level) == Some(VerificationStatus::Passed)
    }

    /// The first bar `task` has not cleared.
    ///
    /// §33's rule is the *corresponding* level: a passed L2 does not stand in for a
    /// required L1, because the two run different commands (`[gate]`'s
    /// per-level lists are a ladder only in cost, not in coverage). A `skipped` run is
    /// not a pass either — the level was advertised with nothing to run.
    pub fn unmet(&self, task: TaskId) -> Option<TaskDependency> {
        if !self.cfg.dependency_enforcement {
            return None;
        }
        self.blockers(task)
            .into_iter()
            .find(|e| !self.passed(e.requires, e.gate))
    }

    /// §33 / §24.2 **1009**: refuse a start whose upstream bar is not green. This is the
    /// only place [`CoreError::TaskGateUnmet`] is constructed in the tree, and it builds
    /// its message from [`GateLedger::block_reason`] — so the core path, the orchestration
    /// path, the RPC read and a task panel cannot drift into different sentences.
    ///
    /// With `[gate].dependency_enforcement = false` the bars are recorded but not
    /// enforced (§33's "仅记录不拦截"), and the answer is always `Ok`.
    pub fn require_can_start(&self, task: TaskId) -> std::result::Result<(), CoreError> {
        match self.block_reason(task) {
            Some(reason) => Err(CoreError::TaskGateUnmet(reason)),
            None => Ok(()),
        }
    }

    /// The whole sentence 1009 carries for `task`, or `None` when nothing bars it. Read
    /// rather than thrown, this is what `gate/list` and `gate/run` report as `blocked`:
    /// §19's adjudication contract asks that a consumer be told *why* a task may not start
    /// before it tries to, and the only way that stays true is for both readers to call
    /// the same function.
    pub fn block_reason(&self, task: TaskId) -> Option<String> {
        self.blocker(task).map(|(_, reason)| reason)
    }

    /// The unmet bar *and* its sentence, decided in one pass: reporting them separately
    /// would let a caller show an edge that had already been cleared a moment later.
    pub fn blocker(&self, task: TaskId) -> Option<(TaskDependency, String)> {
        let bar = self.unmet(task)?;
        Some((bar, format!("{task} is blocked: {}", self.requirement(bar))))
    }

    /// Why a bar is not cleared, naming the level and what the upstream's newest run
    /// actually said — so a panel can show "L1 is running", "L1 failed" and "L1 never
    /// ran" as the three different problems they are.
    fn requirement(&self, bar: TaskDependency) -> String {
        let head = format!("task {} must pass gate {}", bar.requires, bar.gate);
        match (
            self.status_of(bar.requires, bar.gate),
            self.latest_of(bar.requires, bar.gate),
        ) {
            // Three different problems, named differently: a bar that has never been
            // attempted is not the same message as one that is red or still amber.
            (Some(status), _) => format!("{head}, its newest run is {status}"),
            (None, Some(run)) => {
                format!(
                    "{head}, its newest run is {status} and has not closed",
                    status = run.status
                )
            }
            (None, None) => format!("{head}, it has no run at that level"),
        }
    }

    /// The commands `[gate]` configures for `level` at `task`, filtered by `kinds` when
    /// the caller names any. Empty means "advertised but unconfigured", which the
    /// recorder turns into one `skipped` run rather than silence.
    pub fn plan(&self, level: GateLevel, kinds: Option<&[GateKind]>) -> Vec<PlannedRun> {
        if !self.cfg.enabled || !self.cfg.levels.contains(&level) {
            return Vec::new();
        }
        self.cfg
            .per_level_commands
            .iter()
            .filter(|c| c.level == level)
            .filter(|c| kinds.is_none_or(|ks| ks.contains(&c.kind)))
            .map(|c| PlannedRun {
                kind: c.kind,
                label: c.label.clone(),
                command: CommandSpec::from_command(c, &self.cfg),
            })
            .collect()
    }

    /// Is `level` one this deployment runs at all? `[gate].levels` is the advertised
    /// set; an unadvertised level is refused rather than silently skipped.
    pub fn advertises(&self, level: GateLevel) -> bool {
        self.cfg.enabled && self.cfg.levels.contains(&level)
    }
}

/// The session-bound half: a ledger plus the durable mirror, in the same arrangement as
/// §32's [`AttributionRecorder`](crate::attribution::AttributionRecorder) — the live
/// table answers without disk, the rows answer after a restart, and both are written
/// from the one place the event is appended.
pub struct GateRecorder {
    ledger: Mutex<GateLedger>,
    session: SessionId,
    scope: ScopeId,
    store: Option<Arc<dyn GateStore>>,
}

/// A store is a handle, not a value worth printing: the ledger and the binding are what
/// identifies a recorder in a diagnostic.
impl std::fmt::Debug for GateRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GateRecorder")
            .field("session", &self.session)
            .field("scope", &self.scope)
            .field("store", &self.store.as_ref().map(|_| "store"))
            .field("ledger", &self.guard())
            .finish()
    }
}

impl Default for GateRecorder {
    fn default() -> Self {
        Self::new(
            GateConfig::default(),
            SessionId::new(),
            ScopeId::default_local(),
        )
    }
}

impl GateRecorder {
    pub fn new(cfg: GateConfig, session: SessionId, scope: ScopeId) -> Self {
        Self {
            ledger: Mutex::new(GateLedger::new(cfg)),
            session,
            scope,
            store: None,
        }
    }

    /// A recorder whose rows also go to `store`. Without one the ledger is
    /// process-local and a restart rebuilds it from the log (§15.2).
    pub fn with_store(
        cfg: GateConfig,
        session: SessionId,
        scope: ScopeId,
        store: Arc<dyn GateStore>,
    ) -> Self {
        Self {
            store: Some(store),
            ..Self::new(cfg, session, scope)
        }
    }

    /// Swap the budgets while keeping what the ledger already decided, which is how
    /// `[gate]` reaches a session that opened on the defaults.
    pub fn with_config(&self, cfg: GateConfig) -> Self {
        let runs = self.guard().runs().to_vec();
        let edges = self.guard().edges().to_vec();
        let mut ledger = GateLedger::new(cfg);
        for edge in edges {
            ledger.depend(edge);
        }
        for run in runs {
            ledger.record(run);
        }
        Self {
            ledger: Mutex::new(ledger),
            session: self.session,
            scope: self.scope.clone(),
            store: self.store.clone(),
        }
    }

    pub fn store_handle(&self) -> Option<Arc<dyn GateStore>> {
        self.store.clone()
    }

    pub fn session(&self) -> SessionId {
        self.session
    }

    pub fn scope(&self) -> &ScopeId {
        &self.scope
    }

    pub fn is_enabled(&self) -> bool {
        self.guard().config().enabled
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, GateLedger> {
        self.ledger.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// §14.2 / §33: put a gate bar on a task's DAG edge.
    pub fn depend(&self, dep: TaskDependency) -> bool {
        self.guard_mut().depend(dep)
    }

    pub fn edges(&self) -> Vec<TaskDependency> {
        self.guard().edges().to_vec()
    }

    /// Every bar that must be cleared before `task` may start, in registration order — what
    /// a task panel shows next to a blocked row, and what the DAG owner re-attaches after a
    /// reopen (§33's edges are not rows).
    pub fn blockers(&self, task: TaskId) -> Vec<TaskDependency> {
        self.guard().blockers(task)
    }

    pub fn runs(&self) -> Vec<VerificationRun> {
        self.guard().runs().to_vec()
    }

    pub fn runs_for(&self, task: TaskId) -> Vec<VerificationRun> {
        self.guard().runs_for(task)
    }

    pub fn status_of(&self, task: TaskId, level: GateLevel) -> Option<VerificationStatus> {
        self.guard().status_of(task, level)
    }

    /// The newest row at a level, open ones included — what `gate/list` shows first.
    pub fn latest_of(&self, task: TaskId, level: GateLevel) -> Option<VerificationRun> {
        self.guard().latest_of(task, level).cloned()
    }

    pub fn passed(&self, task: TaskId, level: GateLevel) -> bool {
        self.guard().passed(task, level)
    }

    pub fn unmet(&self, task: TaskId) -> Option<TaskDependency> {
        self.guard().unmet(task)
    }

    /// 1009, worded once by [`GateLedger::require_can_start`].
    pub fn require_can_start(&self, task: TaskId) -> std::result::Result<(), CoreError> {
        self.guard().require_can_start(task)
    }

    /// The sentence a blocked start would be refused with, for a panel that has to say it
    /// before the caller asks (§33 / §19).
    pub fn block_reason(&self, task: TaskId) -> Option<String> {
        self.guard().block_reason(task)
    }

    /// The bar that bars the way, with 1009's sentence for it — the read side of
    /// [`GateLedger::require_can_start`], in one pass so the two cannot disagree.
    pub fn blocker(&self, task: TaskId) -> Option<(TaskDependency, String)> {
        self.guard().blocker(task)
    }

    pub fn plan(&self, level: GateLevel, kinds: Option<&[GateKind]>) -> Vec<PlannedRun> {
        self.guard().plan(level, kinds)
    }

    pub fn advertises(&self, level: GateLevel) -> bool {
        self.guard().advertises(level)
    }

    /// The run `id`, from the live ledger; `None` means the caller should ask the rows.
    pub fn get(&self, id: VerificationId) -> Option<VerificationRun> {
        self.guard().get(id).cloned()
    }

    /// **1009's second spelling** (§24.2 collapses `TASK_NOT_FOUND` and
    /// `TASK_GATE_UNMET`): nobody has ever run a verification under this id. Kept as
    /// one function for the same reason the 1009 message is.
    pub fn lookup_or_missing(&self, id: VerificationId) -> Result<VerificationRun> {
        Err(CoreError::TaskNotFound(format!(
            "no verification run {id} in session {}",
            self.session
        )))
    }

    /// Record an opening (`running`) write: ledger now, store now, no event — §17.3 has
    /// no verdict for a run that has not finished.
    pub fn record_open(&self, run: &VerificationRun) -> Result<()> {
        self.guard_mut().record(run.clone());
        Ok(())
    }

    /// Mirror an open run to the durable table. Split from [`GateRecorder::record_open`]
    /// because the store call must not happen under the ledger lock.
    pub async fn persist(&self, run: &VerificationRun) -> Result<()> {
        if let Some(store) = self.store.as_ref() {
            store.put_run(run).await?;
        }
        Ok(())
    }

    /// Record a finished run and mirror it, so the row and the event land together.
    pub async fn record_closed(&self, run: &VerificationRun) -> Result<()> {
        self.guard_mut().record(run.clone());
        self.persist(run).await
    }

    /// Load the rows back after a restart (§15.2), newest-first into oldest-first order
    /// so the ledger's first-seen order matches the log's.
    pub async fn hydrate(&self, rows: Vec<VerificationRun>) {
        let mut ledger = self.guard_mut();
        for run in rows.into_iter().rev() {
            // Live decisions win over rows: a run this process executed is the same
            // fact, and re-inserting it would only shuffle the order.
            if ledger.get(run.id).is_none() {
                ledger.record(run);
            }
        }
    }

    fn guard_mut(&self) -> std::sync::MutexGuard<'_, GateLedger> {
        self.ledger.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The config the adjudicator runs on, so a caller can read `[gate]` timeouts and
    /// `failure_generates_regression` without reaching into `HarnessConfig` again.
    pub fn config(&self) -> GateConfig {
        self.guard().config().clone()
    }

    /// §33 回归喂回: a red run opens the follow-up task's run row, `pending` and
    /// pointing back at the verified event. Returns `None` when
    /// `[gate].failure_generates_regression` is off, when the run is not red, or when a
    /// regression for this run already exists — the loop must be able to say "there is
    /// already a ticket for that" instead of stacking duplicates.
    ///
    /// The row is not persisted and no event is published: `gate/result@1` has no
    /// `pending` verdict (§17.3), and the pending run is a work item, not a result.
    pub fn record_regression(&self, failed: &VerificationRun) -> Option<VerificationRun> {
        if !self.config().failure_generates_regression
            || failed.status != VerificationStatus::Failed
        {
            return None;
        }
        {
            let ledger = self.guard();
            if ledger
                .runs_for(failed.task_id)
                .iter()
                .any(|r| r.regression_of == Some(failed.trace_event_id))
            {
                return None;
            }
        }
        let command = self
            .plan(failed.level, Some(std::slice::from_ref(&failed.kind)))
            .into_iter()
            .next()
            .map(|p| p.command)
            .unwrap_or_else(|| failed.command.clone());
        let regression = failed.pending_regression(command);
        self.guard_mut().record(regression.clone());
        Some(regression)
    }

    /// Rebuild the ledger from the landed log instead of from the rows table (§15.2's
    /// cold path: a session restored from JSONL has no `verification_runs`). Only
    /// `gate/result@1` events carry a run, and a run whose anchor is missing is
    /// dropped for the reason [`VerificationRun::from_event`] states.
    pub fn hydrate_from_log(&self, events: &[SessionEvent]) -> usize {
        let mut ledger = self.guard_mut();
        let mut loaded = 0usize;
        for ev in events {
            let Some(run) = VerificationRun::from_event(ev) else {
                continue;
            };
            if ledger.get(run.id).is_some() {
                continue;
            }
            ledger.record(run);
            loaded += 1;
        }
        loaded
    }
}

/// Execute a batch of open runs through `runner`, at most `[gate].parallelism` at a
/// time, and hand the outcomes back **in plan order**.
///
/// The ordering is the point: the caller appends one `gate/result@1` per outcome in the
/// order it gets, so a level with three commands writes the same three events in the
/// same seq order whether the runner finished them in parallel or not (§19's replay
/// stability). `parallelism = 0` is treated as 1 rather than as "unbounded".
///
/// A runner that cannot answer at all ([`GateError`]) is returned beside the run instead
/// of short-circuiting the batch: one broken command must not erase the verdicts the
/// other commands already produced.
pub async fn run_batch(
    runs: Vec<VerificationRun>,
    runner: &dyn GateRunner,
    parallelism: u32,
) -> Vec<(VerificationRun, std::result::Result<GateOutcome, GateError>)> {
    let width = parallelism.max(1) as usize;
    let mut out = Vec::with_capacity(runs.len());
    let mut queue: VecDeque<VerificationRun> = runs.into();
    while !queue.is_empty() {
        let chunk: Vec<VerificationRun> = queue.drain(..width.min(queue.len())).collect();
        let outcomes = join_all(chunk.into_iter().map(|run| async move {
            let o = runner.run(&run).await;
            (run, o)
        }))
        .await;
        out.extend(outcomes);
    }
    out
}

/// Everything one `gate/run` call produced: the runs it executed, the regression tasks
/// it opened (§33 闭环) and the summary a panel shows.
#[derive(Debug, Clone, Default)]
pub struct GateReport {
    pub runs: Vec<VerificationRun>,
    pub regressions: Vec<VerificationRun>,
}

impl GateReport {
    /// Did the whole call clear the bar? A skipped run is not a pass, and neither is a
    /// run that failed; the regressions are reported separately so the caller can tell
    /// "red now" from "red, and here is the follow-up work".
    pub fn passed(&self) -> bool {
        self.runs
            .iter()
            .all(|r| r.status == VerificationStatus::Passed)
    }

    pub fn verdict(&self) -> GateVerdict {
        if self
            .runs
            .iter()
            .any(|r| r.status == VerificationStatus::Failed)
        {
            GateVerdict::Failed
        } else if self
            .runs
            .iter()
            .any(|r| r.status == VerificationStatus::Skipped)
        {
            GateVerdict::Skipped
        } else {
            GateVerdict::Passed
        }
    }

    pub fn failures(&self) -> Vec<TestFailure> {
        self.runs
            .iter()
            .flat_map(|r| r.failures.iter().cloned())
            .collect()
    }

    pub fn total_duration_ms(&self) -> u64 {
        self.runs.iter().map(|r| u64::from(r.duration_ms)).sum()
    }
}

/// The per-level roll-up a panel reads: the newest run of each advertised level.
pub fn summary(runs: &[VerificationRun]) -> HashMap<GateLevel, VerificationStatus> {
    let mut out = HashMap::new();
    for run in runs {
        // Later wins: callers pass oldest-first rows (the recorder's order).
        out.insert(run.level, run.status);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids() -> (SessionId, ScopeId, TaskId, EventId) {
        (
            SessionId::new(),
            ScopeId::default_local(),
            TaskId::new(),
            EventId::new(),
        )
    }

    fn cmd(argv: &[&str]) -> CommandSpec {
        CommandSpec::new(argv.to_vec(), 30)
    }

    /// The binding [`run_at`]'s rows carry. The adjudicator does not care which session a
    /// run belongs to — a [`GateLedger`] is already per-session — but the *store* does,
    /// so helper runs have to agree on one id or a lookup by session finds nothing.
    fn shared() -> (SessionId, ScopeId) {
        static BINDING: std::sync::OnceLock<(SessionId, ScopeId)> = std::sync::OnceLock::new();
        BINDING
            .get_or_init(|| (SessionId::new(), ScopeId::default_local()))
            .clone()
    }

    fn run_at(task: TaskId, level: GateLevel, status: VerificationStatus) -> VerificationRun {
        let (session, scope) = shared();
        let trace = EventId::new();
        let mut r = VerificationRun::open(
            session,
            scope,
            "main",
            task,
            trace,
            level,
            GateKind::Unit,
            cmd(&["cargo", "test"]),
        );
        r.status = status;
        r
    }

    fn ledger_with(cfg: GateConfig) -> GateLedger {
        GateLedger::new(cfg)
    }

    #[test]
    fn levels_are_ordered_and_round_trip_their_wire_spelling() {
        assert!(GateLevel::L0 < GateLevel::L2);
        for level in GateLevel::ALL {
            assert_eq!(GateLevel::parse(level.as_str()), Some(level));
            assert_eq!(level.to_string(), level.as_str());
            assert_eq!(serde_json::to_value(level).unwrap(), level.as_str());
        }
        // The uppercase spelling a RustDebug-style caller may carry still parses.
        assert_eq!(GateLevel::parse("L3"), Some(GateLevel::L3));
        assert_eq!(GateLevel::L3.next(), None);
        assert!(GateLevel::parse("l4").is_none());
        assert!(GateLevel::parse("").is_none());
    }

    #[test]
    fn kinds_and_statuses_round_trip_and_only_closed_states_carry_a_verdict() {
        for kind in GateKind::ALL {
            assert_eq!(GateKind::parse(kind.as_str()), Some(kind));
            assert_eq!(serde_json::to_value(kind).unwrap(), kind.as_str());
        }
        assert_eq!(
            VerificationStatus::Pending.verdict(),
            None,
            "an open run must not publish a gate/result@1"
        );
        assert_eq!(VerificationStatus::Running.verdict(), None);
        assert_eq!(
            VerificationStatus::Skipped.verdict(),
            Some(GateVerdict::Skipped)
        );
        assert!(VerificationStatus::Passed.is_terminal());
        assert!(!VerificationStatus::Running.is_terminal());
    }

    #[test]
    fn a_gate_bar_blocks_until_the_upstream_level_is_green() {
        let cfg = GateConfig::default();
        let mut ledger = ledger_with(cfg);
        let upstream = TaskId::new();
        let downstream = TaskId::new();
        assert!(ledger.depend(TaskDependency::new(downstream, upstream, GateLevel::L1)));

        // Nothing has run yet: the bar is unmet and the start is refused with 1009.
        let blocked = ledger
            .require_can_start(downstream)
            .expect_err("an unverified upstream must block its dependents");
        match &blocked {
            CoreError::TaskGateUnmet(msg) => {
                // `CoreError`'s `Display` adds the "task gate unmet:" prefix, so the
                // payload names the two tasks and the bar and does not repeat itself.
                assert!(!msg.contains("task gate unmet"), "got: {msg}");
                assert!(
                    msg.contains(&format!("{downstream} is blocked")),
                    "got: {msg}"
                );
                assert!(msg.contains(&format!("task {upstream}")), "got: {msg}");
                assert!(msg.contains("l1"), "names the bar: {msg}");
                assert!(
                    msg.contains("it has no run at that level"),
                    "distinguishes \"never ran\" from \"ran and failed\": {msg}"
                );
            }
            other => panic!("expected TaskGateUnmet, got {other:?}"),
        }
        assert!(
            blocked.to_string().starts_with("task gate unmet: "),
            "got: {blocked}"
        );
        // A task with no edges is nobody's dependent.
        ledger
            .require_can_start(upstream)
            .expect("an unencumbered task may start");

        // A failed L1 is not a pass; only `passed` clears the bar.
        ledger.record(run_at(upstream, GateLevel::L1, VerificationStatus::Failed));
        let failed_msg = match &ledger.require_can_start(downstream).unwrap_err() {
            CoreError::TaskGateUnmet(m) => m.clone(),
            other => panic!("got {other:?}"),
        };
        assert!(
            failed_msg.contains("its newest run is failed"),
            "the message says what the upstream did: {failed_msg}"
        );
        ledger.record(run_at(upstream, GateLevel::L1, VerificationStatus::Passed));
        ledger
            .require_can_start(downstream)
            .expect("the upstream cleared its bar");
    }

    #[test]
    fn a_blocked_panel_and_a_1009_quote_the_same_sentence() {
        let mut ledger = ledger_with(GateConfig::default());
        let upstream = TaskId::new();
        let downstream = TaskId::new();
        ledger.depend(TaskDependency::new(downstream, upstream, GateLevel::L1));
        let thrown = match &ledger.require_can_start(downstream).unwrap_err() {
            CoreError::TaskGateUnmet(m) => m.clone(),
            other => panic!("got {other:?}"),
        };
        assert_eq!(
            ledger.block_reason(downstream),
            Some(thrown),
            "the read side may not paraphrase the error side (§19)"
        );
        ledger.record(run_at(upstream, GateLevel::L1, VerificationStatus::Passed));
        assert_eq!(
            ledger.block_reason(downstream),
            None,
            "a cleared bar has nothing to say"
        );
        // With enforcement off the bar is still listed but no sentence is issued (§33).
        let inert = GateLedger::new(GateConfig {
            dependency_enforcement: false,
            ..GateConfig::default()
        });
        assert_eq!(inert.block_reason(downstream), None);
    }

    #[test]
    fn a_higher_level_does_not_stand_in_for_a_required_lower_one() {
        let mut ledger = ledger_with(GateConfig::default());
        let upstream = TaskId::new();
        let downstream = TaskId::new();
        ledger.depend(TaskDependency::new(downstream, upstream, GateLevel::L1));
        ledger.record(run_at(upstream, GateLevel::L2, VerificationStatus::Passed));
        assert!(
            ledger.require_can_start(downstream).is_err(),
            "§33 says the corresponding level, and L2 runs different commands than L1"
        );
    }

    #[test]
    fn a_skipped_run_never_clears_a_bar() {
        let mut ledger = ledger_with(GateConfig::default());
        let upstream = TaskId::new();
        let downstream = TaskId::new();
        ledger.depend(TaskDependency::new(downstream, upstream, GateLevel::L2));
        ledger.record(run_at(upstream, GateLevel::L2, VerificationStatus::Skipped));
        assert!(ledger.require_can_start(downstream).is_err());
    }

    #[test]
    fn turning_enforcement_off_records_bars_without_intercepting() {
        let cfg = GateConfig {
            dependency_enforcement: false,
            ..GateConfig::default()
        };
        let mut ledger = ledger_with(cfg);
        let upstream = TaskId::new();
        let downstream = TaskId::new();
        ledger.depend(TaskDependency::new(downstream, upstream, GateLevel::L1));
        assert!(ledger.unmet(downstream).is_none());
        ledger
            .require_can_start(downstream)
            .expect("§33: with enforcement off, the bar is recorded only");
        // The edge is still there for the panel to show what *would* have blocked.
        assert_eq!(ledger.blockers(downstream).len(), 1);
    }

    #[test]
    fn the_same_edge_twice_is_one_bar_and_a_replayed_run_is_one_row() {
        let mut ledger = ledger_with(GateConfig::default());
        let edge = TaskDependency::new(TaskId::new(), TaskId::new(), GateLevel::L1);
        assert!(ledger.depend(edge));
        assert!(!ledger.depend(edge), "idempotent edge registration");
        assert_eq!(ledger.edges().len(), 1);

        let run = run_at(edge.requires, GateLevel::L1, VerificationStatus::Passed);
        let id = run.id;
        ledger.record(run.clone());
        // A terminal row is not rewritten by a late open write from a retry.
        let stale = run_at(edge.requires, GateLevel::L1, VerificationStatus::Running);
        let mut stale = stale;
        stale.id = id;
        ledger.record(stale);
        assert_eq!(ledger.runs().len(), 1);
        assert_eq!(
            ledger.get(id).unwrap().status,
            VerificationStatus::Passed,
            "terminal-once: a closed run keeps its verdict"
        );
    }

    #[test]
    fn the_plan_follows_the_configured_commands_and_the_kind_filter() {
        let cfg = GateConfig {
            per_level_commands: vec![
                GateCommand::new(GateLevel::L0, GateKind::Lint, &["cargo", "fmt"]),
                GateCommand::new(GateLevel::L1, GateKind::Unit, &["cargo", "test"]),
                GateCommand::new(GateLevel::L1, GateKind::Lint, &["cargo", "clippy"]),
            ],
            levels: vec![GateLevel::L0, GateLevel::L1],
            ..GateConfig::default()
        };
        let ledger = ledger_with(cfg.clone());
        let l1 = ledger.plan(GateLevel::L1, None);
        assert_eq!(l1.len(), 2, "both L1 entries run");
        assert_eq!(l1[0].command.display(), "cargo test");
        assert_eq!(l1[1].command.display(), "cargo clippy");
        assert_eq!(
            ledger
                .plan(GateLevel::L1, Some(&[GateKind::Lint]))
                .iter()
                .map(|c| c.command.display())
                .collect::<Vec<_>>(),
            vec!["cargo clippy".to_string()],
            "kinds narrow the plan"
        );
        assert!(
            ledger.plan(GateLevel::L3, None).is_empty(),
            "an unadvertised level plans nothing rather than pretending"
        );
        assert!(ledger.advertises(GateLevel::L1));
        assert!(!ledger.advertises(GateLevel::L3));

        let off = GateLedger::new(GateConfig {
            enabled: false,
            ..cfg
        });
        assert!(off.plan(GateLevel::L0, None).is_empty());
        assert!(!off.advertises(GateLevel::L0));
    }

    #[test]
    fn an_advertised_level_without_commands_is_one_honest_skip() {
        let cfg = GateConfig {
            levels: vec![GateLevel::L2],
            per_level_commands: Vec::new(),
            ..GateConfig::default()
        };
        let ledger = ledger_with(cfg);
        assert!(ledger.advertises(GateLevel::L2));
        assert!(ledger.plan(GateLevel::L2, None).is_empty());

        let (session, scope, task, trace) = ids();
        let skipped = VerificationRun::skipped(
            session,
            scope,
            "main",
            task,
            trace,
            GateLevel::L2,
            GateKind::Integration,
            "no command configured",
        );
        assert_eq!(skipped.status, VerificationStatus::Skipped);
        assert_eq!(
            skipped.verdict(),
            Some(GateVerdict::Skipped),
            "skipped is a published verdict (§17.3)"
        );
        assert_eq!(skipped.failures.len(), 1);
        assert!(skipped.command.is_empty());
    }

    #[tokio::test]
    async fn the_stub_runner_answers_in_order_and_keeps_the_commands_it_ran() {
        let (session, scope, task, trace) = ids();
        let runner = StubGateRunner::scripted(vec![
            GateOutcome::failed(vec![TestFailure::new("a_test", "assertion")], Some(101), 7),
            GateOutcome::passed(3),
        ]);
        let first = VerificationRun::open(
            session,
            scope.clone(),
            "main",
            task,
            trace,
            GateLevel::L0,
            GateKind::Lint,
            cmd(&["cargo", "fmt", "--all", "--check"]),
        );
        let outcome = runner.run(&first).await.unwrap();
        assert_eq!(outcome.verdict, GateVerdict::Failed);
        assert_eq!(outcome.exit_code, Some(101));

        let mut closed = first.clone();
        closed.apply(&outcome, now_ms());
        assert_eq!(closed.status, VerificationStatus::Failed);
        assert_eq!(closed.failures.len(), 1);
        assert_eq!(closed.duration_ms, 7, "the runner's own timing wins");

        let second = VerificationRun::open(
            session,
            scope,
            "main",
            task,
            trace,
            GateLevel::L1,
            GateKind::Unit,
            cmd(&["cargo", "test"]),
        );
        assert_eq!(
            runner.run(&second).await.unwrap().verdict,
            GateVerdict::Passed
        );
        // A third call falls back rather than running out of script.
        assert_eq!(
            runner.run(&second).await.unwrap().verdict,
            GateVerdict::Passed
        );
        assert_eq!(runner.call_count(), 3);
        assert_eq!(
            runner
                .calls()
                .iter()
                .map(|c| c.3.clone())
                .collect::<Vec<_>>(),
            vec![
                "cargo fmt --all --check".to_string(),
                "cargo test".to_string(),
                "cargo test".to_string(),
            ],
            "the gate runs the CI argv it was given, unchanged"
        );
    }

    #[tokio::test]
    async fn the_in_memory_store_is_idempotent_and_answers_the_adjudicator() {
        let (session, _scope) = shared();
        let task = TaskId::new();
        let other = TaskId::new();
        let store = InMemoryGateStore::new();
        let passed = run_at(task, GateLevel::L1, VerificationStatus::Passed);
        let pending = run_at(other, GateLevel::L0, VerificationStatus::Pending);
        store.put_run(&passed).await.unwrap();
        store.put_run(&pending).await.unwrap();
        // The open write of the same id lands; a terminal one does not get reopened.
        let mut reopen = passed.clone();
        reopen.status = VerificationStatus::Running;
        store.put_run(&reopen).await.unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(
            store
                .get_run(session, passed.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            VerificationStatus::Passed
        );
        assert_eq!(
            store
                .latest(session, task, GateLevel::L1)
                .await
                .unwrap()
                .unwrap()
                .id,
            passed.id
        );
        assert!(store
            .latest(session, task, GateLevel::L2)
            .await
            .unwrap()
            .is_none());
        let listed = store.list_runs(session, None, None, 10).await.unwrap();
        assert_eq!(listed.len(), 2, "newest first");
        assert_eq!(listed[0].id, pending.id);
        assert_eq!(
            store
                .list_runs(session, Some(task), None, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store
                .list_runs(session, None, Some(GateLevel::L1), 10)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store.list_runs(session, None, None, 1).await.unwrap().len(),
            1
        );
        let foreign = SessionId::new();
        assert!(store
            .list_runs(foreign, None, None, 10)
            .await
            .unwrap()
            .is_empty());
        assert!(store.get_run(foreign, passed.id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_recorder_rebuilds_its_bars_from_the_rows_after_a_restart() {
        let (session, scope, task, trace) = ids();
        let store = Arc::new(InMemoryGateStore::new());
        let recorder =
            GateRecorder::with_store(GateConfig::default(), session, scope.clone(), store.clone());
        let upstream = TaskId::new();
        recorder.depend(TaskDependency::new(task, upstream, GateLevel::L1));
        let mut run = VerificationRun::open(
            session,
            scope.clone(),
            "main",
            upstream,
            trace,
            GateLevel::L1,
            GateKind::Unit,
            cmd(&["cargo", "test"]),
        );
        recorder.record_open(&run).unwrap();
        recorder.persist(&run).await.unwrap();
        run.apply(&GateOutcome::passed(2), now_ms());
        recorder.record_closed(&run).await.unwrap();
        assert!(recorder.require_can_start(task).is_ok());
        assert_eq!(store.len(), 1);

        // A second process: nothing in its ledger, so the rows are the only witness — and
        // the *edges* are not rows. §33's graph belongs to whoever drives the DAG, so the
        // cold process re-registers the bar (via `gate/run`'s `requires` or the
        // orchestrator's own table) and the table then answers the verdict.
        let cold = GateRecorder::with_store(GateConfig::default(), session, scope, store.clone());
        cold.depend(TaskDependency::new(task, upstream, GateLevel::L1));
        assert!(
            cold.require_can_start(task).is_err(),
            "before the rows load the bar reads as never-run"
        );
        cold.hydrate(store.list_runs(session, None, None, 100).await.unwrap())
            .await;
        assert_eq!(cold.runs().len(), 1);
        assert!(cold.passed(upstream, GateLevel::L1));
        assert!(
            cold.require_can_start(task).is_ok(),
            "the rows alone are enough to clear a re-registered bar"
        );
        assert_eq!(
            cold.edges().len(),
            1,
            "edges come back with their owner, not out of the table"
        );
    }

    #[test]
    fn narrowing_the_config_keeps_the_history_and_loses_the_stale_verdict() {
        let (session, scope, task, trace) = ids();
        let recorder = GateRecorder::new(GateConfig::default(), session, scope.clone());
        let run = VerificationRun::open(
            session,
            scope,
            "main",
            task,
            trace,
            GateLevel::L0,
            GateKind::Lint,
            cmd(&["cargo", "fmt"]),
        );
        recorder.record_open(&run).unwrap();
        let replanned = recorder.with_config(GateConfig {
            levels: vec![GateLevel::L2],
            ..GateConfig::default()
        });
        assert_eq!(replanned.runs().len(), 1, "what already ran is still known");
        assert_eq!(replanned.plan(GateLevel::L0, None).len(), 0);
        assert!(!replanned.advertises(GateLevel::L0));
        assert!(replanned.advertises(GateLevel::L2));
    }

    #[test]
    fn a_missing_run_is_1009_worded_in_one_place() {
        let (session, scope, _, _) = ids();
        let recorder = GateRecorder::new(GateConfig::default(), session, scope);
        let err = recorder
            .lookup_or_missing(VerificationId::new())
            .expect_err("nobody ran this");
        match &err {
            CoreError::TaskNotFound(msg) => {
                assert!(msg.contains("no verification run"), "got: {msg}");
                assert!(msg.contains(&format!("session {session}")));
            }
            other => panic!("expected TaskNotFound, got {other:?}"),
        }
    }

    #[test]
    fn a_run_closes_its_row_and_publishes_the_documented_payload() {
        let (session, scope, task, trace) = ids();
        let mut run = VerificationRun::open(
            session,
            scope.clone(),
            "main",
            task,
            trace,
            GateLevel::L1,
            GateKind::Integration,
            cmd(&["cargo", "test", "--workspace"]),
        );
        assert!(run.started_at.is_some());
        assert!(run.finished_at.is_none());
        assert_eq!(run.verdict(), None);
        run.apply(
            &GateOutcome::failed(
                vec![TestFailure::new("e2e::gate", "exit 101")],
                Some(101),
                4212,
            ),
            run.started_at.unwrap() + 4212,
        );
        assert_eq!(run.status, VerificationStatus::Failed);
        assert_eq!(run.exit_code, Some(101));
        assert_eq!(run.duration_ms, 4212);
        assert!(run.finished_at.is_some());

        let payload = run.to_payload();
        assert_eq!(payload.verification_id, run.id);
        assert_eq!(payload.task_id, task);
        assert_eq!(payload.level, GateLevel::L1);
        assert_eq!(payload.kind, GateKind::Integration);
        assert_eq!(payload.verdict, GateVerdict::Failed);
        assert_eq!(payload.duration_ms, 4212);
        assert_eq!(payload.failures[0].test, "e2e::gate");
        assert!(payload.regression_of.is_none());
        assert_eq!(
            EventPayload::GateResult(payload.clone()).kind(),
            "gate/result@1",
            "one union arm, one kind string (§17.3)"
        );

        let regression = run.pending_regression(cmd(&["cargo", "test", "--workspace"]));
        assert_ne!(regression.id, run.id, "a regression is its own run");
        assert_eq!(regression.status, VerificationStatus::Pending);
        assert_eq!(regression.regression_of, Some(run.trace_event_id));
        assert!(
            regression.verdict().is_none(),
            "a pending regression has no verdict and so never becomes an event (§17.3)"
        );
    }

    #[test]
    fn a_report_sums_up_a_level_with_more_than_one_command() {
        let (session, scope, task, trace) = ids();
        let mut passed = run_at(task, GateLevel::L2, VerificationStatus::Passed);
        passed.session_id = session;
        passed.scope = scope.clone();
        passed.trace_event_id = trace;
        let mut failed = run_at(task, GateLevel::L2, VerificationStatus::Failed);
        failed.session_id = session;
        failed.scope = scope.clone();
        failed.trace_event_id = trace;
        failed.failures = vec![TestFailure::new("clippy", "warnings")];
        let report = GateReport {
            runs: vec![passed.clone(), failed.clone()],
            regressions: vec![failed.pending_regression(cmd(&["cargo", "clippy"]))],
        };
        assert!(!report.passed(), "one red command reddens the level");
        assert_eq!(report.verdict(), GateVerdict::Failed);
        assert_eq!(report.failures().len(), 1);
        assert_eq!(report.regressions[0].regression_of, Some(trace));

        let all_green = GateReport {
            runs: vec![passed],
            regressions: Vec::new(),
        };
        assert!(all_green.passed());
        assert_eq!(all_green.verdict(), GateVerdict::Passed);

        let skipped = GateReport {
            runs: vec![run_at(task, GateLevel::L3, VerificationStatus::Skipped)],
            regressions: Vec::new(),
        };
        assert!(
            !skipped.passed(),
            "a level nobody configured is not a green light"
        );
        assert_eq!(skipped.verdict(), GateVerdict::Skipped);
    }

    #[test]
    fn the_summary_reports_the_newest_run_per_level() {
        let (session, scope, task, trace) = ids();
        let mut older = run_at(task, GateLevel::L1, VerificationStatus::Failed);
        older.session_id = session;
        older.trace_event_id = trace;
        older.scope = scope.clone();
        let mut newer = run_at(task, GateLevel::L1, VerificationStatus::Passed);
        newer.session_id = session;
        newer.trace_event_id = trace;
        newer.scope = scope;
        let mut map = summary(&[older, newer]);
        assert_eq!(map.remove(&GateLevel::L1), Some(VerificationStatus::Passed));
        assert!(map.is_empty(), "one entry per level");
    }

    #[tokio::test]
    async fn a_batch_keeps_plan_order_whatever_order_the_runner_finishes_in() {
        let (session, scope, task, trace) = ids();
        let runs = ["cargo clippy", "cargo test"]
            .iter()
            .map(|argv| {
                VerificationRun::open(
                    session,
                    scope.clone(),
                    "main",
                    task,
                    trace,
                    GateLevel::L2,
                    GateKind::Lint,
                    cmd(std::slice::from_ref(argv)),
                )
            })
            .collect();
        // The first command answers *last*, so an implementation that returned in
        // completion order would publish `cargo test`'s event at the lower seq.
        let batch = run_batch(runs, &ReverseRunner, 4).await;
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].0.command.display(), "cargo clippy");
        assert_eq!(batch[1].0.command.display(), "cargo test");
        assert_eq!(batch[0].1.as_ref().unwrap().duration_ms, 21);
        assert_eq!(batch[1].1.as_ref().unwrap().duration_ms, 2);
        assert_eq!(
            batch[1].1.as_ref().unwrap().failures[0].test,
            "types",
            "an outcome travels with its own run, not with its neighbour's"
        );
        // `parallelism = 0` is "one at a time", not "none", and both still run.
        assert_eq!(
            run_batch(
                batch.iter().map(|(r, _)| r.clone()).collect(),
                &StubGateRunner::passing(),
                0,
            )
            .await
            .len(),
            2
        );
    }

    struct ReverseRunner;

    #[async_trait::async_trait]
    impl GateRunner for ReverseRunner {
        async fn run(&self, run: &VerificationRun) -> std::result::Result<GateOutcome, GateError> {
            if run.command.display() == "cargo clippy" {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                return Ok(GateOutcome::passed(21));
            }
            Ok(GateOutcome::failed(
                vec![TestFailure::new("types", "x")],
                Some(101),
                2,
            ))
        }
    }

    #[test]
    fn a_command_spec_carries_argv_without_shell_interpolation() {
        let spec = CommandSpec::new(
            vec![
                "cargo".to_string(),
                "clippy".to_string(),
                "--locked".to_string(),
            ],
            60,
        );
        assert_eq!(spec.program(), Some("cargo"));
        assert_eq!(spec.args(), &["clippy".to_string(), "--locked".to_string()]);
        assert_eq!(spec.display(), "cargo clippy --locked");
        assert_eq!(spec.timeout_secs, 60);
        assert!(!spec.is_empty());

        let empty = CommandSpec::new(Vec::<String>::new(), 0);
        assert!(empty.is_empty());
        assert_eq!(empty.program(), None);
        assert_eq!(empty.args(), &[] as &[String]);
        assert_eq!(empty.display(), "");

        // `[gate]`'s per-section timeout applies unless the entry overrides it.
        let cfg = GateConfig {
            timeout_secs: 90,
            ..GateConfig::default()
        };
        let inherited = GateCommand::new(GateLevel::L0, GateKind::Lint, &["cargo", "fmt"]);
        assert_eq!(CommandSpec::from_command(&inherited, &cfg).timeout_secs, 90);
        let overridden = GateCommand {
            timeout_secs: Some(5),
            ..inherited
        };
        assert_eq!(CommandSpec::from_command(&overridden, &cfg).timeout_secs, 5);
    }

    #[test]
    fn an_unblocked_task_and_a_missing_run_are_two_different_answers() {
        // §24.2 collapses both into 1009, so both paths have to produce *a* task error
        // rather than one of them inventing a not-found code of its own.
        let (session, scope, task, _) = ids();
        let recorder = GateRecorder::new(GateConfig::default(), session, scope);
        recorder
            .require_can_start(task)
            .expect("a task with no bars is not blocked");
        let unknown = recorder
            .lookup_or_missing(VerificationId::new())
            .unwrap_err();
        assert!(matches!(unknown, CoreError::TaskNotFound(_)));
    }

    #[test]
    fn a_landed_gate_event_rebuilds_its_run_and_an_anchorless_one_does_not() {
        use crate::event::payload::{TurnEndPayload, TurnStatus};
        use crate::event::EventBuilder;
        use crate::ids::TurnId;

        let (session, scope, task, trace) = ids();
        let vid = VerificationId::new();
        let payload = GateResultPayload {
            verification_id: vid,
            task_id: task,
            level: GateLevel::L1,
            kind: GateKind::Unit,
            verdict: GateVerdict::Failed,
            failures: vec![TestFailure::new("wire", "shape mismatch")],
            regression_of: None,
            duration_ms: 250,
        };
        let landed = EventBuilder::new(7, 1_700_000_000_000, session)
            .scope(scope.clone())
            .parent(trace)
            .task(task)
            .build(EventPayload::GateResult(payload.clone()));
        // The same result without §17.1's parent link cannot be rebuilt: inventing an
        // anchor would let a run claim credit for a change it never looked at.
        let orphan = EventBuilder::new(8, 1_700_000_000_001, session)
            .scope(scope.clone())
            .task(task)
            .build(EventPayload::GateResult(GateResultPayload {
                verification_id: VerificationId::new(),
                ..payload
            }));
        let not_a_gate = EventBuilder::new(9, 1_700_000_000_002, session)
            .parent(trace)
            .build(EventPayload::TurnEnd(TurnEndPayload {
                turn_id: TurnId::new(),
                status: TurnStatus::Completed,
                steps: 1,
                error: None,
            }));

        let run = VerificationRun::from_event(&landed).expect("an anchored run rebuilds");
        assert_eq!(run.trace_event_id, trace);
        assert_eq!(run.status, VerificationStatus::Failed);
        assert_eq!(run.scope, scope);
        assert_eq!(
            run.started_at,
            Some(1_700_000_000_000 - 250),
            "the span is derived, not invented"
        );
        assert_eq!(run.to_payload().verdict, GateVerdict::Failed);
        assert!(VerificationRun::from_event(&orphan).is_none());
        assert!(VerificationRun::from_event(&not_a_gate).is_none());

        let recorder = GateRecorder::new(GateConfig::default(), session, scope.clone());
        assert_eq!(recorder.hydrate_from_log(&[landed, orphan, not_a_gate]), 1);
        let replayed = recorder
            .runs_for(task)
            .into_iter()
            .find(|r| r.id == vid)
            .expect("the anchored run landed");
        assert_eq!(
            recorder.hydrate_from_log(&[gate_event(&replayed)]),
            0,
            "replaying the same verification does not duplicate the row"
        );
        assert_eq!(
            recorder.status_of(task, GateLevel::L1),
            Some(VerificationStatus::Failed)
        );
    }

    /// The log shape a `gate/result@1` lands in: the envelope carries the anchor (§17.1),
    /// the payload carries the verdict (§17.3).
    fn gate_event(run: &VerificationRun) -> SessionEvent {
        use crate::event::EventBuilder;

        EventBuilder::new(10, 1_700_000_000_003, run.session_id)
            .scope(run.scope.clone())
            .parent(run.trace_event_id)
            .task(run.task_id)
            .build(EventPayload::GateResult(run.to_payload()))
    }

    #[test]
    fn a_red_run_opens_exactly_one_regression_row_and_a_green_one_opens_none() {
        let (session, scope, task, trace) = ids();
        let recorder = GateRecorder::new(GateConfig::default(), session, scope.clone());
        let mut red = VerificationRun::open(
            session,
            scope.clone(),
            "main",
            task,
            trace,
            GateLevel::L1,
            GateKind::Unit,
            cmd(&["cargo", "test"]),
        );
        red.apply(
            &GateOutcome::failed(vec![TestFailure::new("t", "boom")], Some(101), 20),
            now_ms(),
        );
        let green = VerificationRun::skipped(
            session,
            scope,
            "main",
            task,
            trace,
            GateLevel::L2,
            GateKind::Integration,
            "no command configured",
        );

        let regression = recorder
            .record_regression(&red)
            .expect("§33's loop opens a follow-up");
        assert_eq!(regression.status, VerificationStatus::Pending);
        assert_eq!(regression.regression_of, Some(trace));
        assert_eq!(regression.task_id, task);
        assert_ne!(regression.id, red.id);
        assert!(
            recorder.record_regression(&green).is_none(),
            "only a red run feeds a regression back"
        );
        assert!(
            recorder.record_regression(&red).is_none(),
            "the second red does not stack a duplicate ticket"
        );
        assert!(recorder
            .runs_for(task)
            .iter()
            .any(|r| r.status == VerificationStatus::Pending));
        // A pending run is a work item, never an event: §17.3 has no such verdict.
        assert!(regression.verdict().is_none());
    }

    #[test]
    fn a_level_is_only_as_green_as_its_worst_kind() {
        let task = TaskId::new();
        let mut ledger = ledger_with(GateConfig::default());
        let mut unit = run_at(task, GateLevel::L1, VerificationStatus::Failed);
        unit.kind = GateKind::Unit;
        let mut lint = run_at(task, GateLevel::L1, VerificationStatus::Passed);
        lint.kind = GateKind::Lint;
        ledger.record(unit.clone());
        ledger.record(lint.clone());
        assert_eq!(
            ledger.status_of(task, GateLevel::L1),
            Some(VerificationStatus::Failed),
            "a green clippy cannot erase a red test — L1 runs both (§20)"
        );
        assert!(!ledger.passed(task, GateLevel::L1));

        // Re-running the red one clears the level; the later row of the same kind wins.
        let mut rerun = unit.clone();
        rerun.id = VerificationId::new();
        rerun.status = VerificationStatus::Passed;
        ledger.record(rerun);
        assert_eq!(
            ledger.status_of(task, GateLevel::L1),
            Some(VerificationStatus::Passed),
            "the newest verdict per kind is what the bar reads"
        );
        assert!(ledger.passed(task, GateLevel::L1));
        assert_eq!(
            ledger.runs().len(),
            3,
            "an attempt is a row, not an overwrite"
        );

        // A skipped kind is not a pass either, even next to a green one.
        let mut skipped = run_at(task, GateLevel::L2, VerificationStatus::Passed);
        skipped.kind = GateKind::Security;
        let mut unconfigured = run_at(task, GateLevel::L2, VerificationStatus::Skipped);
        unconfigured.kind = GateKind::Integration;
        ledger.record(skipped);
        ledger.record(unconfigured);
        assert_eq!(
            ledger.status_of(task, GateLevel::L2),
            Some(VerificationStatus::Skipped),
            "§33's third verdict is neither a green light nor a failure"
        );
        assert!(!ledger.passed(task, GateLevel::L2));
    }

    #[test]
    fn an_open_row_never_answers_for_the_verdict_it_sits_on() {
        let (session, scope, task, trace) = ids();
        let mut ledger = ledger_with(GateConfig::default());
        let red = run_at(task, GateLevel::L1, VerificationStatus::Failed);
        ledger.record(red.clone());
        // §33's loop opens the follow-up row for the same task and level.
        let follow = red.pending_regression(cmd(&["cargo", "test"]));
        ledger.record(follow.clone());

        assert_eq!(
            ledger.status_of(task, GateLevel::L1),
            Some(VerificationStatus::Failed),
            "a pending follow-up does not erase the verdict it re-checks"
        );
        assert_eq!(
            ledger.latest_of(task, GateLevel::L1).map(|r| r.status),
            Some(VerificationStatus::Pending),
            "and the panel still sees that the follow-up has not run"
        );
        assert!(!ledger.passed(task, GateLevel::L1));
        assert_eq!(ledger.runs().len(), 2, "two rows, one session");
        let _ = (session, scope, trace);

        // The other open state gets its own sentence: a bar whose upstream is still
        // running is not "never ran" and not "red".
        let mut live = ledger_with(GateConfig::default());
        let downstream = TaskId::new();
        let upstream = TaskId::new();
        live.depend(TaskDependency::new(downstream, upstream, GateLevel::L1));
        live.record(run_at(upstream, GateLevel::L1, VerificationStatus::Running));
        let msg = match live.require_can_start(downstream).unwrap_err() {
            CoreError::TaskGateUnmet(m) => m,
            other => panic!("got {other:?}"),
        };
        assert!(
            msg.contains("is running and has not closed"),
            "an amber bar reads as amber: {msg}"
        );
    }
}
