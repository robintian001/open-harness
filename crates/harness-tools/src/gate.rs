//! §33's default [`GateRunner`]: run the configured argv through the §5.2 sandbox.
//!
//! The runner exists so a gate command is *the same command CI runs* — §33's "门禁 =
//! CI 微化". That only holds if the gate does not invent an execution path, so this
//! module builds a [`SandboxSpec`] and hands it to the wired [`Sandbox`] backend, exactly
//! as the `bash` tool does: same boundary, same output cap, same timeout enforcement, no
//! host shell. `[gate].per_level_commands` carries argv (`cargo fmt --all --check`,
//! `cargo test --workspace`), never a shell string, so there is nothing to interpolate.
//!
//! Two readings worth stating, because both are places a lazy implementation would lie:
//!
//!   * a **timeout is a red gate**, not a harness error. §17.3's `verdict` has three
//!     values and §33's rule is that a non-green level blocks its dependents; reporting
//!     "could not tell" would let a hanging test suite clear a bar.
//!   * a **failure carries what the tool said**. [`parse_failures`] pulls the lines a
//!     human would point at out of the combined output (`test … FAILED`,
//!     `error[E0308]: …`, `Diff in …`) so `gate/result@1`'s `failures` names the problem
//!     instead of repeating an exit code. When nothing matches, the tail of the output
//!     is kept — bounded, so a runaway build cannot balloon the event log.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use harness_core::gate::{
    GateError, GateKind, GateOutcome, GateRunner, TestFailure, VerificationRun,
};
use harness_sandbox::{Sandbox, SandboxError, SandboxOutput, SandboxSpec};

/// How much of a command's output one failure may carry. The cap is what keeps a
/// `cargo test` that dumps 2 MB of diff from becoming 2 MB of event log (§12's pruning
/// argument applies to the gate's own rows too).
pub const FAILURE_OUTPUT_TAIL: usize = 2_000;

/// The most failures recorded for one run; past that the count is what matters.
pub const MAX_FAILURES: usize = 20;

/// Runs `[gate]`'s argv through a [`Sandbox`] inside the session's workspace.
pub struct ShellGateRunner {
    sandbox: Arc<dyn Sandbox>,
    workspace: PathBuf,
    max_output_bytes: usize,
}

impl ShellGateRunner {
    pub fn new(sandbox: Arc<dyn Sandbox>, workspace: impl Into<PathBuf>) -> Self {
        Self {
            sandbox,
            workspace: workspace.into(),
            max_output_bytes: 256 * 1024,
        }
    }

    /// Override the per-stream output cap the command runs under.
    pub fn with_output_cap(mut self, n: usize) -> Self {
        self.max_output_bytes = n;
        self
    }

    /// The backend's name, for the trace span (§18) — a gate result is only as
    /// trustworthy as the boundary it ran inside.
    pub fn backend(&self) -> &'static str {
        self.sandbox.name()
    }

    /// The workspace the level's commands execute in.
    pub fn workspace(&self) -> &PathBuf {
        &self.workspace
    }

    /// Turn a run into a sandbox request. Split out so the policy is testable without a
    /// backend, the same way `BashTool::spec_for` is.
    fn spec_for(&self, run: &VerificationRun) -> Result<SandboxSpec, GateError> {
        if run.command.argv.is_empty() {
            // The recorder only opens a run for a planned command, so this means a
            // caller built the run by hand: say so rather than spawning nothing.
            return Err(GateError::Unavailable(format!(
                "gate run {} ({}) has no command to execute",
                run.id, run.level
            )));
        }
        let cwd = run
            .command
            .cwd
            .clone()
            .unwrap_or_else(|| self.workspace.clone());
        if !cwd.is_dir() {
            return Err(GateError::Spawn(format!(
                "working directory does not exist: {}",
                cwd.display()
            )));
        }
        Ok(SandboxSpec::new(run.command.argv.clone())
            .cwd(cwd)
            .timeout(Duration::from_secs(run.command.timeout_secs.max(1)))
            .max_output_bytes(self.max_output_bytes))
    }
}

#[async_trait]
impl GateRunner for ShellGateRunner {
    async fn run(&self, run: &VerificationRun) -> Result<GateOutcome, GateError> {
        let spec = self.spec_for(run)?;
        let budget = run.command.timeout_secs;
        let started = Instant::now();
        let out = self.sandbox.run(spec).await.map_err(|e| match e {
            // A backend that cannot run here is a wiring problem, so it stays an error:
            // the caller has no gate to record a verdict on.
            SandboxError::BackendUnavailable(m) => GateError::Unavailable(m),
            SandboxError::Spawn(m) | SandboxError::Io(m) => GateError::Spawn(m),
            other => GateError::Other(other.to_string()),
        })?;
        let elapsed = started.elapsed().as_millis().min(u128::from(u32::MAX)) as u32;

        if out.timed_out {
            // §33: a level that ran out of budget is red, and the message says so.
            return Ok(GateOutcome::failed(
                vec![TestFailure::new(
                    run.kind.as_str(),
                    format!("{} timed out after {budget}s", run.command.display()),
                )],
                out.exit_code,
                elapsed,
            ));
        }

        match out.exit_code {
            Some(0) => Ok(GateOutcome::passed(elapsed)),
            // `None` is a command killed by a signal: no exit status, nothing green.
            code => {
                let mut failures = parse_failures(run.kind, &out);
                if failures.is_empty() {
                    failures.push(TestFailure::new(
                        run.kind.as_str(),
                        match code {
                            Some(c) => format!("{} exited {c}", run.command.display()),
                            None => format!("{} was killed", run.command.display()),
                        },
                    ));
                }
                Ok(GateOutcome::failed(failures, code, elapsed))
            }
        }
    }
}

/// A runner for a host that has no sandbox wired (§5.2 refuses to run a gate bare, and
/// so does this): every level answers [`GateError::Unavailable`], which the session
/// records as a red run with the reason written down rather than as a pass.
pub struct MissingGateRunner;

#[async_trait]
impl GateRunner for MissingGateRunner {
    async fn run(&self, run: &VerificationRun) -> Result<GateOutcome, GateError> {
        Err(GateError::Unavailable(format!(
            "no sandbox backend is wired, so gate level {} cannot run {}",
            run.level,
            run.command.display()
        )))
    }
}

/// Pick the named failures out of a command's output.
///
/// Three shapes are worth a row of their own, because they are what CI points at:
/// `cargo test`'s per-test line, its `failures:` list, and `clippy`/`rustc`'s
/// `error[E…]: …` diagnostics; `cargo fmt --check`'s `Diff in …` header stands in for
/// the format kind. Everything else is left out rather than guessed at — an empty
/// result is what makes [`ShellGateRunner::run`] fall back to the exit code.
pub fn parse_failures(kind: GateKind, out: &SandboxOutput) -> Vec<TestFailure> {
    let combined = out.combined();
    let mut failures: Vec<TestFailure> = Vec::new();
    let mut in_failure_list = false;
    for line in combined.lines() {
        let line = line.trim_end();
        if in_failure_list {
            // `cargo test` prints the names under a bare `failures:` header; those are
            // duplicates of the `… FAILED` lines already recorded, so skip them.
            if line.trim().is_empty() || line.starts_with("test result:") {
                in_failure_list = false;
            }
            continue;
        }
        if line == "failures:" {
            in_failure_list = true;
            continue;
        }
        let named = if let Some(rest) = line.strip_prefix("test ") {
            rest.split_once(" ... ").and_then(|(name, status)| {
                (status.trim_end() == "FAILED" || status.trim_end() == "panicked")
                    .then(|| name.to_string())
            })
        } else if let Some(rest) = line.strip_prefix("Diff in ") {
            rest.split(':').next().map(str::to_string)
        } else if line.starts_with("error") && line.contains(": ") {
            // `error[E0308]: …` and `error: this…` — the diagnostic's own label. Cargo's
            // closing tallies are not failures of their own, and naming them would
            // double-count the diagnostics already recorded above.
            let label = line.split(':').next().unwrap_or("error").trim().to_string();
            if is_summary(line) {
                continue;
            }
            Some(label)
        } else {
            None
        };
        let Some(name) = named else { continue };
        let message: String = line.chars().take(FAILURE_OUTPUT_TAIL).collect();
        if !failures.iter().any(|f| f.test == name) {
            failures.push(TestFailure::new(name, message));
            if failures.len() >= MAX_FAILURES {
                break;
            }
        }
    }
    if failures.is_empty() && out.truncated {
        // A capped stream that produced nothing nameable: say the output was cut, so a
        // reader knows the evidence is partial rather than absent.
        failures.push(TestFailure::new(
            kind.as_str(),
            "output truncated by the sandbox cap".to_string(),
        ));
    }
    failures
}

/// Cargo's end-of-run tallies: true about the run as a whole, not a failure to name.
fn is_summary(line: &str) -> bool {
    line.starts_with("error: aborting due to")
        || line.starts_with("error: could not compile")
        || line.starts_with("error: test failed")
}

/// The tail of a command's output, for a message that has nothing nameable in it.
pub fn tail(out: &SandboxOutput, budget: usize) -> String {
    let combined = out.combined();
    let chars: Vec<char> = combined.chars().collect();
    if chars.len() <= budget {
        return combined;
    }
    let start = chars.len() - budget;
    chars[start..].iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::gate::{CommandSpec, GateLevel, VerificationStatus};
    use harness_core::ids::{EventId, ScopeId, SessionId, TaskId};
    use std::collections::VecDeque;
    use std::sync::Mutex;

    /// Records the spec it was handed and answers from a queued output.
    struct FakeSandbox {
        answers: Mutex<VecDeque<SandboxOutput>>,
        seen: Mutex<Vec<SandboxSpec>>,
        error: Mutex<Option<SandboxError>>,
    }

    impl FakeSandbox {
        fn new(answers: Vec<SandboxOutput>) -> Arc<Self> {
            Arc::new(Self {
                answers: Mutex::new(answers.into()),
                seen: Mutex::new(Vec::new()),
                error: Mutex::new(None),
            })
        }

        fn failing(err: SandboxError) -> Arc<Self> {
            Arc::new(Self {
                answers: Mutex::new(Default::default()),
                seen: Mutex::new(Vec::new()),
                error: Mutex::new(Some(err)),
            })
        }

        fn specs(&self) -> Vec<SandboxSpec> {
            self.seen.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Sandbox for FakeSandbox {
        fn name(&self) -> &'static str {
            "fake"
        }

        async fn run(&self, spec: SandboxSpec) -> Result<SandboxOutput, SandboxError> {
            self.seen.lock().unwrap().push(spec.clone());
            if let Some(e) = self.error.lock().unwrap().take() {
                return Err(e);
            }
            let next = self
                .answers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            Ok(next.unwrap_or_default())
        }
    }

    fn run_with(argv: &[&str], cwd: Option<PathBuf>) -> VerificationRun {
        let mut command = CommandSpec::new(argv.to_vec(), 60);
        command.cwd = cwd;
        VerificationRun::open(
            SessionId::new(),
            ScopeId::default_local(),
            "main",
            TaskId::new(),
            EventId::new(),
            GateLevel::L1,
            GateKind::Unit,
            command,
        )
    }

    fn out(stdout: &str, code: Option<i32>) -> SandboxOutput {
        SandboxOutput {
            stdout: stdout.to_string(),
            stderr: String::new(),
            exit_code: code,
            timed_out: false,
            truncated: false,
        }
    }

    #[tokio::test]
    async fn the_runner_hands_the_sandbox_the_configured_argv_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let sandbox = FakeSandbox::new(vec![out("ok\n", Some(0))]);
        let runner = ShellGateRunner::new(sandbox.clone(), dir.path()).with_output_cap(4096);
        let run = run_with(&["cargo", "test", "--workspace"], None);

        let outcome = runner.run(&run).await.unwrap();
        assert!(outcome.failures.is_empty());
        let specs = sandbox.specs();
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].argv, vec!["cargo", "test", "--workspace"]);
        assert_eq!(specs[0].cwd, dir.path());
        assert_eq!(specs[0].timeout, Duration::from_secs(60));
        assert_eq!(specs[0].max_output_bytes, 4096);
        assert!(!specs[0].network, "a gate command gets no network (§5.2)");
        assert!(specs[0].writable_paths.is_empty());
        assert_eq!(runner.backend(), "fake");
    }

    #[tokio::test]
    async fn a_zero_exit_is_green_and_every_other_answer_is_red_with_a_reason() {
        let dir = tempfile::tempdir().unwrap();
        let sandbox = FakeSandbox::new(vec![
            out("", Some(0)),
            out("", Some(101)),
            out("", None),
            SandboxOutput {
                timed_out: true,
                ..Default::default()
            },
        ]);
        let runner = ShellGateRunner::new(sandbox.clone(), dir.path());

        assert!(runner
            .run(&run_with(&["true"], None))
            .await
            .unwrap()
            .failures
            .is_empty());

        let red = runner
            .run(&run_with(&["cargo", "test"], None))
            .await
            .unwrap();
        assert_eq!(red.exit_code, Some(101));
        assert_eq!(red.failures[0].test, "unit");
        assert!(red.failures[0].message.contains("exited 101"));

        let killed = runner.run(&run_with(&["false"], None)).await.unwrap();
        assert_eq!(killed.exit_code, None);
        assert!(killed.failures[0].message.contains("was killed"));

        // §33: a timeout blocks the task, it does not excuse it.
        let timeout = runner.run(&run_with(&["sleep", "9"], None)).await.unwrap();
        assert!(timeout.failures[0].message.contains("timed out after 60s"));
        assert_eq!(timeout.exit_code, None);
    }

    #[tokio::test]
    async fn a_backend_that_cannot_run_here_is_an_error_not_a_verdict() {
        let dir = tempfile::tempdir().unwrap();
        let runner = ShellGateRunner::new(
            FakeSandbox::failing(SandboxError::BackendUnavailable("no bwrap".into())),
            dir.path(),
        );
        let err = runner
            .run(&run_with(&["cargo", "test"], None))
            .await
            .unwrap_err();
        assert!(matches!(err, GateError::Unavailable(_)), "got {err:?}");

        let runner = ShellGateRunner::new(
            FakeSandbox::failing(SandboxError::Spawn("exec failed".into())),
            dir.path(),
        );
        assert!(matches!(
            runner
                .run(&run_with(&["cargo", "test"], None))
                .await
                .unwrap_err(),
            GateError::Spawn(_)
        ));

        // A missing working directory never reaches the backend at all.
        let runner = ShellGateRunner::new(FakeSandbox::new(vec![out("", Some(0))]), dir.path());
        let gone = dir.path().join("nowhere");
        let err = runner
            .run(&run_with(&["cargo", "test"], Some(gone.clone())))
            .await
            .unwrap_err();
        assert!(matches!(err, GateError::Spawn(_)), "got {err:?}");
        assert!(err.to_string().contains("working directory"));

        // And an argv-less run is refused rather than spawned as nothing.
        let mut empty = run_with(&[], None);
        empty.command.argv = Vec::new();
        assert!(matches!(
            runner.run(&empty).await.unwrap_err(),
            GateError::Unavailable(_)
        ));
    }

    #[tokio::test]
    async fn without_a_backend_the_gate_says_so_instead_of_running_bare() {
        let run = run_with(&["cargo", "clippy"], None);
        let err = MissingGateRunner.run(&run).await.unwrap_err().to_string();
        assert!(err.contains("no sandbox backend"), "got {err}");
        // The session turns that into a red row, so a task is never blocked by nothing.
        let mut closed = run.clone();
        closed.apply(
            &GateOutcome::failed(vec![TestFailure::new("runner", err)], None, 0),
            0,
        );
        assert_eq!(closed.status, VerificationStatus::Failed);
    }

    #[test]
    fn the_named_failures_come_out_of_the_ci_output() {
        let test_output = out(
            "running 3 tests\ntest alpha::one ... ok\ntest alpha::two ... FAILED\n\
             test beta::three ... ok

failures:

---- alpha::two stdout ----
boom

\
             failures:
    alpha::two

test result: FAILED. 2 passed; 1 failed
",
            Some(101),
        );
        let failures = parse_failures(GateKind::Unit, &test_output);
        assert_eq!(failures.len(), 1, "the failure list is not counted twice");
        assert_eq!(failures[0].test, "alpha::two");
        assert!(failures[0].message.contains("FAILED"));

        let lint = out(
            "error[E0308]: mismatched types\nerror: aborting due to 1 previous error\n",
            Some(1),
        );
        let failures = parse_failures(GateKind::Lint, &lint);
        assert_eq!(
            failures.len(),
            1,
            "cargo's tally is not a failure: {failures:?}"
        );
        assert_eq!(failures[0].test, "error[E0308]");

        let fmt = out(
            "Diff in src/main.rs at line 3:\n -    let x = 1;\n",
            Some(1),
        );
        let failures = parse_failures(GateKind::Lint, &fmt);
        assert_eq!(failures[0].test, "src/main.rs at line 3");

        // A silent, truncated stream says the evidence is partial rather than inventing a
        // test name.
        let quiet = SandboxOutput {
            truncated: true,
            ..out("", Some(2))
        };
        let failures = parse_failures(GateKind::Security, &quiet);
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].test, "security");
        assert!(failures[0].message.contains("truncated"));
    }

    #[test]
    fn the_tail_is_bounded_so_a_runaway_build_cannot_bloat_the_log() {
        let big = out(&"x".repeat(5_000), Some(1));
        assert_eq!(tail(&big, 100).len(), 100);
        assert!(tail(&big, 100).chars().all(|c| c == 'x'));
        assert_eq!(tail(&out("short\n", Some(1)), 100), "short\n");
    }
}
