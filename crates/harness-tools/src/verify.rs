//! `verify.run` — let the agent run the project's *own* quality gates before it
//! declares work done (§8.3's "自我验证前置", built on §33's gate runner).
//!
//! The point of this tool is not to invent a verifier — it is to expose the
//! [`GateRunner`] that already exists (the same `cargo fmt` / `cargo check` /
//! `cargo test` argv CI runs, executed through the §5.2 sandbox) on the model's
//! tool surface, so the loop can *see and choose* to verify its edits instead of
//! guessing that they build. Everything the gate machinery already guarantees
//! holds here: a command runs behind the sandbox boundary, a timeout is red rather
//! than "unknown", and a failure carries the lines a human would point at.
//!
//! It ships on the **default surface** (§8.3 self-verification is a first-class
//! quality behaviour, not an experiment), but it is still `dangerous` +
//! `needs_sandbox`: the pipeline capability gate honours the (default-on) config
//! entry so an operator can turn it off by name, the §13 approval policy still
//! applies on hosts that wire it, and a host with no sandbox gets a clear refusal
//! rather than a bare execution (§5.2). A bare call runs the cheap L0 rung only.
//! The gate ladder and its commands come straight from the operator's `[gate]`
//! config, so what the agent verifies is exactly what CI checks.

use async_trait::async_trait;
use serde_json::{json, Value as JsonValue};

use harness_core::config::GateConfig;
use harness_core::event::payload::GateVerdict;
use harness_core::gate::{CommandSpec, GateLevel, GateOutcome, GateRunner, VerificationRun};
use harness_core::ids::{EventId, ScopeId, TaskId};

use crate::gate::ShellGateRunner;
use crate::registry::ToolName;
use crate::tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};

/// The rung a bare `verify.run` (no `level`) checks. Kept on the cheap L0 rung
/// (format) because the tool now ships on the default surface: a bare call must
/// not kick off a full type-check/build unless the caller asks for that rung.
const DEFAULT_LEVEL: GateLevel = GateLevel::L0;

/// How many named failures the tool hands back to the model. Past this the count is
/// what matters — a runaway build log must not balloon the conversation context
/// (§12's argument applies to tool results too).
const MAX_REPORTED_FAILURES: usize = 12;

/// Per failure line, the message is clipped so one huge diff cannot crowd out the
/// rest of the report.
const FAILURE_LINE_CHARS: usize = 300;

/// Runs `[gate]`'s configured commands for a requested level and reports a compact
/// verdict. Holds the operator's `[gate]` section so the ladder it advertises and
/// the argv it runs stay identical to the runner the orchestration layer uses.
pub struct VerifyTool {
    gate: GateConfig,
}

impl VerifyTool {
    pub fn new(gate: GateConfig) -> Self {
        Self { gate }
    }
}

#[async_trait]
impl Tool for VerifyTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("verify.run"),
            description: "Run the project's own quality gates — the same commands CI runs (format, type-check, tests) — and report PASS/FAIL. Call it after you change code and before you declare the work done, so you verify your edits actually build and pass rather than assume they do. 'level' picks the rung: l0=format, l1=types, l2=tests (default l0). A rung with no configured command reports SKIPPED instead of a false green.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "level": {
                        "type": "string",
                        "enum": ["l0", "l1", "l2", "l3"],
                        "description": "Which gate rung to run (default l0). l0=format check, l1=type-check, l2=tests; l3 is human acceptance and is never auto-run."
                    }
                },
                "additionalProperties": false
            }),
            // It executes build/test commands: the same boundary and approval posture
            // as `bash` (§5.2, §13). Never reaches the network.
            dangerous: true,
            needs_sandbox: true,
            network: false,
        }
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let level = match args.get("level").and_then(|v| v.as_str()) {
            Some(raw) => GateLevel::parse(raw).ok_or_else(|| {
                ToolError::InvalidArguments(format!("unknown gate level '{raw}' (expected l0..l3)"))
            })?,
            None => DEFAULT_LEVEL,
        };

        // Every "nothing was run" answer is text, not an error: the model must read
        // why the gate is inert (disabled / unadvertised / unconfigured / no sandbox)
        // and decide what to do, not see a tool failure it cannot interpret.
        if !self.gate.enabled {
            return Ok(ToolOutput::text(
                "verify.run: [gate] verification is disabled in configuration; nothing was run."
                    .to_string(),
                false,
            ));
        }
        if !self.gate.levels.contains(&level) {
            let advertised = self
                .gate
                .levels
                .iter()
                .map(|l| l.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Ok(ToolOutput::text(
                format!(
                    "verify.run: gate level '{}' is not advertised by this deployment (configured: {advertised}); nothing was run.",
                    level.as_str()
                ),
                false,
            ));
        }
        let commands: Vec<_> = self.gate.commands_for(level).cloned().collect();
        if commands.is_empty() {
            return Ok(ToolOutput::text(
                format!(
                    "verify.run: gate level '{}' is advertised but has no configured command; reported SKIPPED rather than a false pass.",
                    level.as_str()
                ),
                false,
            ));
        }
        let Some(sandbox) = ctx.sandbox else {
            return Ok(ToolOutput::text(
                "verify.run: no sandbox backend is wired, so the gate cannot run here (refusing to execute build commands bare, §5.2).".to_string(),
                false,
            ));
        };

        let runner = ShellGateRunner::new(sandbox.clone(), ctx.workspace_root);
        let mut lines: Vec<String> = Vec::new();
        let mut passed = 0usize;
        let mut failed = 0usize;
        let mut skipped = 0usize;
        for cmd in &commands {
            let command = CommandSpec::from_command(cmd, &self.gate);
            let label = cmd.label.clone().unwrap_or_else(|| command.display());
            let run = VerificationRun::open(
                ctx.session_id.unwrap_or_default(),
                ScopeId::default_local(),
                "main",
                TaskId::new(),
                EventId::new(),
                level,
                cmd.kind,
                command,
            );
            match runner.run(&run).await {
                Ok(outcome) => match &outcome.verdict {
                    GateVerdict::Passed => {
                        passed += 1;
                        lines.push(format!("{label}: PASS"));
                    }
                    GateVerdict::Skipped => {
                        skipped += 1;
                        lines.push(format!("{label}: SKIP ({})", first_failure(&outcome)));
                    }
                    GateVerdict::Failed => {
                        failed += 1;
                        lines.push(format!(
                            "{label}: FAIL{}",
                            outcome
                                .exit_code
                                .map(|c| format!(" (exit {c})"))
                                .unwrap_or_default()
                        ));
                        lines.extend(failure_lines(&outcome));
                    }
                },
                // A gate that could not start is a harness problem, but to the model
                // it still reads as "not green" — never silently a pass (§33).
                Err(e) => {
                    failed += 1;
                    lines.push(format!("{label}: ERROR — the gate could not run: {e}"));
                }
            }
        }

        let verdict = if failed > 0 {
            "FAILED"
        } else if passed > 0 {
            "PASSED"
        } else {
            "SKIPPED"
        };
        let summary = format!(
            "verify.run level {} => {verdict} ({passed} passed, {failed} failed, {skipped} skipped)",
            level.as_str()
        );
        let body = std::iter::once(summary)
            .chain(lines)
            .collect::<Vec<_>>()
            .join("\n");
        Ok(ToolOutput::text(body, false))
    }
}

/// The first recorded failure's message, or a bare marker when a skip carried none.
fn first_failure(outcome: &GateOutcome) -> String {
    outcome
        .failures
        .first()
        .map(|f| clip(&f.message))
        .unwrap_or_else(|| "no command configured".into())
}

/// The named failures a red gate produced, clipped and bounded so a huge build log
/// cannot flood the conversation window (§12).
fn failure_lines(outcome: &GateOutcome) -> Vec<String> {
    let mut out: Vec<String> = outcome
        .failures
        .iter()
        .take(MAX_REPORTED_FAILURES)
        .map(|f| format!("  - {}: {}", f.test, clip(&f.message)))
        .collect();
    if outcome.failures.len() > MAX_REPORTED_FAILURES {
        out.push(format!(
            "  ... (+{} more failures)",
            outcome.failures.len() - MAX_REPORTED_FAILURES
        ));
    }
    out
}

/// Trim a message to a bounded width for the tool result.
fn clip(s: &str) -> String {
    let flat = s.trim();
    if flat.chars().count() <= FAILURE_LINE_CHARS {
        flat.to_string()
    } else {
        let cut: String = flat.chars().take(FAILURE_LINE_CHARS).collect();
        format!("{cut}…")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool::ToolContext;
    use harness_core::config::GateCommand;
    use harness_core::gate::GateKind;
    use harness_core::ids::SessionId;
    use harness_sandbox::{Sandbox, SandboxError, SandboxOutput, SandboxSpec};
    use std::sync::{Arc, Mutex};

    /// A sandbox that answers from a queued output and records what it was handed.
    struct FakeSandbox {
        answers: Mutex<std::collections::VecDeque<SandboxOutput>>,
        seen: Mutex<Vec<SandboxSpec>>,
    }
    impl FakeSandbox {
        fn new(answers: Vec<SandboxOutput>) -> Arc<Self> {
            Arc::new(Self {
                answers: Mutex::new(answers.into()),
                seen: Mutex::new(Vec::new()),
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
            let next = self
                .answers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            Ok(next.unwrap_or_default())
        }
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

    fn gate_with(level: GateLevel, kind: GateKind, argv: &[&str]) -> GateConfig {
        GateConfig {
            enabled: true,
            levels: vec![level],
            per_level_commands: vec![GateCommand::new(level, kind, argv)],
            ..GateConfig::default()
        }
    }

    #[tokio::test]
    async fn a_green_gate_reports_passed_and_runs_the_configured_argv() {
        let dir = tempfile::tempdir().unwrap();
        let fake = FakeSandbox::new(vec![out("ok\n", Some(0))]);
        let sandbox: Arc<dyn Sandbox> = fake.clone();
        let tool = VerifyTool::new(gate_with(GateLevel::L1, GateKind::Unit, &["cargo", "test"]));
        let mut ctx = ToolContext::sandboxed(dir.path(), &sandbox);
        ctx.session_id = Some(SessionId::new());

        let res = tool
            .run(&ctx, json!({"level": "l1"}))
            .await
            .unwrap()
            .as_str()
            .to_string();
        assert!(res.contains("PASSED"), "got: {res}");
        assert!(res.contains("1 passed"));
        let specs = fake.specs();
        assert_eq!(specs[0].argv, vec!["cargo", "test"]);
        assert_eq!(
            specs[0].cwd.as_path(),
            dir.path(),
            "the gate runs in the session workspace"
        );
    }

    #[tokio::test]
    async fn a_red_gate_reports_failed_and_names_the_failure() {
        let dir = tempfile::tempdir().unwrap();
        let sandbox: Arc<dyn Sandbox> =
            FakeSandbox::new(vec![out("test alpha::boom ... FAILED\n", Some(101))]);
        // A bare call resolves to the default rung (L0), so advertise that rung.
        let tool = VerifyTool::new(gate_with(GateLevel::L0, GateKind::Lint, &["cargo", "test"]));
        let ctx = ToolContext::sandboxed(dir.path(), &sandbox);

        let res = tool
            .run(&ctx, json!({}))
            .await
            .unwrap()
            .as_str()
            .to_string();
        assert!(res.contains("FAILED"), "got: {res}");
        assert!(res.contains("alpha::boom"), "names the failing test: {res}");
    }

    #[tokio::test]
    async fn an_unadvertised_or_unconfigured_rung_is_reported_not_faked() {
        let dir = tempfile::tempdir().unwrap();
        let fake = FakeSandbox::new(vec![]);
        let sandbox: Arc<dyn Sandbox> = fake.clone();
        // Advertised L1, but the model asks for L2 (not in levels).
        let tool = VerifyTool::new(gate_with(GateLevel::L1, GateKind::Unit, &["cargo", "test"]));
        let ctx = ToolContext::sandboxed(dir.path(), &sandbox);
        let res = tool
            .run(&ctx, json!({"level": "l2"}))
            .await
            .unwrap()
            .as_str()
            .to_string();
        assert!(res.contains("not advertised"), "got: {res}");
        assert!(
            fake.specs().is_empty(),
            "nothing may run on an unadvertised rung"
        );
    }

    #[test]
    fn an_unknown_level_is_an_argument_error() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let sandbox: Arc<dyn Sandbox> = FakeSandbox::new(vec![]);
        let tool = VerifyTool::new(GateConfig::default());
        let ctx = ToolContext::sandboxed(dir.path(), &sandbox);
        let err = rt
            .block_on(tool.run(&ctx, json!({"level": "l9"})))
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)));
    }
}
