//! Tool execution pipeline (§23, all eight stages).
//!
//!   dispatch → validate → capability → [approval] → sandbox_prepare →
//!   execute → post_process → record
//!
//! `approval` is deliberately a reserved slot: §13 lands in M3, so the stage is
//! named and documented but never runs. Everything before `execute` refuses the
//! call without touching the tool; failures after it carry whatever the tool
//! produced, because a half-read file or a partial build log is still
//! information the model should see.
//!
//! `post_process` also owns the §32 attribution diff: the workspace states on both
//! sides of `execute` are compared there and handed up as [`ChangeHunk`]s, because
//! that is the last moment both versions of a file exist together. The pipeline
//! never writes an event — the loop appends `file/change@1` under the
//! `tool/result@1` these hunks travelled with.
//!
//! The pipeline is per call and cheap to unit test; the loop engine awaits it
//! once per `tool/call@1` and appends the record as `tool/result@1`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use harness_core::attribution::ChangeHunk;
use harness_core::config::{RetryConfig, SandboxConfig, ToolConfig};
use harness_core::event::payload::{
    ApprovalActor, ApprovalDecisionPayload, ApprovalRequestPayload, ApprovalVerdict, EventPayload,
};
use harness_core::event::EventBuilder;
use harness_core::event_bus::EventBus;
use harness_core::ids::{AgentId, SessionId, ToolCallId};
use harness_sandbox::{Sandbox, SandboxSpec};
use harness_security::{ApprovalDecision, ApprovalEngine, Verdict};
use serde_json::Value as JsonValue;
use thiserror::Error;
use tracing::Instrument as _;

use crate::registry::{ToolName, ToolRegistry};
use crate::tool::{Tool, ToolContext, ToolError, ToolOutput};

/// One step of the §23 order, kept so a failure says where it happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineStage {
    Dispatch,
    Validate,
    Capability,
    /// Reserved for §13 (M3): approval never runs in M2 and never denies.
    Approval,
    SandboxPrepare,
    Execute,
    PostProcess,
    Record,
}

impl PipelineStage {
    pub fn as_str(self) -> &'static str {
        match self {
            PipelineStage::Dispatch => "dispatch",
            PipelineStage::Validate => "validate",
            PipelineStage::Capability => "capability",
            PipelineStage::Approval => "approval",
            PipelineStage::SandboxPrepare => "sandbox_prepare",
            PipelineStage::Execute => "execute",
            PipelineStage::PostProcess => "post_process",
            PipelineStage::Record => "record",
        }
    }

    /// The §23 order, for tests and for `tools list` debugging output.
    pub const ORDER: &'static [PipelineStage] = &[
        PipelineStage::Dispatch,
        PipelineStage::Validate,
        PipelineStage::Capability,
        PipelineStage::Approval,
        PipelineStage::SandboxPrepare,
        PipelineStage::Execute,
        PipelineStage::PostProcess,
        PipelineStage::Record,
    ];
}

/// Outcome of a pipeline run. `ToolRecord` is what the loop appends as
/// `tool/result@1`.
#[derive(Debug, Clone)]
pub struct ToolRecord {
    pub tool_name: ToolName,
    pub duration_ms: u32,
    pub output: ToolOutput,
    pub status: ToolStatus,
    pub error: Option<String>,
    /// How many times `execute` ran (§23 retry), at least 1 for a real call.
    pub attempts: u32,
    /// Stage the call stopped at, `Record` when it went all the way through.
    pub stage: PipelineStage,
    /// §32: the line ranges this call rewrote, computed in `post_process`. Empty when
    /// attribution is off, when the tool declares no targets and writes nothing, or
    /// when the touched content was outside the diff limits.
    pub changes: Vec<ChangeHunk>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolStatus {
    Ok,
    Error,
}

#[derive(Debug, Error)]
pub enum PipelineError {
    /// dispatch
    #[error("tool not registered: {0}")]
    UnknownTool(String),
    /// validate
    #[error("arguments failed validation: {0}")]
    Validation(String),
    /// capability
    #[error("capability denied: {0}")]
    Denied(String),
    /// approval (§13): denied by policy, or a pending confirmation timed out.
    #[error("approval denied: {0}")]
    ApprovalDenied(String),
    /// sandbox_prepare
    #[error("sandbox preparation failed: {0}")]
    Sandbox(String),
    /// execute
    #[error("execution error: {0}")]
    Execution(#[from] ToolError),
}

impl PipelineError {
    pub fn stage(&self) -> PipelineStage {
        match self {
            PipelineError::UnknownTool(_) => PipelineStage::Dispatch,
            PipelineError::Validation(_) => PipelineStage::Validate,
            PipelineError::Denied(_) => PipelineStage::Capability,
            PipelineError::ApprovalDenied(_) => PipelineStage::Approval,
            PipelineError::Sandbox(_) => PipelineStage::SandboxPrepare,
            PipelineError::Execution(_) => PipelineStage::Execute,
        }
    }
}

/// §23 `capability`: which tools the operator allowed.
///
/// An explicit configuration entry always wins. A tool with no entry is
/// available unless it is dangerous — a shell, a network call or anything else
/// marked `dangerous` has to be switched on by name, which is the default-deny
/// rule §5.3 asks for without waiting for §16 scopes.
#[derive(Debug, Clone, Default)]
pub struct Capability {
    entries: HashMap<String, bool>,
}

impl Capability {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_configs(configs: &[ToolConfig]) -> Self {
        Self {
            entries: configs
                .iter()
                .map(|c| (c.name.clone(), c.enabled))
                .collect(),
        }
    }

    pub fn allow(&mut self, name: impl Into<String>) {
        self.entries.insert(name.into(), true);
    }

    pub fn deny(&mut self, name: impl Into<String>) {
        self.entries.insert(name.into(), false);
    }

    pub fn permits(&self, name: &str, dangerous: bool) -> bool {
        match self.entries.get(name) {
            Some(enabled) => *enabled,
            None => !dangerous,
        }
    }
}

/// Everything the pipeline needs besides the registry: where the workspace is,
/// what the sandbox allows, what may run, and how often to retry (§23).
#[derive(Clone, Default)]
pub struct Pipeline {
    pub workspace_root: PathBuf,
    pub sandbox: Option<Arc<dyn Sandbox>>,
    pub sandbox_cfg: SandboxConfig,
    pub capability: Capability,
    pub retry: RetryConfig,
    /// §13 approval engine. `None` leaves the approval stage a no-op.
    pub approval: Option<Arc<ApprovalEngine>>,
    /// Live bus the approval stage publishes `approval/request` /
    /// `approval/decision` events onto so a frontend can react (§5.1, §24).
    pub event_bus: Option<Arc<EventBus>>,
    /// §32: whether `post_process` diffs the call's targets. Off by default so a
    /// pipeline that nobody configured for attribution never pays for a second read of
    /// the workspace; `[attribution].enabled` turns it on.
    pub attribution: bool,
    /// §32: how much of the workspace a snapshot may read.
    pub diff_limits: crate::diff::DiffLimits,
}

impl Pipeline {
    pub fn new(workspace_root: impl Into<PathBuf>) -> Self {
        Self {
            workspace_root: workspace_root.into(),
            ..Default::default()
        }
    }

    pub fn with_sandbox(mut self, sandbox: Arc<dyn Sandbox>) -> Self {
        self.sandbox = Some(sandbox);
        self
    }

    pub fn with_sandbox_config(mut self, cfg: SandboxConfig) -> Self {
        self.sandbox_cfg = cfg;
        self
    }

    pub fn with_capabilities(mut self, configs: &[ToolConfig]) -> Self {
        self.capability = Capability::from_configs(configs);
        self
    }

    pub fn with_retry(mut self, retry: RetryConfig) -> Self {
        self.retry = retry;
        self
    }

    /// Enable the §13 approval stage with this policy engine.
    pub fn with_approval(mut self, engine: Arc<ApprovalEngine>) -> Self {
        self.approval = Some(engine);
        self
    }

    /// Route approval events onto a shared [`EventBus`] (§5.1).
    pub fn with_event_bus(mut self, bus: Arc<EventBus>) -> Self {
        self.event_bus = Some(bus);
        self
    }

    /// Turn the §32 `post_process` diff on or off (§29 `[attribution].enabled`).
    pub fn with_attribution(mut self, enabled: bool) -> Self {
        self.attribution = enabled;
        self
    }

    /// Bound the workspace the attribution diff is allowed to read (§32 cost note).
    pub fn with_diff_limits(mut self, limits: crate::diff::DiffLimits) -> Self {
        self.diff_limits = limits;
        self
    }

    /// `sandbox_prepare`: the limits a tool inherits instead of choosing its own.
    fn prepare_spec(&self) -> SandboxSpec {
        let root = self.workspace_root.clone();
        SandboxSpec {
            argv: Vec::new(),
            // Canonicalised so a relative workspace still pins the real prefix.
            cwd: root.clone(),
            env: Vec::new(),
            timeout: Duration::from_millis(self.sandbox_cfg.timeout_ms.max(1)),
            max_output_bytes: self.sandbox_cfg.max_output_bytes.max(1),
            writable_paths: vec![root],
            network: self.sandbox_cfg.network,
        }
    }

    /// Best-effort fan-out of an approval event onto the configured bus (§5.1).
    /// The durable log is written by the loop; these are live notifications, so
    /// seq 0 is expected on the bus envelope. `session_id` is the owning session
    /// (`run_with_session` supplies it) — per-session subscribers filter on it,
    /// so a nil id here means the event reaches nobody.
    fn publish(&self, session_id: SessionId, payload: EventPayload) {
        if let Some(bus) = &self.event_bus {
            let ev = EventBuilder::new(0, now_millis(), session_id).build(payload);
            bus.publish(Arc::new(ev));
        }
    }
}

/// Unix epoch milliseconds, for the `ts` / approval `deadline` envelope fields.
fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Run the §23 pipeline for one tool call.
///
/// Session-less entry point: approval events leave unattributed (nil session
/// id), which every per-session subscriber filters out. A loop that owns a
/// session must call [`run_with_session`] instead so §13 confirmations reach
/// the session's subscribers.
pub async fn run(
    registry: &ToolRegistry,
    pipeline: &Pipeline,
    name: &ToolName,
    arguments: JsonValue,
) -> Result<ToolRecord, PipelineError> {
    run_with_session(
        registry,
        pipeline,
        SessionId::from_uuid(uuid::Uuid::nil()),
        name,
        arguments,
    )
    .await
}

/// Run the §23 pipeline for one tool call on behalf of `session_id`.
///
/// The registry is consulted only at dispatch (step 1). A caller that has already
/// resolved the tool — the invoker snapshotting it out of a shared, runtime-editable
/// registry under a short lock (§30 hot-replace) — calls [`run_tool_with_session`]
/// directly so no lock is held across the `await`s below.
pub async fn run_with_session(
    registry: &ToolRegistry,
    pipeline: &Pipeline,
    session_id: SessionId,
    name: &ToolName,
    arguments: JsonValue,
) -> Result<ToolRecord, PipelineError> {
    // 1. dispatch: the model may ask for anything; only registered tools exist.
    let tool: Arc<dyn Tool> = registry
        .get(name)
        .ok_or_else(|| PipelineError::UnknownTool(name.to_string()))?;
    run_tool_with_session(tool, pipeline, session_id, name, arguments).await
}

/// Run the §23 pipeline stages 2-8 for an already-dispatched `tool`.
///
/// `name` is the id the record is filed under (the caller resolved it at dispatch);
/// the schema is read back from the tool, so a stale name cannot desync the record.
pub async fn run_tool_with_session(
    tool: Arc<dyn Tool>,
    pipeline: &Pipeline,
    session_id: SessionId,
    name: &ToolName,
    arguments: JsonValue,
) -> Result<ToolRecord, PipelineError> {
    let schema = tool.schema();

    // 2. validate: arguments must be a JSON object, and the schema's declared
    // required keys and primitive types must agree with it. Full JSON-Schema
    // validation is deferred (§23 points at schemars, which describes rather
    // than validates); this catches the malformed calls models actually make.
    if !arguments.is_object() {
        return Err(PipelineError::Validation(
            "arguments must be a JSON object".into(),
        ));
    }
    if let Some(problem) = validate_against(&schema.parameters, &arguments) {
        return Err(PipelineError::Validation(problem));
    }

    // 3. capability: default-deny for anything dangerous (§5.3).
    if !pipeline
        .capability
        .permits(schema.name.as_str(), schema.dangerous)
    {
        return Err(PipelineError::Denied(format!(
            "tool '{}' is not enabled ({}{})",
            schema.name,
            if schema.dangerous {
                "dangerous"
            } else {
                "disabled"
            },
            if schema.network { ", network" } else { "" }
        )));
    }

    // 4. approval (§13): evaluate the call against the policy engine. A denial
    // refuses without touching the tool; a confirmation request is published on
    // the bus and awaited (bounded by the rule timeout) before proceeding, and a
    // timeout or an absent verdict resolves to a denial.
    let tool_call_id = ToolCallId::new();
    if let Some(engine) = &pipeline.approval {
        let outcome = engine.evaluate(schema.name.as_str());
        match outcome.decision {
            ApprovalDecision::Allow => {}
            ApprovalDecision::Deny => {
                return Err(PipelineError::ApprovalDenied(format!(
                    "tool '{}' denied by approval policy",
                    schema.name
                )));
            }
            ApprovalDecision::RequireConfirm(approval_id) => {
                let now = now_millis();
                let deadline = now.saturating_add(outcome.timeout.as_millis() as i64);
                pipeline.publish(
                    session_id,
                    EventPayload::ApprovalRequest(ApprovalRequestPayload {
                        approval_id,
                        tool_call_id,
                        requestor: AgentId::new(),
                        reason: format!("tool '{}' requires confirmation", schema.name),
                        policy: "require_confirm".into(),
                        deadline,
                    }),
                );
                // §18: the confirmation wait is its own `approval` segment, so a
                // human taking 4 minutes shows up as exactly that.
                let approval_span = tracing::info_span!(
                    "approval",
                    approval.id = %approval_id,
                    tool.name = schema.name.as_str(),
                    approval.policy = "require_confirm",
                    approval.verdict = tracing::field::Empty,
                );
                let resolved = tokio::time::timeout(outcome.timeout, async {
                    match outcome.receiver {
                        Some(rx) => rx.await.ok(),
                        None => Some(Verdict::Deny),
                    }
                })
                .instrument(approval_span.clone())
                .await;
                approval_span.record(
                    "approval.verdict",
                    match &resolved {
                        Ok(Some(Verdict::Allow)) => "allow",
                        Ok(Some(Verdict::Deny)) => "deny",
                        Ok(None) => "no-verdict",
                        Err(_) => "timeout",
                    },
                );
                match resolved {
                    Ok(Some(Verdict::Allow)) => {
                        pipeline.publish(
                            session_id,
                            EventPayload::ApprovalDecision(ApprovalDecisionPayload {
                                approval_id,
                                verdict: ApprovalVerdict::Allow,
                                actor: ApprovalActor::User,
                            }),
                        );
                    }
                    Ok(Some(Verdict::Deny)) => {
                        pipeline.publish(
                            session_id,
                            EventPayload::ApprovalDecision(ApprovalDecisionPayload {
                                approval_id,
                                verdict: ApprovalVerdict::Deny,
                                actor: ApprovalActor::User,
                            }),
                        );
                        return Err(PipelineError::ApprovalDenied(format!(
                            "tool '{}' rejected by the approver",
                            schema.name
                        )));
                    }
                    // Timed out, or the sender dropped without a verdict.
                    Err(_) => {
                        pipeline.publish(
                            session_id,
                            EventPayload::ApprovalDecision(ApprovalDecisionPayload {
                                approval_id,
                                verdict: ApprovalVerdict::Timeout,
                                actor: ApprovalActor::System,
                            }),
                        );
                        return Err(PipelineError::ApprovalDenied(format!(
                            "tool '{}' confirmation timed out",
                            schema.name
                        )));
                    }
                    Ok(None) => {
                        pipeline.publish(
                            session_id,
                            EventPayload::ApprovalDecision(ApprovalDecisionPayload {
                                approval_id,
                                verdict: ApprovalVerdict::Deny,
                                actor: ApprovalActor::System,
                            }),
                        );
                        return Err(PipelineError::ApprovalDenied(format!(
                            "tool '{}' approval channel closed",
                            schema.name
                        )));
                    }
                }
            }
        }
    }

    // 5. sandbox_prepare: resolve the limits, and refuse a tool that needs a
    // boundary the host did not provide.
    let spec = pipeline.prepare_spec();
    if schema.needs_sandbox && pipeline.sandbox.is_none() {
        return Err(PipelineError::Sandbox(format!(
            "tool '{}' needs a sandbox backend, none is configured",
            schema.name
        )));
    }

    let ctx = ToolContext {
        workspace_root: &pipeline.workspace_root,
        scratch_dir: None,
        sandbox: pipeline.sandbox.as_ref(),
        sandbox_spec: spec,
        event_bus: pipeline.event_bus.as_deref(),
        // M8-A: hand the owning session id to the tool so orchestration
        // adapters can look up their per-session `Orchestrator` without
        // inventing a new parameter channel on `Tool::run`.
        session_id: Some(session_id),
    };

    // §32: take the before-state before `execute`, not in `post_process`, so that a
    // retried call is one change rather than several and a tool that wrote the file
    // twice still reports the span the call is responsible for.
    let watch = crate::diff::Watch::plan(
        tool.as_ref(),
        &ctx,
        &arguments,
        &pipeline.diff_limits,
        pipeline.attribution,
    );

    // 6. execute, with the §7-2 retry policy applied to transient tool failures.
    let started = Instant::now();
    let mut attempts: u32 = 0;
    let result = loop {
        attempts += 1;
        let attempt = tool.run(&ctx, arguments.clone()).await;
        let retryable = match &attempt {
            Err(e) => e.retryable(),
            Ok(_) => false,
        };
        let out_of_budget = attempts >= pipeline.retry.max_attempts();
        if !retryable || out_of_budget {
            break attempt;
        }
        // The loop awaits one tool call per task, so sleeping here only parks
        // that task; other tool calls keep running.
        tokio::time::sleep(pipeline.retry.backoff_for(attempts)).await;
    };
    let duration_ms = started.elapsed().as_millis() as u32;

    // 7. post_process + 8. record.
    let cap = pipeline.sandbox_cfg.max_output_bytes.max(1);
    // A call that failed halfway still moved lines, and §32 attributes what actually
    // changed rather than what the tool meant to do, so the diff is taken on both paths.
    let changes = watch.finish(&pipeline.diff_limits);
    match result {
        Ok(output) => {
            let output = prune(output, cap);
            Ok(ToolRecord {
                tool_name: name.clone(),
                duration_ms,
                status: ToolStatus::Ok,
                output,
                error: None,
                attempts,
                stage: PipelineStage::Record,
                changes,
            })
        }
        Err(e) => {
            let detail = e.detail();
            Ok(ToolRecord {
                tool_name: name.clone(),
                duration_ms,
                // The failure text is what the model reads; the structured error
                // stays in `tool/result@1.error`.
                output: ToolOutput::text(truncate_utf8(&format!("error: {detail}"), cap), false),
                status: ToolStatus::Error,
                error: Some(detail),
                attempts,
                stage: PipelineStage::Execute,
                changes,
            })
        }
    }
}

/// `post_process`: hold a stream back to the configured budget (§12).
fn prune(output: ToolOutput, cap: usize) -> ToolOutput {
    match output {
        ToolOutput::Text { content, truncated } => {
            let kept = truncate_utf8(&content, cap);
            ToolOutput::Text {
                truncated: truncated || kept.len() < content.len(),
                content: kept,
            }
        }
    }
}

/// Truncate to at most `cap` bytes without splitting a UTF-8 sequence.
fn truncate_utf8(text: &str, cap: usize) -> String {
    if text.len() <= cap {
        return text.to_string();
    }
    let mut end = cap;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

/// Light schema check: required keys present, declared types matching, and no
/// extras when the schema closes itself. Returns the first problem.
fn validate_against(schema: &JsonValue, args: &JsonValue) -> Option<String> {
    let props = schema.get("properties").and_then(|p| p.as_object());

    if let Some(required) = schema.get("required").and_then(|r| r.as_array()) {
        for key in required {
            let Some(key) = key.as_str() else { continue };
            match args.get(key) {
                None | Some(JsonValue::Null) => {
                    return Some(format!("missing required argument '{key}'"))
                }
                Some(value) => {
                    if let Some(spec) = props.and_then(|p| p.get(key)) {
                        if let Some(problem) = type_problem(key, spec, value) {
                            return Some(problem);
                        }
                    }
                }
            }
        }
    }

    let map = args.as_object()?;
    for (key, value) in map {
        let Some(spec) = props.and_then(|p| p.get(key)) else {
            if schema.get("additionalProperties").and_then(|v| v.as_bool()) == Some(false) {
                return Some(format!("unknown argument '{key}'"));
            }
            continue;
        };
        if let Some(problem) = type_problem(key, spec, value) {
            return Some(problem);
        }
    }
    None
}

fn type_problem(key: &str, spec: &JsonValue, value: &JsonValue) -> Option<String> {
    let expected = spec.get("type").and_then(|t| t.as_str())?;
    let got = match value {
        JsonValue::String(_) => "string",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
        JsonValue::Number(n) if n.is_i64() || n.is_u64() => "integer",
        JsonValue::Number(_) => "number",
        JsonValue::Null => return None,
    };
    // JSON Schema treats every integer as a number too.
    let ok = got == expected
        || (expected == "number" && got == "integer")
        // `integer` with a float that has no fraction is what a sloppy model sends.
        || (expected == "integer" && got == "number");
    if ok {
        return None;
    }
    Some(format!(
        "argument '{key}' must be {expected}, got {got} ({})",
        short(value)
    ))
}

fn short(value: &JsonValue) -> String {
    let text = value.to_string();
    if text.len() <= 32 {
        text
    } else {
        format!("{}…", &text[..32])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtin::{FsListTool, FsReadTool, FsWriteTool};
    use crate::registry::ToolRegistry;
    use async_trait::async_trait;
    use serde_json::json;
    use std::io::Write;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;

    fn registry_with(tools: Vec<Arc<dyn Tool>>) -> ToolRegistry {
        let mut r = ToolRegistry::new();
        for t in tools {
            r.register(t).unwrap();
        }
        r
    }

    #[tokio::test]
    async fn unknown_tool_returns_error() {
        let r = ToolRegistry::new();
        let p = Pipeline::new(std::env::temp_dir());
        let err = run(&r, &p, &ToolName::new("no.such"), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PipelineError::UnknownTool(_)));
        assert_eq!(err.stage(), PipelineStage::Dispatch);
    }

    #[tokio::test]
    async fn non_object_arguments_are_rejected() {
        let r = registry_with(vec![Arc::new(FsReadTool::new())]);
        let p = Pipeline::new(std::env::temp_dir());
        let err = run(&r, &p, &ToolName::new("fs.read"), json!("str"))
            .await
            .unwrap_err();
        assert!(matches!(err, PipelineError::Validation(_)));
        assert_eq!(err.stage(), PipelineStage::Validate);
    }

    #[tokio::test]
    async fn fs_read_success_returns_file_text() {
        let dir = tempdir().unwrap();
        let mut f = std::fs::File::create(dir.path().join("a.txt")).unwrap();
        f.write_all(b"hello").unwrap();
        drop(f);
        let r = registry_with(vec![Arc::new(FsReadTool::new())]);
        let p = Pipeline::new(dir.path());
        let rec = run(&r, &p, &ToolName::new("fs.read"), json!({"path": "a.txt"}))
            .await
            .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok);
        assert_eq!(rec.output.as_str(), "hello");
        assert_eq!(rec.stage, PipelineStage::Record);
        assert_eq!(rec.attempts, 1);
    }

    #[tokio::test]
    async fn fs_read_missing_file_records_error_status() {
        let dir = tempdir().unwrap();
        let r = registry_with(vec![Arc::new(FsReadTool::new())]);
        let p = Pipeline::new(dir.path());
        let rec = run(
            &r,
            &p,
            &ToolName::new("fs.read"),
            json!({"path": "nope.txt"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Error);
        assert!(rec.error.is_some());
    }

    /// §23/§19: the four refusal classes are distinguishable by stage.
    #[tokio::test]
    async fn the_four_failure_classes_stop_at_their_own_stage() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), b"hello").unwrap();
        let r = registry_with(vec![
            Arc::new(FsReadTool::new()),
            Arc::new(FsWriteTool::new()),
            Arc::new(FsListTool::new()),
            Arc::new(crate::builtin::BashTool::new()),
        ]);

        // unknown tool → dispatch
        let err = run(&r, &r_p(&dir), &ToolName::new("nope"), json!({}))
            .await
            .unwrap_err();
        assert_eq!(err.stage(), PipelineStage::Dispatch);

        // bad arguments → validate (a number where a string belongs)
        let err = run(
            &r,
            &r_p(&dir),
            &ToolName::new("fs.read"),
            json!({"path": 42}),
        )
        .await
        .unwrap_err();
        assert_eq!(err.stage(), PipelineStage::Validate, "{err}");
        assert!(err.to_string().contains("must be string"), "{err}");

        // disabled tool → capability
        let p = Pipeline::new(dir.path()).with_capabilities(&[ToolConfig::new("fs.read", false)]);
        let err = run(&r, &p, &ToolName::new("fs.read"), json!({"path": "a.txt"}))
            .await
            .unwrap_err();
        assert_eq!(err.stage(), PipelineStage::Capability, "{err}");

        // dangerous tool with no opt-in → capability, even with a sandbox
        let p = Pipeline::new(dir.path())
            .with_sandbox(Arc::new(harness_sandbox::LocalSandbox::new(dir.path())));
        let err = run(&r, &p, &ToolName::new("bash"), json!({"command": "true"}))
            .await
            .unwrap_err();
        assert_eq!(err.stage(), PipelineStage::Capability, "{err}");

        // enabled bash but no backend → sandbox_prepare
        let p = Pipeline::new(dir.path()).with_capabilities(&[ToolConfig::new("bash", true)]);
        let err = run(&r, &p, &ToolName::new("bash"), json!({"command": "true"}))
            .await
            .unwrap_err();
        assert_eq!(err.stage(), PipelineStage::SandboxPrepare, "{err}");
    }

    fn r_p(dir: &tempfile::TempDir) -> Pipeline {
        Pipeline::new(dir.path())
    }

    #[tokio::test]
    async fn an_enabled_bash_runs_behind_the_wired_backend() {
        let dir = tempdir().unwrap();
        let r = registry_with(vec![Arc::new(crate::builtin::BashTool::new())]);
        let sandbox = Arc::new(harness_sandbox::LocalSandbox::new(dir.path()));
        let p = Pipeline::new(dir.path())
            .with_capabilities(&[ToolConfig::new("bash", true)])
            .with_sandbox(sandbox);
        let rec = run(
            &r,
            &p,
            &ToolName::new("bash"),
            json!({"command": "echo hi"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok, "{:?}", rec.error);
        assert_eq!(rec.output.as_str().trim(), "hi");
    }

    #[tokio::test]
    async fn a_oversized_result_is_pruned_to_the_budget() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("big.txt"), vec![b'a'; 5000]).unwrap();
        let r = registry_with(vec![Arc::new(FsReadTool::new())]);
        let p = Pipeline::new(dir.path()).with_sandbox_config(SandboxConfig {
            max_output_bytes: 100,
            ..Default::default()
        });
        let rec = run(
            &r,
            &p,
            &ToolName::new("fs.read"),
            json!({"path": "big.txt"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.output.as_str().len(), 100);
        assert!(
            matches!(
                rec.output,
                ToolOutput::Text {
                    truncated: true,
                    ..
                }
            ),
            "post_process must flag the cut"
        );
    }

    /// §32 / §23 stage 6: the diff belongs to `post_process`, and what comes out is a
    /// line range in the file the call wrote — not the whole file, not a guess.
    #[tokio::test]
    async fn post_process_hands_up_the_lines_a_write_moved() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("notes.txt"), "one\ntwo\n").unwrap();
        let r = registry_with(vec![Arc::new(FsWriteTool::new())]);
        let p = Pipeline::new(dir.path()).with_attribution(true);
        let rec = run(
            &r,
            &p,
            &ToolName::new("fs.write"),
            json!({"path": "notes.txt", "content": "one\nTWO\n"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok, "{:?}", rec.error);
        assert_eq!(rec.changes.len(), 1, "{:?}", rec.changes);
        assert_eq!(rec.changes[0].file, PathBuf::from("notes.txt"));
        assert_eq!(
            rec.changes[0].new_range,
            harness_core::attribution::LineRange::new(2, 2)
        );
    }

    /// A shell cannot declare its targets, so the tree snapshot is what makes its writes
    /// attributable (§32 names `fs.write` and `bash` as the two producers).
    #[tokio::test]
    async fn a_shell_that_writes_inside_the_workspace_is_attributed() {
        let dir = tempdir().unwrap();
        let r = registry_with(vec![Arc::new(crate::builtin::BashTool::new())]);
        let sandbox = Arc::new(harness_sandbox::LocalSandbox::new(dir.path()));
        let p = Pipeline::new(dir.path())
            .with_capabilities(&[ToolConfig::new("bash", true)])
            .with_sandbox(sandbox)
            .with_attribution(true);
        let rec = run(
            &r,
            &p,
            &ToolName::new("bash"),
            json!({"command": "printf 'a\\nb\\n' > made.txt"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok, "{:?}", rec.error);
        assert!(
            rec.changes
                .iter()
                .any(|c| c.file.as_path() == Path::new("made.txt")),
            "the shell's write must be attributed: {:?}",
            rec.changes
        );
    }

    /// With attribution off the stage reads nothing, so the default pipeline pays no
    /// second look at the workspace (§29).
    #[tokio::test]
    async fn a_pipeline_without_attribution_claims_no_changes() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("notes.txt"), "one\n").unwrap();
        let r = registry_with(vec![Arc::new(FsWriteTool::new())]);
        let rec = run(
            &r,
            &r_p(&dir),
            &ToolName::new("fs.write"),
            json!({"path": "notes.txt", "content": "two\n"}),
        )
        .await
        .unwrap();
        assert!(rec.changes.is_empty(), "{:?}", rec.changes);
    }

    #[tokio::test]
    async fn a_transient_failure_is_retried_within_the_same_call() {
        struct Flaky {
            calls: AtomicUsize,
        }
        #[async_trait]
        impl Tool for Flaky {
            fn schema(&self) -> crate::tool::ToolSchema {
                crate::tool::ToolSchema {
                    name: ToolName::new("test.flaky"),
                    description: "fails once".into(),
                    parameters: json!({"type": "object", "properties": {}}),
                    dangerous: false,
                    needs_sandbox: false,
                    network: false,
                }
            }
            async fn run(
                &self,
                _ctx: &ToolContext<'_>,
                _args: JsonValue,
            ) -> crate::tool::ToolResult {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Err(ToolError::TimedOut {
                        ms: 1,
                        partial: String::new(),
                    })
                } else {
                    Ok(ToolOutput::text("second time", false))
                }
            }
        }
        let dir = tempdir().unwrap();
        let flaky = Arc::new(Flaky {
            calls: AtomicUsize::new(0),
        });
        let r = registry_with(vec![flaky.clone()]);
        let p = Pipeline::new(dir.path()).with_retry(RetryConfig {
            max_retries: 2,
            backoff_ms: 1,
            backoff_factor: 1.0,
        });
        let rec = run(&r, &p, &ToolName::new("test.flaky"), json!({}))
            .await
            .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok);
        assert_eq!(rec.attempts, 2, "one retry after a transient failure");
        assert_eq!(rec.output.as_str(), "second time");
    }

    #[tokio::test]
    async fn the_retry_budget_is_still_bounded() {
        struct Always;
        #[async_trait]
        impl Tool for Always {
            fn schema(&self) -> crate::tool::ToolSchema {
                crate::tool::ToolSchema {
                    name: ToolName::new("test.always"),
                    description: "times out".into(),
                    parameters: json!({"type": "object", "properties": {}}),
                    dangerous: false,
                    needs_sandbox: false,
                    network: false,
                }
            }
            async fn run(
                &self,
                _ctx: &ToolContext<'_>,
                _args: JsonValue,
            ) -> crate::tool::ToolResult {
                Err(ToolError::TimedOut {
                    ms: 1,
                    partial: "half a log".into(),
                })
            }
        }
        let dir = tempdir().unwrap();
        let r = registry_with(vec![Arc::new(Always)]);
        let p = Pipeline::new(dir.path()).with_retry(RetryConfig {
            max_retries: 1,
            backoff_ms: 1,
            backoff_factor: 1.0,
        });
        let rec = run(&r, &p, &ToolName::new("test.always"), json!({}))
            .await
            .unwrap();
        assert_eq!(rec.status, ToolStatus::Error);
        assert_eq!(rec.attempts, 2);
        // Partial output survives as part of what the model is told.
        assert!(rec.error.unwrap().contains("half a log"));
    }

    #[test]
    fn capability_entries_win_over_the_dangerous_default() {
        let cap = Capability::from_configs(&[
            ToolConfig::new("bash", true),
            ToolConfig::new("fs.read", false),
        ]);
        assert!(cap.permits("bash", true));
        assert!(!cap.permits("fs.read", false));
        // Unlisted: safe tools run, dangerous ones do not.
        assert!(cap.permits("fs.list", false));
        assert!(!cap.permits("web.fetch", true));
    }

    #[test]
    fn validation_walks_required_types_and_closed_keys() {
        let schema = json!({
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "max_bytes": {"type": "integer"},
                "flag": {"type": "boolean"}
            },
            "required": ["path"],
            "additionalProperties": false
        });
        assert_eq!(validate_against(&schema, &json!({"path": "a"})), None);
        assert_eq!(
            validate_against(&schema, &json!({"path": "a", "max_bytes": 3})),
            None
        );
        assert!(validate_against(&schema, &json!({}))
            .unwrap()
            .contains("missing required"));
        assert!(validate_against(&schema, &json!({"path": 1}))
            .unwrap()
            .contains("must be string"));
        assert!(
            validate_against(&schema, &json!({"path": "a", "flag": "yes"}))
                .unwrap()
                .contains("must be boolean")
        );
        assert!(validate_against(&schema, &json!({"path": "a", "other": 1}))
            .unwrap()
            .contains("unknown argument"));
    }

    #[test]
    fn truncation_never_splits_a_character() {
        let text = "héllo wörld"; // 'é' and 'ö' are two bytes each
        assert_eq!(truncate_utf8(text, 99), text);
        assert_eq!(truncate_utf8(text, 3), "hé");
        // Cutting inside 'é' backs off to the previous boundary instead.
        assert_eq!(truncate_utf8(text, 2), "h");
        assert_eq!(truncate_utf8(text, 0), "");
    }

    #[test]
    fn stage_order_matches_the_documented_pipeline() {
        let names: Vec<&str> = PipelineStage::ORDER.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "dispatch",
                "validate",
                "capability",
                "approval",
                "sandbox_prepare",
                "execute",
                "post_process",
                "record"
            ]
        );
    }

    #[allow(dead_code)]
    fn _path_marker(_p: &Path) {}

    // --- PR-3: §13 approval stage -----------------------------------------

    use harness_core::config::ApprovalPolicy;
    use harness_core::event::payload::ApprovalVerdict;
    use harness_security::{ApprovalEngine, ApprovalRule, Verdict};

    fn fs_registry() -> ToolRegistry {
        registry_with(vec![Arc::new(FsReadTool::new())])
    }

    fn write_file(dir: &Path) {
        std::fs::write(dir.join("a.txt"), b"hello").unwrap();
    }

    #[tokio::test]
    async fn approval_auto_allow_does_not_block() {
        let dir = tempdir().unwrap();
        write_file(dir.path());
        let engine =
            ApprovalEngine::with_default(ApprovalPolicy::AutoAllow, Duration::from_secs(5));
        let p = Pipeline::new(dir.path()).with_approval(Arc::new(engine));
        let rec = run(
            &fs_registry(),
            &p,
            &ToolName::new("fs.read"),
            json!({"path": "a.txt"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok);
        assert_eq!(rec.stage, PipelineStage::Record);
    }

    #[tokio::test]
    async fn approval_deny_refuses_before_execution() {
        let dir = tempdir().unwrap();
        write_file(dir.path());
        let engine = ApprovalEngine::with_default(ApprovalPolicy::Deny, Duration::from_secs(5));
        let p = Pipeline::new(dir.path()).with_approval(Arc::new(engine));
        let err = run(
            &fs_registry(),
            &p,
            &ToolName::new("fs.read"),
            json!({"path": "a.txt"}),
        )
        .await
        .unwrap_err();
        assert_eq!(err.stage(), PipelineStage::Approval);
        assert!(matches!(err, PipelineError::ApprovalDenied(_)));
    }

    #[tokio::test]
    async fn approval_require_confirm_resolves_and_proceeds() {
        let dir = tempdir().unwrap();
        write_file(dir.path());
        let engine = ApprovalEngine::new(
            vec![ApprovalRule {
                tool_pattern: "fs.read".into(),
                policy: ApprovalPolicy::RequireConfirm,
                timeout_secs: 5,
            }],
            ApprovalPolicy::AutoAllow,
            Duration::from_secs(5),
        );
        let bus = Arc::new(harness_core::event_bus::EventBus::new(16));
        let mut collector = bus.subscribe();
        let session = SessionId::new();
        let p = Pipeline::new(dir.path())
            .with_approval(Arc::new(engine.clone()))
            .with_event_bus(bus.clone());

        // Resolve the pending approval once the pipeline registers it.
        let engine2 = engine.clone();
        tokio::spawn(async move {
            // Poll until the pipeline registers a pending approval, then allow.
            for _ in 0..200 {
                if engine2.pending().resolve_any(Verdict::Allow).is_some() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });

        let rec = run_with_session(
            &fs_registry(),
            &p,
            session,
            &ToolName::new("fs.read"),
            json!({"path": "a.txt"}),
        )
        .await
        .unwrap();
        assert_eq!(rec.status, ToolStatus::Ok);

        // Both approval events reached the bus, tagged with the caller's session
        // — a nil id here would be dropped by every per-session forwarder (§24).
        let mut saw_request = false;
        let mut saw_allow = false;
        while let Ok(ev) = collector.try_recv() {
            match &ev.payload {
                EventPayload::ApprovalRequest(_) => {
                    assert_eq!(ev.session_id, session, "request must carry the session");
                    saw_request = true;
                }
                EventPayload::ApprovalDecision(d) if d.verdict == ApprovalVerdict::Allow => {
                    assert_eq!(ev.session_id, session, "decision must carry the session");
                    saw_allow = true
                }
                _ => {}
            }
        }
        assert!(saw_request, "approval/request@1 must be published");
        assert!(saw_allow, "approval/decision@1(Allow) must be published");
    }

    #[tokio::test]
    async fn approval_require_confirm_times_out_to_deny() {
        let dir = tempdir().unwrap();
        write_file(dir.path());
        // Nobody resolves it: the stage must fall back to a denial on timeout.
        let engine = ApprovalEngine::new(
            vec![ApprovalRule {
                tool_pattern: "fs.read".into(),
                policy: ApprovalPolicy::RequireConfirm,
                timeout_secs: 0, // use engine default
            }],
            ApprovalPolicy::RequireConfirm,
            Duration::from_millis(50),
        );
        let bus = Arc::new(harness_core::event_bus::EventBus::new(16));
        let mut collector = bus.subscribe();
        let p = Pipeline::new(dir.path())
            .with_approval(Arc::new(engine))
            .with_event_bus(bus);
        let err = run(
            &fs_registry(),
            &p,
            &ToolName::new("fs.read"),
            json!({"path": "a.txt"}),
        )
        .await
        .unwrap_err();
        assert_eq!(err.stage(), PipelineStage::Approval);

        let mut saw_timeout = false;
        while let Ok(ev) = collector.try_recv() {
            if let EventPayload::ApprovalDecision(d) = &ev.payload {
                if d.verdict == ApprovalVerdict::Timeout {
                    saw_timeout = true;
                }
            }
        }
        assert!(saw_timeout, "a timeout must publish a decision(Timeout)");
    }
}
