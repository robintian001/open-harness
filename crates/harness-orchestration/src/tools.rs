//! Orchestration capabilities surfaced as [`Tool`]s so an LLM inside the agent
//! loop can *use* the coordinator rather than only the host script.
//!
//! Each adapter here is a thin bridge: it parses the JSON arguments the model
//! produced, calls the real `SubAgentCoordinator` / `Orchestrator` method, and
//! returns the outcome as `ToolOutput::Text` for the model to read. Nothing in
//! this module invents new event kinds, new RPC methods, or new error codes —
//! the durable record of a sub-agent turn (`subagent/spawn@1` /
//! `subagent/result@1`) or a task transition (`task/state@1`) is appended by
//! the subsystem itself, exactly as it already is for the CLI's `agent spawn`
//! and `task transit` commands.
//!
//! The tools live here (not in `harness-tools`) because they must reach
//! `SubAgentCoordinator` / `Orchestrator`, and the crate dependency direction
//! is `harness-orchestration → harness-tools → harness-core`. This mirrors the
//! `SkillTool` pattern in `harness-tools::skill` — a per-subsystem bridge that
//! only needs `Tool` + the subsystem's own handle.

use std::sync::Arc;

use async_trait::async_trait;
use harness_core::event::payload::{TaskStatePayload, TaskStatus};
use harness_core::ids::{ActorId, AgentId, IntentId, SessionId, TaskId};
use harness_core::session::Session;
use harness_tools::registry::{ToolName, ToolRegistry};
use harness_tools::tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};
use serde_json::{json, Value as JsonValue};
use tokio_util::sync::CancellationToken;

use crate::error::{OrchestrationError, Result};
use crate::orchestrator::Orchestrator;
use crate::subagent::{SubAgentCoordinator, SubAgentResult};

// ---------------------------------------------------------------------------
// SpawnAgentTool — M8-A Phase 1
// ---------------------------------------------------------------------------

/// `agent.spawn(task)` — start a fresh sub-agent in its own session and hand
/// its final assistant text back to the caller. The child inherits the parent's
/// tenant (from the coordinator's scope) and runs one turn under the current
/// cancellation token, so cancelling the parent turn stops the child too.
///
/// Returns the child's `final_text` verbatim. A failed / cancelled child is
/// surfaced as a `ToolError::Other` carrying the terminal status (never a
/// silent "success" with an empty body — the model must be able to tell the
/// two apart to decide whether to retry or take an alternative).
pub struct SpawnAgentTool {
    coordinator: Arc<SubAgentCoordinator>,
    cancel: CancellationToken,
}

impl SpawnAgentTool {
    pub fn new(coordinator: Arc<SubAgentCoordinator>, cancel: CancellationToken) -> Self {
        Self {
            coordinator,
            cancel,
        }
    }
}

#[async_trait]
impl Tool for SpawnAgentTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("agent.spawn"),
            description: "Spawn an independent sub-agent to handle a bounded task. \
                          Returns the sub-agent's final assistant text. Use this when a \
                          side task can run in isolation without sharing the current context."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "task": {
                        "type": "string",
                        "description": "Self-contained instruction for the sub-agent. \
                                        The child sees nothing from this session unless \
                                        explicitly quoted here."
                    }
                },
                "required": ["task"],
                "additionalProperties": false
            }),
            // Sub-agents run inside the same process and inherit the parent's
            // sandbox config; the tool itself only dispatches a turn — it does
            // not touch the workspace or spawn processes directly.
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }

    async fn run(&self, _ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let task = args
            .get("task")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::InvalidArguments("task is required".into()))?;
        // A fresh AgentId is the caller handle; the coordinator records it on
        // `subagent/spawn@1.parent_id` so the log shows this turn as the parent.
        let result = self
            .coordinator
            .spawn(AgentId::new(), task, &self.cancel)
            .await
            .map_err(|e| ToolError::Other(e.to_string()))?;
        render_result(&result)
    }
}

/// Turn a [`SubAgentResult`] into a tool response the caller LLM can read.
/// `Completed` yields the assistant body verbatim; any other status is a
/// `ToolError::Other` describing the terminal state (the model sees it as a
/// failed tool call and can decide to retry or change strategy).
fn render_result(result: &SubAgentResult) -> ToolResult {
    use harness_core::event::payload::SubagentStatus;
    match result.status {
        SubagentStatus::Completed => Ok(ToolOutput::text(result.output.clone(), false)),
        SubagentStatus::Failed => Err(ToolError::Other(format!(
            "subagent {} failed: {}",
            result.subagent_id, result.output
        ))),
        SubagentStatus::Cancelled => Err(ToolError::Other(format!(
            "subagent {} was cancelled before finishing",
            result.subagent_id
        ))),
    }
}

// ---------------------------------------------------------------------------
// Session-scoped Orchestrator access — M8-A Phase 2
// ---------------------------------------------------------------------------

/// Lazily resolve the [`Orchestrator`] bound to a session id. Implemented by
/// the host (server / CLI) because the per-session orchestrator map lives with
/// the runtime state, not with the orchestration crate. A tool that needs to
/// touch tasks calls `resolve(ctx.session_id)` and gets back an `Arc` it can
/// `await` on — the map's lock never crosses an `await`.
///
/// Errors are surfaced as `ToolError::Other` strings the model can read; a
/// session that has not been opened (or whose tenant bars the caller) is
/// reported the same way an unregistered tool would be.
#[async_trait]
pub trait SessionOrchestratorResolver: Send + Sync {
    async fn resolve(&self, session_id: SessionId) -> Result<Arc<Orchestrator>>;
}

/// Resolve the tool-context session id into a live orchestrator handle,
/// returning a `ToolError` the model can read if the caller skipped wiring.
async fn orchestrator_for(
    ctx: &ToolContext<'_>,
    resolver: &Arc<dyn SessionOrchestratorResolver>,
) -> std::result::Result<Arc<Orchestrator>, ToolError> {
    let sid = ctx
        .session_id
        .ok_or_else(|| ToolError::Other("no session bound to this tool call".into()))?;
    resolver
        .resolve(sid)
        .await
        .map_err(|e: OrchestrationError| ToolError::Other(e.to_string()))
}

/// `task.create(title, [intent_id])` — register a new pending task on the
/// current session's orchestrator. Mirrors the CLI's `task create` command:
/// no event is appended until the first transition, so a task that is created
/// and never moved leaves the durable log unchanged (matches §14.1 "a task is
/// born from the loop, not from a panel call").
pub struct TaskCreateTool {
    resolver: Arc<dyn SessionOrchestratorResolver>,
}

impl TaskCreateTool {
    pub fn new(resolver: Arc<dyn SessionOrchestratorResolver>) -> Self {
        Self { resolver }
    }
}

#[async_trait]
impl Tool for TaskCreateTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("task.create"),
            description: "Register a new pending task on the current session's task table. \
                          Returns the task id the model must pass to `task.transit`."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "title": {
                        "type": "string",
                        "description": "One-line summary of what the task accomplishes."
                    },
                    "intent_id": {
                        "type": "string",
                        "description": "Optional: link the task to an existing intent id."
                    }
                },
                "required": ["title"],
                "additionalProperties": false
            }),
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let title = args
            .get("title")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::InvalidArguments("title is required".into()))?;
        let intent_id = match args.get("intent_id").and_then(|v| v.as_str()) {
            Some(raw) => Some(raw.parse::<IntentId>().map_err(|e| {
                ToolError::InvalidArguments(format!("intent_id is malformed: {e}"))
            })?),
            None => None,
        };
        let orch = orchestrator_for(ctx, &self.resolver).await?;
        let id = orch.create_task(title.to_string(), intent_id).await;
        Ok(ToolOutput::text(id.to_string(), false))
    }
}

/// `task.transit(task_id, to, [reason])` — move a task between lifecycle
/// states. When `to == running`, §33's dependency gate runs first: an unmet
/// bar returns `ToolError::Other("TASK_GATE_UNMET: ...")` (wire code 1009
/// upstream) and leaves the task in its previous state.
pub struct TaskTransitTool {
    resolver: Arc<dyn SessionOrchestratorResolver>,
}

impl TaskTransitTool {
    pub fn new(resolver: Arc<dyn SessionOrchestratorResolver>) -> Self {
        Self { resolver }
    }
}

#[async_trait]
impl Tool for TaskTransitTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("task.transit"),
            description: "Move a task to a new lifecycle state. Passing `running` triggers \
                          the §33 gate check; a refused start is reported as an error."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "task_id": {
                        "type": "string",
                        "description": "The id returned by `task.create`."
                    },
                    "to": {
                        "type": "string",
                        "enum": ["pending", "running", "blocked", "waiting_approval", "done", "dropped"],
                        "description": "Target state (snake_case, matching `task/state@1`)."
                    },
                    "reason": {
                        "type": "string",
                        "description": "Optional human-readable reason recorded on the event."
                    }
                },
                "required": ["task_id", "to"],
                "additionalProperties": false
            }),
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }

    async fn run(&self, ctx: &ToolContext<'_>, args: JsonValue) -> ToolResult {
        let raw_id = args
            .get("task_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| ToolError::InvalidArguments("task_id is required".into()))?;
        let task_id = raw_id
            .parse::<TaskId>()
            .map_err(|e| ToolError::InvalidArguments(format!("task_id is malformed: {e}")))?;
        let raw_to = args
            .get("to")
            .and_then(|v| v.as_str())
            .ok_or_else(|| ToolError::InvalidArguments("to is required".into()))?;
        let to = parse_task_status(raw_to)?;
        let reason = args
            .get("reason")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let orch = orchestrator_for(ctx, &self.resolver).await?;
        match orch.transit_task(task_id, to, reason, ActorId::new()).await {
            Ok(payload) => Ok(ToolOutput::text(render_transition(&payload), false)),
            // §33: a gate refusal carries the specific wire code 1009; every
            // other error is a plain string. Keep the `TASK_GATE_UNMET` prefix
            // so the model can distinguish "wait / fix upstream" from "you
            // passed a bad id".
            Err(OrchestrationError::Core(harness_core::error::CoreError::TaskGateUnmet(msg))) => {
                Err(ToolError::Other(format!("TASK_GATE_UNMET: {msg}")))
            }
            Err(other) => Err(ToolError::Other(other.to_string())),
        }
    }
}

fn parse_task_status(s: &str) -> std::result::Result<TaskStatus, ToolError> {
    // The JSON-Schema already restricts `to` to the six variants; this parse
    // turns the wire string into the enum. Unknown values are the caller's
    // fault, not a schema violation the pipeline would have caught.
    Ok(match s {
        "pending" => TaskStatus::Pending,
        "running" => TaskStatus::Running,
        "blocked" => TaskStatus::Blocked,
        "waiting_approval" => TaskStatus::WaitingApproval,
        "done" => TaskStatus::Done,
        "dropped" => TaskStatus::Dropped,
        other => {
            return Err(ToolError::InvalidArguments(format!(
                "unknown task status '{other}'"
            )))
        }
    })
}

fn render_transition(payload: &TaskStatePayload) -> String {
    let reason = payload
        .reason
        .as_deref()
        .map(|r| format!(" (reason: {r})"))
        .unwrap_or_default();
    format!(
        "task {} : {:?} -> {:?}{reason}",
        payload.task_id, payload.from, payload.to
    )
}

// ---------------------------------------------------------------------------
// Registration entry-point
// ---------------------------------------------------------------------------

/// Register every available orchestration tool into `registry`.
///
/// Always registers `agent.spawn` (needs only a coordinator). The two task
/// tools (`task.create`, `task.transit`) are added only when `resolver` is
/// `Some` — a host that has not wired an orchestrator-per-session resolver
/// (the CLI subcommand path is fine without one) still gets the spawn tool.
///
/// Returns the names actually added. A duplicate name (a caller registering
/// twice, or a plugin that claimed `task.create` first) is skipped with a warn
/// rather than aborting the batch — mirrors `register_skill_tools`'s discipline
/// so a host layer can call this unconditionally after the builtins.
pub fn register_orchestration_tools(
    registry: &mut ToolRegistry,
    coordinator: Arc<SubAgentCoordinator>,
    cancel: CancellationToken,
) -> Vec<ToolName> {
    register_orchestration_tools_with_orchestrator(registry, coordinator, cancel, None)
}

/// Full form of [`register_orchestration_tools`] with an optional
/// [`SessionOrchestratorResolver`] for the task tools.
pub fn register_orchestration_tools_with_orchestrator(
    registry: &mut ToolRegistry,
    coordinator: Arc<SubAgentCoordinator>,
    cancel: CancellationToken,
    resolver: Option<Arc<dyn SessionOrchestratorResolver>>,
) -> Vec<ToolName> {
    let mut added = Vec::new();
    let spawn: Arc<dyn Tool> = Arc::new(SpawnAgentTool::new(coordinator, cancel));
    try_register(registry, &mut added, spawn);
    if let Some(resolver) = resolver {
        let create: Arc<dyn Tool> = Arc::new(TaskCreateTool::new(Arc::clone(&resolver)));
        try_register(registry, &mut added, create);
        let transit: Arc<dyn Tool> = Arc::new(TaskTransitTool::new(resolver));
        try_register(registry, &mut added, transit);
    }
    added
}

fn try_register(registry: &mut ToolRegistry, added: &mut Vec<ToolName>, tool: Arc<dyn Tool>) {
    let name = tool.schema().name.clone();
    if registry.get(&name).is_some() {
        tracing::warn!(
            tool = %name,
            "an orchestration tool with this name was already registered; the built-in survives"
        );
        return;
    }
    if registry.register(tool).is_ok() {
        added.push(name);
    }
}

// Silence an unused-import warning: `Session` is documented in the trait but
// not directly referenced from an `fn` signature.
#[allow(dead_code)]
fn _session_type_hint(_: Arc<Session>) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spawn_tool_advertises_a_task_string_and_is_not_dangerous() {
        // A coordinator-free schema probe: we only need the tool struct, not
        // a running engine, so construct a dummy Arc that is never called.
        let coord = Arc::new(SubAgentCoordinator::in_memory(
            Arc::new(harness_core::loop_engine::AgentLoop::new(
                Arc::new(harness_llm::MockAdapter::new(vec![])),
                Arc::new(harness_tools::RegistryInvoker::new(
                    harness_tools::shared_registry(ToolRegistry::new()),
                    std::path::Path::new("."),
                    None,
                )),
                &harness_core::config::LlmConfig::default(),
            )),
            Default::default(),
        ));
        let tool = SpawnAgentTool::new(coord, CancellationToken::new());
        let schema = tool.schema();
        assert_eq!(schema.name.as_str(), "agent.spawn");
        assert!(!schema.dangerous && !schema.needs_sandbox && !schema.network);
        assert!(schema.parameters["properties"]["task"]["type"] == "string");
    }

    #[test]
    fn task_transit_parses_the_six_documented_statuses() {
        for raw in [
            "pending",
            "running",
            "blocked",
            "waiting_approval",
            "done",
            "dropped",
        ] {
            assert!(
                parse_task_status(raw).is_ok(),
                "`{raw}` must parse — schema advertises it"
            );
        }
        assert!(parse_task_status("unknown").is_err());
    }
}
