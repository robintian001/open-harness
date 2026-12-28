//! `task/*` methods (§24.1: `list` / `get` / `state/set`, §14.2).
//!
//! Tasks are the second §14 read projection; like intents their durable record is the
//! event stream (`task/state@1`) the orchestrator appends. §24.1 deliberately has **no
//! `task/create`** here: a task is born from the loop or a sub-agent hand-off, not from a
//! panel call, so the RPC surface only reads the table and moves an existing task between
//! lifecycle states. The one transition with a side effect — into `running` — is where §33's
//! gate intercepts, surfacing **1009** before the table changes (§19 gate-dependency contract).
//!
//! Scoped through the session exactly as `intent/*` is: a task has no identity outside the
//! session that created it, so a cross-tenant caller is stopped at the session (1003).

use harness_core::event::payload::TaskStatus;
use harness_core::ids::{ActorId, ScopeId, TaskId};
use serde_json::{json, Value as Json};

use crate::handlers::intent::{orch_err, target};
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

fn parse_task_id(raw: &str) -> Result<TaskId, ErrorObject> {
    raw.parse::<TaskId>()
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad task_id: {e}")))
}

/// `task/list(session_id[, limit])` — the session's tasks, newest-first-irrelevant: the
/// store returns them title-then-id so a panel sees a stable order across polls (§14.2).
pub async fn list(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let (session, orch) = target(state, scope, &params).await?;
    let mut tasks = orch.list_tasks().await;
    if let Some(limit) = params.get("limit").and_then(|v| v.as_u64()) {
        tasks.truncate(usize::try_from(limit).unwrap_or(tasks.len()));
    }
    Ok(json!({
        "session_id": session.id().to_string(),
        "count": tasks.len(),
        "tasks": tasks.iter().map(stated).collect::<Vec<_>>(),
    }))
}

/// `task/get(session_id, task_id)` — one task, or invalid-params if this session never had it.
pub async fn get(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let (_session, orch) = target(state, scope, &params).await?;
    let raw = params
        .get("task_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "task_id is required"))?;
    let id = parse_task_id(raw)?;
    let task = orch.task(id).await.ok_or_else(|| {
        ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("no such task: {id}"))
    })?;
    Ok(stated(&task))
}

/// `task/state/set(session_id, task_id, to[, reason][, actor])` — move a task to `to` (§14.2).
///
/// Moving *into* `running` runs §33's gate check first, so a task whose upstream bar is not
/// green is refused with **1009** and stays `pending` — the transition never reaches the
/// table, and no `task/state@1` claims a start the gates forbid.
pub async fn state_set(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let (_session, orch) = target(state, scope, &params).await?;
    let raw = params
        .get("task_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "task_id is required"))?;
    let id = parse_task_id(raw)?;
    let to = params
        .get("to")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "to is required"))?;
    let to: TaskStatus = serde_json::from_value(Json::String(to.to_string())).map_err(|_| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("unknown task status: {to}"),
        )
    })?;
    let reason = params
        .get("reason")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    // An actor is whoever the caller names; absent that, the transition is attributed to a
    // fresh anonymous principal rather than pretending to be a known agent (§18 audit honesty).
    let actor = match params.get("actor").and_then(|v| v.as_str()) {
        Some(s) => s.parse::<ActorId>().map_err(|e| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad actor: {e}"))
        })?,
        None => ActorId::new(),
    };
    let payload = orch
        .transit_task(id, to, reason, actor)
        .await
        .map_err(orch_err)?;
    Ok(json!({
        "task_id": payload.task_id.to_string(),
        "from": status_name(&payload.from),
        "to": status_name(&payload.to),
        "reason": payload.reason,
        "actor": payload.actor.to_string(),
    }))
}

fn stated(task: &harness_orchestration::Task) -> Json {
    json!({
        "task_id": task.id.to_string(),
        "title": task.title,
        "status": status_name(&task.status),
        "assignee": task.assignee.map(|a| a.to_string()),
        "session_id": task.session_id.map(|s| s.to_string()),
        "intent_id": task.intent_id.map(|i| i.to_string()),
    })
}

fn status_name(status: &TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending => "pending",
        TaskStatus::Running => "running",
        TaskStatus::Blocked => "blocked",
        TaskStatus::WaitingApproval => "waiting_approval",
        TaskStatus::Done => "done",
        TaskStatus::Dropped => "dropped",
    }
}
