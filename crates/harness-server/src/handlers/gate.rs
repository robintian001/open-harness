//! `gate/*` methods (§24.1: `run` / `status` / `list`, §33).
//!
//! The three methods split the same way §33 splits the runner: one call executes, two
//! calls read. Only `gate/run` reaches the machine, and it reaches it through
//! [`ServerState::gates`] — the runner the server built over the *same* sandbox the tool
//! pipeline runs in, so the gate is not a second, less-confined exec path (§33 "门禁 =
//! CI 微化" would be false otherwise).
//!
//! 1009 has exactly one wording in the tree ([`GateLedger::require_can_start`]) and this
//! handler never repeats it: it forwards the ledger's answer and, on the read side,
//! reports the unmet bar as the structured [`TaskDependency`] plus the sentence core
//! already wrote for it. A caller that wants to *block* a start asks the DAG owner
//! (`task/state/set`, §22) — the gate group's job is to say what is green, red, skipped
//! or still amber, and why (§19's adjudication contract).
//!
//! An unadvertised level is `-32602`, not 1009 ([`CoreError::Gate`]): being asked to run
//! L3 in a deployment that does not advertise it is a caller/config mistake, whereas 1009
//! is a verdict about a task. §24.2 folds `TASK_NOT_FOUND` and `TASK_GATE_UNMET` into the
//! one code, so a missing `verification_id` answers 1009 as well.

use std::sync::Arc;

use harness_core::error::codes;
use harness_core::gate::{GateLevel, GateRunner, TaskDependency, VerificationRun};
use harness_core::ids::{ScopeId, SessionId, TaskId, VerificationId};
use harness_core::session::Session;
use serde_json::{json, Value as Json};

use crate::handlers::session::{core_err, require_scope};
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// `gate/run(session_id, task_id, level[, kinds][, requires])` — execute one level for
/// one task and land one `gate/result@1` per command (§33).
///
/// `requires` re-registers the task's DAG bars, which are deliberately **not** rows:
/// the graph belongs to whoever drives it, so a session reopened after a restart has
/// its verdicts back from the table and not its edges (§33, §15.2 step 5's checkpoint
/// analogy). A caller that owns the graph passes it again here — or through
/// `Orchestrator::require_gate` in-process — and gets the 1009 answer for free.
pub async fn run(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let task = task_id(&params)?;
    let level = level(&params)?;
    let kinds = kinds(&params)?;
    let bars = requires(&params, task, level)?;
    for bar in &bars {
        // Idempotent by construction: the same edge twice is one bar, so a caller that
        // re-registers on every run cannot stack the block list.
        session.gates().depend(*bar);
    }
    let report = session
        .run_gate(
            task,
            level,
            kinds.as_deref(),
            state.gates.as_ref() as &dyn GateRunner,
        )
        .await
        .map_err(core_err)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "task_id": task,
        "level": level,
        "verdict": report.verdict(),
        "passed": report.passed(),
        "duration_ms": report.total_duration_ms(),
        "runs": stated_all(&report.runs)?,
        "regressions": stated_all(&report.regressions)?,
        "bars": bars_of(session.gates().blockers(task)),
        // The run just executed may itself be green and the task still blocked: §33's
        // bar sits on the *upstream*, and mixing the two would read as "your gate is
        // red" when it is somebody else's that is.
        "blocked": blocked_of(&session, task),
    }))
}

/// `gate/status(session_id, verification_id)` — one run by id (§33).
pub async fn status(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let id = params
        .get("verification_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "verification_id is required")
        })?;
    let id: VerificationId = id.parse().map_err(|e| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("bad verification_id: {e}"),
        )
    })?;
    // Ledger first, then the `verification_runs` rows, then 1009: a run this process
    // executed and a run a previous one left behind are the same fact (§15.2).
    let run = session.gate_status(id).await.map_err(core_err)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "verification_id": run.id,
        "task_id": run.task_id,
        "status": run.status,
        "verdict": run.verdict(),
        "run": stated(&run)?,
    }))
}

/// `gate/list(session_id[, task_id][, level][, limit])` — the runs, newest first, plus
/// the bars the task is waiting on (what a task panel's gate strip reads).
pub async fn list(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let task = match params.get("task_id").and_then(|v| v.as_str()) {
        Some(raw) => Some(parse_task(raw)?),
        None => None,
    };
    let level = match params.get("level").and_then(|v| v.as_str()) {
        Some(raw) => Some(parse_level(raw)?),
        None => None,
    };
    // 50 mirrors the other list methods; a caller that wants more asks for it.
    let limit = params
        .get("limit")
        .and_then(|v| v.as_u64())
        .unwrap_or(50)
        .clamp(1, 500) as u32;
    let runs = session
        .gate_history(task, level, limit)
        .await
        .map_err(core_err)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "count": runs.len(),
        "runs": stated_all(&runs)?,
        // Levels the deployment runs at all, so a panel can tell "no row" from "never
        // advertised" instead of showing both as an empty strip.
        "advertised": session.gates().config().levels,
        "enabled": session.gates().is_enabled(),
        "bars": task
            .map(|t| bars_of(session.gates().blockers(t)))
            .unwrap_or_default(),
        "blocked": task
            .and_then(|t| blocked_of(&session, t))
            .unwrap_or(Json::Null),
    }))
}

/// The row on the wire.
///
/// Serialised from [`VerificationRun`] itself rather than restated field by field: the
/// struct *is* the §33 row, so a new field lands here without a second edit that could
/// disagree with the table and the event. Three keys are then settled by hand:
///   * the row's own field is `id`, while every other surface — §17.3's payload and this
///     group's own `verification_id` param — spells it out, so the short name is kept off
///     the wire rather than making a consumer learn two spellings for one uuid;
///   * `verdict`, which an open run does not have (`null`, the reason §17.3 lists no
///     pending verdict);
///   * `command_line`, the argv in the spelling CI uses, next to the structured command.
fn stated(run: &VerificationRun) -> Result<Json, ErrorObject> {
    let mut j = serde_json::to_value(run)
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INTERNAL_ERROR, format!("gate row: {e}")))?;
    if let Some(o) = j.as_object_mut() {
        if let Some(id) = o.remove("id") {
            o.insert("verification_id".into(), id);
        }
        o.insert("verdict".into(), json!(run.verdict()));
        o.insert("command_line".into(), json!(run.command.display()));
    }
    Ok(j)
}

fn stated_all(runs: &[VerificationRun]) -> Result<Vec<Json>, ErrorObject> {
    runs.iter().map(stated).collect()
}

/// One bar, named two ways: [`TaskDependency::describe`] as the short label, and — for the
/// bar that actually holds the task — the sentence 1009 will carry if it starts anyway.
/// Both come from core, so a panel's amber strip and a refused start cannot say two
/// different things (§19).
fn blocked_of(session: &Session, task: TaskId) -> Option<Json> {
    let (dep, reason) = session.gates().blocker(task)?;
    Some(bar(dep, Some(reason)))
}

fn bar(dep: TaskDependency, reason: Option<String>) -> Json {
    json!({
        "task_id": dep.task_id,
        "requires": dep.requires,
        "gate": dep.gate,
        "summary": dep.describe(),
        "reason": reason,
    })
}

fn bars_of(deps: Vec<TaskDependency>) -> Vec<Json> {
    // Cleared bars are listed without a sentence: there is nothing to refuse.
    deps.into_iter().map(|d| bar(d, None)).collect()
}

fn task_id(params: &Json) -> Result<TaskId, ErrorObject> {
    parse_task(
        params
            .get("task_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "task_id is required")
            })?,
    )
}

fn parse_task(raw: &str) -> Result<TaskId, ErrorObject> {
    raw.parse::<TaskId>()
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad task_id: {e}")))
}

fn level(params: &Json) -> Result<GateLevel, ErrorObject> {
    parse_level(
        params
            .get("level")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "level is required (l0..l3)")
            })?,
    )
}

/// Accepts the `l1` / `L1` spellings core's [`GateLevel::parse`] takes, and says what a
/// bad value is rather than falling back to a level nobody asked for: running L0 because
/// the caller typo'd `Lθ` would report a green light for a command that never ran.
fn parse_level(raw: &str) -> Result<GateLevel, ErrorObject> {
    GateLevel::parse(raw).ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("unknown gate level: {raw} (expected l0..l3)"),
        )
    })
}

fn kinds(params: &Json) -> Result<Option<Vec<harness_core::gate::GateKind>>, ErrorObject> {
    let Some(list) = params.get("kinds") else {
        return Ok(None);
    };
    let mut out = Vec::new();
    for raw in list.as_array().ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            "kinds must be an array of strings",
        )
    })? {
        let s = raw.as_str().ok_or_else(|| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("kind must be a string, got {raw}"),
            )
        })?;
        out.push(harness_core::gate::GateKind::parse(s).ok_or_else(|| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("unknown gate kind: {s}"),
            )
        })?);
    }
    // An explicit `[]` is a filter that matches nothing, and `plan` would turn it into a
    // `skipped` run. `None` means "everything at this level", which is what a caller who
    // left the field out asked for — so an empty list is refused rather than guessed at.
    if out.is_empty() {
        return Err(ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            "kinds is empty: omit the field to run every command at the level",
        ));
    }
    Ok(Some(out))
}

fn requires(
    params: &Json,
    task: TaskId,
    gate: GateLevel,
) -> Result<Vec<TaskDependency>, ErrorObject> {
    let Some(list) = params.get("requires") else {
        return Ok(Vec::new());
    };
    let arr = list.as_array().ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            "requires must be an array of task ids",
        )
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for raw in arr {
        let s = raw.as_str().ok_or_else(|| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("required task must be a string, got {raw}"),
            )
        })?;
        let requires = parse_task(s)?;
        if requires == task {
            // A task that gates itself can never start, and the ledger would report it
            // as "its newest run is running" forever. Refuse the edge at the door.
            return Err(ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("task {task} cannot require its own gate"),
            ));
        }
        out.push(TaskDependency::new(task, requires, gate));
    }
    Ok(out)
}

/// Resolve the session the call is about, gated on the connection's tenant first
/// (§27): a gate run executes commands in the workspace, so it is the least method
/// on this server that may answer to a caller who cannot see the session.
async fn target(
    state: &ServerState,
    scope: &ScopeId,
    params: &Json,
) -> Result<Arc<Session>, ErrorObject> {
    let raw = params
        .get("session_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "session_id is required"))?;
    let id: SessionId = raw.parse().map_err(|e| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("bad session_id: {e}"),
        )
    })?;
    let session = state
        .manager
        .get_in(id, scope)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;
    require_scope(&session, scope, state.config.auth.scope_tree)?;
    Ok(session)
}
