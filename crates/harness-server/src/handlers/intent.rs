//! `intent/*` methods (§24.1: `create` / `get` / `list` / `update`, §14.1).
//!
//! An intent version is immutable once written — `update` does not edit the head, it
//! appends a new version that supersedes it (§14.1). The read projection lives on the
//! per-session [`Orchestrator`] (`state.orchestrator`), while the durable record is the
//! `intent/version@1` events the orchestrator appends, so a replay rebuilds the table
//! (§15.2). Every method is scoped through the session handle it resolves first: an
//! intent has no existence outside the session that agreed to it, so cross-tenant access
//! is refused at the session boundary (1003) before any intent lookup happens (§16).

use std::sync::Arc;

use harness_core::error::CoreError;
use harness_core::event::payload::IntentSource;
use harness_core::ids::IntentId;
use harness_core::Session;
use harness_orchestration::{Intent, OrchestrationError, Orchestrator};
use serde_json::{json, Value as Json};

use crate::handlers::session::{core_err, require_scope};
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// Resolve the request's session (scope-checked) and take its live intent/task store.
/// Shared by the `intent/*` and `task/*` groups (§24.1) — both answer from the same
/// per-session projection, so the tenant gate is written once here rather than per method.
pub(crate) async fn target(
    state: &ServerState,
    scope: &harness_core::ids::ScopeId,
    params: &Json,
) -> Result<(Arc<Session>, Arc<Orchestrator>), ErrorObject> {
    use harness_core::ids::SessionId;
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
        .ok_or_else(|| {
            ErrorObject::new(
                harness_core::error::codes::SESSION_NOT_FOUND,
                "no such session",
            )
        })?;
    require_scope(&session, scope, state.config.auth.scope_tree)?;
    let orch = state.orchestrator(session.clone());
    Ok((session, orch))
}

/// §14: an orchestration error has no code of its own except the ones `CoreError`
/// already carries. A `Core` variant defers to the shared `core_err` (so 1008 keeps its
/// code); "no such intent/task" and an illegal transition are the caller's bad anchor,
/// reported as invalid-params rather than borrowing a §24.2 verdict code.
pub(crate) fn orch_err(e: OrchestrationError) -> ErrorObject {
    match e {
        OrchestrationError::Core(inner) => core_err(inner),
        other => ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, other.to_string()),
    }
}

fn parse_intent_id(raw: &str) -> Result<IntentId, ErrorObject> {
    raw.parse::<IntentId>()
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad intent_id: {e}")))
}

/// Accept a snake_case `IntentSource` name, defaulting to `user_edit` when the caller
/// omits it — a human editing the statement through the panel is the common case.
fn intent_source(params: &Json) -> Result<IntentSource, ErrorObject> {
    match params.get("source") {
        None => Ok(IntentSource::UserEdit),
        Some(v) => serde_json::from_value::<IntentSource>(v.clone()).map_err(|_| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("unknown intent source: {v}"),
            )
        }),
    }
}

/// `intent/create(session_id, statement[, source])` — agree to a v1 intent (§14.1).
pub async fn create(
    state: &ServerState,
    scope: &harness_core::ids::ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let (_session, orch) = target(state, scope, &params).await?;
    let statement = params
        .get("statement")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "statement is required"))?;
    let source = intent_source(&params)?;
    let (id, payload) = orch
        .create_intent(statement, source)
        .await
        .map_err(orch_err)?;
    Ok(json!({
        "intent_id": id.to_string(),
        "version": payload.version.get(),
        "source": source_name(&source),
        "supersedes": null,
    }))
}

/// `intent/get(session_id, intent_id)` — the full revision chain plus its head (§14.1).
pub async fn get(
    state: &ServerState,
    scope: &harness_core::ids::ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let (_session, orch) = target(state, scope, &params).await?;
    let raw = params
        .get("intent_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "intent_id is required"))?;
    let id = parse_intent_id(raw)?;
    let intent = orch.intent(id).await.ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("no such intent: {id}"),
        )
    })?;
    Ok(stated(&intent))
}

/// `intent/list(session_id)` — every intent this session has agreed to (§14.1).
pub async fn list(
    state: &ServerState,
    scope: &harness_core::ids::ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let (session, orch) = target(state, scope, &params).await?;
    let intents = orch.list_intents().await;
    Ok(json!({
        "session_id": session.id().to_string(),
        "count": intents.len(),
        "intents": intents.iter().map(stated).collect::<Vec<_>>(),
    }))
}

/// `intent/update(session_id, intent_id, statement, intent_version[, source])` — append a
/// superseding version, guarded by optimistic concurrency (§14.1).
///
/// The caller states the `intent_version` it read. If it is behind the head the revise
/// would silently fork the chain, so it is refused with **1008** `INTENT_VERSION_STALE` —
/// the code's only production point. A version ahead of the head is a bad anchor
/// (invalid-params), never a jump forward in the log.
pub async fn update(
    state: &ServerState,
    scope: &harness_core::ids::ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let (_session, orch) = target(state, scope, &params).await?;
    let raw = params
        .get("intent_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "intent_id is required"))?;
    let id = parse_intent_id(raw)?;
    let statement = params
        .get("statement")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "statement is required"))?;
    let base = params
        .get("intent_version")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "intent_version is required")
        })?;
    let base = u32::try_from(base).map_err(|_| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("intent_version out of range: {base}"),
        )
    })?;
    let source = intent_source(&params)?;

    let intent = orch.intent(id).await.ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("no such intent: {id}"),
        )
    })?;
    let head = intent.head().map(|r| r.version).ok_or_else(|| {
        ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "intent has no revisions")
    })?;

    if base < head.get() {
        return Err(core_err(CoreError::IntentVersionStale(format!(
            "intent {id} is at v{}, update named stale base v{}",
            head.get(),
            base
        ))));
    }
    if base > head.get() {
        return Err(ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("intent_version v{} is ahead of head v{}", base, head.get()),
        ));
    }

    let payload = orch
        .revise_intent(id, statement, source)
        .await
        .map_err(orch_err)?;
    Ok(json!({
        "intent_id": payload.intent_id.to_string(),
        "version": payload.version.get(),
        "source": source_name(&payload.source),
        "supersedes": payload.supersedes.map(|v| v.get()),
    }))
}

/// The §14.1 read shape: the whole revision chain plus a pointer at the head, so a panel
/// can render the statement and its lineage without a second call.
fn stated(intent: &Intent) -> Json {
    let head = intent.head().map(|r| r.version.get());
    json!({
        "intent_id": intent.id.to_string(),
        "head": head,
        "revisions": intent.revisions.iter().map(|r| json!({
            "version": r.version.get(),
            "statement": r.statement,
            "supersedes": r.supersedes.map(|v| v.get()),
            "source": source_name(&r.source),
        })).collect::<Vec<_>>(),
    })
}

fn source_name(source: &IntentSource) -> &'static str {
    match source {
        IntentSource::UserEdit => "user_edit",
        IntentSource::ApprovalReject => "approval_reject",
        IntentSource::RegressionFeedback => "regression_feedback",
    }
}
