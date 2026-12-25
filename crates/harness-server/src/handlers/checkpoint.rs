//! `checkpoint/*` methods (§24.1: `set` / `clear` / `release`).
//!
//! A checkpoint is a breakpoint on an event that already exists (§22.1, D6): the
//! anchor is an `event_id` the caller read back, and the running turn consults it
//! before writing its next event. That ordering is what the three methods rely on:
//!
//!   * `set` refuses an anchor that does not resolve in this session — accepting one
//!     would park a turn on an event that can never be last in the log;
//!   * `release` answers the suspension a turn is *actually* in. A checkpoint that
//!     is armed but has not fired yet reports `released: false` rather than
//!     pretending to wake something;
//!   * every method is gated on the connection's tenant first, so one tenant cannot
//!     hold another's run (§16 → 1003).

use harness_core::checkpoint::{Checkpoint, CheckpointStatus, ReleaseDirective};
use harness_core::error::{codes, CoreError};
use harness_core::event::payload::{CheckpointNext, CheckpointTransition};
use harness_core::ids::{ActorId, CheckpointId, EventId, ScopeId, SessionId};
use serde_json::{json, Value as Json};

use crate::handlers::session::require_scope;
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// `checkpoint/set(session_id, at_event_id[, actor])` — arm a suspension point.
pub async fn set(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let session = target_session(state, scope, &params).await?;
    let raw = params
        .get("at_event_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "at_event_id is required")
        })?;
    let at = raw.parse::<EventId>().map_err(|e| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("bad at_event_id: {e}"),
        )
    })?;
    // The anchor has to name a persisted event, or the turn can never recognise it
    // (§22.1). An id from another session resolves to nothing, which also stops a
    // caller from smuggling in an anchor it read somewhere else.
    if session.resolve_event(at).await.map_err(core_err)?.is_none() {
        return Err(ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("no such event in this session: {raw}"),
        ));
    }
    let actor = match params.get("actor").and_then(|v| v.as_str()) {
        Some(raw) => raw.parse::<ActorId>().map_err(|e| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad actor: {e}"))
        })?,
        None => ActorId::new(),
    };
    let cp = Checkpoint::armed(session.id(), at, actor);
    state.checkpoints.arm(&cp).await.map_err(core_err)?;
    // Hand it to the live turn as well; without this the durable row only takes
    // effect after a restart (§15.2 step 5 is the other half).
    state.watch(session.id()).arm(cp.clone());
    Ok(json!({
        "checkpoint_id": cp.id.to_string(),
        "session_id": session.id().to_string(),
        "at_event_id": cp.at_event_id.to_string(),
        "status": cp.status.as_str(),
    }))
}

/// `checkpoint/clear(checkpoint_id)` — drop the anchor without letting the run go.
pub async fn clear(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let cp = lookup(state, scope, &params).await?;
    let cleared = state.checkpoints.clear(cp.id).await.map_err(core_err)?;
    // Wakes a turn parked on it through the `Abandon` branch — the conservative one,
    // so clearing never quietly resumes a run (§22.1).
    state.watch(cp.session_id).clear(cp.id);
    Ok(json!({
        "checkpoint_id": cp.id.to_string(),
        "cleared": cleared,
        "status": CheckpointStatus::Cleared.as_str(),
    }))
}

/// `checkpoint/release(checkpoint_id, next[, text])` — answer a parked turn.
///
/// `next` is §14.3's three-way choice: `continue` (or its code-side name `advance`)
/// resumes the original path, `insert` resumes it behind one added
/// `user/message@1`, and `stop` ends the turn as `stopped`.
pub async fn release(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let cp = lookup(state, scope, &params).await?;
    let next = params
        .get("next")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "next is required"))?;
    let text = params
        .get("text")
        .or_else(|| params.get("instruction"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let directive = match next {
        "continue" | "advance" | "insert" => ReleaseDirective::Advance { text },
        "stop" | "hold" => ReleaseDirective::Stop,
        other => {
            return Err(ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("next must be continue | insert | stop, got {other}"),
            ))
        }
    };
    let accepted = state.watch(cp.session_id).release(cp.id, directive.clone());
    // The durable row follows the answer, so a restart does not re-arm a gate that
    // has already been granted (§15.2 step 5 must not hand out a second release).
    let status = if accepted {
        CheckpointStatus::Released
    } else {
        cp.status
    };
    if accepted {
        state
            .checkpoints
            .set_checkpoint_status(cp.id, status)
            .await
            .map_err(core_err)?;
    }
    Ok(json!({
        "checkpoint_id": cp.id.to_string(),
        "released": accepted,
        "status": status.as_str(),
        "next": match directive.as_next() {
            CheckpointNext::Advance => "advance",
            CheckpointNext::Hold => "hold",
        },
    }))
}

/// Resolve `params.session_id` to a session the caller may touch (§16), refusing a
/// cross-tenant or unknown session with the codes §24.2 already defines.
async fn target_session(
    state: &ServerState,
    scope: &ScopeId,
    params: &Json,
) -> Result<std::sync::Arc<harness_core::Session>, ErrorObject> {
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

/// Load a checkpoint by id and check its session belongs to this tenant. An unknown
/// id is invalid params (§14.3 has no code of its own); a foreign one is 1003.
async fn lookup(
    state: &ServerState,
    scope: &ScopeId,
    params: &Json,
) -> Result<Checkpoint, ErrorObject> {
    let raw = params
        .get("checkpoint_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "checkpoint_id is required")
        })?;
    let id: CheckpointId = raw.parse().map_err(|e| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("bad checkpoint_id: {e}"),
        )
    })?;
    let cp = state
        .checkpoints
        .get(id)
        .await
        .map_err(core_err)?
        .ok_or_else(|| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("no such checkpoint: {raw}"),
            )
        })?;
    let session = state
        .manager
        .get_in(cp.session_id, scope)
        .await
        .map_err(core_err)?
        .ok_or_else(|| {
            ErrorObject::new(codes::SCOPE_DENIED, "checkpoint belongs to another scope")
        })?;
    require_scope(&session, scope, state.config.auth.scope_tree).map_err(|_| {
        ErrorObject::new(codes::SCOPE_DENIED, "checkpoint belongs to another scope")
    })?;
    Ok(cp)
}

/// §22.1: the loop records a hit as an event; this is what turns that event back into
/// the registry's row state, so `checkpoint/get`-style reads and a restart agree.
pub fn status_for_transition(transition: CheckpointTransition) -> CheckpointStatus {
    match transition {
        CheckpointTransition::Hit => CheckpointStatus::Hit,
        CheckpointTransition::Released => CheckpointStatus::Released,
        CheckpointTransition::Cleared => CheckpointStatus::Cleared,
    }
}

/// Map a failure onto the §24.2 / JSON-RPC codes, delegating the session-level
/// cases so the `-32602` decisions above and the shared mapper cannot drift apart.
pub fn core_err(e: CoreError) -> ErrorObject {
    match e {
        CoreError::CheckpointNotFound(s) => ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("no such checkpoint: {s}"),
        ),
        CoreError::EventNotFound(s) => {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("no such event: {s}"))
        }
        other => crate::handlers::session::core_err(other),
    }
}
