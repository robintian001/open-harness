//! `session/*` methods (§24.2).
//!
//! Turns are started on the shared [`AgentLoop`] and run in the background;
//! their durable events reach the client through `event/subscribe`, while live
//! text deltas stream as `session/delta` notifications on this connection.

use std::sync::Arc;

use harness_core::error::{codes, CoreError};
use harness_core::event::payload::EventPayload;
use harness_core::ids::{BranchId, ScopeId, SessionId};
use harness_core::loop_engine::{TurnOptions, TurnUpdate};
use harness_core::persist::SessionMeta;
use serde_json::{json, Value as Json};

use crate::handlers::Notifier;
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

pub async fn start(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    // An explicit id lets a client resume; otherwise mint a fresh session. Either
    // way the session is created under the *connection's* tenant, never a
    // client-declared scope (§16 scoped-create).
    let session = match params.get("session_id").and_then(|v| v.as_str()) {
        Some(raw) => {
            let id = parse_session_id(raw)?;
            state.manager.open_in(id, scope).await
        }
        None => state.manager.create_in(scope).await,
    }
    .map_err(core_err)?;
    // The manager already gated this; a mismatch here means that invariant broke,
    // so refuse on the wire too rather than leaking the handle (§16).
    require_scope(&session, scope, state.config.auth.scope_tree)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "scope": session.scope().to_string(),
    }))
}

pub async fn get(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let id = required_session_id(&params)?;
    // `get_in` answers SCOPE_DENIED for a session that exists under an
    // unreachable tenant, so an outsider cannot probe which ids exist (§16).
    let session = state
        .manager
        .get_in(id, scope)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;
    let meta = state
        .manager
        .store()
        .meta(id)
        .await
        .map_err(core_err)?
        .unwrap_or_else(|| SessionMeta::new(session.id(), session.scope()));
    Ok(json!({ "session": meta_json(&meta) }))
}

pub async fn list(state: &ServerState, scope: &ScopeId) -> Result<Json, ErrorObject> {
    // Tenancy isolation (§16): a connection only sees the sessions its scope may
    // reach — exact match, or down the tree when `[auth].scope_tree` is on.
    let visible = state.manager.list_in(scope).await.map_err(core_err)?;
    Ok(json!({
        "sessions": visible.iter().map(meta_json).collect::<Vec<_>>(),
    }))
}

pub async fn send(
    state: &ServerState,
    scope: &ScopeId,
    notifier: &Notifier,
    params: Json,
) -> Result<Json, ErrorObject> {
    // §P0-2: during a graceful drain this instance stops accepting new turns. Its
    // `/readyz` already answers 503 so a load balancer routes away, but a direct
    // send is refused with BUSY (1007) rather than starting a turn that could be cut
    // off mid-flight before it finishes persisting.
    if state.is_draining() {
        return Err(ErrorObject::new(codes::BUSY, "server is shutting down"));
    }
    let id = required_session_id(&params)?;
    let text = params
        .get("text")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "text is required"))?
        .to_string();
    let session = state
        .manager
        .get_in(id, scope)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;

    // §34: a send may name a branch instead of the trunk. The refusal must happen here rather
    // than inside the spawned turn, because 1010 is an answer about the caller's request — a
    // client that gets `{"streaming": true}` and then never a delta has nothing to retry.
    let branch = params
        .get("branch")
        .and_then(|v| v.as_str())
        .map(|raw| raw.parse::<BranchId>())
        .transpose()
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad branch: {e}")))?;
    let session = match &branch {
        Some(branch) => {
            let handle = crate::handlers::replay::branch_handle(state, &session, branch).await?;
            handle.ensure_writable().map_err(core_err)?;
            handle
        }
        None => session,
    };
    let branch_label = session.branch().to_string();

    // §22.1: a turn parked on an armed checkpoint still holds the session slot, but
    // the caller's next move is `checkpoint/release` rather than a retry — so the
    // watch is asked before anything that could answer 1007, which is what makes
    // 1011 observable at all (§19 contract test, §24.2). The refusal is the core's
    // decision, so no handler can get the waiting-before-busy ordering wrong
    // independently of the others.
    let watch = state.watch(id);
    watch.ensure_accepting_input().map_err(core_err)?;

    let engine = state.engine.clone();
    let mut handle = engine.start_turn_opts(
        &session,
        &text,
        TurnOptions {
            checkpoints: Some(watch),
            checkpoint_timeout: state.config.session.checkpoint_timeout,
            ..Default::default()
        },
    );
    let note = notifier.clone();
    let registry = state.checkpoints.clone();
    let session_id = id.to_string();
    // §P0-2: count this turn as in-flight for the duration of the spawned task. The
    // guard is moved in and released when the task ends (delta stream closed and the
    // turn joined), which is the signal the drain waits on before closing sockets.
    let turn_guard = state.turn_guard();
    // Run the turn off the request path; deltas stream until the channel closes,
    // then the turn is joined so its outcome (and cancellation) is reaped.
    tokio::spawn(async move {
        let _turn = turn_guard;
        while let Some(update) = handle.updates.recv().await {
            match update {
                TurnUpdate::TextDelta { delta, .. } => {
                    note.notify(
                        "session/delta",
                        json!({"session_id": session_id, "delta": delta}),
                    );
                }
                // §14.3: the log is the authority on a hit, so the registry follows
                // it. Without this a restart could re-arm a gate that was already
                // answered (§15.2 step 5).
                TurnUpdate::Event(ev) => {
                    if let EventPayload::CheckpointHit(hit) = &ev.payload {
                        let status =
                            crate::handlers::checkpoint::status_for_transition(hit.transition);
                        if let Err(e) = registry
                            .set_checkpoint_status(hit.checkpoint_id, status)
                            .await
                        {
                            tracing::warn!(
                                error = %e,
                                "checkpoint registry did not follow the event log"
                            );
                        }
                    }
                }
                _ => {}
            }
        }
        let _ = handle.join().await;
    });
    Ok(json!({ "session_id": id.to_string(), "branch": branch_label, "streaming": true }))
}

pub async fn cancel(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let id = required_session_id(&params)?;
    if let Some(session) = state.manager.get_in(id, scope).await.map_err(core_err)? {
        require_scope(&session, scope, state.config.auth.scope_tree)?;
    }
    let cancelled = state.manager.cancel(id).await.map_err(core_err)?;
    Ok(json!({ "cancelled": cancelled }))
}

pub async fn export(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    use base64::Engine;
    let id = required_session_id(&params)?;
    let session = state
        .manager
        .get_in(id, scope)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;
    require_scope(&session, scope, state.config.auth.scope_tree)?;
    // Through the handle, not the store: the stream is sealed with a
    // `session/end-seed@1` frame that states what it derives (§17.2).
    let bytes = session.export_jsonl().await.map_err(core_err)?;
    let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
    Ok(json!({ "session_id": id.to_string(), "format": "jsonl", "base64": b64 }))
}

/// A `Session`'s scope must be reachable from the connection's tenant (§16,
/// §24.2 SCOPE_DENIED). Off by default this is exact equality; with
/// `[auth].scope_tree` an ancestor may also reach down the scope tree (§27).
pub fn require_scope(
    session: &Arc<harness_core::Session>,
    want: &ScopeId,
    tree: bool,
) -> Result<(), ErrorObject> {
    if want.can_access(&session.scope(), tree) {
        Ok(())
    } else {
        Err(ErrorObject::new(
            codes::SCOPE_DENIED,
            "session belongs to another scope",
        ))
    }
}

fn parse_session_id(raw: &str) -> Result<SessionId, ErrorObject> {
    raw.parse::<SessionId>().map_err(|e| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("bad session_id: {e}"),
        )
    })
}

fn required_session_id(params: &Json) -> Result<SessionId, ErrorObject> {
    let raw = params
        .get("session_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "session_id is required"))?;
    parse_session_id(raw)
}

fn meta_json(m: &SessionMeta) -> Json {
    json!({
        "session_id": m.session_id.to_string(),
        "scope": m.scope.to_string(),
        "created_at": m.created_at,
        "last_flush_seq": m.last_flush_seq,
        "status": m.status.as_str(),
        "input_tokens": m.input_tokens,
        "output_tokens": m.output_tokens,
    })
}

pub(crate) fn core_err(e: CoreError) -> ErrorObject {
    match e {
        CoreError::SessionNotFound(s) => ErrorObject::new(codes::SESSION_NOT_FOUND, s),
        CoreError::Busy => ErrorObject::new(codes::BUSY, "a turn is already running"),
        CoreError::UnknownTool(t) => ErrorObject::new(codes::TOOL_NOT_FOUND, t),
        CoreError::ScopeDenied(s) => ErrorObject::new(codes::SCOPE_DENIED, s),
        // §22.1: the session is reachable but parked, which is not the same as busy
        // — the caller has something to release (§24.2).
        CoreError::CheckpointWaiting(s) => ErrorObject::new(codes::CHECKPOINT_WAITING, s),
        // Neither has a code of its own in §24.2; both are the caller's bad anchor.
        CoreError::CheckpointNotFound(s) => ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("no such checkpoint: {s}"),
        ),
        // §32 / §24.2: "nobody owns this line" is an answer, not a failure, so it has
        // its own code instead of being folded into 1002 or an empty list.
        CoreError::AttributionMiss(s) => ErrorObject::new(codes::ATTRIBUTION_MISS, s),
        // §33 / §24.2: 1009 carries both readings — a bar that is not green and a
        // verification nobody ever ran (the table folds `TASK_NOT_FOUND` in). The
        // messages differ, the code does not, and only `GateLedger` words them.
        CoreError::TaskGateUnmet(s) | CoreError::TaskNotFound(s) => {
            ErrorObject::new(codes::TASK_GATE_UNMET, s)
        }
        // A level the deployment does not advertise, or a runner that could not start:
        // a caller/config mistake rather than a verdict about a task, so it keeps the
        // standard -32602 instead of borrowing 1009 (§33).
        CoreError::Gate(s) => ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, s),
        // §34 / §24.2: 1010 is an adjudication like 1009 — the session is reachable and the
        // branch exists, it just does not take writes before promotion. A *failed* replay is
        // the opposite: nothing the caller can act on beyond the message, so it joins
        // `CoreError::Gate` at -32602 rather than borrowing a code §24.2 does not list.
        CoreError::ReplayReadonly(s) => ErrorObject::new(codes::REPLAY_READONLY, s),
        CoreError::Replay(s) => ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, s),
        // §14.1 / §24.2: a revise against a base version behind the head is 1008, not a
        // silent fork of the intent chain — the caller must re-read the head first. Only
        // `intent/update` produces it.
        CoreError::IntentVersionStale(s) => ErrorObject::new(codes::INTENT_VERSION_STALE, s),
        CoreError::EventNotFound(s) => {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("no such event: {s}"))
        }
        other => ErrorObject::new(jsonrpc_codes::INTERNAL_ERROR, other.to_string()),
    }
}
