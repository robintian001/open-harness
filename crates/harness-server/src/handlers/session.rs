//! `session/*` methods (§24.2).
//!
//! Turns are started on the shared [`AgentLoop`] and run in the background;
//! their durable events reach the client through `event/subscribe`, while live
//! text deltas stream as `session/delta` notifications on this connection.

use std::sync::Arc;

use harness_core::error::{codes, CoreError};
use harness_core::ids::{ScopeId, SessionId};
use harness_core::loop_engine::TurnUpdate;
use harness_core::persist::SessionMeta;
use serde_json::{json, Value as Json};

use crate::handlers::Notifier;
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

pub async fn start(state: &ServerState, params: Json) -> Result<Json, ErrorObject> {
    // An explicit id lets a client resume; otherwise mint a fresh session.
    let session = match params.get("session_id").and_then(|v| v.as_str()) {
        Some(raw) => {
            let id = parse_session_id(raw)?;
            state.manager.open(id).await
        }
        None => state.manager.create().await,
    }
    .map_err(core_err)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "scope": session.scope().to_string(),
    }))
}

pub async fn get(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let id = required_session_id(&params)?;
    let session = state
        .manager
        .get(id)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;
    require_scope(&session, scope)?;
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
    let metas = state.manager.list().await.map_err(core_err)?;
    // Tenancy read-isolation (§16): a connection only sees sessions in its own
    // scope. Full scoped-create is an M6 item; this is the M5 starting surface.
    let visible: Vec<_> = metas.iter().filter(|m| m.scope == *scope).collect();
    Ok(json!({
        "sessions": visible.iter().map(|m| meta_json(m)).collect::<Vec<_>>(),
    }))
}

pub async fn send(
    state: &ServerState,
    scope: &ScopeId,
    notifier: &Notifier,
    params: Json,
) -> Result<Json, ErrorObject> {
    let id = required_session_id(&params)?;
    let text = params
        .get("text")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "text is required"))?
        .to_string();
    let session = state
        .manager
        .get(id)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;
    require_scope(&session, scope)?;

    let engine = state.engine.clone();
    let mut handle = engine.start_turn(&session, &text);
    let note = notifier.clone();
    let session_id = id.to_string();
    // Run the turn off the request path; deltas stream until the channel closes,
    // then the turn is joined so its outcome (and cancellation) is reaped.
    tokio::spawn(async move {
        while let Some(update) = handle.updates.recv().await {
            if let TurnUpdate::TextDelta { delta, .. } = update {
                note.notify(
                    "session/delta",
                    json!({"session_id": session_id, "delta": delta}),
                );
            }
        }
        let _ = handle.join().await;
    });
    Ok(json!({ "session_id": id.to_string(), "streaming": true }))
}

pub async fn cancel(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let id = required_session_id(&params)?;
    if let Some(session) = state.manager.get(id).await.map_err(core_err)? {
        require_scope(&session, scope)?;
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
        .get(id)
        .await
        .map_err(core_err)?
        .ok_or_else(|| ErrorObject::new(codes::SESSION_NOT_FOUND, "no such session"))?;
    require_scope(&session, scope)?;
    let bytes = state.manager.export_jsonl(id).await.map_err(core_err)?;
    let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
    Ok(json!({ "session_id": id.to_string(), "format": "jsonl", "base64": b64 }))
}

/// A `Session`'s scope must match the connection's tenancy partition; a
/// mismatch is a cross-scope refusal (§16, §24.2 SCOPE_DENIED).
pub fn require_scope(
    session: &Arc<harness_core::Session>,
    want: &ScopeId,
) -> Result<(), ErrorObject> {
    if session.scope() == *want {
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

fn core_err(e: CoreError) -> ErrorObject {
    match e {
        CoreError::SessionNotFound(s) => ErrorObject::new(codes::SESSION_NOT_FOUND, s),
        CoreError::Busy => ErrorObject::new(codes::BUSY, "a turn is already running"),
        CoreError::UnknownTool(t) => ErrorObject::new(codes::TOOL_NOT_FOUND, t),
        other => ErrorObject::new(jsonrpc_codes::INTERNAL_ERROR, other.to_string()),
    }
}
