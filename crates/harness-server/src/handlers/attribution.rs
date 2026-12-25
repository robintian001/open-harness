//! `attribution/*` methods (§24.1: `lookup` / `history`, §32).
//!
//! Both are reads over the same two facts the index is made of: the live per-session
//! index and the durable `change_blocks` rows. Neither one alone answers the question
//! a consumer is really asking — "who changed this line, and what was the run trying
//! to do at the time" — after a restart, which is why [`Session::attribution_lookup`]
//! consults the rows when memory has nothing and the handler adds the event's `seq`
//! so the reply can be jumped to from the timeline (§19 attribution-jump contract).
//!
//! A line nobody owns is 1012 `ATTRIBUTION_MISS`, not an empty list: an empty list is
//! what a disabled index answers, and a consumer has to be able to tell "this line is
//! not ours" apart from "attribution is off" (§24.2).

use harness_core::attribution::{ChangeBlock, ChangeFile};
use harness_core::error::codes;
use harness_core::ids::{EventId, ScopeId, SessionId, TaskId};
use serde_json::{json, Value as Json};

use crate::handlers::session::{core_err, require_scope};
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// `attribution/lookup(session_id, file, line)` — the change chain for one line,
/// current → original (§32).
pub async fn lookup(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let file = params
        .get("file")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "file is required"))?;
    let line = params
        .get("line")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "line is required"))?;
    let line = u32::try_from(line).map_err(|_| {
        ErrorObject::new(
            jsonrpc_codes::INVALID_PARAMS,
            format!("line out of range: {line}"),
        )
    })?;
    // The index is keyed on the workspace-relative spelling §32 stores, so the query
    // is normalised through the same type rather than matched by string luck.
    let chain = session
        .attribution_lookup(&ChangeFile::new(file).into_path_buf(), line)
        .await
        .map_err(core_err)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "file": file,
        "line": line,
        "chain": stated(&session, &chain).await?,
    }))
}

/// `attribution/history(session_id, task_id|event_id[, limit])` — the changes that
/// match, newest first. With no filter it is the session's whole change history.
pub async fn history(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let task = match params.get("task_id").and_then(|v| v.as_str()) {
        Some(raw) => Some(raw.parse::<TaskId>().map_err(|e| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad task_id: {e}"))
        })?),
        None => None,
    };
    let event = match params.get("event_id").and_then(|v| v.as_str()) {
        Some(raw) => Some(raw.parse::<EventId>().map_err(|e| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad event_id: {e}"))
        })?),
        None => None,
    };
    // 50 mirrors the other list methods; a caller that wants more asks for it.
    let limit = params
        .get("limit")
        .and_then(|v| v.as_u64())
        .unwrap_or(50)
        .clamp(1, 500) as usize;
    let blocks = session
        .attribution_history(task, event, limit)
        .await
        .map_err(core_err)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "count": blocks.len(),
        "changes": stated(&session, &blocks).await?,
    }))
}

/// The wire form of a block, with the `seq` its event landed at: the timeline is
/// addressed by seq, so without this a consumer would need a second round trip to
/// jump from a diff line to the trajectory that produced it (§19).
///
/// The ids here go through `Serialize`, not `Display`, deliberately: the event log and
/// the `event/*` stream write them bare (`#[serde(transparent)]` over the uuid), so a
/// client that read `change_id` off a `file/change@1` notification and a client that
/// read it off `attribution/lookup` get byte-identical strings and can join the two
/// without normalising. `FromStr` still accepts both spellings on the way in.
async fn stated(
    session: &harness_core::session::Session,
    blocks: &[ChangeBlock],
) -> Result<Vec<Json>, ErrorObject> {
    let mut out = Vec::with_capacity(blocks.len());
    for b in blocks {
        let seq = session.resolve_event(b.event_id).await.map_err(core_err)?;
        out.push(json!({
            "change_id": b.change_id,
            "file": b.file.to_string_lossy(),
            "old_range": { "start": b.old_range.start, "end": b.old_range.end },
            "new_range": { "start": b.new_range.start, "end": b.new_range.end },
            "event_id": b.event_id,
            "event_seq": seq,
            "task_id": b.task_id,
            "intent_version": b.intent_version.map(|v| v.get()),
            "supersedes": b.supersedes,
        }));
    }
    Ok(out)
}

/// Resolve the session the query is about, gated on the connection's tenant first
/// (§27): attribution says which code a team touched, so it is exactly the read a
/// cross-tenant caller must not get.
async fn target(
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
