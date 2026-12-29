//! `audit/*` methods (§18 / §24.1, M7 C1): `list` / `verify`.
//!
//! The wire face of the append-only audit chain that [`harness_persist::AuditLog`]
//! keeps. Where every other handler *writes* audit rows through the §18 funnel in
//! [`crate::handlers::dispatch`], these two *read* it back for an operator: list a
//! scope's rows (newest first) and re-hash a scope's chain to prove no row was
//! edited or spliced.
//!
//! Like `skill/*` and `update/*`, these carry a [`ScopeId`] only to answer the §27
//! visibility rule and never to locate a resource, and they **append no events** —
//! the audit channel is the operator's history, deliberately kept apart from the
//! session event log (§18). They are also read-only, so they are audit-silent unless
//! the caller asks for a scope it cannot reach, in which case the shared funnel
//! records a `scope/denied` row (1003).
//!
//! The reader comes from [`ServerState::audit_reader`]: `None` when the backend
//! keeps no durable audit table (a memory store) or `[telemetry].audit_enabled` is
//! off. Rather than fabricate a chain, both methods then answer `available: false`.

use harness_core::error::codes;
use harness_core::ids::ScopeId;
use serde_json::{json, Value as Json};

use crate::handlers::session::core_err;
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// `audit/list([scope], [kind], [limit])` — a scope's audit rows, newest first.
/// `scope` defaults to the caller's own; a caller may name a scope only if it can
/// reach it under §27 (its own, or a descendant when `[auth].scope_tree` is on) —
/// anything else is a cross-tenant read and refused (1003). `kind` narrows to one
/// action verb; `limit` is clamped to 1..=1000 (§18: verification is an operator
/// action, so a bounded page is honest about what it left out).
pub async fn list(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let reader = match state.audit_reader.as_ref() {
        Some(r) => r.clone(),
        None => return Ok(json!({ "available": false, "entries": [], "count": 0 })),
    };
    let target = target_scope(&params, scope, state.config.auth.scope_tree)?;
    let kind = params.get("kind").and_then(Json::as_str);
    let limit = params
        .get("limit")
        .and_then(Json::as_u64)
        .map(|n| n.clamp(1, 1000) as u32)
        .unwrap_or(100);
    let rows = reader.list(&target, kind, limit).await.map_err(core_err)?;
    let count = rows.len();
    Ok(json!({
        "available": true,
        "scope": target.as_str(),
        "count": count,
        "entries": rows,
    }))
}

/// `audit/verify([scope])` — re-hash one scope's whole chain and report the first
/// row that did not verify, if any (`ok`, `rows`, `broken_at`, `reason`). The
/// `broken_at` / `reason` are the same fields the operator tool reads from the
/// file directly, so the wire answer and a cold `sqlite3` inspection agree (§18).
pub async fn verify(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let reader = match state.audit_reader.as_ref() {
        Some(r) => r.clone(),
        None => {
            return Ok(json!({
                "available": false,
                "ok": true,
                "rows": 0,
                "reason": "this backend keeps no audit table (§18)",
            }))
        }
    };
    let target = target_scope(&params, scope, state.config.auth.scope_tree)?;
    let status = reader.verify(&target).await.map_err(core_err)?;
    Ok(json!({
        "available": true,
        "scope": status.scope,
        "rows": status.rows,
        "ok": status.ok,
        "broken_at": status.broken_at,
        "reason": status.reason,
    }))
}

/// The scope whose chain to read: an explicit `scope` param the caller may reach,
/// else the caller's own scope. A named-but-unreachable scope is a cross-tenant
/// read → 1003 (the shared funnel records the denied attempt). A malformed scope
/// string is bad params, not a denial (-32602).
fn target_scope(params: &Json, caller: &ScopeId, tree: bool) -> Result<ScopeId, ErrorObject> {
    match params.get("scope").and_then(Json::as_str) {
        Some(raw) => {
            let target = ScopeId::parse(raw).map_err(|e| {
                ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad scope: {e}"))
            })?;
            if !caller.can_access(&target, tree) {
                return Err(ErrorObject::new(
                    codes::SCOPE_DENIED,
                    "scope is not reachable from this connection (§27)",
                ));
            }
            Ok(target)
        }
        None => Ok(caller.clone()),
    }
}
