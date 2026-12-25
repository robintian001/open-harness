//! `approval/respond` — unblock a pending pipeline confirmation (§24.2).
//!
//! Resolves the oneshot the §23 approval stage is awaiting. An explicit
//! `approval_id` targets one request; without it the oldest pending is resolved
//! (single-request frontends learn the id only from `approval/request@1`).

use harness_core::ids::ApprovalId;
use harness_security::Verdict;
use serde_json::{json, Value as Json};

use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

pub async fn respond(state: &ServerState, params: Json) -> Result<Json, ErrorObject> {
    let verdict = match params.get("verdict").and_then(|v| v.as_str()) {
        Some("allow") => Verdict::Allow,
        Some("deny") => Verdict::Deny,
        _ => {
            return Err(ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                "verdict must be \"allow\" or \"deny\"",
            ))
        }
    };
    let pending = state.approval.pending();
    let resolved = match params.get("approval_id").and_then(|v| v.as_str()) {
        Some(raw) => {
            let id: ApprovalId = raw.parse().map_err(|e| {
                ErrorObject::new(
                    jsonrpc_codes::INVALID_PARAMS,
                    format!("bad approval_id: {e}"),
                )
            })?;
            pending.resolve(&id, verdict).then_some(id)
        }
        None => pending.resolve_any(verdict),
    };
    match resolved {
        Some(id) => Ok(json!({ "resolved": id.to_string() })),
        None => Err(ErrorObject::new(
            harness_core::error::codes::APPROVAL_REQUIRED,
            "no matching pending approval",
        )),
    }
}
