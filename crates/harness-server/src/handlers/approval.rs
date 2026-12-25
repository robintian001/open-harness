//! `approval/respond` — unblock a pending pipeline confirmation (§24.2).
//!
//! Resolves the oneshot the §23 approval stage is awaiting. An explicit
//! `approval_id` targets one request; without it the oldest pending is resolved
//! (single-request frontends learn the id only from `approval/request@1`).

use harness_core::event::payload::ApprovalVerdict;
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
    // The timed variants are what give §18's `harness.approval.duration_ms` its
    // meaning: the number is how long a human took, which only the gate knows.
    let resolved = match params.get("approval_id").and_then(|v| v.as_str()) {
        Some(raw) => {
            let id: ApprovalId = raw.parse().map_err(|e| {
                ErrorObject::new(
                    jsonrpc_codes::INVALID_PARAMS,
                    format!("bad approval_id: {e}"),
                )
            })?;
            pending
                .resolve_timed(&id, verdict)
                .map(|waited| (id, waited))
        }
        None => pending.resolve_any_timed(verdict),
    };
    match resolved {
        Some((id, waited)) => {
            state.metrics.record_approval(
                match verdict {
                    Verdict::Allow => ApprovalVerdict::Allow,
                    Verdict::Deny => ApprovalVerdict::Deny,
                },
                waited.as_millis() as u64,
                // A request is only ever pending under `require_confirm` (§13).
                "require_confirm",
            );
            Ok(json!({ "resolved": id.to_string() }))
        }
        None => Err(ErrorObject::new(
            harness_core::error::codes::APPROVAL_REQUIRED,
            "no matching pending approval",
        )),
    }
}
