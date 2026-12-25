//! `tools/list` and `tools/call` (§24.2).
//!
//! `tools/call` drives the §23 pipeline straight through the [`ToolInvoker`]
//! (no agent-loop step logic), so approval and sandbox stages still apply.

use harness_core::loop_engine::ToolInvoker;
use serde_json::{json, Value as Json};

use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

pub async fn list(state: &ServerState) -> Result<Json, ErrorObject> {
    let specs = state.invoker.tool_specs();
    Ok(json!({
        "tools": specs
            .into_iter()
            .map(|s| json!({
                "name": s.name,
                "description": s.description,
                "parameters": s.parameters,
            }))
            .collect::<Vec<_>>(),
    }))
}

pub async fn call(state: &ServerState, params: Json) -> Result<Json, ErrorObject> {
    let name = params
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "name is required"))?;
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let outcome = state.invoker.invoke(name, arguments).await;
    Ok(json!({
        "status": match outcome.status {
            harness_core::loop_engine::InvokeStatus::Ok => "ok",
            harness_core::loop_engine::InvokeStatus::Error => "error",
        },
        "content": outcome.content,
        "truncated": outcome.truncated,
        "duration_ms": outcome.duration_ms,
        "error": outcome.error,
    }))
}
