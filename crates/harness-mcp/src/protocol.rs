//! The MCP method surface: `initialize`, `tools/list`, `tools/call`, `ping`.
//!
//! Frames are the standard JSON-RPC 2.0 shapes from [`harness_server::rpc`];
//! the payloads follow the MCP schema — tools carry an `inputSchema`, and a tool
//! result is a list of typed content blocks with an `isError` flag. Dispatch is
//! pure with respect to the wire: it turns a decoded [`Request`] into an optional
//! reply frame, and the transport in `lib.rs` decides how that frame is written.

use std::sync::Arc;
use std::time::Instant;

use harness_core::loop_engine::{InvokeStatus, ToolInvoker};
use serde_json::{json, Value as JsonValue};
use tracing::Instrument as _;

use harness_server::handlers::{observe, request_target, Principal};
use harness_server::rpc::{jsonrpc_codes, reply, ErrorObject, Request};
use harness_server::ServerState;

use crate::sse::MCP_PROTOCOL_VERSION;

/// Route one inbound request to its handler and build the reply frame. A
/// notification (no `id`) yields `None` so no body is written back.
///
/// §18: the MCP transport is a second front door onto the same runtime, so it goes
/// through the same observability funnel as the WebSocket one — a tool called over
/// MCP lands in the same audit chain, with the bearer's subject as the actor.
pub async fn dispatch(
    state: &Arc<ServerState>,
    principal: &Principal,
    req: Request,
) -> Option<JsonValue> {
    let hint = request_target(&req.params);
    let span = harness_telemetry::request_span(
        &req.method,
        req.params.get("session_id").and_then(|v| v.as_str()),
        principal.scope.as_str(),
    );
    let mut tool_ms = None;
    let outcome: Result<JsonValue, ErrorObject> = async {
        match req.method.as_str() {
            "initialize" => Ok(initialize()),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(tools_list(state)),
            "tools/call" => {
                let started = Instant::now();
                let r = tools_call(state, &principal.scope, req.params).await;
                tool_ms = Some(started.elapsed().as_millis() as u64);
                r
            }
            other => Err(ErrorObject::new(
                jsonrpc_codes::METHOD_NOT_FOUND,
                format!("unknown method: {other}"),
            )),
        }
    }
    .instrument(span.clone())
    .await;
    match &outcome {
        Ok(_) => {
            span.record("rpc.ok", true);
        }
        Err(e) => {
            span.record("rpc.error_code", e.code);
        }
    }
    observe(state, principal, &req.method, &hint, tool_ms, &outcome).await;
    reply(req.id, outcome)
}

/// The `initialize` handshake: advertise the protocol version, the one capability
/// we implement (`tools`) and identifying server info.
fn initialize() -> JsonValue {
    json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": {
            "name": "harness-mcp",
            "version": env!("CARGO_PKG_VERSION"),
        },
    })
}

/// Map the runtime's offered tools onto MCP tool descriptors. `parameters` is
/// already a JSON Schema object, so it becomes `inputSchema` verbatim; a bare
/// schema without a `type` gets one so strict MCP clients accept it.
fn tools_list(state: &ServerState) -> JsonValue {
    let tools = state
        .invoker
        .tool_specs()
        .into_iter()
        .map(|spec| {
            let mut schema = spec.parameters;
            if schema.get("type").is_none() {
                if let Some(obj) = schema.as_object_mut() {
                    obj.insert("type".to_string(), json!("object"));
                }
            }
            json!({
                "name": spec.name,
                "description": spec.description,
                "inputSchema": schema,
            })
        })
        .collect::<Vec<_>>();
    json!({ "tools": tools })
}

/// Run one tool through the §23 pipeline via the shared [`RegistryInvoker`],
/// wrapping the outcome as an MCP tool result (`content[]` + `isError`). The
/// caller's tenant scope governs the connection; the tool pipeline itself is the
/// same boundary the WebSocket `tools/call` path uses (§16).
async fn tools_call(
    state: &ServerState,
    _scope: &harness_core::ids::ScopeId,
    params: JsonValue,
) -> Result<JsonValue, ErrorObject> {
    let name = params
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "name is required"))?;
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if !state.invoker.has_tool(name) {
        return Err(ErrorObject::new(
            harness_core::error::codes::TOOL_NOT_FOUND,
            format!("no such tool: {name}"),
        ));
    }
    let outcome = state.invoker.invoke(name, arguments).await;
    let is_error = matches!(outcome.status, InvokeStatus::Error);
    Ok(json!({
        "content": [ { "type": "text", "text": outcome.content } ],
        "isError": is_error,
    }))
}
