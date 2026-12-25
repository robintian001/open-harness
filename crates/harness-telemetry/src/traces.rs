//! §18 trace vocabulary: span names, attribute keys and the host-side spans.
//!
//! The `turn → step → tool` tree itself is opened inside `harness-core` with plain
//! `tracing` macros (so the core keeps no OTel dependency); what lives here is the
//! contract those macros must satisfy plus the spans only a *host* can open — the
//! per-request span of §24's RPC surface.

use tracing::Span;

/// `turn` — one agent turn, the root of the tree (§18).
pub const SPAN_TURN: &str = "turn";
/// `step` — one derive/act cycle inside a turn.
pub const SPAN_STEP: &str = "step";
/// `tool` — one tool invocation.
pub const SPAN_TOOL: &str = "tool";
/// `llm.request` — one provider request, including its streamed segments.
pub const SPAN_LLM_REQUEST: &str = "llm.request";
/// `compaction` — one context compaction pass.
pub const SPAN_COMPACTION: &str = "compaction";
/// `approval` — one approval round-trip (§13).
pub const SPAN_APPROVAL: &str = "approval";
/// `subagent.spawn` — one sub-agent creation (§14).
pub const SPAN_SUBAGENT_SPAWN: &str = "subagent.spawn";

pub const ATTR_SESSION_ID: &str = "session.id";
pub const ATTR_SCOPE: &str = "scope";
pub const ATTR_TURN_ID: &str = "turn.id";
pub const ATTR_STEP_ID: &str = "step.id";
pub const ATTR_TASK_ID: &str = "task.id";
pub const ATTR_INTENT_VERSION: &str = "intent.version";
pub const ATTR_TOOL_NAME: &str = "tool.name";
pub const ATTR_MODEL: &str = "llm.model";

/// The span an RPC handler opens around one request (§18, §24).
///
/// Handlers that await the work they trigger keep it as the parent of everything
/// the loop opens below; a handler that *spawns* instead passes the returned span
/// into the task and enters it there, so the request id stays attached to the turn
/// without pretending the turn outlived the socket.
pub fn request_span(method: &str, session_id: Option<&str>, scope: &str) -> Span {
    tracing::info_span!(
        "rpc",
        otel.kind = "server",
        rpc.method = method,
        rpc.session_id = session_id.unwrap_or("-"),
        scope = scope,
        // Filled in by the caller once the handler has answered; declared here so
        // `record` has a field to write to.
        rpc.ok = tracing::field::Empty,
        rpc.error_code = tracing::field::Empty,
    )
}

/// The attribute set §18 requires on every span of the turn tree.
///
/// A helper rather than a macro so the four keys stay spelled identically at all
/// call sites; `task.id` / `intent.version` are `None` until orchestration binds
/// the turn (§17.1 attribution slots).
pub fn turn_attributes(
    session_id: &str,
    scope: &str,
    turn_id: &str,
    task_id: Option<&str>,
    intent_version: Option<u32>,
) -> Vec<(String, String)> {
    let mut attrs = vec![
        (ATTR_SESSION_ID.to_string(), session_id.to_string()),
        (ATTR_SCOPE.to_string(), scope.to_string()),
        (ATTR_TURN_ID.to_string(), turn_id.to_string()),
    ];
    if let Some(t) = task_id {
        attrs.push((ATTR_TASK_ID.to_string(), t.to_string()));
    }
    if let Some(v) = intent_version {
        attrs.push((ATTR_INTENT_VERSION.to_string(), v.to_string()));
    }
    attrs
}
