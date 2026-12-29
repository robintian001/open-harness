//! Request handlers split by method group (§5.3).
//!
//! Every handler takes the shared [`ServerState`] plus a [`Notifier`] for the
//! connection it belongs to, so streaming methods (`session/send`,
//! `event/subscribe`) can push notifications back while returning an ordinary
//! JSON-RPC reply.

pub mod admin;
pub mod approval;
pub mod attribution;
pub mod audit;
pub mod checkpoint;
pub mod event;
pub mod gate;
pub mod intent;
pub mod replay;
pub mod session;
pub mod skill;
pub mod task;
pub mod tool;
pub mod update;

use serde_json::{json, Value as Json};
use tracing::Instrument as _;

use harness_core::audit::{kinds, AuditEntry};
use harness_core::ids::ScopeId;
use harness_telemetry::metrics::Metrics;

use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// A fire-and-forget handle for pushing notifications to one connection.
/// Backed by the connection's writer channel; if the channel is closed or full
/// the frame is dropped, mirroring the bus's best-effort semantics (§5.1).
#[derive(Clone)]
pub struct Notifier {
    tx: tokio::sync::mpsc::Sender<Json>,
}

impl Notifier {
    pub fn new(tx: tokio::sync::mpsc::Sender<Json>) -> Self {
        Self { tx }
    }

    /// Best-effort: never blocks the handler on a slow or gone client.
    pub fn notify(&self, method: &str, params: Json) {
        let frame = crate::rpc::notification(method, params);
        let _ = self.tx.try_send(frame);
    }
}

/// Who is asking, as the handshake resolved it (§24.3, §18).
///
/// `scope` decides what the connection may reach; `actor` is who did it, and is
/// the only identity the audit channel records besides the scope. A JWT
/// connection carries its `sub` claim; a shared-token or tokenless connection
/// says so plainly instead of pretending to be a person.
#[derive(Debug, Clone)]
pub struct Principal {
    pub scope: ScopeId,
    pub actor: String,
}

impl Principal {
    pub fn new(scope: ScopeId) -> Self {
        Self {
            scope,
            actor: "anonymous".into(),
        }
    }

    pub fn with_actor(scope: ScopeId, actor: impl Into<String>) -> Self {
        Self {
            scope,
            actor: actor.into(),
        }
    }
}

/// Route one decoded request to its handler. `principal` is the connection's
/// tenant and identity (§16): it decides which sessions the call may reach, and —
/// for `session/start` — which tenant the new session is created under.
///
/// This is the one place the §18 host-side observability lives: every request
/// gets its own `rpc` span (§24), and every state-changing or trust-boundary
/// method gets an audit row once the handler has answered. Doing it here rather
/// than per handler is what keeps the audit vocabulary complete — a new method
/// cannot be added without this table noticing.
pub async fn dispatch(
    state: &ServerState,
    notifier: &Notifier,
    principal: &Principal,
    method: &str,
    params: Json,
) -> Result<Json, ErrorObject> {
    let span = harness_telemetry::request_span(
        method,
        params.get("session_id").and_then(|v| v.as_str()),
        principal.scope.as_str(),
    );
    let hint = request_target(&params);
    let outcome = route(state, notifier, principal, method, params)
        .instrument(span.clone())
        .await;
    // The span carries the verdict, so a trace shows a failed call as failed.
    match &outcome {
        Ok(_) => {
            span.record("rpc.ok", true);
        }
        Err(e) => {
            span.record("rpc.error_code", e.code);
        }
    }
    observe(state, principal, method, &hint, None, &outcome).await;
    outcome
}

async fn route(
    state: &ServerState,
    notifier: &Notifier,
    principal: &Principal,
    method: &str,
    params: Json,
) -> Result<Json, ErrorObject> {
    let scope = &principal.scope;
    match method {
        "session/start" => session::start(state, scope, params).await,
        "session/get" => session::get(state, scope, params).await,
        "session/list" => session::list(state, scope).await,
        "session/send" => session::send(state, scope, notifier, params).await,
        "session/cancel" => session::cancel(state, scope, params).await,
        "session/export" => session::export(state, scope, params).await,
        "event/subscribe" => event::subscribe(state, scope, notifier, params).await,
        "tools/list" => tool::list(state).await,
        "tools/call" => tool::call(state, params).await,
        "approval/respond" => approval::respond(state, params).await,
        // §24.1 checkpoint group: arm / disarm / answer a suspension point (§22.1).
        "checkpoint/set" => checkpoint::set(state, scope, params).await,
        "checkpoint/clear" => checkpoint::clear(state, scope, params).await,
        "checkpoint/release" => checkpoint::release(state, scope, params).await,
        // §24.1 attribution group: the inverse table behind "who changed this line"
        // (§32). Reads, so they are audit-silent unless the tenant check refuses them.
        "attribution/lookup" => attribution::lookup(state, scope, params).await,
        "attribution/history" => attribution::history(state, scope, params).await,
        // §24.1 gate group: run one level, then read the verdicts and the bars (§33).
        // `run` executes inside the pipeline's sandbox, so it is audited; the two reads
        // are silent unless a tenant check refuses them.
        "gate/run" => gate::run(state, scope, params).await,
        "gate/status" => gate::status(state, scope, params).await,
        "gate/list" => gate::list(state, scope, params).await,
        // §24.1 replay group: fork a session's history and continue it differently (§34).
        // `start` writes a branch's worth of events and `promote` changes what every later
        // reader sees, so both are actions; `status` and `diff` are reads.
        "replay/start" => replay::start(state, scope, params).await,
        "replay/status" => replay::status(state, scope, params).await,
        "replay/diff" => replay::diff(state, scope, params).await,
        "replay/promote" => replay::promote(state, scope, params).await,
        // §24.1 intent group: the §14.1 read projection and its optimistic-concurrency
        // revise. `create`/`update` append `intent/version@1` and so are actions; `get`/`list`
        // are silent reads. `update` against a stale base is the one producer of 1008.
        "intent/create" => intent::create(state, scope, params).await,
        "intent/get" => intent::get(state, scope, params).await,
        "intent/list" => intent::list(state, scope, params).await,
        "intent/update" => intent::update(state, scope, params).await,
        // §24.1 task group: read the table and move a task (§14.2). Only `state/set` writes
        // (a `task/state@1`, and §33's gate check on a start), so it is the one action here.
        "task/list" => task::list(state, scope, params).await,
        "task/get" => task::get(state, scope, params).await,
        "task/state/set" => task::state_set(state, scope, params).await,
        // §24.1 / §11 (M7 A5) update group: the self-update state machine (§11). `check`
        // consults the caller's scope through the §27 rollout gate; `apply`/`rollback` are
        // host-level and refuse while `[update].enabled` is off; `status` is a pure read.
        "update/check" => update::check(state, scope, params).await,
        "update/apply" => update::apply(state, params).await,
        "update/rollback" => update::rollback(state, params).await,
        "update/status" => update::status(state).await,
        // §24.1 / §11 (M7 B4) skill group: the live `SkillRegistry` over the wire (§11).
        // `list`/`get` are scope-filtered reads; `toggle` flips `enabled` (persisting a
        // plugin-sourced skill); `install`/`uninstall` seed/withdraw a plugin's skills from
        // the durable store. None append events (no session); 1014/1015 are this group's own.
        "skill/list" => skill::list(state, scope).await,
        "skill/get" => skill::get(state, scope, params).await,
        "skill/toggle" => skill::toggle(state, scope, params).await,
        "skill/install" => skill::install(state, scope, params).await,
        "skill/uninstall" => skill::uninstall(state, scope, params).await,
        // §24.1 / §18 (M7 C1) audit group: read the append-only operator chain back
        // over the wire (§18). Both are reads of a caller-reachable scope (else 1003),
        // so — like the attribution/gate reads — they are audit-silent unless refused;
        // they append no events (the audit channel is kept apart from the event log).
        "audit/list" => audit::list(state, scope, params).await,
        "audit/verify" => audit::verify(state, scope, params).await,
        "health/ping" => admin::ping().await,
        "config/get" => admin::config(state).await,
        _ => Err(ErrorObject::new(
            jsonrpc_codes::METHOD_NOT_FOUND,
            format!("unknown method: {method}"),
        )),
    }
}

/// §18: the single observability funnel for a served request, shared by the
/// WebSocket and the MCP transport so a tool call audited over one is recorded
/// identically over the other. `hint` is whatever the request itself named (a
/// session, tool or checkpoint id); the reply, when there is one, wins.
///
/// `tool_ms` lets a transport that had to time the call itself (MCP replies with
/// no duration field) feed the latency histogram; the WebSocket side leaves it
/// `None` and takes the `duration_ms` its handler already returns.
pub async fn observe(
    state: &ServerState,
    principal: &Principal,
    method: &str,
    hint: &str,
    tool_ms: Option<u64>,
    outcome: &Result<Json, ErrorObject>,
) {
    audit(state, principal, method, hint, outcome).await;
    metrics(state, method, hint, tool_ms, outcome);
}

/// The §18 audit table: which methods are worth a durable record. A cross-tenant
/// refusal is recorded for *any* method, since the attempt is the point.
fn audit_kind(method: &str) -> Option<&'static str> {
    Some(match method {
        "session/start" => kinds::SESSION_START,
        "session/cancel" => kinds::SESSION_CANCEL,
        "session/export" => kinds::SESSION_EXPORT,
        "tools/call" => kinds::TOOLS_CALL,
        "approval/respond" => kinds::APPROVAL_DECISION,
        "checkpoint/set" => kinds::CHECKPOINT_SET,
        "checkpoint/clear" => kinds::CHECKPOINT_CLEAR,
        "checkpoint/release" => kinds::CHECKPOINT_RELEASE,
        // §33: running a CI command against the workspace is an action, whatever its
        // verdict — a red gate is still a command that ran.
        "gate/run" => kinds::GATE_RUN,
        // §34: a what-if costs tokens and appends a branch's events even when the turn
        // fails, and promoting one rewrites what every later reader derives.
        "replay/start" => kinds::REPLAY_START,
        "replay/promote" => kinds::REPLAY_PROMOTE,
        _ => return None,
    })
}

async fn audit(
    state: &ServerState,
    principal: &Principal,
    method: &str,
    hint: &str,
    outcome: &Result<Json, ErrorObject>,
) {
    let denied = matches!(outcome, Err(e) if e.code == harness_core::codes::SCOPE_DENIED);
    let kind = if denied {
        kinds::SCOPE_DENIED
    } else {
        match audit_kind(method) {
            // Reads, unknown methods and failures of a different kind are not
            // actions taken; the trace and the log carry those.
            Some(k) if outcome.is_ok() => k,
            _ => return,
        }
    };
    let result = outcome.as_ref().ok();
    let target = result
        .and_then(|j| string_field(j, "session_id").or_else(|| string_field(j, "checkpoint_id")))
        .unwrap_or_else(|| hint.to_string());
    let entry = AuditEntry::new(principal.scope.clone(), principal.actor.clone(), kind)
        .target(target.clone())
        .payload(audit_payload(method, target.as_str(), result));
    // §18: the audit write is part of serving the request, not part of its
    // answer. A sink that cannot write is loud in the log but never turns a
    // completed action into an error the client retries blindly.
    if let Err(e) = state.audit.record(&entry).await {
        tracing::error!(error = %e, kind, "audit record lost");
    }
}

fn audit_payload(method: &str, target: &str, result: Option<&Json>) -> Json {
    let mut p = serde_json::Map::new();
    p.insert("method".into(), json!(method));
    if !target.is_empty() {
        p.insert("target".into(), json!(target));
    }
    if let Some(r) = result {
        for key in [
            "checkpoint_id",
            "status",
            "released",
            "next",
            "tool",
            "verdict",
            "cancelled",
            "format",
            // §33: which run, for which task, at which level — the three coordinates an
            // investigator needs to replay a gate decision from the chain alone.
            "verification_id",
            "task_id",
            "level",
            // §34: which branch, and which what-if asked for it — without the pair a chain
            // row says "a replay happened" and nothing about which one joined the trunk.
            "replay_id",
            "branch",
        ] {
            if let Some(v) = r.get(key) {
                p.insert(key.into(), v.clone());
            }
        }
    }
    Json::Object(p)
}

fn string_field(json: &Json, key: &str) -> Option<String> {
    json.get(key).and_then(|v| v.as_str()).map(str::to_string)
}

/// The object a request names for itself, used when the reply does not carry one
/// (an MCP `tools/call` reply has neither a session nor a tool name in it).
pub fn request_target(params: &Json) -> String {
    [
        "session_id",
        "name",
        "checkpoint_id",
        "approval_id",
        "verification_id",
        "replay_id",
    ]
    .iter()
    .find_map(|k| string_field(params, k))
    .unwrap_or_default()
}

/// Metric side of the same funnel: only the counters an RPC handler can know.
fn metrics(
    state: &ServerState,
    method: &str,
    hint: &str,
    tool_ms: Option<u64>,
    outcome: &Result<Json, ErrorObject>,
) {
    let m: &Metrics = &state.metrics;
    // `harness.sessions.active` is sampled from the session cache by the
    // server's pump rather than counted here: a request counter cannot tell an
    // idempotent `session/start` from a genuinely new session (§18).
    if method == "tools/call" {
        if let Ok(j) = outcome {
            let failed = j.get("isError").and_then(|v| v.as_bool()).unwrap_or(false)
                || j.get("status").and_then(|v| v.as_str()) == Some("error")
                || j.get("error")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| !s.is_empty());
            let ms = tool_ms.or_else(|| {
                j.get("duration_ms").and_then(|v| v.as_u64()).or_else(|| {
                    j.get("result")
                        .and_then(|r| r.get("duration_ms"))
                        .and_then(|v| v.as_u64())
                })
            });
            m.record_tool_call(
                string_field(j, "tool").as_deref().unwrap_or(hint),
                ms.unwrap_or(0),
                failed,
            );
        }
    }
}
