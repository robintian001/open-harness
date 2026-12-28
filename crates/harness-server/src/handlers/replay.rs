//! `replay/*` methods (§24.1: `start` / `status` / `diff` / `promote`, §34).
//!
//! The group is the RPC face of [`ReplayEngine`], and the engine keeps the decisions: this
//! handler resolves a session and a request, forwards them, and serialises what comes back.
//! Two things are worth stating because a handler could easily get them wrong on its own:
//!
//!   * **The branch is not a second session.** `replay/start` writes to the same log through
//!     a handle bound to `branch_N` (§17.1's `branch` column), so `event/subscribe` and
//!     `session/get` need no replay-awareness, and a branch that nobody promoted is invisible
//!     to the trunk's derived history. That is the engine's `visible_to` rule, not a filter
//!     added here.
//!   * **1010 is not a replay error.** A refused write to a read-only branch is 1010
//!     (`REPLAY_READONLY`), which §24.2 lists beside 1009 as an adjudication rather than a
//!     failure. Every other refusal in this group — an unknown `replay_id`, an unfinished
//!     branch, an empty instruction — is the caller addressing something this session cannot
//!     do, so it stays `-32602` like [`CoreError::Gate`].
//!
//! The continuation runs through [`ServerState::replays`], which the builder binds to the
//! *same* [`AgentLoop`] that serves trunk turns (`LoopReplayRunner` below): §34's 双轨迹对照
//! is only meaningful while both sides of the fork were produced by one runtime with one tool
//! pipeline, and a second implementation would be a second thing to compare against.

use std::sync::Arc;

use async_trait::async_trait;
use harness_core::error::{codes, CoreError};
use harness_core::ids::{BranchId, EventId, ModelId, ReplayId, ScopeId, SessionId};
use harness_core::loop_engine::{AgentLoop, LoopError};
use harness_core::replay::{
    ReplayEngine, ReplayRecord, ReplayRequest, ReplayResult, ReplayRunner, ReplayStore,
    SnapshotStore,
};
use harness_core::session::Session;
use serde_json::{json, Value as Json};

use crate::handlers::session::{core_err, require_scope};
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// §34's default continuation: run one turn of the real agent loop on the branch handle the
/// engine hands over.
///
/// Nothing here re-derives a history or re-executes a tool: the handle's visible set is the
/// trunk up to the fork (§34), and the loop's own `derive` step reads it, so the branch starts
/// exactly where the trunk stopped. `last_run_events` is left at the trait default — the engine
/// reads the branch back off the log, which is the same list and one fewer place for a
/// caller-supplied count to disagree with what was written.
pub struct LoopReplayRunner {
    engine: Arc<AgentLoop>,
    /// §34's per-replay model override. Nothing else about the loop changes, so the branch and
    /// the trunk still differ by one instruction rather than by a whole second runtime.
    model: Option<ModelId>,
}

impl LoopReplayRunner {
    pub fn new(engine: Arc<AgentLoop>) -> Self {
        Self {
            engine,
            model: None,
        }
    }

    pub fn with_model(mut self, model: ModelId) -> Self {
        self.model = Some(model);
        self
    }
}

impl std::fmt::Debug for LoopReplayRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoopReplayRunner")
            .field("model", self.model.as_ref().unwrap_or(&self.engine.model))
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ReplayRunner for LoopReplayRunner {
    async fn run(&self, session: &Session, instruction: &str) -> Result<(), CoreError> {
        let engine = match &self.model {
            Some(model) => Arc::new(arc_with_model(&self.engine, model)),
            None => Arc::clone(&self.engine),
        };
        engine
            .run_turn(session, instruction)
            .await
            .map(|_| ())
            .map_err(forward)
    }
}

/// `AgentLoop` is `Clone` and its model is a plain field, so an override is one clone — the
/// adapter, the tool invoker, the estimator and the hooks stay the ones the server built.
fn arc_with_model(engine: &Arc<AgentLoop>, model: &ModelId) -> AgentLoop {
    let mut loop_engine = (**engine).clone();
    loop_engine.model = model.clone();
    loop_engine
}

/// A turn failure keeps its own identity on the way out: a parked checkpoint is still 1011 and
/// a busy session is still 1007 even when the caller reached them through `replay/start`.
/// Everything else — a provider error, an exhausted step budget — is reported as a failed
/// replay, which is what the record's `error` field then carries.
fn forward(e: LoopError) -> CoreError {
    match e {
        LoopError::Core(c) => c,
        other => CoreError::Replay(other.to_string()),
    }
}

/// `replay/start(session_id, from_event_id, new_instruction[, model])` — fork at an event and
/// continue it differently on a fresh `branch_N` (§34).
pub async fn start(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let from_event_id = event_id(&params)?;
    let new_instruction = params
        .get("new_instruction")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                "new_instruction is required (§34: a replay needs the thing to say differently)",
            )
        })?
        .to_string();
    let model = params
        .get("model")
        .and_then(|v| v.as_str())
        .map(|raw| ModelId::new(raw.to_string()));
    let engine = engine(state, &session, model.as_ref())?;
    let out = engine
        .replay(
            &session,
            ReplayRequest {
                from_event_id,
                new_instruction,
                model,
            },
        )
        .await
        .map_err(core_err)?;
    replied(&session, out)
}

/// `replay/status(session_id, replay_id)` — one record, plus the two answers a panel needs and
/// cannot derive from the record alone: whether the branch takes writes now, and which events
/// the trunk can see.
pub async fn status(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let id = replay_id(&params)?;
    let engine = engine(state, &session, None)?;
    let record = engine.status(session.id(), id).await.map_err(core_err)?;
    let branch_session = engine.branch_of(&session, &record);
    let mut j = stated(&record)?;
    let o = j.as_object_mut().expect("stated returns an object");
    // Two answers a record cannot give on its own: whether the trunk has absorbed this branch
    // (the `session/branch_promoted@1` event is the only place that says so, §34) and whether
    // the branch takes a write now.
    o.insert(
        "trunk_sees_branch".into(),
        json!(session
            .promoted_branches()
            .await
            .map_err(core_err)?
            .iter()
            .any(|b| b == &record.branch)),
    );
    // The sentence is the one 1010 will carry, and it goes through the same `core_err` a refused
    // request is mapped by rather than being paraphrased here: a client that greyed an input out
    // on `writable: false` then shows the reason the send will actually answer with.
    o.insert("writable".into(), json!(!branch_session.is_readonly()));
    o.insert(
        "readonly_reason".into(),
        json!(branch_session
            .ensure_writable()
            .err()
            .map(|e| core_err(e).message)),
    );
    Ok(j)
}

/// `replay/diff(session_id, branch | replay_id)` — the 双轨迹对照 (§34): the trunk's steps
/// after the fork beside the branch's, with where they first disagree.
pub async fn diff(state: &ServerState, scope: &ScopeId, params: Json) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let engine = engine(state, &session, None)?;
    let branch = match params.get("branch").and_then(|v| v.as_str()) {
        Some(raw) => BranchId::new(raw.to_string()),
        None => {
            let record = engine
                .status(session.id(), replay_id(&params)?)
                .await
                .map_err(core_err)?;
            record.branch
        }
    };
    let diff = engine.diff(&session, &branch).await.map_err(core_err)?;
    Ok(json!({
        "session_id": session.id().to_string(),
        "diff": serde_json::to_value(&diff).map_err(|e| {
            ErrorObject::new(jsonrpc_codes::INTERNAL_ERROR, format!("replay diff: {e}"))
        })?,
    }))
}

/// `replay/promote(session_id, replay_id)` — append `session/branch_promoted@1` on the trunk
/// (§34). The branch's rows are not rewritten and the branch stays addressable afterwards.
pub async fn promote(
    state: &ServerState,
    scope: &ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let session = target(state, scope, &params).await?;
    let id = replay_id(&params)?;
    let engine = engine(state, &session, None)?;
    let record = engine.promote(&session, id).await.map_err(core_err)?;
    let mut j = stated(&record)?;
    let o = j.as_object_mut().expect("stated returns an object");
    o.insert("writable".into(), json!(true));
    o.insert(
        "trunk_events".into(),
        // The trunk's own count, i.e. what a reader derives after this call — not every row in
        // the session, which would also count branches nobody promoted.
        json!(session.visible_events().await.map_err(core_err)?.len()),
    );
    Ok(j)
}

/// `replay/list` is not one of §24.1's four methods, so the records are reached through
/// `replay/status` by id. This is the in-process accessor for that, and the handle
/// `session/send` uses when a caller names a branch instead of a replay.
pub(crate) async fn branch_handle(
    state: &ServerState,
    session: &Arc<Session>,
    branch: &BranchId,
) -> Result<Arc<Session>, ErrorObject> {
    if branch.is_main() {
        return Ok(Arc::clone(session));
    }
    let engine = engine(state, session, None)?;
    let record = engine
        .records()
        .find_branch(session.id(), branch)
        .await
        .map_err(core_err)?
        .ok_or_else(|| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!(
                    "no replay on branch {branch} in session {}: write through the trunk, or \
                     start a replay first (§34)",
                    session.id()
                ),
            )
        })?;
    Ok(Arc::new(engine.branch_of(session, &record)))
}

/// The engine for one session, assembled from that session's own backend so the records, the
/// snapshots and the log are read from one place (§15.2's consistency rule).
///
/// `model` is §34's per-replay override and only ever comes from `replay/start`: when it is
/// absent the server's shared runner is used as-is, so a branch and the trunk are produced by
/// literally the same [`AgentLoop`].
pub(crate) fn engine(
    state: &ServerState,
    session: &Session,
    model: Option<&ModelId>,
) -> Result<ReplayEngine, ErrorObject> {
    let snapshots: Arc<dyn SnapshotStore> = session.store().snapshot_store().ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INTERNAL_ERROR,
            "this session's persistence backend keeps no `replay_snapshots` table, so §15.3's \
             snapshots have nowhere to live",
        )
    })?;
    let records: Arc<dyn ReplayStore> = session.store().replay_store().ok_or_else(|| {
        ErrorObject::new(
            jsonrpc_codes::INTERNAL_ERROR,
            "this session's persistence backend keeps no `replays` registry, so a branch could \
             not be addressed after a restart (§34)",
        )
    })?;
    let runner: Arc<dyn ReplayRunner> = match model {
        Some(model) => {
            Arc::new(LoopReplayRunner::new(Arc::clone(&state.engine)).with_model(model.clone()))
        }
        None => Arc::clone(&state.replays),
    };
    Ok(ReplayEngine::new(
        state.config.replay.clone(),
        snapshots,
        records,
        runner,
    ))
}

fn replied(session: &Session, out: ReplayResult) -> Result<Json, ErrorObject> {
    let record = stated(&out.record)?;
    let mut j = json!({
        "session_id": session.id().to_string(),
        "record": record,
        "diff": serde_json::to_value(&out.diff).map_err(|e| {
            ErrorObject::new(jsonrpc_codes::INTERNAL_ERROR, format!("replay diff: {e}"))
        })?,
    });
    // The branch and replay id are lifted to the top level on purpose: `audit_payload` (§18)
    // copies named keys off the reply, and a chain row that only says "a replay started" cannot
    // be tied back to the branch whose events then appeared. Lifted off the record rather than
    // printed from the ids, so the reply spells a uuid one way (§17.3) — `Display`'s `rpl_…`
    // form would disagree with `record.replay_id` and with what `replay/status` answers.
    let top = j.as_object_mut().expect("json! builds an object");
    for key in ["replay_id", "branch"] {
        if let Some(v) = record.get(key) {
            top.insert(key.into(), v.clone());
        }
    }
    Ok(j)
}

/// A record on the wire, serialised from the struct rather than restated field by field:
/// `ReplayRecord` is §34's row, so a new field lands here without a second edit that could
/// disagree with the table.
fn stated(record: &ReplayRecord) -> Result<Json, ErrorObject> {
    serde_json::to_value(record)
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INTERNAL_ERROR, format!("replay row: {e}")))
}

async fn target(
    state: &ServerState,
    scope: &ScopeId,
    params: &Json,
) -> Result<Arc<Session>, ErrorObject> {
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

fn event_id(params: &Json) -> Result<EventId, ErrorObject> {
    params
        .get("from_event_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "from_event_id is required")
        })?
        .parse::<EventId>()
        .map_err(|e| {
            ErrorObject::new(
                jsonrpc_codes::INVALID_PARAMS,
                format!("bad from_event_id: {e}"),
            )
        })
}

fn replay_id(params: &Json) -> Result<ReplayId, ErrorObject> {
    params
        .get("replay_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, "replay_id is required"))?
        .parse::<ReplayId>()
        .map_err(|e| ErrorObject::new(jsonrpc_codes::INVALID_PARAMS, format!("bad replay_id: {e}")))
}
