//! `update/*` methods (§11 / §24.1, M7 A5): `check` / `apply` / `rollback` / `status`.
//!
//! These are the wire form of the same state machine the `harness-cli update`
//! subcommands drive, reached through [`ServerState::updater`]. They are host-level
//! operations — the running binary is the target, not some session — so, like
//! `config/get`, they carry a caller's [`ScopeId`] only to answer the §27 rollout gate
//! (`update/check` consults it) and never to locate a resource.
//!
//! The zero-outbound red line holds exactly as on the CLI path: with
//! `[update].enabled = false`, `check` reports the current version and fetches nothing,
//! and `apply` / `rollback` refuse with 1013 rather than touch a binary. When the
//! persistence backend keeps no manifest queue, [`ServerState::updater`] is `None` and
//! every method here answers 1013 instead of fabricating a store.
//!
//! Unlike the CLI, these handlers do **not** append `update/*@1` events: there is no
//! session to append to. They hand the same payload structs back to the caller, so a
//! host that wants the durable record picks a session and appends them itself — which
//! keeps §17.1's "events belong to a session" invariant intact.

use std::path::PathBuf;
use std::time::Instant;

use harness_core::error::codes;
use harness_update::UpdateError;
use serde_json::{json, Value as Json};

use crate::handlers::session::core_err;
use crate::rpc::{jsonrpc_codes, ErrorObject};
use crate::state::ServerState;

/// `update/check([current_version])` — fetch the channel's signed manifests, verify,
/// park valid ones as pending, and report the newest candidate the caller's scope is
/// allowed to see (§11, §27). `current_version` defaults to this build's version.
pub async fn check(
    state: &ServerState,
    scope: &harness_core::ids::ScopeId,
    params: Json,
) -> Result<Json, ErrorObject> {
    let up = updater(state)?;
    let current = params
        .get("current_version")
        .and_then(Json::as_str)
        .unwrap_or(env!("CARGO_PKG_VERSION"))
        .to_string();
    // §27 (M7 A4/A5): the RPC carries the caller's scope through the rollout gate, so a
    // gated-off tenant sees "up to date" even while a manifest is parked for it.
    let report = up
        .check_gated(&current, Some(scope))
        .await
        .map_err(|e| refuse(state, e))?;
    state.metrics.record_update_check();
    Ok(json!({
        "enabled": report.enabled,
        "channel": report.payload.channel,
        "current_version": report.payload.current_version,
        "available_version": report.payload.available_version,
        "manifest_id": report.payload.manifest_id,
    }))
}

/// `update/apply([target])` — drain the verified pending queue onto `target` (default:
/// this server's own executable), backing the previous binary up to `<target>.old`.
/// Refused with 1013 while `[update].enabled` is off, so an un- opted-in host can never
/// be swapped out over the wire (§11 red line).
pub async fn apply(state: &ServerState, params: Json) -> Result<Json, ErrorObject> {
    let up = updater(state)?;
    require_enabled(state)?;
    let target = target_of(&params)?;
    let started = Instant::now();
    let report = up.apply(&target).await.map_err(|e| refuse(state, e))?;
    let duration_ms = started.elapsed().as_millis() as u64;
    state.metrics.record_update_apply(duration_ms);
    Ok(json!({
        "target": target.display().to_string(),
        "duration_ms": duration_ms,
        "applied": report.applied,
    }))
}

/// `update/rollback([target])` — restore the `.old` backup the last apply left behind
/// so the previous binary runs on the next launch. The newer row stays `applied`, so a
/// later `check` can offer it again; a rollback is itself reversible (§11 A4).
pub async fn rollback(state: &ServerState, params: Json) -> Result<Json, ErrorObject> {
    let up = updater(state)?;
    require_enabled(state)?;
    let target = target_of(&params)?;
    let payload = up.rollback(&target).await.map_err(|e| refuse(state, e))?;
    state.metrics.record_update_rollback();
    Ok(json!({
        "target": target.display().to_string(),
        "rollback": payload,
    }))
}

/// `update/status` — every manifest this build has parked, newest first, with its
/// status. A pure read of the durable queue; fetches nothing (§11).
pub async fn status(state: &ServerState) -> Result<Json, ErrorObject> {
    let up = updater(state)?;
    let rows = up.status().await.map_err(|e| refuse(state, e))?;
    // Projected field-by-field so the wire shape is fixed here rather than coupled to
    // `UpdateManifestRecord`'s derives; `manifest_json` (the full signed body) is left
    // out of the summary — `update/status` is a queue overview, not a manifest dump.
    let manifests: Vec<Json> = rows
        .iter()
        .map(|r| {
            json!({
                "manifest_id": r.manifest_id,
                "target": r.target,
                "version": r.version,
                "channel": r.channel,
                "status": r.status.as_str(),
                "created_at": r.created_at,
            })
        })
        .collect();
    Ok(json!({ "manifests": manifests }))
}

/// The update state machine, or 1013 when the backend keeps no manifest queue.
fn updater(state: &ServerState) -> Result<&std::sync::Arc<harness_update::Updater>, ErrorObject> {
    state
        .updater
        .as_ref()
        .ok_or_else(|| ErrorObject::new(codes::UPDATE_UNAVAILABLE, "no update manifest store"))
}

/// `apply` / `rollback` mutate a binary, so they demand the same explicit opt-in the
/// fetch path does. A host that left `[update].enabled` off is refused before any disk
/// work; `check`/`status` need no such gate (they fetch nothing / read the queue).
fn require_enabled(state: &ServerState) -> Result<(), ErrorObject> {
    if state.config.update.enabled {
        Ok(())
    } else {
        Err(ErrorObject::new(
            codes::UPDATE_UNAVAILABLE,
            "self-update is off ([update].enabled=false)",
        ))
    }
}

/// Resolve the binary to act on: an explicit `target` param, else this executable.
fn target_of(params: &Json) -> Result<PathBuf, ErrorObject> {
    if let Some(p) = params.get("target").and_then(Json::as_str) {
        return Ok(PathBuf::from(p));
    }
    std::env::current_exe().map_err(|e| {
        ErrorObject::new(
            jsonrpc_codes::INTERNAL_ERROR,
            format!("resolve current exe: {e}"),
        )
    })
}

/// Map an [`UpdateError`] onto a wire code, feeding `harness.update.manifest.invalid`
/// for the family that names an untrusted or malformed manifest (§18). A queue failure
/// is unwrapped back through [`core_err`] so it keeps the persistence code it already
/// carries rather than flattening to 1013.
fn refuse(state: &ServerState, e: UpdateError) -> ErrorObject {
    match e {
        UpdateError::Store(core) => core_err(core),
        UpdateError::SignatureInvalid
        | UpdateError::SignatureEncoding(_)
        | UpdateError::Expired { .. }
        | UpdateError::HashMismatch { .. }
        | UpdateError::MissingHash(_)
        | UpdateError::SizeMismatch { .. }
        | UpdateError::Malformed(_) => {
            state.metrics.record_update_manifest_invalid();
            ErrorObject::new(codes::UPDATE_UNAVAILABLE, format!("manifest refused: {e}"))
        }
        other => ErrorObject::new(codes::UPDATE_UNAVAILABLE, other.to_string()),
    }
}
