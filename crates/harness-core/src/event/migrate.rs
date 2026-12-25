//! §17.4 payload version replay: the migration chain, as pure functions.
//!
//! The rule this file exists for is the one §17.4 states in a line: *a migration is
//! a pure replay — an old log upgraded step by step under a new version must still
//! read, and must read the same way.* Three consequences shape everything below:
//!
//! 1. **Stepwise only.** `0 → 2` is not one function; it is `0 → 1` then `1 → 2`.
//!    Skipping a step is how a chain turns into a pile of special cases.
//! 2. **Additive only.** A step may rename a kind and fill in fields a reader would
//!    otherwise have to invent. It never reinterprets a written value and never
//!    deletes a field.
//! 3. **No in-place rewrite.** Old frames are read, lifted into a new value, and
//!    appended; the stored bytes stay what they were.
//!
//! Two levels are live, which is what makes the chain *run* instead of merely
//! exist:
//!
//! - `@0 → @1` is real read compatibility. M1/M2-era debug exports spell kinds
//!   without a version suffix (`"user/message"`) and their envelopes carry neither
//!   `branch` nor `scope`, so such a frame does not deserialize at all — it is not
//!   "read differently", it is unreadable. [`lift_legacy`] hands it the §17.1
//!   envelope defaults and the `@1` spelling.
//! - `@1 → @2` is **declared but not published**. [`kind_version`] records the
//!   pending step for the two kinds whose field set grew after their `@1` was
//!   frozen (`user/message` gained `attachments`, `checkpoint/hit` gained `actor`),
//!   and [`migrate_frame`] will produce that frame on request. It is not what any
//!   producer writes, because renaming a published kind is a wire break that owes a
//!   version bump (§35.3: 0.6.0) plus every consumer's kind filter with it — so the
//!   Rust structs carry the fields with `#[serde(default)]` and the bump stays a
//!   declaration. The tests pin both halves of that ruling.

use serde_json::Value as Json;

use super::SessionEvent;
use crate::error::{CoreError, Result};

/// The pre-versioning spelling (§17.4's chain head).
pub const LEGACY_VERSION: u32 = 0;
/// The version every kind is written at today.
pub const CURRENT_VERSION: u32 = 1;

/// A declared kind version: what a kind is called, how far it has been published,
/// and — separately — what its next step would add.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KindVersion {
    /// Full wire tag of the published version, e.g. `"user/message@1"`.
    pub kind: &'static str,
    /// Kind name without the version, used to recognise `@0` frames.
    pub base: &'static str,
    /// The published version. Readers may only ever see this one.
    pub published: u32,
    /// The declared next step, if the payload has already grown past what
    /// `@published` names. A pending step is never written by a producer.
    pub pending: Option<PendingStep>,
}

/// The pending half of a [`KindVersion`]: target version, the fields the step
/// fills in, and why the step is not on the wire yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingStep {
    pub to: u32,
    pub adds: &'static [&'static str],
    pub why: &'static str,
}

/// One migration that actually ran, so a caller can log *which* step touched a
/// frame instead of asserting the output merely looks current.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationStep {
    pub kind: &'static str,
    pub from: u32,
    pub to: u32,
}

/// Every kind the current build can write, at its published version.
///
/// Derived from the payload union's own [`super::EventPayload::kind`] strings, so a
/// new variant cannot join §17.2/§17.3 without joining this table too — a test
/// compares the two sets and fails on drift in either direction.
pub fn kind_versions() -> Vec<KindVersion> {
    super::all_kinds()
        .into_iter()
        .map(|kind| {
            let base = kind.split('@').next().unwrap_or(kind);
            let pending = match base {
                "user/message" => Some(PendingStep {
                    to: 2,
                    adds: &["attachments"],
                    why: "`attachments` joined the payload after `user/message@1` shipped and \
                          serde-defaults on read; the kind rename waits for the 0.6.0 bump \
                          (§35.3), so old logs keep their `@1` tag",
                }),
                "checkpoint/hit" => Some(PendingStep {
                    to: 2,
                    adds: &["actor"],
                    why: "same shape: `actor` was added to a published kind, so the version bump \
                          and the consumer notification travel together in 0.6.0",
                }),
                _ => None,
            };
            KindVersion {
                kind,
                base,
                published: CURRENT_VERSION,
                pending,
            }
        })
        .collect()
}

/// Look up one kind's declaration. `kind` may be spelled with or without `@n`.
pub fn kind_version(kind: &str) -> Option<KindVersion> {
    let base = kind.split('@').next().unwrap_or(kind);
    kind_versions()
        .into_iter()
        .find(|kv| kv.base == base || kv.kind == kind)
}

/// Which version of the format a decoded frame is written in.
///
/// Structural, not declared: the §17.1 envelope carries no version field of its own,
/// and adding one would itself be the break this module exists to avoid. The `@0`
/// tell is the missing `@n` suffix on `kind`.
pub fn detect_version(frame: &Json) -> u32 {
    match frame.get("kind").and_then(|k| k.as_str()) {
        Some(kind) => match kind.rsplit_once('@') {
            Some((_, tail)) => tail.parse().unwrap_or(CURRENT_VERSION),
            None => LEGACY_VERSION,
        },
        _ => LEGACY_VERSION,
    }
}

/// Move one frame exactly one step (`from → from + 1`), returning the step applied
/// or `None` when the frame already carries that version's shape.
///
/// What it cannot express is refused rather than guessed at: silently keeping an
/// unknown kind would corrupt the derived history, which is the one thing §17.4
/// promises not to do.
pub fn migrate_frame(frame: &mut Json, from: u32, to: u32) -> Result<Option<MigrationStep>> {
    if to < from {
        return Err(CoreError::Persistence(format!(
            "migration: refusing to go backwards ({from} -> {to})"
        )));
    }
    if from + 1 != to {
        return Err(CoreError::Persistence(format!(
            "migration: {from}->{to} skips a step; §17.4 chains one version at a time"
        )));
    }
    let version = detect_version(frame);
    if version != from {
        return Err(CoreError::Persistence(format!(
            "migration: frame is at v{version}, not the v{from} the step {from}->{to} expects"
        )));
    }
    match from {
        LEGACY_VERSION => lift_legacy(frame).map(Some),
        1 => lift_one_to_two(frame),
        other => Err(CoreError::Persistence(format!(
            "migration: no step is declared from v{other}"
        ))),
    }
}

/// Walk a frame from `from` up to `to`, one step at a time, listing the steps that
/// actually ran. A kind with no declared step at some level simply stops moving.
pub fn migrate_chain(frame: &mut Json, from: u32, to: u32) -> Result<Vec<MigrationStep>> {
    let mut steps = Vec::new();
    let mut at = from;
    while at < to {
        if let Some(step) = migrate_frame(frame, at, at + 1)? {
            steps.push(step);
        }
        at += 1;
    }
    Ok(steps)
}

/// The `@0 → @1` step: real read compatibility for pre-§17.1 exports.
fn lift_legacy(frame: &mut Json) -> Result<MigrationStep> {
    let obj = frame
        .as_object_mut()
        .ok_or_else(|| CoreError::Persistence("migration: frame is not a JSON object".into()))?;
    let raw_kind = obj
        .get("kind")
        .and_then(|k| k.as_str())
        .map(str::to_string)
        .ok_or_else(|| CoreError::Persistence("migration: frame has no `kind`".into()))?;
    let base = raw_kind.split('@').next().unwrap_or(&raw_kind);
    let declared = kind_version(base)
        .ok_or_else(|| {
            CoreError::Persistence(format!(
                "migration: unknown legacy kind `{raw_kind}` — refusing to invent a shape for it"
            ))
        })?
        .base;
    obj.insert(
        "kind".into(),
        Json::String(format!("{declared}@{CURRENT_VERSION}")),
    );
    // §17.1 envelope defaults. `branch` is required by the envelope and postdates
    // the first exports; every event written before it exists is on the main branch
    // by construction, since nothing could produce another one (§34 has no
    // producer until PR-F).
    obj.entry("branch")
        .or_insert_with(|| Json::String("main".into()));
    // `scope` likewise arrived with tenancy: the only tenant a pre-M6 binary could
    // reach was the built-in default.
    obj.entry("scope")
        .or_insert_with(|| Json::String(crate::ids::ScopeId::default_local().to_string()));
    Ok(MigrationStep {
        kind: declared,
        from: LEGACY_VERSION,
        to: CURRENT_VERSION,
    })
}

/// The `@1 → @2` step, for the two kinds that declare a pending bump.
///
/// It produces a frame no current reader accepts, which is exactly why it lives here
/// rather than in the deserializer: the chain is exercisable, the wire is unchanged.
/// The step renames the tag and fills only the fields that are missing, so running it
/// on a frame that already carries them yields the same bytes — idempotence is asserted
/// in the tests rather than enforced by a probe that would refuse a legitimately
/// re-tagged row.
fn lift_one_to_two(frame: &mut Json) -> Result<Option<MigrationStep>> {
    let obj = frame
        .as_object_mut()
        .ok_or_else(|| CoreError::Persistence("migration: frame is not a JSON object".into()))?;
    let kind = obj
        .get("kind")
        .and_then(|k| k.as_str())
        .map(str::to_string)
        .ok_or_else(|| CoreError::Persistence("migration: frame has no `kind`".into()))?;
    let base = kind.split('@').next().unwrap_or(&kind);
    let Some(kv) = kind_version(base) else {
        return Err(CoreError::Persistence(format!(
            "migration: unknown kind `{kind}`"
        )));
    };
    let Some(pending) = kv.pending else {
        return Ok(None);
    };
    // Read the envelope address before the mutable borrow on `data` below, and keep
    // the step idempotent: a field the frame already carries is never overwritten.
    // Deterministic on purpose: an import has to yield the same frame twice (§19
    // replay stability), so a synthetic actor is derived from the event's own
    // address instead of being minted.
    let session = obj
        .get("session_id")
        .and_then(|s| s.as_str())
        .unwrap_or("-")
        .to_string();
    let seq = obj.get("seq").and_then(|s| s.as_u64()).unwrap_or(0);
    let data = obj
        .entry("data")
        .or_insert_with(|| Json::Object(serde_json::Map::new()));
    let map = data
        .as_object_mut()
        .ok_or_else(|| CoreError::Persistence("migration: `data` is not an object".into()))?;
    match kv.base {
        "user/message" => {
            map.entry("attachments")
                .or_insert_with(|| Json::Array(Vec::new()));
        }
        "checkpoint/hit" => {
            // A frame that already names an actor keeps it: a step may fill a missing
            // field, never reinterpret a written one.
            if !map.contains_key("actor") {
                map.insert(
                    "actor".into(),
                    Json::String(
                        crate::ids::ActorId::legacy_import(&session, seq)
                            .as_uuid()
                            .to_string(),
                    ),
                );
            }
        }
        other => {
            return Err(CoreError::Persistence(format!(
                "migration: `{other}@{}` is declared but has no step function",
                pending.to
            )))
        }
    }
    obj.insert(
        "kind".into(),
        Json::String(format!("{}@{}", kv.base, pending.to)),
    );
    Ok(Some(MigrationStep {
        kind: kv.base,
        from: kv.published,
        to: pending.to,
    }))
}

/// The typed face of the chain (§17.4's entry point).
///
/// A [`SessionEvent`] only exists at the version the current binary understands, so
/// the meaningful requests are `legacy → current` (lift, then re-read) and
/// `current → current` (identity — what a hot path calls on every append). Asking
/// for a version above [`CURRENT_VERSION`] is refused here even though
/// [`migrate_frame`] can produce it: there is no variant to hold an `@2` frame until
/// the kind is published.
pub fn migrate_event(ev: SessionEvent, from: u32, to: u32) -> Result<SessionEvent> {
    if to > CURRENT_VERSION {
        return Err(CoreError::Persistence(format!(
            "migration: v{to} is declared but unpublished (§17.4); migrate_frame can produce \
             the frame, migrate_event cannot hold it as an event"
        )));
    }
    if from == to {
        return Ok(ev);
    }
    let mut frame = serde_json::to_value(&ev)
        .map_err(|e| CoreError::Persistence(format!("migration: re-encode failed: {e}")))?;
    // A typed event always serialises at the current version, so the declared start
    // of the walk is what the caller believes the source log was, not what this
    // frame is; the chain is driven from the detected version forward.
    let detected = detect_version(&frame);
    migrate_chain(&mut frame, detected, to)?;
    if from == LEGACY_VERSION {
        // Nothing to undo: the envelope defaults are what a lifted frame gets.
        debug_assert_eq!(frame["branch"], Json::String("main".into()));
    }
    serde_json::from_value(frame)
        .map_err(|e| CoreError::Persistence(format!("migration: result does not read back: {e}")))
}

/// Decode one JSON line, taking the migration chain when the frame is older than the
/// envelope (§17.4: an old log must read under a new version).
///
/// The fast path is the current shape: a frame that deserializes is never
/// re-serialised, so a today-written log pays nothing for the chain existing.
pub fn decode_frame_line(line: &[u8]) -> Result<SessionEvent> {
    if let Ok(ev) = serde_json::from_slice::<SessionEvent>(line) {
        return Ok(ev);
    }
    let mut frame: Json = serde_json::from_slice(line).map_err(|e| {
        CoreError::Persistence(format!("migration: frame is not readable JSON: {e}"))
    })?;
    let from = detect_version(&frame);
    migrate_chain(&mut frame, from, CURRENT_VERSION)?;
    serde_json::from_value(frame).map_err(|e| {
        CoreError::Persistence(format!("migration: lifted frame is still unreadable: {e}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::payload::{
        CheckpointHitPayload, CheckpointNext, CheckpointTransition, Content, TurnCause,
        TurnStartPayload, UserMessagePayload,
    };
    use crate::event::{EventBuilder, EventPayload};
    use crate::ids::{
        ActorId, AgentId, BranchId, CheckpointId, EventId, MessageId, SessionId, TurnId,
    };
    use serde_json::json;

    /// §17.4's table and §17.2/§17.3's union must be the same set in either
    /// direction: a kind added to the enum without a row here would be silently
    /// unmigratable, and a row without a variant would advertise a kind we never
    /// write.
    #[test]
    fn the_kind_table_and_the_payload_union_agree() {
        let declared: std::collections::BTreeSet<&str> =
            kind_versions().into_iter().map(|kv| kv.kind).collect();
        let written: std::collections::BTreeSet<&str> =
            super::super::all_kinds().into_iter().collect();
        assert_eq!(declared, written, "§17.4 table drifted from EventPayload");
        assert!(declared.contains("system/message@1"));
        assert!(declared.contains("session/end-seed@1"));
        // Exactly the two kinds the plan's §17.4 example names carry a pending step,
        // and nothing else claims one — a stray `pending` would advertise a bump that
        // no struct field justifies.
        let pending: Vec<&str> = kind_versions()
            .into_iter()
            .filter(|kv| kv.pending.is_some())
            .map(|kv| kv.base)
            .collect();
        assert_eq!(pending, vec!["user/message", "checkpoint/hit"]);
        assert_eq!(kind_version("user/message@1").unwrap().published, 1);
        assert_eq!(kind_version("user/message").unwrap().kind, "user/message@1");
        assert!(kind_version("nope/nope").is_none());
    }

    #[test]
    fn a_v0_frame_walks_the_chain_and_reads() {
        // Exactly what an M1-era export wrote: no `@n`, no branch, no scope. Ids are
        // `#[serde(transparent)]` uuids on the wire (§17.1), so the fixture spells
        // them that way rather than in the human-facing prefixed form.
        let mut frame = json!({
            "seq": 3,
            "ts": 1_700_000_000i64,
            "session_id": SessionId::new().as_uuid().to_string(),
            "kind": "user/message",
            "data": { "message_id": MessageId::new().as_uuid().to_string(),
                      "content": {"type":"text","text":"hi"} }
        });
        let steps = migrate_chain(&mut frame, LEGACY_VERSION, CURRENT_VERSION).unwrap();
        assert_eq!(
            steps
                .iter()
                .map(|s| (s.kind, s.from, s.to))
                .collect::<Vec<_>>(),
            vec![("user/message", 0, 1)]
        );
        assert_eq!(frame["kind"], json!("user/message@1"));
        assert_eq!(frame["branch"], json!("main"));
        assert_eq!(
            frame["scope"],
            json!(crate::ids::ScopeId::default_local().to_string())
        );
        let ev: SessionEvent = serde_json::from_value(frame.clone()).unwrap();
        assert!(matches!(ev.payload, EventPayload::UserMessage(_)));

        // Re-importing the lifted log is a no-op: it now takes the fast path, so the
        // chain touches it exactly once (§15.2 re-entrancy).
        assert_eq!(detect_version(&frame), CURRENT_VERSION);
        let bytes = serde_json::to_vec(&frame).unwrap();
        let again = decode_frame_line(&bytes).unwrap();
        assert_eq!(again, ev, "a lifted frame must not move a second time");
        let mut stable = frame.clone();
        assert!(
            migrate_frame(&mut stable, CURRENT_VERSION, CURRENT_VERSION + 1)
                .unwrap()
                .is_some_and(|s| s.kind == "user/message")
        );
        assert_eq!(detect_version(&stable), 2);
        let mut twice = stable.clone();
        assert!(
            migrate_frame(&mut twice, 2, 3).is_err(),
            "no v2 step exists"
        );
        assert_eq!(twice, stable, "a refused step leaves the frame alone");
    }

    /// The `@1 → @2` step is implemented and runnable, and is *not* what the writer
    /// emits. Both halves matter: §17.4 asks for a chain of at least two live
    /// levels, §35.3 forbids renaming a published kind inside 0.5.0.
    #[test]
    fn the_pending_bump_is_a_real_step_that_the_reader_refuses() {
        let ev = EventBuilder::new(7, 1_700_000_000, SessionId::new()).build(
            EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text("hi"),
                attachments: vec![],
            }),
        );
        let mut frame = serde_json::to_value(&ev).unwrap();
        assert_eq!(
            frame["kind"],
            json!("user/message@1"),
            "still @1 on the wire"
        );
        let step = migrate_frame(&mut frame, 1, 2).unwrap().unwrap();
        assert_eq!((step.kind, step.from, step.to), ("user/message", 1, 2));
        assert_eq!(frame["kind"], json!("user/message@2"));
        assert_eq!(
            frame["data"]["attachments"],
            json!([]),
            "the step fills the field the struct already has"
        );
        // The typed entry point refuses it rather than quietly downgrading.
        let err = migrate_event(ev.clone(), 1, 2).unwrap_err().to_string();
        assert!(err.contains("declared but unpublished"), "{err}");
        // And the current deserializer will not swallow the future tag.
        assert!(serde_json::from_value::<SessionEvent>(frame).is_err());
    }

    #[test]
    fn the_checkpoint_hit_step_derives_a_stable_actor() {
        let session = SessionId::new();
        let seq = 4;
        let build = || {
            serde_json::to_value(EventBuilder::new(seq, 1_700_000_000, session).build(
                EventPayload::CheckpointHit(CheckpointHitPayload {
                    checkpoint_id: CheckpointId::new(),
                    at_event_id: EventId::new(),
                    transition: CheckpointTransition::Hit,
                    actor: ActorId::new(),
                    next: Some(CheckpointNext::Hold),
                }),
            ))
            .unwrap()
        };
        let mut frame = build();
        frame["data"].as_object_mut().unwrap().remove("actor");
        let step = migrate_frame(&mut frame, 1, 2).unwrap().unwrap();
        assert_eq!((step.kind, step.to), ("checkpoint/hit", 2));
        let actor = frame["data"]["actor"].clone();
        assert!(actor.is_string(), "actor must be filled: {frame}");
        // The derived id is a function of the event's address, not of the frame — and
        // the address it reads is the wire form of `session_id`, which is what an
        // importer has to hand it.
        let wire_session = frame["session_id"].as_str().unwrap().to_string();
        assert_eq!(
            actor,
            json!(ActorId::legacy_import(&wire_session, seq)
                .as_uuid()
                .to_string())
        );

        // Re-running the chain on the lifted frame keeps the identity it wrote: a
        // backfill that invents a new actor on each run is worthless (§19 replay
        // stability).
        let mut again = build();
        again["data"]
            .as_object_mut()
            .unwrap()
            .insert("actor".into(), actor.clone());
        assert!(migrate_frame(&mut again, 1, 2).unwrap().is_some());
        assert_eq!(again["data"]["actor"], actor, "the step is idempotent");
        let err = migrate_frame(&mut again, 2, 3).unwrap_err().to_string();
        assert!(err.contains("no step is declared from v2"), "{err}");

        assert_eq!(
            ActorId::legacy_import(&wire_session, seq),
            ActorId::legacy_import(&wire_session, seq)
        );
        assert_ne!(
            ActorId::legacy_import(&wire_session, seq),
            ActorId::legacy_import(&wire_session, seq + 1)
        );
        // And the derived id is a valid actor on the wire, not a synthetic string.
        assert!(ActorId::legacy_import(&wire_session, seq)
            .to_string()
            .starts_with("actor_"));
    }

    #[test]
    fn the_chain_refuses_to_skip_jump_or_invent() {
        let mut v0 = json!({
            "seq": 1, "ts": 0i64, "session_id": SessionId::new().to_string(),
            "kind": "turn/start", "data": {}
        });
        // Two levels at once is not a step.
        let err = migrate_frame(&mut v0, LEGACY_VERSION, 2)
            .unwrap_err()
            .to_string();
        assert!(err.contains("skips a step"), "{err}");
        // Walking 0 -> 2 through the chain lifts the kind and then finds no pending
        // step for `turn/start`, which is a pass rather than an error.
        let steps = migrate_chain(&mut v0, LEGACY_VERSION, 2).unwrap();
        assert_eq!(steps.len(), 1, "only the @0 -> @1 step applies");
        assert_eq!(v0["kind"], json!("turn/start@1"));
        // Backwards is not a migration.
        let mut current = json!({
            "seq": 1, "ts": 0i64, "session_id": SessionId::new().to_string(),
            "kind": "turn/start@1", "data": {}
        });
        assert!(migrate_frame(&mut current, 1, 0).is_err());
        // A frame at an unexpected start version is refused, not coerced.
        assert!(migrate_frame(&mut current, LEGACY_VERSION, 1).is_err());
        // An unknown kind is refused rather than defaulted.
        let mut alien = json!({
            "seq": 1, "ts": 0i64, "session_id": SessionId::new().to_string(),
            "kind": "quantum/leap", "data": {}
        });
        let err = migrate_frame(&mut alien, LEGACY_VERSION, 1)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown legacy kind"), "{err}");
        // A frame with no kind at all is not ours to guess.
        let mut headless = json!({ "seq": 1 });
        assert!(migrate_frame(&mut headless, LEGACY_VERSION, 1).is_err());
    }

    #[test]
    fn decode_frame_line_reads_both_shapes() {
        let sid = SessionId::new();
        let current = EventBuilder::new(1, 1_700_000_000, sid).build(EventPayload::TurnStart(
            TurnStartPayload {
                turn_id: TurnId::new(),
                agent_id: AgentId::new(),
                cause: TurnCause::UserInput,
                input: None,
            },
        ));
        let bytes = serde_json::to_vec(&current).unwrap();
        assert_eq!(decode_frame_line(&bytes).unwrap().payload, current.payload);

        let legacy = json!({
            "seq": 1, "ts": 1_600_000_000i64, "session_id": sid.as_uuid().to_string(),
            "kind": "turn/start",
            "data": {
                "turn_id": TurnId::new().as_uuid().to_string(),
                "agent_id": AgentId::new().as_uuid().to_string(),
                "cause": "user_input"
            }
        })
        .to_string();
        let lifted = decode_frame_line(legacy.as_bytes()).unwrap();
        assert_eq!(lifted.session_id, sid);
        assert_eq!(lifted.branch, BranchId::main());
        assert!(matches!(lifted.payload, EventPayload::TurnStart(_)));
    }
}
