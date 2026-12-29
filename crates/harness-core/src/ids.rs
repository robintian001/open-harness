//! New-typed identifiers (§9, §16, §27).
//!
//! UUID-backed ids carry a short human-readable prefix in their `Display` /
//! `FromStr` form so a bare string like `ses_0182...` cannot be confused with
//! `msg_0182...` at API boundaries. String-backed ids (Scope / Branch / Model)
//! wrap `String` transparently.

use crate::error::ScopeError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

/// Deepest scope path §27 accepts (`tenant/product/…/session`).
const MAX_SCOPE_SEGMENTS: usize = 8;

macro_rules! newtype_uuid_id {
    ($name:ident, $prefix:literal) => {
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            Hash,
            PartialOrd,
            Ord,
            Serialize,
            Deserialize,
            JsonSchema,
        )]
        #[serde(transparent)]
        pub struct $name(#[schemars(with = "String")] Uuid);

        impl $name {
            pub fn new() -> Self {
                Self(Uuid::new_v4())
            }
            pub fn from_uuid(u: Uuid) -> Self {
                Self(u)
            }
            pub fn as_uuid(&self) -> Uuid {
                self.0
            }
            pub const PREFIX: &'static str = $prefix;
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}_{}", $prefix, self.0.hyphenated())
            }
        }

        impl FromStr for $name {
            type Err = uuid::Error;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                let core = s.strip_prefix(concat!($prefix, "_")).unwrap_or(s);
                Ok(Self(Uuid::parse_str(core)?))
            }
        }
    };
}

macro_rules! newtype_str_id {
    ($name:ident) => {
        #[derive(
            Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
        )]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new(s: impl Into<String>) -> Self {
                Self(s.into())
            }
            pub fn as_str(&self) -> &str {
                &self.0
            }
            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = std::convert::Infallible;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Ok(Self(s.to_string()))
            }
        }
    };
}

newtype_uuid_id!(SessionId, "ses");
newtype_uuid_id!(TurnId, "turn");
newtype_uuid_id!(StepId, "step");
newtype_uuid_id!(MessageId, "msg");
newtype_uuid_id!(ToolCallId, "tc");
newtype_uuid_id!(EventId, "ev");
newtype_uuid_id!(AgentId, "agent");
newtype_uuid_id!(TaskId, "task");
newtype_uuid_id!(IntentId, "int");
newtype_uuid_id!(ApprovalId, "apr");
newtype_uuid_id!(PluginId, "plug");
newtype_uuid_id!(WorkflowId, "wf");
newtype_uuid_id!(GoalId, "goal");
newtype_uuid_id!(CheckpointId, "ckpt");
newtype_uuid_id!(ActorId, "actor");
// §18 audit row identity. Not part of any event: the audit chain is its own
// append-only record, referenced by nothing the replay path reads.
newtype_uuid_id!(AuditId, "aud");
// §32 attribution: one changed block (a diff hunk or a whole write). Minted by
// the `post_process` stage and carried by `file/change@1`, so a `(file, line)`
// lookup can name the change even after later edits moved the lines around.
newtype_uuid_id!(ChangeId, "chg");
// §33 gate: one verification run's identity. Minted when the run opens and carried by
// `gate/result@1` plus the `verification_runs` row, so a trace panel can point at a run
// that a later attempt of the same level has already superseded.
newtype_uuid_id!(VerificationId, "ver");
// §34 replay: one branch replay's identity. Minted when the replay starts and carried by
// `session/branch_promoted@1` plus the `replays` row, so `replay/status` and `replay/promote`
// can name a branch that was created by an earlier request (or an earlier process).
newtype_uuid_id!(ReplayId, "rpl");
// §11 / M7 Skills: one skill's identity. Minted when a skill is discovered or installed
// and carried by `skill/*` events plus the `skills` row, so an update manifest can name the
// skill it targets (`Target::Skill`) before the skill subsystem is fully wired.
newtype_uuid_id!(SkillId, "skill");

newtype_str_id!(ModelId);
newtype_str_id!(BranchId);
newtype_str_id!(ScopeId);
newtype_str_id!(SeedRef);
newtype_str_id!(ContentRef);
newtype_str_id!(CompactionId);

/// Intent version, monotonic within an `IntentId`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(transparent)]
pub struct IntentVersion(pub u32);

impl IntentVersion {
    pub fn new(v: u32) -> Self {
        Self(v)
    }
    pub fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for IntentVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}", self.0)
    }
}

impl BranchId {
    pub fn main() -> Self {
        Self::new("main")
    }

    pub fn is_main(&self) -> bool {
        self.0 == "main"
    }

    /// §34: the naming scheme the design states (`branch_1`, `branch_2`, …). Allocated by
    /// the replay engine rather than by callers, so two what-ifs cannot be filed under one
    /// column value by accident.
    pub fn replay(n: u64) -> Self {
        Self::new(format!("branch_{n}"))
    }

    /// The number in `branch_N`, or `None` for the trunk and for any name this scheme did
    /// not mint — which is how the engine picks the next free branch.
    pub fn replay_number(branch: &BranchId) -> Option<u64> {
        branch
            .0
            .strip_prefix("branch_")
            .and_then(|n| n.parse().ok())
    }
}

impl EventId {
    /// Deterministic identity for a row written before §17.1 assigned one, used
    /// by the schema backfill: uuid v5 over the event's storage address, so
    /// re-running the migration on the same database yields the same id.
    ///
    /// Live appends mint a random v4 id instead. A `(session, seq)`-derived
    /// identity would break the DAG wherever seq is reassigned — the JSONL
    /// import path renumbers a non-dense source log (§17.1) — and every
    /// `parent_event_id` pointing at such an id would dangle.
    pub fn derive_for(session: SessionId, seq: u64) -> Self {
        let name = format!("open-harness://event/{session}/{seq}");
        Self(Uuid::new_v5(&Uuid::NAMESPACE_URL, name.as_bytes()))
    }
}

impl ActorId {
    /// Deterministic actor for a frame that predates the field (§17.4: a migration
    /// step may fill a missing value, and the value must be the same on every
    /// import — §19 pins replay stability, so a fresh random actor per read is not
    /// allowed). Derived from the event's own address rather than minted.
    ///
    /// Only the `@0` identifier space is shared with a live id: this names the
    /// *source log*, not a principal that can authenticate, so nothing here grants
    /// or attributes agency beyond "this row came from an unlabelled import".
    pub fn legacy_import(session: &str, seq: u64) -> Self {
        let name = format!("open-harness://actor-legacy/{session}/{seq}");
        Self(Uuid::new_v5(&Uuid::NAMESPACE_URL, name.as_bytes()))
    }
}

impl ScopeId {
    /// M1 default single-tenant scope (see plan §六).
    pub fn default_local() -> Self {
        Self::new("local/default")
    }

    /// Validate a scope path (§27): non-empty, no empty / leading / trailing
    /// segments, each segment `[A-Za-z0-9._-]`, at most
    /// [`MAX_SCOPE_SEGMENTS`] deep. Use this at trust boundaries (config,
    /// verified claims); [`ScopeId::new`] stays infallible for internal use.
    pub fn parse(s: &str) -> Result<Self, ScopeError> {
        if s.is_empty() {
            return Err(ScopeError::Invalid("scope is empty".into()));
        }
        if s.starts_with('/') || s.ends_with('/') {
            return Err(ScopeError::Invalid(format!("{s}: leading or trailing '/'")));
        }
        let segments: Vec<&str> = s.split('/').collect();
        if segments.len() > MAX_SCOPE_SEGMENTS {
            return Err(ScopeError::Invalid(format!(
                "{s}: {} segments, max {MAX_SCOPE_SEGMENTS}",
                segments.len()
            )));
        }
        for seg in &segments {
            if seg.is_empty() {
                return Err(ScopeError::Invalid(format!("{s}: empty segment")));
            }
            if !seg
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
            {
                return Err(ScopeError::Invalid(format!(
                    "{s}: segment {seg} has unsupported characters"
                )));
            }
        }
        Ok(Self(s.to_string()))
    }

    /// The path split on segment boundaries (§27).
    pub fn segments(&self) -> impl Iterator<Item = &str> {
        self.0.split('/')
    }

    /// First segment — the tenant (§27).
    pub fn tenant(&self) -> Option<&str> {
        self.0.split('/').next().filter(|s| !s.is_empty())
    }

    /// Second segment — the product under the tenant, if present (§27).
    pub fn product(&self) -> Option<&str> {
        self.0.split('/').nth(1)
    }

    /// Last segment, if the path is more than one level deep.
    pub fn leaf(&self) -> Option<&str> {
        let mut it = self.0.rsplit('/');
        let last = it.next()?;
        it.next().map(|_| last)
    }

    /// Number of path segments.
    pub fn depth(&self) -> usize {
        self.0.split('/').count()
    }

    /// Append one segment below this scope (§27).
    pub fn child(&self, seg: &str) -> Self {
        Self::new(format!("{}/{}", self.0, seg))
    }

    /// The scope one level up, or `None` at the root.
    pub fn parent(&self) -> Option<Self> {
        self.0.rsplit_once('/').map(|(head, _)| Self::new(head))
    }

    /// Segment-boundary prefix test, never a raw string prefix (§27): `acme/api`
    /// is an ancestor of `acme/api/bot` but *not* of `acme/apix`. Equality is
    /// handled by [`ScopeId::can_access`], not here.
    pub fn is_ancestor_of(&self, other: &Self) -> bool {
        match other.0.strip_prefix(self.0.as_str()) {
            // The remainder must start a new, non-empty segment: `acme/api` is
            // an ancestor of `acme/api/bot`, never of `acme/apix`.
            Some(rest) => rest.starts_with('/') && rest.len() > 1,
            None => false,
        }
    }

    /// Reverse of [`ScopeId::is_ancestor_of`].
    pub fn is_descendant_of(&self, other: &Self) -> bool {
        other.is_ancestor_of(self)
    }

    /// Can a connection holding `self` reach `target` (§16)? Equality always
    /// passes. Ancestors additionally pass when the scope tree is enabled
    /// (`[auth].scope_tree`), so the default keeps M3/M5 exact-match semantics.
    pub fn can_access(&self, target: &Self, tree: bool) -> bool {
        self == target || (tree && self.is_ancestor_of(target))
    }
}

/// §27 names the tree view `Scope`; it is the same newtype the wire already
/// carries, so no second parallel type is introduced.
pub type Scope = ScopeId;

/// Free-function form of [`ScopeId::can_access`] (§27), for callers that want a
/// `Result` (attribution's `scope_enforced`, RPC param checks).
pub fn assert_access(owner: &ScopeId, target: &ScopeId, tree: bool) -> Result<(), ScopeError> {
    if owner.can_access(target, tree) {
        Ok(())
    } else {
        Err(ScopeError::Denied {
            owner: owner.clone(),
            target: target.clone(),
        })
    }
}

impl ModelId {
    pub fn unknown() -> Self {
        Self::new("unknown")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_event_id_is_stable_and_scoped_to_the_row() {
        let session = SessionId::from_uuid(Uuid::from_u128(7));
        let a = EventId::derive_for(session, 3);
        assert_eq!(a, EventId::derive_for(session, 3), "backfill is repeatable");
        assert_ne!(a, EventId::derive_for(session, 4));
        assert_ne!(
            a,
            EventId::derive_for(SessionId::from_uuid(Uuid::from_u128(8)), 3)
        );
        // Round-trips through the prefixed wire form the events table stores.
        assert_eq!(a.to_string().parse::<EventId>().unwrap(), a);
    }

    #[test]
    fn session_id_display_prefixes_uuid() {
        let id = SessionId::new();
        let s = id.to_string();
        assert!(s.starts_with("ses_"), "got {s}");
        let parsed: SessionId = s.parse().unwrap();
        assert_eq!(parsed, id);
    }

    #[test]
    fn session_id_from_str_tolerates_missing_prefix() {
        let id = SessionId::new();
        let bare = id.as_uuid().hyphenated().to_string();
        let parsed: SessionId = bare.parse().unwrap();
        assert_eq!(parsed, id);
    }

    #[test]
    fn different_id_types_are_not_interchangeable_at_runtime() {
        // Same UUID bytes but different prefix — parsing must yield distinct
        // types. This is a smoke check that our Display/FromStr round trip
        // preserves the identity of each newtype.
        let u = Uuid::new_v4();
        let ses = SessionId::from_uuid(u);
        let msg = MessageId::from_uuid(u);
        assert_ne!(ses.to_string().chars().count(), 0);
        assert_ne!(msg.to_string(), ses.to_string());
    }

    #[test]
    fn branch_and_scope_are_transparent_strings() {
        let b = BranchId::main();
        assert_eq!(serde_json::to_string(&b).unwrap(), "\"main\"");
        let s = ScopeId::default_local();
        assert_eq!(s.as_str(), "local/default");
    }

    #[test]
    fn scope_parse_accepts_paths_and_rejects_malformed_ones() {
        for ok in ["local", "local/default", "acme/api/bot", "a.b_c-d/e"] {
            assert!(ScopeId::parse(ok).is_ok(), "{ok} should parse");
        }
        for bad in [
            "",
            "/lead",
            "trail/",
            "double//slash",
            "has space/x",
            "emoji/\u{1f600}",
            "a/b/c/d/e/f/g/h/i", // 9 segments > MAX_SCOPE_SEGMENTS
        ] {
            assert!(ScopeId::parse(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn scope_tree_exposes_segments_and_navigation() {
        let s = ScopeId::new("acme/api/bot");
        assert_eq!(s.segments().collect::<Vec<_>>(), ["acme", "api", "bot"]);
        assert_eq!(s.tenant(), Some("acme"));
        assert_eq!(s.product(), Some("api"));
        assert_eq!(s.leaf(), Some("bot"));
        assert_eq!(s.depth(), 3);
        assert_eq!(s.parent().unwrap(), ScopeId::new("acme/api"));
        assert_eq!(s.child("session-1"), ScopeId::new("acme/api/bot/session-1"));

        let root = ScopeId::new("local");
        assert_eq!(root.tenant(), Some("local"));
        assert_eq!(root.product(), None);
        assert_eq!(root.leaf(), None, "a single-segment path has no leaf");
        assert_eq!(root.parent(), None);
    }

    #[test]
    fn ancestor_matches_on_segment_boundaries() {
        let org = ScopeId::new("acme/api");
        assert!(org.is_ancestor_of(&ScopeId::new("acme/api/bot")));
        assert!(
            !org.is_ancestor_of(&ScopeId::new("acme/apix")),
            "not a string prefix"
        );
        assert!(
            !org.is_ancestor_of(&ScopeId::new("acme")),
            "a parent is not an ancestor of its own parent"
        );
        assert!(
            !org.is_ancestor_of(&org.clone()),
            "equality is handled by can_access, not ancestry"
        );
        assert!(ScopeId::new("acme/api/bot").is_descendant_of(&org));
    }

    #[test]
    fn can_access_is_strict_by_default_and_hierarchical_with_the_tree() {
        let parent = ScopeId::new("acme/api");
        let child = ScopeId::new("acme/api/bot");
        let sibling = ScopeId::new("acme/apix");

        // Default (scope_tree = false): M3/M5 exact-match semantics.
        assert!(parent.can_access(&parent, false));
        assert!(!parent.can_access(&child, false));
        assert!(!child.can_access(&parent, false));

        // Tree on: ancestors see descendants, never sideways or upward.
        assert!(parent.can_access(&child, true));
        assert!(!child.can_access(&parent, true));
        assert!(!parent.can_access(&sibling, true));

        assert!(assert_access(&parent, &child, true).is_ok());
        let err = assert_access(&parent, &child, false).unwrap_err();
        assert!(err.to_string().contains("acme/api"), "{err}");
    }

    #[test]
    fn orchestration_ids_round_trip_through_prefix() {
        // Each new M4 id must Display with its own prefix and parse back.
        let cases: Vec<(String, String)> = [
            PluginId::new().to_string(),
            WorkflowId::new().to_string(),
            GoalId::new().to_string(),
            CheckpointId::new().to_string(),
            ActorId::new().to_string(),
            // §33: a verification run, whose `ver_` prefix keeps it distinct from a
            // change block's `chg_` even though both name an event-adjacent fact.
            ChangeId::new().to_string(),
            VerificationId::new().to_string(),
        ]
        .into_iter()
        .map(|s| {
            let prefix = s.split('_').next().unwrap().to_string();
            (prefix, s)
        })
        .collect();
        for (prefix, s) in cases {
            assert!(s.starts_with(&format!("{prefix}_")), "got {s}");
        }
        let plug = PluginId::new();
        assert_eq!(plug.to_string().parse::<PluginId>().unwrap(), plug);
        let wf = WorkflowId::new();
        assert_eq!(wf.to_string().parse::<WorkflowId>().unwrap(), wf);
        let goal = GoalId::new();
        assert_eq!(goal.to_string().parse::<GoalId>().unwrap(), goal);
        let ckpt = CheckpointId::new();
        assert_eq!(ckpt.to_string().parse::<CheckpointId>().unwrap(), ckpt);
        let actor = ActorId::new();
        assert_eq!(actor.to_string().parse::<ActorId>().unwrap(), actor);
        let chg = ChangeId::new();
        assert_eq!(chg.to_string().parse::<ChangeId>().unwrap(), chg);
        let ver = VerificationId::new();
        assert_eq!(ver.to_string().parse::<VerificationId>().unwrap(), ver);
        assert!(ver.to_string().starts_with("ver_"));
        // Same bytes, different identity: a run id must not parse as a change id.
        assert_ne!(
            VerificationId::from_uuid(chg.as_uuid()).to_string(),
            chg.to_string()
        );
    }
}
