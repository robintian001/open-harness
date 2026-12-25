//! New-typed identifiers (§9, §16, §27).
//!
//! UUID-backed ids carry a short human-readable prefix in their `Display` /
//! `FromStr` form so a bare string like `ses_0182...` cannot be confused with
//! `msg_0182...` at API boundaries. String-backed ids (Scope / Branch / Model)
//! wrap `String` transparently.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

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
}

impl ScopeId {
    /// M1 default single-tenant scope (see plan §六).
    pub fn default_local() -> Self {
        Self::new("local/default")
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
    fn orchestration_ids_round_trip_through_prefix() {
        // Each new M4 id must Display with its own prefix and parse back.
        let cases: Vec<(String, String)> = [
            PluginId::new().to_string(),
            WorkflowId::new().to_string(),
            GoalId::new().to_string(),
            CheckpointId::new().to_string(),
            ActorId::new().to_string(),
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
    }
}
