//! Minimal configuration surface for M1 (§29 subset).
//!
//! Loading order: defaults → profile TOML (optional) → env (`HARNESS_*`).
//! Full profile / bundle resolution lands with §21 in later milestones.

use std::path::{Path, PathBuf};

use crate::error::ScopeError;
use crate::event::payload::SubagentMode;
use crate::gate::{GateKind, GateLevel};
use crate::ids::{ModelId, ScopeId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LlmProviderKind {
    OpenAi,
    Mock,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct LlmConfig {
    pub provider: LlmProviderKind,
    #[schemars(with = "String")]
    pub base_url: Url,
    /// Name of the environment variable holding the API key. Never inline
    /// the secret itself (§13 red line).
    pub api_key_env: String,
    pub model: ModelId,
    pub max_tokens: u32,
    /// Per-turn agent-loop step budget. When a turn asks for more tool steps
    /// than this, the loop stops and ends on `turn/end@1` with
    /// `BUDGET_EXCEEDED` (1006). Defaults to 8 — the historical hard-coded
    /// value — so nothing changes unless an operator raises it
    /// (`--set llm.max_steps_per_turn=16`). This is the ordinary conversation
    /// budget; a sub-agent inside orchestration has its own
    /// `[orchestration] max_steps_per_subagent_turn`.
    #[serde(default = "default_max_steps_per_turn")]
    pub max_steps_per_turn: u32,
    /// On the last step the budget allows, withhold every tool and force a
    /// text-only synthesis so the turn closes on a written answer instead of
    /// `BUDGET_EXCEEDED` (1006) — the reserved-final-step behaviour added on
    /// 4/22, on by default so a default config is unchanged. Set to `false`
    /// (`--set llm.final_step_synthesis=false`) to restore the historical
    /// semantics: every budgeted step may call tools and overrunning ends on
    /// 1006. The trade-off is one tool-free LLM call and one of the
    /// `max_steps_per_turn` steps reserved for writing, so an exploration-heavy
    /// turn trades a step of reach for a guaranteed answer.
    #[serde(default = "default_final_step_synthesis")]
    pub final_step_synthesis: bool,
    /// Force the first step of a turn to be a tool-less planning step: the loop
    /// withholds every tool and appends a short directive ([`PLANNER_DIRECTIVE`])
    /// so the model must write a plan before it may explore. Off by default (a
    /// dogfooding experiment, not yet a shipped default): enable with
    /// `--set llm.planner_enabled=true`. Like the final-step reserve, the
    /// directive rides only on the transient request, so it adds 0 new event
    /// kind / RPC / schema, and the plan survives as an ordinary
    /// `assistant/message@1` in the log (later steps see it via replay).
    #[serde(default = "default_planner_enabled")]
    pub planner_enabled: bool,
    /// Demo/test-only knob: when the provider is `Mock`, drive the scripted
    /// turn through `fs.write` instead of `fs.read` so the §32 attribution
    /// path produces a real `file/change@1`. Defaults to `false`, which keeps
    /// the historical read-only mock and changes nothing in normal operation.
    pub mock_write: bool,
}

fn default_max_steps_per_turn() -> u32 {
    8
}

fn default_final_step_synthesis() -> bool {
    true
}

fn default_planner_enabled() -> bool {
    false
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            provider: LlmProviderKind::Mock,
            base_url: Url::parse("https://api.openai.com/v1").unwrap(),
            api_key_env: "OPENAI_API_KEY".into(),
            model: ModelId::new("gpt-4o-mini"),
            max_tokens: 4096,
            max_steps_per_turn: 8,
            final_step_synthesis: true,
            planner_enabled: false,
            mock_write: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StorageBackend {
    /// SQLite in WAL mode — the primary store (§5.4).
    #[default]
    Sqlite,
    /// Volatile store, kept for tests and one-shot invocations.
    Memory,
}

impl StorageBackend {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "sqlite" => Some(Self::Sqlite),
            "memory" => Some(Self::Memory),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Memory => "memory",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct SessionConfig {
    pub dir: PathBuf,
    pub backend: StorageBackend,
    /// Only used by the SQLite backend; relative paths resolve against the
    /// current working directory.
    pub db_path: PathBuf,
    /// Optional ceiling on how long a checkpoint write may block; `None` lets
    /// the store fall back to its own default. Serialized as whole seconds so
    /// it layers cleanly through figment TOML/env like the other durations
    /// (§21).
    #[serde(default, with = "duration_secs_opt")]
    #[schemars(with = "Option<u64>")]
    pub checkpoint_timeout: Option<std::time::Duration>,
}

/// Serialize an `Option<Duration>` as an optional whole-seconds integer, so a
/// profile can write `checkpoint_timeout = 30` without a nested struct (§21).
mod duration_secs_opt {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(
        value: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(d) => Some(d.as_secs()).serialize(serializer),
            None => None::<u64>.serialize(serializer),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        Ok(Option::<u64>::deserialize(deserializer)?.map(Duration::from_secs))
    }
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self::with_default_dir()
    }
}

impl SessionConfig {
    pub fn with_default_dir() -> Self {
        Self {
            dir: PathBuf::from(".harness/sessions"),
            backend: StorageBackend::default(),
            db_path: PathBuf::from(".harness/sessions.db"),
            checkpoint_timeout: None,
        }
    }

    /// Point the store at `dir`, keeping the database beside the event exports.
    pub fn set_dir(&mut self, dir: PathBuf) {
        self.dir = dir;
        self.db_path = self.dir.join("sessions.db");
    }
}

/// Default cap on concurrently executing tool calls inside one turn (§23).
pub const DEFAULT_TOOL_CONCURRENCY: usize = 4;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ToolConfig {
    pub name: String,
    #[serde(default)]
    pub enabled: bool,
    /// Upper bound while this tool runs in parallel; `0` inherits
    /// [`DEFAULT_TOOL_CONCURRENCY`].
    #[serde(default)]
    pub max_concurrency: usize,
}

impl ToolConfig {
    pub fn new(name: impl Into<String>, enabled: bool) -> Self {
        Self {
            name: name.into(),
            enabled,
            max_concurrency: DEFAULT_TOOL_CONCURRENCY,
        }
    }
}

/// Retry policy for transient upstream failures (§7-2).
///
/// The agent loop re-issues an LLM request (and a tool call, in the §23
/// pipeline) at most `max_retries` extra times, waiting
/// `backoff_ms * backoff_factor^(n-1)` between attempts. The wait is always
/// interruptible by the turn's cancellation token, so cancelling a turn never
/// sleeps out a backoff.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct RetryConfig {
    pub max_retries: u32,
    pub backoff_ms: u64,
    pub backoff_factor: f64,
}

/// Ceiling on a single backoff wait; a runaway `backoff_factor` must not turn
/// a turn into an hour-long sleep.
const MAX_BACKOFF_MS: u64 = 30_000;

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 2,
            backoff_ms: 200,
            backoff_factor: 2.0,
        }
    }
}

impl RetryConfig {
    /// How long to wait before retry number `attempt` (1 = first retry).
    pub fn backoff_for(&self, attempt: u32) -> std::time::Duration {
        let factor = self
            .backoff_factor
            .max(1.0)
            .powi(attempt.saturating_sub(1) as i32);
        let ms = (self.backoff_ms as f64 * factor)
            .clamp(0.0, MAX_BACKOFF_MS as f64)
            .round() as u64;
        std::time::Duration::from_millis(ms)
    }

    /// Total number of tries: the first attempt plus the retries.
    pub fn max_attempts(&self) -> u32 {
        self.max_retries.saturating_add(1)
    }
}

/// Which execution boundary a dangerous tool runs behind (§5.2).
///
/// `Auto` prefers bubblewrap on Linux and degrades to the restricted local
/// process when the binary is missing; the explicit variants never fall back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SandboxBackend {
    #[default]
    Auto,
    Local,
    Bwrap,
}

impl SandboxBackend {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "local" => Some(Self::Local),
            "bwrap" => Some(Self::Bwrap),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Local => "local",
            Self::Bwrap => "bwrap",
        }
    }
}

/// Defaults for the sandboxed execution boundary (§5.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct SandboxConfig {
    pub backend: SandboxBackend,
    /// Hard kill limit for one command.
    pub timeout_ms: u64,
    /// stdout and stderr are each capped to this many bytes (§12 pruning).
    pub max_output_bytes: usize,
    /// Off by default: `--unshare-net` under bwrap, and the local backend
    /// documents that it cannot enforce this (§5.2 red line).
    pub network: bool,
    /// Extra environment variables passed through the allowlist.
    pub env_passthrough: Vec<String>,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            backend: SandboxBackend::default(),
            timeout_ms: 60_000,
            max_output_bytes: 64 * 1024,
            network: false,
            env_passthrough: Vec::new(),
        }
    }
}

/// What the loop may do when the derived history outgrows the budget (§12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CompactionPolicy {
    /// Leave the history alone; an over-budget request is simply sent (and
    /// rejected upstream). Wanted for consumers that compact themselves.
    Off,
    /// Deterministic fold of the oldest messages into one summary message,
    /// recorded as `compaction/apply@1` (§17.3).
    #[default]
    Basic,
    /// Fold old, oversized `assistant(tool_calls)+tool results` step blocks into
    /// one summary that keeps a reference back to the offloaded bodies, recorded
    /// as `compaction/apply@1` with strategy `tool_result_prune`. Unlike `Basic`,
    /// this triggers on the size of stale tool output rather than on the window
    /// being over budget, so it bites the actual re-feed cost of a tool-heavy
    /// turn (§12). Opt-in only; the shipped default stays `Basic`.
    ToolResultPrune,
}

impl CompactionPolicy {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "off" | "none" => Some(Self::Off),
            "basic" => Some(Self::Basic),
            "tool_result_prune" | "prune" => Some(Self::ToolResultPrune),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Basic => "basic",
            Self::ToolResultPrune => "tool_result_prune",
        }
    }
}

/// Approval policy for dangerous tools (§13, M3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalPolicy {
    /// Automatically allow without human intervention.
    AutoAllow,
    /// Require explicit user confirmation before execution.
    #[default]
    RequireConfirm,
    /// Always deny.
    Deny,
}

impl ApprovalPolicy {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "auto_allow" | "auto-allow" => Some(Self::AutoAllow),
            "require_confirm" | "require-confirm" => Some(Self::RequireConfirm),
            "deny" => Some(Self::Deny),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AutoAllow => "auto_allow",
            Self::RequireConfirm => "require_confirm",
            Self::Deny => "deny",
        }
    }
}

/// Security configuration for credential/approval/mask (§13, §29).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct SecurityConfig {
    /// Default approval policy for dangerous tools.
    pub approval: ApprovalPolicy,
    /// Timeout for pending approvals; after this, default is Deny.
    pub approval_timeout_secs: u64,
    /// §13 defense-in-depth (not a hard boundary): hide likely-secret files
    /// (`.env*`, key/cert material, ssh private keys, credential stores) from a
    /// recursive `fs.list` and refuse to `fs.read` them. A bare-name heuristic
    /// that is deliberately narrow to avoid refusing legitimate source reads; an
    /// operator who wants the model to see these files turns it off. On by
    /// default so the shipped posture does not silently expose gitignored secrets.
    #[serde(default = "default_protect_sensitive_paths")]
    pub protect_sensitive_paths: bool,
}

fn default_protect_sensitive_paths() -> bool {
    true
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            approval: ApprovalPolicy::default(),
            approval_timeout_secs: 300,
            protect_sensitive_paths: true,
        }
    }
}

/// Context window accounting and compaction limits (§12, §29).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ContextConfig {
    /// Total window the model offers.
    pub window_tokens: usize,
    /// Kept back for the answer, so compaction triggers before the hard limit.
    pub reserve_output_tokens: usize,
    pub compaction: CompactionPolicy,
    /// Summary bodies are written here and referenced by id from the log, so a
    /// compaction never bloats the event it records (§12).
    pub spill_dir: PathBuf,
    /// `tool_result_prune` only: the newest N `assistant(tool_calls)+tool results`
    /// step blocks stay verbatim so the model can still see what it just read.
    #[serde(default = "default_prune_keep_last_steps")]
    pub prune_keep_last_steps: usize,
    /// `tool_result_prune` only: a step block is folded only when the total bytes
    /// of its tool outputs exceed this, so small reads/greps are never worth an
    /// event (§12).
    #[serde(default = "default_prune_min_bytes")]
    pub prune_min_bytes: usize,
}

fn default_prune_keep_last_steps() -> usize {
    2
}

fn default_prune_min_bytes() -> usize {
    8_192
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            // Generous on purpose: a normal mock session must never compact, so
            // the golden event sequence stays stable (§19).
            window_tokens: 128_000,
            reserve_output_tokens: 4_096,
            compaction: CompactionPolicy::default(),
            spill_dir: PathBuf::from(".harness/spill"),
            prune_keep_last_steps: default_prune_keep_last_steps(),
            prune_min_bytes: default_prune_min_bytes(),
        }
    }
}

/// Capability declaration a plugin asserts (§5.3, §30). The host validates a
/// plugin's implementation report against this list and refuses any capability
/// that was not declared ("undeclared means denied").
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct CapabilityDecl {
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub event_subscriptions: Vec<String>,
    #[serde(default)]
    pub credential_scopes: Vec<String>,
    #[serde(default)]
    pub network: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cpu_ms: Option<u64>,
}

/// Reference to a plugin's manifest. In M4 the manifest body is loaded from a
/// path (static or wasm); the config only carries the pointer plus the
/// declared capabilities so the host can pre-validate before load.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct PluginManifestRef {
    /// Filesystem location of the manifest document, if it lives outside the
    /// config itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
}

/// One configured plugin (§5.3). `path` points at a `.wasm` component when the
/// `wasm` backend is used; static plugins are compiled in and referenced by id.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct PluginConfig {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    #[serde(default)]
    pub manifest: PluginManifestRef,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub capabilities: CapabilityDecl,
}

/// Multi-agent orchestration limits (§14, §29).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct OrchestrationConfig {
    /// How deep sub-agents may nest before `DepthExceeded`.
    pub max_subagent_depth: u32,
    /// Concurrent sub-agent sessions allowed in one process.
    pub max_concurrent_agents: usize,
    /// Mode used when a caller does not specify fork vs. spawn.
    pub subagent_default_mode: SubagentMode,
    /// Per-turn step budget for sub-agent driven turns (M8-A). Defaults to the
    /// same 8 as `AgentLoop::new` so orchestration behaves unchanged unless a
    /// profile raises it; a workflow whose phases call tools often needs more,
    /// because a child that exhausts it ends on `turn/end@1` with
    /// `BUDGET_EXCEEDED` (1006) and the phase fails.
    pub max_steps_per_subagent_turn: u32,
}

impl Default for OrchestrationConfig {
    fn default() -> Self {
        Self {
            max_subagent_depth: 2,
            max_concurrent_agents: 4,
            subagent_default_mode: SubagentMode::Spawn,
            max_steps_per_subagent_turn: 8,
        }
    }
}

/// Intent/Task persistence toggle (§29). MVP stores are in-process; when
/// `persist` is set the orchestration layer mirrors them through
/// `harness-persist`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct IntentConfig {
    pub persist: bool,
}

/// JWT signing-algorithm family for connection authentication (§24.3, §16, M5).
/// The algorithm picks where the key material comes from: `Hmac` reads a shared
/// secret from an environment variable; the asymmetric variants read a PEM key
/// from disk. Only the *name* of the source lives in the config — never the
/// secret itself (§13 red line).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum JwtAlg {
    /// Symmetric HMAC-SHA256; secret in `AuthConfig::secret_env`.
    #[default]
    Hmac,
    /// Ed25519; signing key / verification key read from the configured paths.
    Ed25519,
    /// RSASSA-PKCS1-v1_5 (RSA); signing key / verification key read from paths.
    Rs256,
}

impl JwtAlg {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "hmac" | "hs256" => Some(Self::Hmac),
            "ed25519" => Some(Self::Ed25519),
            "rs256" => Some(Self::Rs256),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Hmac => "hmac",
            Self::Ed25519 => "ed25519",
            Self::Rs256 => "rs256",
        }
    }

    /// Symmetric algorithms verify with the same secret they sign with; the
    /// asymmetric ones verify with a public key.
    pub fn is_symmetric(&self) -> bool {
        matches!(self, Self::Hmac)
    }
}

/// Access authentication and tenant identification (§24.3, §16, M5).
///
/// `enforce` is off by default so an M3-style single-tenant server keeps
/// working; when on, every `/ws` connection must present a JWT the server can
/// verify, and its tenant scope derives from the signed claims rather than any
/// client-supplied string.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct AuthConfig {
    /// When `false` the server runs single-tenant dev mode and skips JWT checks.
    pub enforce: bool,
    /// Signing/verification algorithm family.
    pub alg: JwtAlg,
    /// Name of the environment variable holding the HMAC secret (symmetric
    /// only). The secret itself is never stored here (§13 red line).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_env: Option<String>,
    /// PEM public key used to verify signatures (asymmetric algorithms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key_path: Option<PathBuf>,
    /// PEM private key used to sign tokens (asymmetric algorithms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key_path: Option<PathBuf>,
    /// Expected `iss` claim.
    pub issuer: String,
    /// Expected `aud` claim.
    pub audience: String,
    /// Lifetime of an issued access token, in whole seconds.
    pub access_ttl_secs: u64,
    /// Clock skew tolerated during validation, in whole seconds.
    pub leeway_secs: u64,
    /// Scope used when a verified token carries no `scope` claim and no `sub`
    /// to fall back to. Matches [`crate::ids::ScopeId::default_local`].
    pub default_scope: String,
    /// §16/§27 hierarchical visibility. When `true`, a connection whose scope is
    /// an ancestor of a session's scope may read, drive and subscribe to it
    /// (`can_access` walks the scope tree on segment boundaries). `false` — the
    /// default — keeps the strict M3/M5 exact-match semantics, so enabling it is
    /// an explicit decision to widen visibility, not a default.
    #[serde(default)]
    pub scope_tree: bool,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            // Off by default: existing single-tenant deployments keep working.
            enforce: false,
            alg: JwtAlg::default(),
            secret_env: Some("HARNESS_AUTH_SECRET".into()),
            public_key_path: None,
            private_key_path: None,
            issuer: "harness".into(),
            audience: "harness-client".into(),
            access_ttl_secs: 3600,
            leeway_secs: 30,
            default_scope: "local/default".into(),
            // Strict equality by default: no tenant ever gains visibility it
            // did not have before the scope tree landed.
            scope_tree: false,
        }
    }
}

impl AuthConfig {
    /// The configured fallback tenant as a validated [`ScopeId`] (§27).
    ///
    /// `default_scope` is operator input — TOML, `--set`, env — and every
    /// scope-less connection lands on it. Accepting it unvalidated would let a
    /// typo mint a partition (`org//team`, `org/team x`, `9/segments/deep/...`)
    /// that the segment-boundary ancestry rule in [`ScopeId::can_access`]
    /// ranks unpredictably, so hosts resolve the tenant through here instead of
    /// [`ScopeId::new`].
    pub fn parsed_default_scope(&self) -> Result<ScopeId, ScopeError> {
        ScopeId::parse(&self.default_scope)
    }
}

/// OTA release channel (§11.4, M7). `Stable` is the default so a stock binary
/// never follows a pre-release feed it did not opt into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum UpdateChannel {
    #[default]
    Stable,
    Beta,
    Canary,
}

impl UpdateChannel {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "stable" => Some(Self::Stable),
            "beta" => Some(Self::Beta),
            "canary" => Some(Self::Canary),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::Beta => "beta",
            Self::Canary => "canary",
        }
    }
}

/// §11 / §27 / M7 A4: how far an update channel is allowed to reach. A canary
/// build is only useful if it lands on a bounded slice of tenants first, so the
/// rollout gate is separate from the channel a manifest was published to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RolloutMode {
    /// Every scope may take the update. The default, so a plain `enabled = true`
    /// config behaves the way A3 did before the gate existed.
    #[default]
    All,
    /// No scope may take the update even when one is parked — a dry-run that
    /// keeps the fetch/verify path warm without ever applying.
    None,
    /// Only scopes that are descendants of (or equal to) an allowlist entry.
    Allowlist,
}

/// §11 / §27 / M7 A4: the tenant allowlist that gates `check`/`apply`. Each entry
/// is a scope prefix (`org`, `org/team`); a requesting [`ScopeId`](crate::ids::ScopeId)
/// matches when it is that segment path or nested beneath one. Empty under
/// [`RolloutMode::Allowlist`] means nobody matches, which is the safe reading.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct Rollout {
    pub mode: RolloutMode,
    /// Scope prefixes, only consulted under [`RolloutMode::Allowlist`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowlist: Vec<String>,
}

/// OTA / self-update settings (§11, §29, M7 A1).
///
/// Disabled by default so a stock harness binary makes no outbound connection
/// and fetches nothing on its own (零外联 red line): `enabled = false`, no
/// `fetch_url`, no `pubkey_path`. Enabling it is an explicit operator decision.
/// The signing key material lives on disk behind `pubkey_path`, never inline
/// (§13 red line).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct UpdateConfig {
    /// Master switch. Off, `update/check` refuses and nothing is fetched.
    #[serde(default)]
    pub enabled: bool,
    /// Which release feed to follow (§11.4).
    pub channel: UpdateChannel,
    /// Path to the ed25519 public key used to verify manifest signatures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pubkey_path: Option<PathBuf>,
    /// Signed-manifest fetch URL. `http(s)://` for the online channel; a
    /// `file://` URL keeps the flow local (§11.4, A4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<String>")]
    pub fetch_url: Option<Url>,
    /// Local directory holding pre-staged manifests / binaries, used when the
    /// network is unavailable or the fetch channel is offline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offline_dir: Option<PathBuf>,
    /// §11 / §27 (M7 A4): how far a fetched update is allowed to reach. Defaults
    /// to [`RolloutMode::All`], so an operator who only set `enabled = true` keeps
    /// the pre-A4 behaviour until they narrow it deliberately.
    #[serde(default)]
    pub rollout: Rollout,
}

/// §11 / §29 (M7 B2): filesystem skill discovery settings.
///
/// On by default, but an empty or absent skill directory is indistinguishable
/// from the feature being off — no skill is discovered, so a stock binary's
/// behaviour is unchanged until an operator actually drops a `SKILL.md` on disk.
/// The two built-in roots follow the DSH convention (`<scope>/.harness/skills/*/SKILL.md`,
/// never recursive); `override_paths` lets an operator add roots. A later root
/// outranks an earlier one of the same skill name, so project beats user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct SkillsConfig {
    /// Master switch. Off, nothing is scanned regardless of the directories.
    pub enabled: bool,
    /// User-level skills root. `None` resolves to `$HOME/.harness/skills`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_dir: Option<PathBuf>,
    /// Project-level skills root. `None` resolves to `<workspace>/.harness/skills`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_dir: Option<PathBuf>,
    /// Extra roots, scanned last and therefore highest priority (§11).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub override_paths: Vec<PathBuf>,
}

impl Default for SkillsConfig {
    fn default() -> Self {
        Self {
            // On by default; an empty directory keeps behaviour identical to off.
            enabled: true,
            user_dir: None,
            project_dir: None,
            override_paths: Vec::new(),
        }
    }
}

/// §P0-2: server runtime lifecycle knobs. These shape how the process stops, not
/// how a session behaves, so they live apart from `[session]`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct ServerConfig {
    /// How long a SIGTERM/Ctrl-C drain waits for in-flight turns to finish before
    /// the process exits anyway. `0` stops immediately (no drain). During the
    /// window `/readyz` already answers 503 and `session/send` refuses, so an
    /// orchestrator stops routing new work here.
    pub shutdown_grace_secs: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            shutdown_grace_secs: 10,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct HarnessConfig {
    pub profile: String,
    pub workspace: PathBuf,
    pub session: SessionConfig,
    pub llm: LlmConfig,
    pub tools: Vec<ToolConfig>,
    pub retry: RetryConfig,
    pub sandbox: SandboxConfig,
    pub context: ContextConfig,
    pub security: SecurityConfig,
    pub plugins: Vec<PluginConfig>,
    pub orchestration: OrchestrationConfig,
    pub intent: IntentConfig,
    pub auth: AuthConfig,
    /// §18 observability: trace/metric pipeline and the audit channel. Absent in a
    /// pre-§18 TOML, which is exactly the `enabled = false` / no-endpoint default.
    #[serde(default)]
    pub telemetry: TelemetryConfig,
    /// §32 / §29: the attribution index budgets. Absent in a pre-§32 TOML, which is
    /// the on-by-default index with the documented budgets — attribution is a
    /// projection of the log, so a config that never mentions it still gets 1012
    /// answers rather than a disabled feature.
    #[serde(default)]
    pub attribution: AttributionConfig,
    /// §33 / §29: the gate ladder. Absent in a pre-§33 TOML, which is the documented
    /// default: L0/L1 wired to the CI entry points the repo's own workflow runs, L2
    /// advertised with nothing configured yet — so an L2 run reports `skipped` instead
    /// of inventing a green light, and L3 (human acceptance) is not auto-planned at all.
    #[serde(default)]
    pub gate: GateConfig,
    /// §34 / §29: the replay engine's snapshot and branch budgets. Absent in a pre-§34
    /// TOML, which is the documented default: snapshots on (20 kept per branch, one every
    /// 200 events) and a fresh branch read-only until promoted.
    #[serde(default)]
    pub replay: ReplayConfig,
    /// §11 / §29: OTA / self-update settings (M7). Absent in a pre-M7 TOML, which is the
    /// documented default: disabled, so a stock binary fetches nothing and opens no socket.
    #[serde(default)]
    pub update: UpdateConfig,
    /// §11 / §29: filesystem skill discovery (M7 B2). Absent in a pre-B2 TOML, which is the
    /// documented default: enabled but pointed at the conventional empty directories, so
    /// discovery yields nothing until a `SKILL.md` is actually placed on disk.
    #[serde(default)]
    pub skills: SkillsConfig,
    /// §P0-2: graceful-shutdown knobs. Absent in a pre-P0-2 TOML, which is the
    /// documented default: a 10 s drain window on SIGTERM before the process exits.
    #[serde(default)]
    pub server: ServerConfig,
}

/// §34 / §29: the branch replay engine's own settings.
///
/// Four fields, and none of them selects a model: §34's determinism comes from the
/// [`LlmAdapter`](crate::llm::LlmAdapter) the caller injects into the
/// [`ReplayRunner`](crate::replay::ReplayRunner), and a config that quietly substituted a
/// second model would make a replay's divergence unexplainable — is it the instruction or
/// the model? The request's optional `model` field is where that choice is stated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct ReplayConfig {
    /// §15.3's LRU bound: how many snapshots one branch keeps. `0` turns the snapshot path
    /// off altogether, which is §15.2 step 2's fallback state — every replay materializes
    /// from the log. Deliberately not a separate `enabled` flag: "keep nothing" and "do not
    /// snapshot" are the same promise, and two fields would let a config mean only one.
    pub snapshot_keep_per_branch: u32,
    /// §15.1: a snapshot every N events appended, beside the one at each `turn/end`.
    pub snapshot_every_n_events: u32,
    /// §34: how many events one branch may append before the replay is reported failed.
    /// A runaway what-if is a storage leak, and a truncated branch that answers
    /// `replay/diff` as if it were complete is worse than a refused one.
    pub max_branch_events: u64,
    /// §34: a branch is read-only until promoted (writes answer 1010). Off, a branch is
    /// writable straight away — which is what §31 R6's "merge the replay's commits"
    /// workflow asks for, at the cost of §34's protection against writing to a what-if.
    pub readonly_by_default: bool,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            // §15.3's stated bound.
            snapshot_keep_per_branch: 20,
            // §15.1's stated cadence.
            snapshot_every_n_events: 200,
            // The same 1,000-event window §20 budgets a replay against: a branch longer
            // than that is outside the measured cost of `replay/start`.
            max_branch_events: 1_000,
            readonly_by_default: true,
        }
    }
}

impl ReplayConfig {
    /// Whether snapshots may be used at all (§15.3).
    pub fn snapshots_enabled(&self) -> bool {
        self.snapshot_keep_per_branch > 0
    }
}

/// §33 / §29: one verification command at one level.
///
/// argv, not a shell string, and not a harness-specific verb: the same entry
/// `.github/workflows/ci.yml` invokes. "门禁 = CI 微化" (§33) is only true if the gate
/// and the workflow run byte-identical commands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct GateCommand {
    pub level: GateLevel,
    pub kind: GateKind,
    /// `program` first, then its arguments.
    pub command: Vec<String>,
    /// What the panel calls this run; defaults to the argv itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Overrides `[gate].timeout_secs` for this command alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

impl GateCommand {
    pub fn new(level: GateLevel, kind: GateKind, argv: &[&str]) -> Self {
        Self {
            level,
            kind,
            command: argv.iter().map(|s| s.to_string()).collect(),
            label: None,
            timeout_secs: None,
        }
    }

    /// The same entry with a name attached, which is how the defaults say "format"
    /// instead of showing an argv in a status bar.
    pub fn labelled(level: GateLevel, kind: GateKind, argv: &[&str], label: &str) -> Self {
        Self {
            label: Some(label.to_string()),
            ..Self::new(level, kind, argv)
        }
    }
}

/// §33 / §29: the gate runner's own settings.
///
/// `levels` is the advertised set — a level outside it is refused rather than silently
/// skipped — and `per_level_commands` is what a level runs. The two stay separate
/// because §33's L2/L3 are a deployment's business: a stock harness does not run a
/// minute-long integration suite just because a client asked for `l2`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct GateConfig {
    /// Run gate commands at all. Off, `gate/run` refuses and the bars are inert.
    pub enabled: bool,
    /// The levels this deployment advertises, cheapest first (§33's ladder).
    pub levels: Vec<GateLevel>,
    /// The CI entry points, grouped by the level they verify.
    pub per_level_commands: Vec<GateCommand>,
    /// Cap for one command; a run that hits it is `failed` with a timeout failure.
    pub timeout_secs: u64,
    /// How many commands of one level may run at once.
    pub parallelism: u32,
    /// §33's hard block: an upstream bar that is not green keeps its dependents out of
    /// `running` (1009). Off, the bars are recorded and reported but never intercept.
    pub dependency_enforcement: bool,
    /// §33's 回归喂回: a failed run opens a pending regression run pointing back at the
    /// event that failed.
    pub failure_generates_regression: bool,
}

impl Default for GateConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            // L3 is human acceptance (§33) and is never auto-planned, so it is not in
            // the advertised set either; `gate/run l3` answers "not advertised".
            levels: vec![GateLevel::L0, GateLevel::L1, GateLevel::L2],
            // The two entries the repo's own CI runs first, in the same spelling
            // (`.github/workflows/ci.yml`). L2 is advertised with no command: clippy
            // and the full test suite are the operator's call, and until they are
            // configured an L2 run reports `skipped` rather than a false green.
            per_level_commands: vec![
                GateCommand::labelled(
                    GateLevel::L0,
                    GateKind::Lint,
                    &["cargo", "fmt", "--all", "--check"],
                    "format",
                ),
                GateCommand::labelled(
                    GateLevel::L1,
                    GateKind::Unit,
                    &["cargo", "check", "--workspace", "--all-targets"],
                    "types",
                ),
            ],
            // A gate command is a CI job, not a tool call: minutes, not seconds.
            timeout_secs: 900,
            // One at a time: two cargo invocations of the same workspace contend for
            // the target-dir lock, which turns a green gate red for the wrong reason.
            parallelism: 1,
            dependency_enforcement: true,
            failure_generates_regression: true,
        }
    }
}

impl GateConfig {
    /// Every command configured for one advertised level.
    pub fn commands_for(&self, level: GateLevel) -> impl Iterator<Item = &GateCommand> {
        self.per_level_commands
            .iter()
            .filter(move |c| c.level == level)
    }

    pub fn advertises(&self, level: GateLevel) -> bool {
        self.enabled && self.levels.contains(&level)
    }
}

/// §32 / §29: the attribution index's own limits.
///
/// The budgets are the §20 contract in configuration form: a `(file, line)` query is
/// meant to answer inside `lookup_budget_ms`, a session's per-file block list is
/// capped so a hot file cannot grow the index without bound, and the checkpoint
/// cadence decides how much of the log a restart has to re-read (§15.2 step 3).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct AttributionConfig {
    /// Record `file/change@1` and keep the index. Off, every attribution read answers
    /// 1012 rather than guessing.
    pub enabled: bool,
    /// Write an `attribution_checkpoint` row every N recorded blocks.
    pub checkpoint_every_n_records: u32,
    /// Blocks held per file; the oldest unreferenced ones fall out first (§32).
    pub max_blocks_per_file: u32,
    /// Chain-walk budget for one lookup, in whole milliseconds. `0` disables it.
    pub lookup_budget_ms: u64,
}

impl Default for AttributionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            // 500 keeps a checkpoint row well inside the §20 cold-rebuild budget at
            // the 10⁵-block scale the benchmark runs at.
            checkpoint_every_n_records: 500,
            max_blocks_per_file: 4096,
            lookup_budget_ms: 5,
        }
    }
}

/// §18 / §29: the observability switchboard.
///
/// Both halves default to **in-process only**: `enabled = false` installs nothing
/// beyond the structured-log subscriber, and `otlp_endpoint = None` means the OTel
/// pipeline is never built, so a stock harness binary makes no outbound
/// connection and opens no extra socket on its own.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", default)]
pub struct TelemetryConfig {
    /// Build the OTel trace/metric pipeline and attach it to the subscriber.
    pub enabled: bool,
    /// OTLP HTTP ingest URL (`http://host:4318/v1/traces` form, or bare `host:port`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub otlp_endpoint: Option<String>,
    /// Root-span sampling ratio; children follow their parent.
    pub sample_ratio: f64,
    /// Append the tamper-evident audit chain (§18, §16 scope isolation).
    pub audit_enabled: bool,
    /// Where the audit store lives; `None` puts it beside the session store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_dir: Option<PathBuf>,
    /// `EnvFilter` directive for the tracing layer.
    pub filter: String,
    /// Periodic metric export interval, in whole seconds.
    pub metric_flush_secs: u64,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            otlp_endpoint: None,
            sample_ratio: 1.0,
            audit_enabled: true,
            audit_dir: None,
            filter: "info".into(),
            metric_flush_secs: 15,
        }
    }
}

impl Default for HarnessConfig {
    fn default() -> Self {
        let session = SessionConfig::with_default_dir();
        let context = ContextConfig {
            spill_dir: session.dir.join("spill"),
            ..ContextConfig::default()
        };
        Self {
            profile: "default".into(),
            workspace: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            session,
            llm: LlmConfig::default(),
            tools: vec![
                ToolConfig {
                    name: "fs.read".into(),
                    enabled: true,
                    max_concurrency: DEFAULT_TOOL_CONCURRENCY,
                },
                ToolConfig {
                    name: "fs.write".into(),
                    enabled: true,
                    max_concurrency: DEFAULT_TOOL_CONCURRENCY,
                },
                ToolConfig {
                    name: "fs.list".into(),
                    enabled: true,
                    max_concurrency: DEFAULT_TOOL_CONCURRENCY,
                },
                ToolConfig {
                    name: "fs.grep".into(),
                    enabled: true,
                    max_concurrency: DEFAULT_TOOL_CONCURRENCY,
                },
                // The shell ships enabled by default now, but enabling it does not
                // drop its §13 fences: `bash` is still `dangerous` + `needs_sandbox`, so
                // under the `[security]` RequireConfirm default every command raises an
                // approval card and runs behind the sandbox. `HARNESS_ENABLE_BASH=0` /
                // `--set tools.bash.enabled=false` turn it back off.
                ToolConfig {
                    name: "bash".into(),
                    enabled: true,
                    max_concurrency: DEFAULT_TOOL_CONCURRENCY,
                },
                // §8.3 self-verification: the §33 gate runner is now a default
                // surface tool. It is still `dangerous` + `needs_sandbox` and stays
                // behind the pipeline capability/approval gates (§13), and an
                // operator can disable it by name. A bare call runs the cheap L0
                // rung only; heavier rungs run just what the deployment advertises.
                ToolConfig {
                    name: "verify.run".into(),
                    enabled: true,
                    max_concurrency: DEFAULT_TOOL_CONCURRENCY,
                },
            ],
            retry: RetryConfig::default(),
            sandbox: SandboxConfig::default(),
            context,
            security: SecurityConfig::default(),
            plugins: Vec::new(),
            orchestration: OrchestrationConfig::default(),
            intent: IntentConfig::default(),
            auth: AuthConfig::default(),
            telemetry: TelemetryConfig::default(),
            attribution: AttributionConfig::default(),
            gate: GateConfig::default(),
            replay: ReplayConfig::default(),
            update: UpdateConfig::default(),
            skills: SkillsConfig::default(),
            server: ServerConfig::default(),
        }
    }
}

impl HarnessConfig {
    /// Load defaults, then optionally merge the legacy `HARNESS_*` env names.
    /// Kept as the M2 entry point; prefer [`HarnessConfig::load_full`] for the
    /// full §21 five-layer merge.
    pub fn load() -> Self {
        let mut cfg = Self::default();
        cfg.apply_legacy_env();
        cfg
    }

    /// Full §21 layering with the default `.harness` base directory.
    pub fn load_full() -> Self {
        Self::load_from(&default_config_dir(), None, &[])
    }

    /// Full §21 layering selecting a named profile.
    pub fn load_profile(profile: &str) -> Self {
        Self::load_from(&default_config_dir(), Some(profile), &[])
    }

    /// Layered load against the default config dir, with an optional profile
    /// and CLI `dotted.key=value` overrides — the entry point for frontends.
    pub fn load_layered(profile: Option<&str>, cli: &[(String, String)]) -> Self {
        Self::load_from(&default_config_dir(), profile, cli)
    }

    /// Layered load: defaults → profile TOML (`<base>/profiles/<name>.toml`) →
    /// user patch (`<base>/config.toml`) → `HARNESS_*` env → CLI overrides.
    /// Later layers win; TOML layers merge recursively against the defaults.
    pub fn load_from(base: &Path, profile: Option<&str>, cli: &[(String, String)]) -> Self {
        use figment::providers::{Env, Format, Serialized, Toml};
        use figment::Figment;

        let defaults = HarnessConfig::default();
        let profile_name = profile.unwrap_or(defaults.profile.as_str()).to_string();
        let mut figment = Figment::from(Serialized::defaults(&defaults));

        let profile_path = base.join("profiles").join(format!("{profile_name}.toml"));
        if profile_path.exists() {
            figment = figment.merge(Toml::file(&profile_path));
        } else if profile.is_some() {
            tracing::warn!(
                path = %profile_path.display(),
                profile = %profile_name,
                "profile TOML not found; falling back to defaults"
            );
        }

        let user_path = base.join("config.toml");
        if user_path.exists() {
            figment = figment.merge(Toml::file(&user_path));
        }

        figment = figment.merge(Env::prefixed("HARNESS_").split("__"));

        let mut cfg: HarnessConfig = figment.extract().unwrap_or_else(|e| {
            tracing::warn!(error = %e, "config layering failed; using defaults");
            defaults
        });
        cfg.profile = profile_name;
        // Legacy single-underscore env names still apply, then CLI is highest.
        cfg.apply_legacy_env();
        cfg.apply_cli_overrides(cli);
        cfg
    }

    /// Apply dotted-key CLI overrides (`llm.model=...`) as the top layer.
    fn apply_cli_overrides(&mut self, cli: &[(String, String)]) {
        if cli.is_empty() {
            return;
        }
        let mut value = match serde_json::to_value(&*self) {
            Ok(v) => v,
            Err(_) => return,
        };
        for (key, raw) in cli {
            let parsed = serde_json::from_str::<serde_json::Value>(raw)
                .unwrap_or_else(|_| serde_json::Value::String(raw.clone()));
            set_dotted(&mut value, key, parsed);
        }
        match serde_json::from_value::<HarnessConfig>(value) {
            Ok(merged) => *self = merged,
            Err(e) => tracing::warn!(error = %e, "CLI overrides failed to apply; config unchanged"),
        }
    }

    /// The legacy single-underscore `HARNESS_*` environment names (§29 M2
    /// surface), applied on top of the layered config for backwards compat.
    fn apply_legacy_env(&mut self) {
        let cfg = self;
        if let Ok(v) = std::env::var("HARNESS_LLM_PROVIDER") {
            match v.as_str() {
                "openai" => cfg.llm.provider = LlmProviderKind::OpenAi,
                "mock" => cfg.llm.provider = LlmProviderKind::Mock,
                _ => {}
            }
        }
        if let Ok(v) = std::env::var("HARNESS_LLM_BASE_URL") {
            if let Ok(u) = Url::parse(&v) {
                cfg.llm.base_url = u;
            }
        }
        if let Ok(v) = std::env::var("HARNESS_LLM_MODEL") {
            cfg.llm.model = ModelId::new(v);
        }
        if let Ok(v) = std::env::var("HARNESS_LLM_API_KEY_ENV") {
            cfg.llm.api_key_env = v;
        }
        if let Ok(v) = std::env::var("HARNESS_SESSION_DIR") {
            cfg.session.set_dir(PathBuf::from(v));
        }
        if let Ok(v) = std::env::var("HARNESS_STORAGE_BACKEND") {
            match StorageBackend::parse(&v) {
                Some(b) => cfg.session.backend = b,
                None => tracing::warn!(value = v, "ignoring unknown HARNESS_STORAGE_BACKEND"),
            }
        }
        if let Ok(v) = std::env::var("HARNESS_WORKSPACE") {
            cfg.workspace = PathBuf::from(v);
        }
        if let Ok(v) = std::env::var("HARNESS_SANDBOX_BACKEND") {
            match SandboxBackend::parse(&v) {
                Some(b) => cfg.sandbox.backend = b,
                None => tracing::warn!(value = v, "ignoring unknown HARNESS_SANDBOX_BACKEND"),
            }
        }
        if let Ok(v) = std::env::var("HARNESS_ENABLE_BASH") {
            apply_enable_flag(&mut cfg.tools, "bash", Some(v.as_str()));
        }
        // §8.3: `verify.run` is a first-class opt-in tool like `bash`, not a
        // default. Its name carries a dot, so the `HARNESS_TOOLS__...` figment
        // path cannot address its array entry (like `bash`, whose dotted-free
        // name still only reaches it through this legacy hook); a dedicated env
        // name is the honest one-switch path (§21).
        if let Ok(v) = std::env::var("HARNESS_ENABLE_VERIFY") {
            apply_enable_flag(&mut cfg.tools, "verify.run", Some(v.as_str()));
        }
        if let Ok(v) = std::env::var("HARNESS_TOOL_CONCURRENCY") {
            match v.trim().parse::<usize>() {
                Ok(n) if n > 0 => {
                    for t in cfg.tools.iter_mut() {
                        t.max_concurrency = n;
                    }
                }
                _ => tracing::warn!(value = v, "ignoring invalid HARNESS_TOOL_CONCURRENCY"),
            }
        }
        if let Ok(v) = std::env::var("HARNESS_WINDOW_TOKENS") {
            match v.trim().parse::<usize>() {
                Ok(n) if n > 0 => cfg.context.window_tokens = n,
                _ => tracing::warn!(value = v, "ignoring invalid HARNESS_WINDOW_TOKENS"),
            }
        }
        if let Ok(v) = std::env::var("HARNESS_COMPACTION") {
            match CompactionPolicy::parse(&v) {
                Some(p) => cfg.context.compaction = p,
                None => tracing::warn!(value = v, "ignoring unknown HARNESS_COMPACTION"),
            }
        }
        if let Ok(v) = std::env::var("HARNESS_SPILL_DIR") {
            cfg.context.spill_dir = PathBuf::from(v);
        }
    }

    /// Relocate every durable store — session database and context spill — under
    /// one directory, so a caller pointing at a scratch dir leaves nothing behind
    /// (§29).
    pub fn set_store_dir(&mut self, dir: PathBuf) {
        self.session.set_dir(dir.clone());
        self.context.spill_dir = dir.join("spill");
    }

    /// Parallelism the loop's tool semaphore should allow: the widest
    /// configured bound, since a per-tool cap below the loop's would be
    /// enforced by the tool itself (§23 `capability`).
    pub fn max_tool_concurrency(&self) -> usize {
        self.tools
            .iter()
            .map(|t| t.max_concurrency)
            .filter(|n| *n > 0)
            .max()
            .unwrap_or(DEFAULT_TOOL_CONCURRENCY)
    }

    /// What the configuration says about one tool, `None` when it says nothing
    /// (§23 `capability`).
    pub fn tool(&self, name: &str) -> Option<&ToolConfig> {
        self.tools.iter().find(|t| t.name == name)
    }
}

/// Toggle one tool's entry by name from a legacy `HARNESS_ENABLE_*` value:
/// present-and-truthy enables, present-and-falsy disables, absent is a no-op; a
/// tool with no existing entry gains one only when the flag is set. Kept as a
/// pure function (no env read) so both the legacy-env hook and a unit test drive
/// the same branch table. Truthy spelling matches the enum `parse` convention.
fn apply_enable_flag(tools: &mut Vec<ToolConfig>, name: &str, raw: Option<&str>) {
    let Some(v) = raw else { return };
    let on = matches!(
        v.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    );
    match tools.iter_mut().find(|t| t.name == name) {
        Some(t) => t.enabled = on,
        None => {
            let mut t = ToolConfig::new(name, on);
            t.max_concurrency = DEFAULT_TOOL_CONCURRENCY;
            tools.push(t);
        }
    }
}

/// The `.harness` base directory for profile / user config, overridable via
/// `HARNESS_CONFIG_DIR` (so tests and packagers can point elsewhere).
fn default_config_dir() -> PathBuf {
    match std::env::var("HARNESS_CONFIG_DIR") {
        Ok(d) if !d.is_empty() => PathBuf::from(d),
        _ => PathBuf::from(".harness"),
    }
}

/// Insert `value` into a nested JSON object at the dotted `path`, creating
/// intermediate objects as needed.
fn set_dotted(root: &mut serde_json::Value, path: &str, value: serde_json::Value) {
    let keys: Vec<&str> = path.split('.').collect();
    set_dotted_rec(root, &keys, value);
}

fn set_dotted_rec(cur: &mut serde_json::Value, keys: &[&str], value: serde_json::Value) {
    match keys.first() {
        None => *cur = value,
        Some(key) => {
            if !cur.is_object() {
                *cur = serde_json::Value::Object(serde_json::Map::new());
            }
            let obj = cur.as_object_mut().unwrap();
            let entry = obj
                .entry((*key).to_string())
                .or_insert(serde_json::Value::Null);
            set_dotted_rec(entry, &keys[1..], value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_use_mock_provider_and_local_scope() {
        let cfg = HarnessConfig::default();
        assert_eq!(cfg.llm.provider, LlmProviderKind::Mock);
        assert_eq!(cfg.session.dir, PathBuf::from(".harness/sessions"));
        assert!(cfg.tools.iter().any(|t| t.name == "fs.read" && t.enabled));
    }

    /// §12 + §19: the default window is deliberately wide, so an ordinary
    /// session never compacts and the golden event sequence stays stable.
    #[test]
    fn the_context_budget_is_wide_by_default_and_compacts_basic() {
        let cfg = HarnessConfig::default();
        assert_eq!(cfg.context.window_tokens, 128_000);
        assert_eq!(cfg.context.compaction, CompactionPolicy::Basic);
        assert!(cfg.context.reserve_output_tokens < cfg.context.window_tokens);
        assert_eq!(
            cfg.context.spill_dir,
            PathBuf::from(".harness/sessions/spill")
        );
        assert_eq!(CompactionPolicy::parse("off"), Some(CompactionPolicy::Off));
        assert_eq!(CompactionPolicy::parse("aggressive"), None);
    }

    /// The opt-in prune policy round-trips through parse/as_str and stays off the
    /// default path, while its tuning knobs fall back to defaults when a config
    /// layer omits them (§21 additive schema).
    #[test]
    fn tool_result_prune_parses_and_defaults_stay_basic() {
        assert_eq!(CompactionPolicy::default(), CompactionPolicy::Basic);
        assert_eq!(
            CompactionPolicy::parse("tool_result_prune"),
            Some(CompactionPolicy::ToolResultPrune)
        );
        assert_eq!(
            CompactionPolicy::parse("PRUNE"),
            Some(CompactionPolicy::ToolResultPrune)
        );
        assert_eq!(
            CompactionPolicy::ToolResultPrune.as_str(),
            "tool_result_prune"
        );
        // Round-trip the new policy name through serde.
        let v = serde_json::to_value(CompactionPolicy::ToolResultPrune).unwrap();
        assert_eq!(v, serde_json::json!("tool_result_prune"));
        let back: CompactionPolicy = serde_json::from_value(v).unwrap();
        assert_eq!(back, CompactionPolicy::ToolResultPrune);

        // A config that names the policy but omits the tuning fields still loads,
        // picking up the declared defaults.
        let cfg: ContextConfig = serde_json::from_value(serde_json::json!({
            "window_tokens": 128_000,
            "reserve_output_tokens": 4096,
            "compaction": "tool_result_prune",
            "spill_dir": ".harness/spill",
        }))
        .unwrap();
        assert_eq!(cfg.compaction, CompactionPolicy::ToolResultPrune);
        assert_eq!(cfg.prune_keep_last_steps, 2);
        assert_eq!(cfg.prune_min_bytes, 8_192);
    }

    #[test]
    fn one_store_directory_covers_the_session_and_the_spill() {
        let mut cfg = HarnessConfig::default();
        cfg.set_store_dir(PathBuf::from("/tmp/scratch"));
        assert_eq!(
            cfg.session.db_path,
            PathBuf::from("/tmp/scratch/sessions.db")
        );
        assert_eq!(cfg.context.spill_dir, PathBuf::from("/tmp/scratch/spill"));
    }

    #[test]
    fn storage_backend_defaults_to_sqlite_and_parses_env_form() {
        assert_eq!(SessionConfig::default().backend, StorageBackend::Sqlite);
        assert_eq!(
            StorageBackend::parse("memory"),
            Some(StorageBackend::Memory)
        );
        assert_eq!(
            StorageBackend::parse("SQLITE"),
            Some(StorageBackend::Sqlite)
        );
        assert_eq!(StorageBackend::parse("redis"), None);
    }

    #[test]
    fn session_dir_override_relocates_the_database() {
        let mut s = SessionConfig::with_default_dir();
        s.set_dir(PathBuf::from("/tmp/other"));
        assert_eq!(s.db_path, PathBuf::from("/tmp/other/sessions.db"));
    }

    #[test]
    fn sandbox_backend_defaults_to_auto_and_parses_env_form() {
        let cfg = HarnessConfig::default();
        assert_eq!(cfg.sandbox.backend, SandboxBackend::Auto);
        // Network is off unless the operator asks, and output is capped.
        assert!(!cfg.sandbox.network);
        assert!(cfg.sandbox.max_output_bytes > 0);
        assert_eq!(SandboxBackend::parse("Bwrap"), Some(SandboxBackend::Bwrap));
        assert_eq!(SandboxBackend::parse("jail"), None);
    }

    #[test]
    fn retry_backoff_grows_exponentially_and_is_capped() {
        let r = RetryConfig::default();
        assert_eq!(r.max_attempts(), 3);
        assert_eq!(r.backoff_for(0), std::time::Duration::from_millis(200));
        assert_eq!(r.backoff_for(1), std::time::Duration::from_millis(200));
        assert_eq!(r.backoff_for(2), std::time::Duration::from_millis(400));
        assert_eq!(r.backoff_for(3), std::time::Duration::from_millis(800));
        // A hostile factor cannot make the wait unbounded.
        let wild = RetryConfig {
            max_retries: 9,
            backoff_ms: 1000,
            backoff_factor: 1000.0,
        };
        assert_eq!(
            wild.backoff_for(4),
            std::time::Duration::from_millis(30_000)
        );
        // A factor below 1 still never waits negative time.
        let flat = RetryConfig {
            max_retries: 1,
            backoff_ms: 50,
            backoff_factor: 0.1,
        };
        assert_eq!(flat.backoff_for(2), std::time::Duration::from_millis(50));
    }

    #[test]
    fn every_default_surface_tool_ships_on() {
        let cfg = HarnessConfig::default();
        // All surface tools ship enabled by default, the shell included. Enabling
        // bash does not weaken §13: it stays `dangerous` + `needs_sandbox`, so the
        // RequireConfirm approval default and the sandbox still gate every command.
        for name in [
            "fs.read",
            "fs.write",
            "fs.list",
            "fs.grep",
            "verify.run",
            "bash",
        ] {
            assert!(
                cfg.tool(name).is_some_and(|t| t.enabled),
                "{name} should be enabled by default"
            );
        }
    }

    /// The one-switch legacy toggle, driven through the same pure helper the
    /// `HARNESS_ENABLE_*` env hook uses, so no process env is mutated (parallel
    /// safe). Truthy enables an existing entry, falsy disables it, a name with no
    /// entry is appended only when the flag is set, and absent is a no-op.
    #[test]
    fn enable_flag_toggles_a_tool_entry_by_name() {
        let mut cfg = HarnessConfig::default();
        // verify.run ships enabled; the legacy toggle can still turn it off.
        assert!(cfg.tool("verify.run").is_some_and(|t| t.enabled));
        apply_enable_flag(&mut cfg.tools, "verify.run", Some("off"));
        assert!(cfg.tool("verify.run").is_some_and(|t| !t.enabled));
        // Absent flag is a no-op: still present, still off (state preserved).
        apply_enable_flag(&mut cfg.tools, "verify.run", None);
        assert!(cfg.tool("verify.run").is_some_and(|t| !t.enabled));
        apply_enable_flag(&mut cfg.tools, "verify.run", Some("1"));
        assert!(cfg.tool("verify.run").is_some_and(|t| t.enabled));
        // A tool with no default entry is appended only when the flag is truthy.
        let n = cfg.tools.len();
        apply_enable_flag(&mut cfg.tools, "mystery.tool", Some("true"));
        assert_eq!(cfg.tools.len(), n + 1);
        assert!(cfg.tool("mystery.tool").is_some_and(|t| t.enabled));
    }

    #[test]
    fn tool_concurrency_widest_wins_and_zero_inherits() {
        let mut cfg = HarnessConfig::default();
        // Every built-in carries its own bound; the loop only has one semaphore.
        assert_eq!(cfg.tools.len(), 6);
        assert_eq!(cfg.max_tool_concurrency(), DEFAULT_TOOL_CONCURRENCY);
        for t in cfg.tools.iter_mut() {
            t.max_concurrency = 2;
        }
        assert_eq!(cfg.max_tool_concurrency(), 2);
        for t in cfg.tools.iter_mut() {
            t.max_concurrency = 0;
        }
        assert_eq!(cfg.max_tool_concurrency(), DEFAULT_TOOL_CONCURRENCY);
        // The widest configured bound governs the shared semaphore.
        cfg.tools[0].max_concurrency = 3;
        assert_eq!(cfg.max_tool_concurrency(), 3);
        // A disabled tool still contributes its bound, which is why the
        // pipeline (not the loop) is the place that refuses it.
        let mut extra = ToolConfig::new("custom", false);
        extra.max_concurrency = 7;
        cfg.tools.push(extra);
        assert_eq!(cfg.max_tool_concurrency(), 7);
    }

    // --- PR-4: §21 config layering --------------------------------------

    fn write(base: &Path, rel: &str, contents: &str) {
        let path = base.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    #[test]
    fn profile_toml_overrides_defaults() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/dev.toml",
            "[llm]\nmodel = \"from-profile\"\nmax_tokens = 2048\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("dev"), &[]);
        assert_eq!(cfg.llm.model, ModelId::new("from-profile"));
        assert_eq!(cfg.llm.max_tokens, 2048);
        // Untouched fields keep their defaults (recursive merge).
        assert_eq!(cfg.llm.provider, LlmProviderKind::Mock);
        assert_eq!(cfg.profile, "dev");
    }

    #[test]
    fn user_patch_layers_over_profile() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/dev.toml",
            "[llm]\nmodel = \"from-profile\"\n",
        );
        // The user config sits beside the profiles dir (base/config.toml).
        write(dir.path(), "config.toml", "[llm]\nmax_tokens = 4096\n");
        let cfg = HarnessConfig::load_from(dir.path(), Some("dev"), &[]);
        // Profile value survives, user patch adds its own field.
        assert_eq!(cfg.llm.model, ModelId::new("from-profile"));
        assert_eq!(cfg.llm.max_tokens, 4096);
    }

    #[test]
    fn cli_override_is_the_highest_layer() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/dev.toml",
            "[llm]\nmodel = \"from-profile\"\n",
        );
        let cli = vec![
            ("llm.model".to_string(), "from-cli".to_string()),
            ("llm.max_tokens".to_string(), "8192".to_string()),
        ];
        let cfg = HarnessConfig::load_from(dir.path(), Some("dev"), &cli);
        assert_eq!(cfg.llm.model, ModelId::new("from-cli"));
        // A numeric CLI string is coerced to the field's number type.
        assert_eq!(cfg.llm.max_tokens, 8192);
    }

    #[test]
    fn llm_max_steps_per_turn_defaults_to_eight_and_layers() {
        // Historical hard-coded value, so a default config changes nothing.
        assert_eq!(HarnessConfig::default().llm.max_steps_per_turn, 8);
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/big.toml",
            "[llm]\nmax_steps_per_turn = 24\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("big"), &[]);
        assert_eq!(cfg.llm.max_steps_per_turn, 24);
        // And a CLI `--set` outranks the profile.
        let cli = vec![("llm.max_steps_per_turn".to_string(), "32".to_string())];
        let cfg = HarnessConfig::load_from(dir.path(), Some("big"), &cli);
        assert_eq!(cfg.llm.max_steps_per_turn, 32);
    }

    #[test]
    fn llm_final_step_synthesis_defaults_on_and_layers() {
        // On by default so a default config keeps the 4/22 reserved-final-step
        // behaviour; an operator can opt back into the historical 1006.
        assert!(HarnessConfig::default().llm.final_step_synthesis);
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/off.toml",
            "[llm]\nfinal_step_synthesis = false\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("off"), &[]);
        assert!(!cfg.llm.final_step_synthesis);
        // And a CLI `--set` outranks the profile.
        let cli = vec![("llm.final_step_synthesis".to_string(), "true".to_string())];
        let cfg = HarnessConfig::load_from(dir.path(), Some("off"), &cli);
        assert!(cfg.llm.final_step_synthesis);
    }

    #[test]
    fn llm_planner_enabled_defaults_off_and_layers() {
        // A dogfooding experiment: off by default so a default config is the
        // untouched bare loop; an operator opts in via profile or `--set`.
        assert!(!HarnessConfig::default().llm.planner_enabled);
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/planner.toml",
            "[llm]\nplanner_enabled = true\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("planner"), &[]);
        assert!(cfg.llm.planner_enabled);
        // And a CLI `--set` outranks the profile.
        let cli = vec![("llm.planner_enabled".to_string(), "false".to_string())];
        let cfg = HarnessConfig::load_from(dir.path(), Some("planner"), &cli);
        assert!(!cfg.llm.planner_enabled);
    }

    #[test]
    fn llm_mock_write_defaults_off_and_is_cli_overridable() {
        // The demo knob must default to `false` so the shipped read-only mock is
        // unchanged, and a `--set llm.mock_write=true` must flip it (§32 demo).
        assert!(!HarnessConfig::default().llm.mock_write);
        let dir = tempfile::tempdir().unwrap();
        let cfg = HarnessConfig::load_from(
            dir.path(),
            None,
            &[("llm.mock_write".to_string(), "true".to_string())],
        );
        assert!(cfg.llm.mock_write);
    }

    #[test]
    fn env_layers_over_toml() {
        // Uses `sandbox.timeout_ms`, a field no other layering test asserts on,
        // so the process-global env write cannot make sibling tests flaky.
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/dev.toml",
            "[sandbox]\ntimeout_ms = 1234\n",
        );
        std::env::set_var("HARNESS_SANDBOX__TIMEOUT_MS", "9999");
        let cfg = HarnessConfig::load_from(dir.path(), Some("dev"), &[]);
        std::env::remove_var("HARNESS_SANDBOX__TIMEOUT_MS");
        assert_eq!(cfg.sandbox.timeout_ms, 9999);
    }

    #[test]
    fn missing_profile_falls_back_to_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = HarnessConfig::load_from(dir.path(), Some("does-not-exist"), &[]);
        assert_eq!(cfg.llm.model, HarnessConfig::default().llm.model);
        // The requested profile name is still recorded.
        assert_eq!(cfg.profile, "does-not-exist");
    }

    #[test]
    fn security_config_parses_from_profile() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/locked.toml",
            "[security]\napproval = \"deny\"\napproval_timeout_secs = 42\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("locked"), &[]);
        assert_eq!(cfg.security.approval, ApprovalPolicy::Deny);
        assert_eq!(cfg.security.approval_timeout_secs, 42);
        // A `[security]` table that predates the field must still land on the
        // safe default (protection on), proving the serde/figment default wiring.
        assert!(cfg.security.protect_sensitive_paths);
        // It can be turned off explicitly.
        write(
            dir.path(),
            "profiles/open.toml",
            "[security]\nprotect_sensitive_paths = false\n",
        );
        let off = HarnessConfig::load_from(dir.path(), Some("open"), &[]);
        assert!(!off.security.protect_sensitive_paths);
    }

    #[test]
    fn session_checkpoint_timeout_parses_from_profile() {
        // §4.3: `checkpoint_timeout` is an `Option<Duration>` written in whole
        // seconds through the layering, absent by default.
        assert_eq!(HarnessConfig::default().session.checkpoint_timeout, None);
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/ck.toml",
            "[session]\ncheckpoint_timeout = 30\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("ck"), &[]);
        assert_eq!(
            cfg.session.checkpoint_timeout,
            Some(std::time::Duration::from_secs(30))
        );
    }

    // --- PR-1: M4 orchestration / plugin / intent config -----------------

    #[test]
    fn orchestration_defaults_are_conservative() {
        let cfg = HarnessConfig::default();
        assert_eq!(cfg.orchestration.max_subagent_depth, 2);
        assert_eq!(cfg.orchestration.max_concurrent_agents, 4);
        assert_eq!(cfg.orchestration.subagent_default_mode, SubagentMode::Spawn);
        assert_eq!(cfg.orchestration.max_steps_per_subagent_turn, 8);
        assert!(!cfg.intent.persist);
        assert!(cfg.plugins.is_empty());
    }

    #[test]
    fn orchestration_and_intent_parse_from_profile() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/orch.toml",
            "[orchestration]\nmax_subagent_depth = 5\nmax_concurrent_agents = 8\nsubagent_default_mode = \"fork\"\nmax_steps_per_subagent_turn = 16\n\n[intent]\npersist = true\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("orch"), &[]);
        assert_eq!(cfg.orchestration.max_subagent_depth, 5);
        assert_eq!(cfg.orchestration.max_concurrent_agents, 8);
        assert_eq!(cfg.orchestration.subagent_default_mode, SubagentMode::Fork);
        assert_eq!(cfg.orchestration.max_steps_per_subagent_turn, 16);
        assert!(cfg.intent.persist);
    }

    #[test]
    fn plugin_array_parses_from_profile() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/plug.toml",
            "[[plugins]]\nid = \"echo\"\nenabled = true\npath = \"/opt/plugins/echo.wasm\"\n[plugins.capabilities]\ntools = [\"echo\"]\nevent_subscriptions = [\"tool/call@1\"]\ncredential_scopes = [\"api\"]\nnetwork = false\nmax_memory_bytes = 1048576\nmax_cpu_ms = 500\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("plug"), &[]);
        assert_eq!(cfg.plugins.len(), 1);
        let p = &cfg.plugins[0];
        assert_eq!(p.id, "echo");
        assert!(p.enabled);
        assert_eq!(p.path, Some(PathBuf::from("/opt/plugins/echo.wasm")));
        assert_eq!(p.capabilities.tools, vec!["echo".to_string()]);
        assert_eq!(
            p.capabilities.event_subscriptions,
            vec!["tool/call@1".to_string()]
        );
        assert_eq!(p.capabilities.credential_scopes, vec!["api".to_string()]);
        assert!(!p.capabilities.network);
        assert_eq!(p.capabilities.max_memory_bytes, Some(1_048_576));
        assert_eq!(p.capabilities.max_cpu_ms, Some(500));
    }

    // --- PR-1: M5 access authentication / tenant config ------------------

    #[test]
    fn auth_defaults_are_off_and_hmac_with_env_secret() {
        let cfg = HarnessConfig::default();
        // Off by default so an M3 single-tenant server keeps working.
        assert!(!cfg.auth.enforce);
        assert_eq!(cfg.auth.alg, JwtAlg::Hmac);
        assert!(cfg.auth.alg.is_symmetric());
        assert_eq!(cfg.auth.secret_env.as_deref(), Some("HARNESS_AUTH_SECRET"));
        assert!(cfg.auth.public_key_path.is_none());
        assert_eq!(cfg.auth.default_scope, "local/default");
        assert!(cfg.auth.access_ttl_secs > 0);
        // Scope tree visibility is opt-in: the default is strict equality (§16).
        assert!(!cfg.auth.scope_tree);
    }

    #[test]
    fn jwt_alg_parses_and_round_trips() {
        assert_eq!(JwtAlg::parse("hmac"), Some(JwtAlg::Hmac));
        assert_eq!(JwtAlg::parse("HS256"), Some(JwtAlg::Hmac));
        assert_eq!(JwtAlg::parse("ed25519"), Some(JwtAlg::Ed25519));
        assert_eq!(JwtAlg::parse("rs256"), Some(JwtAlg::Rs256));
        assert_eq!(JwtAlg::parse("weird"), None);
        for alg in [JwtAlg::Hmac, JwtAlg::Ed25519, JwtAlg::Rs256] {
            assert_eq!(JwtAlg::parse(alg.as_str()), Some(alg));
        }
        assert!(!JwtAlg::Ed25519.is_symmetric());
    }

    #[test]
    fn auth_section_parses_from_profile() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/auth.toml",
            "[auth]\nenforce = true\nalg = \"ed25519\"\nissuer = \"acme\"\naudience = \"harness-ui\"\naccess_ttl_secs = 900\nleeway_secs = 5\ndefault_scope = \"tenant/a\"\nscope_tree = true\npublic_key_path = \"/keys/pub.pem\"\nprivate_key_path = \"/keys/priv.pem\"\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("auth"), &[]);
        assert!(cfg.auth.enforce);
        assert_eq!(cfg.auth.alg, JwtAlg::Ed25519);
        assert_eq!(cfg.auth.issuer, "acme");
        assert_eq!(cfg.auth.audience, "harness-ui");
        assert_eq!(cfg.auth.access_ttl_secs, 900);
        assert_eq!(cfg.auth.leeway_secs, 5);
        assert_eq!(cfg.auth.default_scope, "tenant/a");
        assert!(cfg.auth.scope_tree);
        assert_eq!(
            cfg.auth.public_key_path,
            Some(PathBuf::from("/keys/pub.pem"))
        );
    }

    #[test]
    fn default_scope_is_validated_at_the_trust_boundary() {
        // Operators type this in TOML / `--set`, so it goes through §27 parsing.
        let ok = AuthConfig {
            default_scope: "acme/api".into(),
            ..AuthConfig::default()
        };
        assert_eq!(ok.parsed_default_scope().unwrap().to_string(), "acme/api");

        for bad in [
            "",
            "org//team",
            "/org",
            "org/",
            "org/team x",
            "a/b/c/d/e/f/g/h/i",
        ] {
            let cfg = AuthConfig {
                default_scope: bad.into(),
                ..AuthConfig::default()
            };
            assert!(
                matches!(cfg.parsed_default_scope(), Err(ScopeError::Invalid(_))),
                "accepted malformed default_scope {bad:?}"
            );
        }
    }

    #[test]
    fn auth_enforce_layers_through_cli_override() {
        let dir = tempfile::tempdir().unwrap();
        let cli = vec![("auth.enforce".to_string(), "true".to_string())];
        let cfg = HarnessConfig::load_from(dir.path(), None, &cli);
        assert!(cfg.auth.enforce);
    }

    // --- M7 A1: OTA / update config -------------------------------------

    #[test]
    fn update_defaults_are_off_with_no_outbound_channel() {
        // 零外联 red line: a stock config fetches nothing and carries no key path.
        let cfg = HarnessConfig::default();
        assert!(!cfg.update.enabled);
        assert_eq!(cfg.update.channel, UpdateChannel::Stable);
        assert!(cfg.update.pubkey_path.is_none());
        assert!(cfg.update.fetch_url.is_none());
        assert!(cfg.update.offline_dir.is_none());
    }

    #[test]
    fn update_channel_parses_and_round_trips() {
        assert_eq!(UpdateChannel::parse("stable"), Some(UpdateChannel::Stable));
        assert_eq!(UpdateChannel::parse("BETA"), Some(UpdateChannel::Beta));
        assert_eq!(
            UpdateChannel::parse(" canary "),
            Some(UpdateChannel::Canary)
        );
        assert_eq!(UpdateChannel::parse("nightly"), None);
        for ch in [
            UpdateChannel::Stable,
            UpdateChannel::Beta,
            UpdateChannel::Canary,
        ] {
            assert_eq!(UpdateChannel::parse(ch.as_str()), Some(ch));
        }
    }

    #[test]
    fn update_section_parses_from_profile() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "profiles/ota.toml",
            "[update]\nenabled = true\nchannel = \"canary\"\npubkey_path = \"/keys/update.pub\"\nfetch_url = \"file:///srv/manifests\"\noffline_dir = \"/var/cache/harness\"\n",
        );
        let cfg = HarnessConfig::load_from(dir.path(), Some("ota"), &[]);
        assert!(cfg.update.enabled);
        assert_eq!(cfg.update.channel, UpdateChannel::Canary);
        assert_eq!(
            cfg.update.pubkey_path,
            Some(PathBuf::from("/keys/update.pub"))
        );
        assert_eq!(
            cfg.update.fetch_url.as_ref().map(|u| u.as_str()),
            Some("file:///srv/manifests")
        );
        assert_eq!(
            cfg.update.offline_dir,
            Some(PathBuf::from("/var/cache/harness"))
        );
    }
}
