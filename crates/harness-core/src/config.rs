//! Minimal configuration surface for M1 (§29 subset).
//!
//! Loading order: defaults → profile TOML (optional) → env (`HARNESS_*`).
//! Full profile / bundle resolution lands with §21 in later milestones.

use std::path::PathBuf;

use crate::ids::ModelId;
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
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            provider: LlmProviderKind::Mock,
            base_url: Url::parse("https://api.openai.com/v1").unwrap(),
            api_key_env: "OPENAI_API_KEY".into(),
            model: ModelId::new("gpt-4o-mini"),
            max_tokens: 4096,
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
}

impl CompactionPolicy {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "off" | "none" => Some(Self::Off),
            "basic" => Some(Self::Basic),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Basic => "basic",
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
                // §5.2/§13: a shell is only reachable when the operator opts in,
                // so the entry exists but stays disabled by default.
                ToolConfig {
                    name: "bash".into(),
                    enabled: false,
                    max_concurrency: DEFAULT_TOOL_CONCURRENCY,
                },
            ],
            retry: RetryConfig::default(),
            sandbox: SandboxConfig::default(),
            context,
        }
    }
}

impl HarnessConfig {
    /// Load defaults, then optionally merge `HARNESS_*` env overrides.
    /// TOML profile files land with §21 (M2+).
    pub fn load() -> Self {
        let mut cfg = Self::default();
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
            let on = matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            );
            match cfg.tools.iter_mut().find(|t| t.name == "bash") {
                Some(t) => t.enabled = on,
                None => {
                    let mut t = ToolConfig::new("bash", on);
                    t.max_concurrency = DEFAULT_TOOL_CONCURRENCY;
                    cfg.tools.push(t);
                }
            }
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
        cfg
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
    fn bash_is_registered_but_off_until_the_environment_enables_it() {
        let cfg = HarnessConfig::default();
        // The file tools ship enabled; the shell does not (§13 lands in M3).
        for name in ["fs.read", "fs.write", "fs.list"] {
            assert!(
                cfg.tool(name).is_some_and(|t| t.enabled),
                "{name} should be enabled by default"
            );
        }
        assert!(cfg.tool("bash").is_some_and(|t| !t.enabled));
    }

    #[test]
    fn tool_concurrency_widest_wins_and_zero_inherits() {
        let mut cfg = HarnessConfig::default();
        // Every built-in carries its own bound; the loop only has one semaphore.
        assert_eq!(cfg.tools.len(), 4);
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
}
