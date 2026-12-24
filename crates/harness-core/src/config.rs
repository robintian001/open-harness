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

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ToolConfig {
    pub name: String,
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct HarnessConfig {
    pub profile: String,
    pub workspace: PathBuf,
    pub session: SessionConfig,
    pub llm: LlmConfig,
    pub tools: Vec<ToolConfig>,
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            profile: "default".into(),
            workspace: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            session: SessionConfig::with_default_dir(),
            llm: LlmConfig::default(),
            tools: vec![ToolConfig {
                name: "fs.read".into(),
                enabled: true,
            }],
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
        cfg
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
}
