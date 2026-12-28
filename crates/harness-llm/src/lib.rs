//! `harness-llm` — LLM adapter trait + OpenAI-compatible backend + In-Memory mock.
//!
//! See `docs/harness-rust-architecture.md` §5.1, §6.

pub mod adapter;
pub mod mock;

#[cfg(feature = "openai")]
pub mod openai;

pub use adapter::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError};
pub use mock::MockAdapter;

#[cfg(feature = "openai")]
pub use openai::OpenAiAdapter;

use std::sync::Arc;

use harness_core::config::{LlmConfig, LlmProviderKind};

/// Build the adapter described by `cfg`. `Mock` never touches the network;
/// `OpenAi` requires the API key referenced by `cfg.api_key_env`.
pub fn build_adapter(cfg: &LlmConfig) -> Result<Arc<dyn LlmAdapter>, LlmError> {
    match cfg.provider {
        LlmProviderKind::Mock => Ok(Arc::new(MockAdapter::fs_read_scenario(
            "README.md",
            "(mock reply)",
        ))),
        LlmProviderKind::OpenAi => {
            #[cfg(feature = "openai")]
            {
                let a = OpenAiAdapter::from_env(
                    cfg.base_url.clone(),
                    &cfg.api_key_env,
                    cfg.model.clone(),
                )?;
                Ok(Arc::new(a))
            }
            #[cfg(not(feature = "openai"))]
            {
                Err(LlmError::Provider(
                    "harness-llm built without `openai` feature".into(),
                ))
            }
        }
    }
}

/// Test-only helper: a mock adapter with a caller-supplied script.
pub fn mock_with_script(script: Vec<Vec<ChatChunk>>) -> Arc<dyn LlmAdapter> {
    Arc::new(MockAdapter::new(script))
}

/// Test-only helper: the canned M1 fs.read scenario.
pub fn mock_fs_read(path: impl Into<String>, content: impl Into<String>) -> Arc<dyn LlmAdapter> {
    Arc::new(MockAdapter::fs_read_scenario(path, content))
}

/// Helper: the canned §32 attribution scenario. The first turn writes `path`
/// through `fs.write` (so the pipeline's post-process stage has a diff to
/// attribute) and the second answers. Used by `harness-server` when
/// `llm.mock_write` is enabled so the attribution path is demoable.
pub fn mock_fs_write(path: impl Into<String>, content: impl Into<String>) -> Arc<dyn LlmAdapter> {
    Arc::new(MockAdapter::fs_write_scenario(path, content))
}
