//! Re-export of the LLM adapter contract defined in `harness-core::llm`.
//!
//! Concrete adapters implement `harness_core::llm::LlmAdapter` and are
//! returned as `Arc<dyn LlmAdapter>` from `build_adapter`.

pub use harness_core::llm::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError, ToolSpec};
