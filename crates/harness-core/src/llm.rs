//! LLM adapter trait + shared request/chunk types used by the loop engine.
//!
//! Concrete adapters (`OpenAiAdapter`, `MockAdapter`) live in the
//! `harness-llm` crate; keeping the trait here lets the agent loop depend
//! only on `harness-core` and avoids a cycle with `harness-llm`.

use std::pin::Pin;

use async_trait::async_trait;
use futures::Stream;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::chat::ChatMessage;
use crate::ids::{ModelId, ToolCallId};

/// Tool schema shape sent to the LLM. Kept in core so the loop can validate
/// `tool_calls` without importing `harness-tools`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    /// JSON Schema for the arguments object.
    pub parameters: serde_json::Value,
}

pub type ChunkStream<'a> = Pin<Box<dyn Stream<Item = Result<ChatChunk, LlmError>> + Send + 'a>>;

#[derive(Debug, Clone)]
pub struct ChatRequest {
    pub model: ModelId,
    pub messages: Vec<ChatMessage>,
    pub tools: Vec<ToolSpec>,
    pub max_tokens: u32,
    pub temperature: Option<f32>,
    pub provider_hint: Option<String>,
}

impl ChatRequest {
    pub fn new(model: ModelId, messages: Vec<ChatMessage>, tools: Vec<ToolSpec>) -> Self {
        Self {
            model,
            messages,
            tools,
            max_tokens: 4096,
            temperature: None,
            provider_hint: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ChatChunk {
    TextDelta(String),
    ToolCallStart {
        tool_call_id: ToolCallId,
        name: String,
    },
    ToolCallArgsDelta {
        tool_call_id: ToolCallId,
        delta: String,
    },
    ToolCallEnd {
        tool_call_id: ToolCallId,
    },
    Usage {
        input_tokens: u32,
        output_tokens: u32,
    },
    Done,
}

#[derive(Debug, Error)]
pub enum LlmError {
    #[error("provider error: {0}")]
    Provider(String),
    #[error("http error: {0}")]
    Http(String),
    #[error("stream parse error: {0}")]
    Parse(String),
    #[error("missing api key in env var {0}")]
    MissingApiKey(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}

#[async_trait]
pub trait LlmAdapter: Send + Sync {
    fn name(&self) -> &'static str;
    async fn chat_stream(&self, req: ChatRequest) -> Result<ChunkStream<'static>, LlmError>;
}
