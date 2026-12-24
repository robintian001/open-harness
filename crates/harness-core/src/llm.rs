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

impl LlmError {
    /// Whether retrying the same request can plausibly succeed (§7-2 retry).
    ///
    /// Transport-level failures are transient by definition. A provider error
    /// is only retried when its message carries an HTTP status that means
    /// "try again" (429, 5xx) — `HTTP 429: ...` is the shape `harness-llm`
    /// builds — because a 4xx bad request, a missing key or an unparseable
    /// payload fails identically on the second attempt.
    pub fn retryable(&self) -> bool {
        match self {
            LlmError::Http(_) | LlmError::Io(_) => true,
            LlmError::Provider(msg) => {
                matches!(provider_status_code(msg), Some(429) | Some(500..=599))
            }
            LlmError::Parse(_) | LlmError::MissingApiKey(_) | LlmError::Serde(_) => false,
        }
    }
}

/// First HTTP status code mentioned in a provider error message.
pub fn provider_status_code(msg: &str) -> Option<u16> {
    msg.split(|c: char| !c.is_ascii_digit())
        .filter(|tok| tok.len() == 3)
        .filter_map(|tok| tok.parse::<u16>().ok())
        .find(|code| (100..=599).contains(code))
}

#[async_trait]
pub trait LlmAdapter: Send + Sync {
    fn name(&self) -> &'static str;
    async fn chat_stream(&self, req: ChatRequest) -> Result<ChunkStream<'static>, LlmError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_failures_are_retryable() {
        assert!(LlmError::Http("connection reset".into()).retryable());
        assert!(LlmError::Io(std::io::Error::other("eof")).retryable());
    }

    #[test]
    fn provider_status_code_drives_the_decision() {
        assert_eq!(provider_status_code("HTTP 429: slow down"), Some(429));
        assert_eq!(provider_status_code("HTTP 503: gone"), Some(503));
        assert_eq!(provider_status_code("HTTP 400: bad body"), Some(400));
        assert_eq!(provider_status_code("mock script exhausted"), None);
        // Long digit runs are not statuses.
        assert_eq!(provider_status_code("after 4294 ms"), None);

        assert!(LlmError::Provider("HTTP 429: slow down".into()).retryable());
        assert!(LlmError::Provider("HTTP 500: boom".into()).retryable());
        assert!(!LlmError::Provider("HTTP 401: bad key".into()).retryable());
        assert!(!LlmError::Provider("mock script exhausted".into()).retryable());
    }

    #[test]
    fn deterministic_client_errors_are_not_retried() {
        assert!(!LlmError::Parse("bad json".into()).retryable());
        assert!(!LlmError::MissingApiKey("OPENAI_API_KEY".into()).retryable());
        assert!(!LlmError::Serde(serde_json::Error::io(std::io::Error::other("x"))).retryable());
    }
}
