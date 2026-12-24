//! OpenAI-compatible chat completions adapter.
//!
//! Works against OpenAI / DeepSeek / Moonshot / Azure / Ollama (OpenAI mode)
//! via `base_url`. Streams SSE `data: {...}` events and maps them to
//! `ChatChunk`s. The parsing is deliberately hand-rolled — `eventsource-
//! stream` and similar crates remain on the M2 dependency wishlist (§6).

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Value as JsonValue};

use harness_core::chat::{ChatMessage, Role};
use harness_core::ids::{ModelId, ToolCallId};

use crate::adapter::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError};

pub struct OpenAiAdapter {
    http: reqwest::Client,
    pub base_url: url::Url,
    pub api_key: String,
    pub default_model: ModelId,
}

impl OpenAiAdapter {
    /// Build from an env var name (§13 red line: key never lives in the
    /// TOML config file itself).
    pub fn from_env(
        base_url: url::Url,
        api_key_env: &str,
        default_model: ModelId,
    ) -> Result<Self, LlmError> {
        let api_key = std::env::var(api_key_env)
            .map_err(|_| LlmError::MissingApiKey(api_key_env.to_string()))?;
        Ok(Self {
            http: reqwest::Client::new(),
            base_url,
            api_key,
            default_model,
        })
    }

    fn endpoint(&self) -> String {
        let mut s = self.base_url.as_str().trim_end_matches('/').to_string();
        s.push_str("/chat/completions");
        s
    }

    fn build_body(req: &ChatRequest) -> JsonValue {
        let messages: Vec<JsonValue> = req.messages.iter().map(to_openai_message).collect();
        let mut body = json!({
            "model": req.model.as_str(),
            "messages": messages,
            "stream": true,
            "max_tokens": req.max_tokens,
        });
        if let Some(t) = req.temperature {
            body["temperature"] = json!(t);
        }
        if !req.tools.is_empty() {
            let tools: Vec<JsonValue> = req
                .tools
                .iter()
                .map(|t| {
                    json!({
                        "type": "function",
                        "function": {
                            "name": t.name.to_string(),
                            "description": t.description,
                            "parameters": t.parameters,
                        }
                    })
                })
                .collect();
            body["tools"] = json!(tools);
        }
        body
    }
}

fn to_openai_message(m: &ChatMessage) -> JsonValue {
    let role = match m.role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    };
    let content = match &m.content {
        harness_core::event::payload::Content::Text { text } => json!(text),
        harness_core::event::payload::Content::Empty => JsonValue::Null,
    };
    let mut obj = json!({ "role": role, "content": content });
    if m.role == Role::Tool {
        if let Some(id) = &m.tool_call_id {
            obj["tool_call_id"] = json!(id.to_string());
        }
    }
    if m.role == Role::Assistant && !m.tool_calls.is_empty() {
        let tcs: Vec<JsonValue> = m
            .tool_calls
            .iter()
            .map(|tc| {
                json!({
                    "id": tc.tool_call_id.to_string(),
                    "type": "function",
                    "function": {
                        "name": tc.name,
                        "arguments": tc.arguments.to_string(),
                    }
                })
            })
            .collect();
        obj["tool_calls"] = json!(tcs);
    }
    obj
}

#[async_trait]
impl LlmAdapter for OpenAiAdapter {
    fn name(&self) -> &'static str {
        "openai"
    }

    async fn chat_stream(&self, req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
        let body = OpenAiAdapter::build_body(&req);
        let resp = self
            .http
            .post(self.endpoint())
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .map_err(|e| LlmError::Http(e.to_string()))?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(LlmError::Provider(format!("HTTP {status}: {text}")));
        }
        let stream = async_stream(resp.bytes_stream());
        Ok(Box::pin(stream))
    }
}

/// Translate the raw byte stream into `ChatChunk`s. Kept as a free function
/// so it can be unit-tested against a canned byte sequence.
fn async_stream<S>(body: S) -> futures::stream::BoxStream<'static, Result<ChatChunk, LlmError>>
where
    S: futures::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send + 'static,
{
    let mut buf = String::new();
    let mut open_calls: Vec<(String, Option<ToolCallId>, String)> = Vec::new(); // (openai_id, our_id, name)
    let mut finished = false;
    let mapped = body
        .map(move |chunk| {
            if finished {
                return Vec::<Result<ChatChunk, LlmError>>::new();
            }
            let bytes = match chunk {
                Ok(b) => b,
                Err(e) => {
                    finished = true;
                    return vec![Err(LlmError::Http(e.to_string()))];
                }
            };
            buf.push_str(&String::from_utf8_lossy(&bytes));
            let mut out = Vec::new();
            while let Some(pos) = buf.find("\n\n") {
                let event: String = buf.drain(..pos + 2).collect();
                for line in event.lines() {
                    let line = line.trim();
                    if line.is_empty() || line.starts_with(':') {
                        continue;
                    }
                    let payload = match line.strip_prefix("data:") {
                        Some(p) => p.trim(),
                        None => continue,
                    };
                    if payload == "[DONE]" {
                        finished = true;
                        out.push(Ok(ChatChunk::Done));
                        continue;
                    }
                    match serde_json::from_str::<JsonValue>(payload) {
                        Ok(v) => out.extend(parse_sse_json(&v, &mut open_calls)),
                        Err(e) => {
                            finished = true;
                            out.push(Err(LlmError::Parse(e.to_string())));
                        }
                    }
                }
            }
            out
        })
        .flat_map(futures::stream::iter);
    Box::pin(mapped)
}

fn parse_sse_json(
    v: &JsonValue,
    open_calls: &mut Vec<(String, Option<ToolCallId>, String)>,
) -> Vec<Result<ChatChunk, LlmError>> {
    let mut out = Vec::new();
    if let Some(err) = v.get("error") {
        out.push(Err(LlmError::Provider(err.to_string())));
        return out;
    }
    if let Some(usage) = v.get("usage") {
        let i = usage
            .get("prompt_tokens")
            .and_then(|x| x.as_u64())
            .unwrap_or(0) as u32;
        let o = usage
            .get("completion_tokens")
            .and_then(|x| x.as_u64())
            .unwrap_or(0) as u32;
        if i + o > 0 {
            out.push(Ok(ChatChunk::Usage {
                input_tokens: i,
                output_tokens: o,
            }));
        }
    }
    let Some(choice) = v.get("choices").and_then(|c| c.get(0)) else {
        return out;
    };
    let delta = choice.get("delta").cloned().unwrap_or(json!({}));
    if let Some(text) = delta.get("content").and_then(|c| c.as_str()) {
        if !text.is_empty() {
            out.push(Ok(ChatChunk::TextDelta(text.to_string())));
        }
    }
    if let Some(tcs) = delta.get("tool_calls").and_then(|t| t.as_array()) {
        for tc in tcs {
            let idx = tc.get("index").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
            let raw_id = tc
                .get("id")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let function = tc.get("function").cloned().unwrap_or(json!({}));
            let fname = function
                .get("name")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let fargs = function
                .get("arguments")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            while open_calls.len() <= idx {
                open_calls.push((String::new(), None, String::new()));
            }
            let slot = &mut open_calls[idx];
            let is_new = slot.1.is_none() && !raw_id.is_empty();
            if is_new {
                let ours = ToolCallId::new();
                slot.0 = raw_id.clone();
                slot.1 = Some(ours);
                slot.2 = fname.clone();
                out.push(Ok(ChatChunk::ToolCallStart {
                    tool_call_id: ours,
                    name: fname.clone(),
                }));
            }
            let ours = match slot.1 {
                Some(id) => id,
                None => continue,
            };
            if !fargs.is_empty() {
                out.push(Ok(ChatChunk::ToolCallArgsDelta {
                    tool_call_id: ours,
                    delta: fargs,
                }));
            }
        }
    }
    if let Some(fr) = choice.get("finish_reason").and_then(|x| x.as_str()) {
        if !fr.is_empty() {
            for slot in open_calls.iter_mut() {
                if let Some(id) = slot.1.take() {
                    out.push(Ok(ChatChunk::ToolCallEnd { tool_call_id: id }));
                }
            }
            open_calls.clear();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_body_marks_stream_true_and_maps_roles() {
        let req = ChatRequest::new(
            ModelId::new("gpt-4o-mini"),
            vec![ChatMessage::user("hi")],
            Vec::new(),
        );
        let v = OpenAiAdapter::build_body(&req);
        assert_eq!(v["stream"], json!(true));
        assert_eq!(v["model"], json!("gpt-4o-mini"));
        assert_eq!(v["messages"][0]["role"], json!("user"));
    }

    #[test]
    fn sse_text_delta_and_done_are_emitted() {
        let raw = "data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n\n\
                   data: {\"choices\":[{\"delta\":{\"content\":\"llo\"},\"finish_reason\":\"stop\"}]}\n\n\
                   data: [DONE]\n\n";
        let bytes = futures::stream::iter(vec![Ok::<_, reqwest::Error>(bytes::Bytes::from(
            raw.to_string(),
        ))]);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let chunks = rt.block_on(async {
            let mut s = async_stream(bytes);
            let mut out = Vec::new();
            while let Some(c) = s.next().await {
                out.push(c.unwrap());
            }
            out
        });
        assert!(matches!(&chunks[0], ChatChunk::TextDelta(t) if t == "he"));
        assert!(matches!(&chunks[1], ChatChunk::TextDelta(t) if t == "llo"));
        assert!(chunks.iter().any(|c| matches!(c, ChatChunk::Done)));
    }

    #[test]
    fn sse_tool_call_lifecycle_emits_start_args_end() {
        let raw = "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_abc\",\"function\":{\"name\":\"fs.read\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}\n\n\
                   data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a\\\"}\"}}]}}]}\n\n\
                   data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n";
        let bytes = futures::stream::iter(vec![Ok::<_, reqwest::Error>(bytes::Bytes::from(
            raw.to_string(),
        ))]);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let chunks = rt.block_on(async {
            let mut s = async_stream(bytes);
            let mut out = Vec::new();
            while let Some(c) = s.next().await {
                out.push(c.unwrap());
            }
            out
        });
        assert!(
            chunks
                .iter()
                .any(|c| matches!(c, ChatChunk::ToolCallStart { name, .. } if name == "fs.read")),
            "start missing: {chunks:?}"
        );
        let args: String = chunks
            .iter()
            .filter_map(|c| match c {
                ChatChunk::ToolCallArgsDelta { delta, .. } => Some(delta.clone()),
                _ => None,
            })
            .collect();
        assert!(args.contains("\"path\""));
        assert!(args.contains("\"a\""));
        assert!(chunks
            .iter()
            .any(|c| matches!(c, ChatChunk::ToolCallEnd { .. })));
    }
}
