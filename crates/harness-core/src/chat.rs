//! Chat-message shape used between the loop engine and LLM adapters.
//!
//! Kept product-neutral (no consumer-specific fields); §31 consumers map
//! onto this type through their own adapters. The M1 subset only carries
//! text content plus tool call plumbing — images / attachments land with
//! §12 later.

use crate::event::payload::{Content, ToolCallRef};
use crate::ids::ToolCallId;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ChatMessage {
    pub role: Role,
    pub content: Content,
    /// Populated for `Role::Assistant` when the model asked to call tools.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCallRef>,
    /// Populated for `Role::Tool` to link a tool result back to its call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<ToolCallId>,
}

impl ChatMessage {
    pub fn system(text: impl Into<String>) -> Self {
        Self {
            role: Role::System,
            content: Content::text(text),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }
    pub fn user(text: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            content: Content::text(text),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }
    pub fn assistant(text: impl Into<String>) -> Self {
        Self {
            role: Role::Assistant,
            content: Content::text(text),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }
    pub fn assistant_with_tools(content: Content, tool_calls: Vec<ToolCallRef>) -> Self {
        Self {
            role: Role::Assistant,
            content,
            tool_calls,
            tool_call_id: None,
        }
    }
    pub fn tool(tool_call_id: ToolCallId, content: Content) -> Self {
        Self {
            role: Role::Tool,
            content,
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id),
        }
    }
}

/// Rough token count used until `harness-context` injects a real estimator
/// (§12). Four characters per token is the usual English heuristic; the loop
/// only compares this number against a budget, so consistency matters more
/// than accuracy.
pub fn estimate_tokens(history: &[ChatMessage]) -> u32 {
    let mut chars = 0usize;
    for m in history {
        if let Some(text) = m.content.as_text() {
            chars += text.len();
        }
        for tc in &m.tool_calls {
            chars += tc.name.len() + tc.arguments.to_string().len();
        }
    }
    (chars / 4).max(1) as u32
}

/// Stable fingerprint of a derived history. Recorded in `request/context@1`
/// and in the projection cache so a replay can prove it reconstructed the
/// same context (§15.2 step 2).
pub fn context_hash(history: &[ChatMessage]) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    history.len().hash(&mut h);
    for m in history {
        m.role.hash(&mut h);
        if let Some(text) = m.content.as_text() {
            text.hash(&mut h);
        }
        for tc in &m.tool_calls {
            tc.name.hash(&mut h);
            tc.arguments.to_string().hash(&mut h);
        }
        if let Some(id) = m.tool_call_id {
            id.hash(&mut h);
        }
    }
    format!("{:016x}", h.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn context_hash_is_stable_and_sensitive_to_content() {
        let a = vec![ChatMessage::user("one")];
        let b = vec![ChatMessage::user("one")];
        let c = vec![ChatMessage::user("two")];
        assert_eq!(context_hash(&a), context_hash(&b));
        assert_ne!(context_hash(&a), context_hash(&c));
        assert!(estimate_tokens(&a) >= 1);
    }

    #[test]
    fn user_message_tagged_by_role() {
        let m = ChatMessage::user("hi");
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["role"], json!("user"));
        assert_eq!(v["content"]["type"], json!("text"));
        assert_eq!(v["content"]["text"], json!("hi"));
    }

    #[test]
    fn tool_message_carries_call_id() {
        let id = ToolCallId::new();
        let m = ChatMessage::tool(id, Content::text("ok"));
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["role"], json!("tool"));
        assert!(v["tool_call_id"].is_string());
        assert!(v.get("tool_calls").is_none());
    }
}
