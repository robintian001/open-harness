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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
