//! Deterministic in-memory adapter for unit / integration tests.
//!
//! A `MockAdapter` is constructed from a script — an ordered list of turns,
//! where each turn is the chunk sequence the "model" emits. Every call to
//! `chat_stream` pops the next turn; when the script is exhausted the
//! adapter returns an error so tests fail loudly rather than silently
//! looping.

use std::sync::Mutex;

use async_trait::async_trait;
use futures::stream;

use harness_core::ids::ToolCallId;

use crate::adapter::{ChatChunk, ChatRequest, ChunkStream, LlmAdapter, LlmError};

pub struct MockAdapter {
    script: Mutex<Vec<Vec<ChatChunk>>>,
    last_request: Mutex<Option<ChatRequest>>,
}

impl MockAdapter {
    pub fn new(script: Vec<Vec<ChatChunk>>) -> Self {
        Self {
            script: Mutex::new(script),
            last_request: Mutex::new(None),
        }
    }

    /// Convenience for a single-turn text reply.
    pub fn reply(text: impl Into<String>) -> Self {
        let t = text.into();
        Self::new(vec![vec![ChatChunk::TextDelta(t), ChatChunk::Done]])
    }

    /// Convenience for the M1 golden path: first turn asks the model to call
    /// `fs.read`, second turn returns plain text.
    pub fn fs_read_scenario(path: impl Into<String>, content: impl Into<String>) -> Self {
        let path = path.into();
        let content = content.into();
        let tc = ToolCallId::new();
        let turn1 = vec![
            ChatChunk::TextDelta("好的，我用 fs.read 读取。".into()),
            ChatChunk::ToolCallStart {
                tool_call_id: tc,
                name: "fs.read".into(),
            },
            ChatChunk::ToolCallArgsDelta {
                tool_call_id: tc,
                delta: format!("{{\"path\": \"{path}\"}}"),
            },
            ChatChunk::ToolCallEnd { tool_call_id: tc },
            ChatChunk::Done,
        ];
        let turn2 = vec![
            ChatChunk::TextDelta(format!("文件内容如下：{content}")),
            ChatChunk::Done,
        ];
        Self::new(vec![turn1, turn2])
    }

    /// Convenience for the §32 attribution path: the first turn writes a file
    /// through `fs.write` (so the pipeline's `post_process` stage has a diff to
    /// report), the second answers. Only useful with the write tool enabled and a
    /// workspace the sandbox permits.
    pub fn fs_write_scenario(path: impl Into<String>, content: impl Into<String>) -> Self {
        let path = path.into();
        let content = content.into();
        let tc = ToolCallId::new();
        let args = serde_json::json!({ "path": path, "content": content });
        let turn1 = vec![
            ChatChunk::TextDelta("我来写入文件。".into()),
            ChatChunk::ToolCallStart {
                tool_call_id: tc,
                name: "fs.write".into(),
            },
            ChatChunk::ToolCallArgsDelta {
                tool_call_id: tc,
                delta: args.to_string(),
            },
            ChatChunk::ToolCallEnd { tool_call_id: tc },
            ChatChunk::Done,
        ];
        let turn2 = vec![
            ChatChunk::TextDelta(format!("已写入 {path}。")),
            ChatChunk::Done,
        ];
        Self::new(vec![turn1, turn2])
    }

    /// Convenience for the §7-2 acceptance path: list the workspace, count the
    /// lines of one file through the sandboxed shell, then answer. Only useful
    /// when `bash` is enabled, since the second turn would otherwise be denied
    /// by the pipeline's capability stage.
    pub fn shell_scenario(path: impl Into<String>) -> Self {
        let path = path.into();
        let list = ToolCallId::new();
        let shell = ToolCallId::new();
        let turn1 = vec![
            ChatChunk::TextDelta("先看看工作区里有什么。".into()),
            ChatChunk::ToolCallStart {
                tool_call_id: list,
                name: "fs.list".into(),
            },
            ChatChunk::ToolCallArgsDelta {
                tool_call_id: list,
                delta: "{}".into(),
            },
            ChatChunk::ToolCallEnd { tool_call_id: list },
            ChatChunk::Done,
        ];
        let turn2 = vec![
            ChatChunk::ToolCallStart {
                tool_call_id: shell,
                name: "bash".into(),
            },
            ChatChunk::ToolCallArgsDelta {
                tool_call_id: shell,
                delta: format!("{{\"command\": \"wc -l < {path}\"}}"),
            },
            ChatChunk::ToolCallEnd {
                tool_call_id: shell,
            },
            ChatChunk::Done,
        ];
        let turn3 = vec![
            ChatChunk::TextDelta(format!("已列出工作区并统计了 {path} 的行数。")),
            ChatChunk::Done,
        ];
        Self::new(vec![turn1, turn2, turn3])
    }

    pub fn pop_turn(&self) -> Option<Vec<ChatChunk>> {
        let mut g = self.script.lock().expect("mock poisoned");
        if g.is_empty() {
            None
        } else {
            Some(g.remove(0))
        }
    }

    pub fn last_request(&self) -> Option<ChatRequest> {
        self.last_request.lock().expect("mock poisoned").clone()
    }
}

#[async_trait]
impl LlmAdapter for MockAdapter {
    fn name(&self) -> &'static str {
        "mock"
    }

    async fn chat_stream(&self, req: ChatRequest) -> Result<ChunkStream<'static>, LlmError> {
        *self.last_request.lock().expect("mock poisoned") = Some(req);
        let chunks = self
            .pop_turn()
            .ok_or_else(|| LlmError::Provider("mock script exhausted".into()))?;
        Ok(Box::pin(stream::iter(chunks.into_iter().map(Ok))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use harness_core::chat::ChatMessage;
    use harness_core::ids::ModelId;

    fn req() -> ChatRequest {
        ChatRequest::new(
            ModelId::new("mock"),
            vec![ChatMessage::user("hi")],
            Vec::new(),
        )
    }

    #[tokio::test]
    async fn pop_turn_returns_script_entries_in_order() {
        let m = MockAdapter::new(vec![
            vec![ChatChunk::TextDelta("a".into()), ChatChunk::Done],
            vec![ChatChunk::TextDelta("b".into()), ChatChunk::Done],
        ]);
        let arc = std::sync::Arc::new(m);
        let s1: Vec<_> = arc
            .chat_stream(req())
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        let s2: Vec<_> = arc
            .chat_stream(req())
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert!(matches!(&s1[0], Ok(ChatChunk::TextDelta(t)) if t == "a"));
        assert!(matches!(&s2[0], Ok(ChatChunk::TextDelta(t)) if t == "b"));
    }

    #[tokio::test]
    async fn exhausted_script_returns_error() {
        let arc = std::sync::Arc::new(MockAdapter::new(vec![]));
        let res = arc.chat_stream(req()).await;
        match res {
            Err(LlmError::Provider(_)) => {}
            Err(other) => panic!("unexpected error: {other:?}"),
            Ok(_) => panic!("expected provider error, got Ok"),
        }
    }

    #[test]
    fn fs_read_scenario_has_two_turns_and_a_tool_call() {
        let m = MockAdapter::fs_read_scenario("README.md", "hello");
        let t1 = m.pop_turn().unwrap();
        let t2 = m.pop_turn().unwrap();
        assert!(m.pop_turn().is_none());
        assert!(t1
            .iter()
            .any(|c| matches!(c, ChatChunk::ToolCallStart { name, .. } if name == "fs.read")));
        assert!(matches!(&t2[0], ChatChunk::TextDelta(s) if s.contains("hello")));
    }

    #[test]
    fn fs_write_scenario_has_two_turns_and_a_write_call() {
        let m = MockAdapter::fs_write_scenario("notes/a.md", "body");
        let t1 = m.pop_turn().unwrap();
        let t2 = m.pop_turn().unwrap();
        assert!(m.pop_turn().is_none());
        assert!(t1
            .iter()
            .any(|c| matches!(c, ChatChunk::ToolCallStart { name, .. } if name == "fs.write")));
        // The write turn carries the target path in its arguments so the pipeline
        // has a real diff to attribute (§32).
        assert!(t1.iter().any(|c| matches!(
            c,
            ChatChunk::ToolCallArgsDelta { delta, .. } if delta.contains("notes/a.md")
        )));
        assert!(matches!(&t2[0], ChatChunk::TextDelta(s) if s.contains("notes/a.md")));
    }
}
