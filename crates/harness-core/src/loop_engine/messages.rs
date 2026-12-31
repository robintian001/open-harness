//! Message assembly for one request: host system prompt + enabled-skill
//! summaries + derived history (§11 / M7). Split from `loop_engine.rs` (stage 3).
use super::*;

impl AgentLoop {
    pub(crate) fn build_messages(&self, history: &[ChatMessage]) -> Vec<ChatMessage> {
        let mut out = Vec::with_capacity(history.len() + 2);
        if let Some(sp) = &self.system_prompt {
            out.push(ChatMessage::system(sp.clone()));
        }
        // §11 / M7 B3: append the enabled-skill summaries as their own system turn,
        // after the host's prompt so they read as standing context. The short read
        // lock is dropped at the end of the statement, before any `await` (there are
        // none here) and before `history` is cloned.
        if let Some(section) = self
            .skills
            .as_ref()
            .and_then(|reg| reg.read().ok().and_then(|g| g.prompt_section()))
        {
            out.push(ChatMessage::system(section));
        }
        out.extend(history.iter().cloned());
        out
    }
}
