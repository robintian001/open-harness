//! The §12 `basic` compaction: fold the oldest stretch of the history into one
//! summary message, without an LLM and without touching the log.
//!
//! Determinism is the whole point of the M2 policy. The fold is a pure function
//! of `(history, budget)`, so a replay of the recorded `compaction/apply@1`
//! rebuilds the same context, and a second pass over an already-short history is
//! a no-op rather than a slow drift (§19).

use std::sync::Arc;

use harness_core::chat::{ChatMessage, Role};
use harness_core::context::{Budget, Compaction, CompactionPlan, TokenEstimator};
use harness_core::event::payload::CompactionStrategy;

use crate::spill::SpillStore;

/// How much of a message's text a summary quotes.
const SNIPPET_CHARS: usize = 120;
/// Upper bound on the summary body, so folding many messages cannot invent a new
/// budget problem (§12).
const SUMMARY_BYTES: usize = 4 * 1024;

/// Folds the oldest messages, always keeping the newest `keep_last` verbatim so
/// the current request is never summarised away.
pub struct BasicCompaction {
    estimator: Arc<dyn TokenEstimator>,
    spill: Arc<SpillStore>,
    keep_last: usize,
}

impl BasicCompaction {
    pub fn new(estimator: Arc<dyn TokenEstimator>, spill: Arc<SpillStore>) -> Self {
        Self {
            estimator,
            spill,
            keep_last: 4,
        }
    }

    /// Override how many recent messages survive untouched.
    pub fn with_keep_last(mut self, n: usize) -> Self {
        self.keep_last = n;
        self
    }

    /// Last index (inclusive) that may be folded: the newest `keep_last` messages
    /// stay, and at least two messages must be folded for the pass to be worth an
    /// event.
    fn fold_end(&self, len: usize) -> Option<usize> {
        let end = len.checked_sub(self.keep_last + 1)?;
        (end >= 1).then_some(end)
    }

    fn snippet(text: &str) -> String {
        let mut out: String = text
            .chars()
            .filter(|c| !c.is_control() || c == &' ')
            .take(SNIPPET_CHARS)
            .collect();
        if out.chars().count() < text.chars().count() {
            out.push('…');
        }
        out
    }

    /// `role: first 120 chars`, oldest first.
    fn describe(message: &ChatMessage) -> String {
        let role = match message.role {
            Role::System => "system",
            Role::User => "user",
            Role::Assistant => "assistant",
            Role::Tool => "tool",
        };
        // A turn that only called tools carries no prose, so its tool calls are
        // the whole of what it said — describing it as empty would erase them.
        let body = match message.content.as_text() {
            Some(text) if !text.is_empty() => Self::snippet(text),
            _ if !message.tool_calls.is_empty() => {
                let names: Vec<String> = message
                    .tool_calls
                    .iter()
                    .map(|c| format!("{}({})", c.name, c.arguments))
                    .collect();
                Self::snippet(&format!("called {}", names.join(", ")))
            }
            _ => Self::snippet(message.content.as_text().unwrap_or_default()),
        };
        format!("{role}: {body}")
    }

    fn summary_for(&self, folded: &[ChatMessage], from: usize, to: usize) -> String {
        let mut text = format!(
            "[context summary] {count} earlier message(s) #{from}..#{to} were folded to fit the \
             window; the conversation continued as recorded below.\n",
            count = folded.len()
        );
        for message in folded {
            let line = Self::describe(message);
            if text.len() + line.len() + 2 > SUMMARY_BYTES {
                text.push_str("- …(further detail omitted)\n");
                break;
            }
            text.push_str("- ");
            text.push_str(&line);
            text.push('\n');
        }
        text
    }
}

impl Compaction for BasicCompaction {
    fn strategy(&self) -> CompactionStrategy {
        CompactionStrategy::Basic
    }

    fn maybe_apply(&self, history: &[ChatMessage], budget: &Budget) -> Option<CompactionPlan> {
        if !budget.over() {
            return None;
        }
        let len = history.len();
        let end = self.fold_end(len)?;
        let folded = &history[..=end];
        // Folding must actually pay for itself; a history of long tool results
        // summarised to a long summary would only add an event.
        let summary = ChatMessage::system(self.summary_for(folded, 0, end));
        let dropped = self.estimator.estimate_messages(folded);
        let cost = self
            .estimator
            .estimate_messages(std::slice::from_ref(&summary));
        if dropped <= cost {
            return None;
        }
        let reference = self.spill.write_content_ref(&summary).ok()?;
        Some(CompactionPlan {
            range: (0, end as u64),
            replacement: summary,
            saved_tokens: dropped - cost,
            summary_ref: reference,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::config::ContextConfig;
    use harness_core::context::CharRatioEstimator;
    use harness_core::session::CompactionResolver;
    use serde_json::json;

    fn compactor(dir: &std::path::Path) -> BasicCompaction {
        let spill = Arc::new(SpillStore::new(dir.join("spill")));
        BasicCompaction::new(Arc::new(CharRatioEstimator::new()), spill)
    }

    fn filler(tag: &str) -> ChatMessage {
        ChatMessage::user(format!("{tag}: {}", "lorem ipsum dolor ".repeat(20)))
    }

    fn budget(window: usize, used: u32) -> Budget {
        let cfg = ContextConfig {
            window_tokens: window,
            reserve_output_tokens: 10,
            ..ContextConfig::default()
        };
        Budget::new(&cfg, used)
    }

    #[test]
    fn a_history_that_fits_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let c = compactor(dir.path());
        let history = vec![ChatMessage::user("short"), ChatMessage::assistant("ok")];
        let budget = budget(1_000, c.estimator.estimate_messages(&history));
        assert!(c.maybe_apply(&history, &budget).is_none());
        assert!(std::fs::read_dir(dir.path().join("spill")).is_err());
    }

    #[test]
    fn an_over_budget_history_folds_its_oldest_messages() {
        let dir = tempfile::tempdir().unwrap();
        let c = compactor(dir.path());
        let history: Vec<ChatMessage> = (0..12).map(|i| filler(&format!("m{i}"))).collect();
        let used = c.estimator.estimate_messages(&history);
        let plan = c
            .maybe_apply(&history, &budget(400, used))
            .expect("an over-budget history compacts");
        assert_eq!(
            plan.range,
            (0, 7),
            "the newest {} stay verbatim",
            c.keep_last
        );
        assert!(plan.saved_tokens > 0);
        // The summary keeps the identities of what it folded and drops the bulk.
        let text = plan.replacement.content.as_text().unwrap();
        assert!(text.contains("8 earlier message(s)"), "{text}");
        assert!(text.contains("m0"), "{text}");
        assert_eq!(plan.replacement.role, Role::System);
        assert!(c.spill.resolve(&plan.summary_ref).is_some());
    }

    #[test]
    fn the_same_history_always_produces_the_same_fold() {
        let dir = tempfile::tempdir().unwrap();
        let history: Vec<ChatMessage> = (0..12).map(|i| filler(&format!("m{i}"))).collect();
        let a = compactor(dir.path())
            .maybe_apply(&history, &budget(400, 999_999))
            .unwrap();
        let b = compactor(dir.path())
            .maybe_apply(&history, &budget(400, 999_999))
            .unwrap();
        assert_eq!(a.range, b.range);
        assert_eq!(a.saved_tokens, b.saved_tokens);
        assert_eq!(a.replacement, b.replacement);
        assert_ne!(
            a.summary_ref, b.summary_ref,
            "each pass writes its own body"
        );
    }

    #[test]
    fn a_history_too_short_to_fold_is_not_touched() {
        let dir = tempfile::tempdir().unwrap();
        let c = compactor(dir.path());
        let history: Vec<ChatMessage> = (0..=c.keep_last).map(|i| filler(&i.to_string())).collect();
        assert!(c.maybe_apply(&history, &budget(400, 999_999)).is_none());
    }

    #[test]
    fn a_fold_that_saves_nothing_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let c = compactor(dir.path()).with_keep_last(0);
        // Two messages whose text is already minimal: the summary header costs
        // more than what it would replace.
        let history = vec![ChatMessage::user("a"), ChatMessage::user("b")];
        assert!(c.maybe_apply(&history, &budget(400, 999_999)).is_none());
    }

    #[test]
    fn tool_calls_are_described_rather_than_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let c = compactor(dir.path());
        let mut call = ChatMessage::assistant("");
        call.tool_calls
            .push(harness_core::event::payload::ToolCallRef {
                tool_call_id: harness_core::ids::ToolCallId::new(),
                name: "fs.read".into(),
                arguments: json!({"path": "README.md"}),
            });
        let history: Vec<ChatMessage> = std::iter::repeat_with(|| filler("x"))
            .take(4)
            .chain(std::iter::once(call))
            .chain((0..8).map(|i| filler(&format!("y{i}"))))
            .collect();
        let plan = c
            .maybe_apply(&history, &budget(400, 999_999))
            .expect("over budget folds");
        let text = plan.replacement.content.as_text().unwrap();
        assert!(text.contains("fs.read"), "{text}");
    }

    #[test]
    fn a_giant_history_still_fits_the_summary_cap() {
        let dir = tempfile::tempdir().unwrap();
        let c = compactor(dir.path());
        let history: Vec<ChatMessage> = (0..200)
            .map(|i| ChatMessage::user(format!("{}{}", i, "z".repeat(500))))
            .collect();
        let plan = c
            .maybe_apply(&history, &budget(400, 999_999))
            .expect("over budget folds");
        let text = plan.replacement.content.as_text().unwrap();
        assert!(text.len() <= SUMMARY_BYTES + 64, "{} bytes", text.len());
        assert!(text.contains("further detail omitted"), "{text}");
        assert!(plan.saved_tokens > 1_000);
    }
}
