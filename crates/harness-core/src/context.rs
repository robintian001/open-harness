//! §12 context accounting: token estimation, the request budget and the
//! compaction contract.
//!
//! `harness-core` owns these traits because the agent loop is the caller —
//! `harness-context` supplies the implementations (§3), exactly like
//! [`crate::persist`] relates to `harness-persist`. Nothing here reaches into
//! the log: a compaction is *proposed* by the compactor and *recorded* by the
//! loop as a `compaction/apply@1` event, so the event log stays the source of
//! truth and a replay rebuilds the same reduced context (§5.1, §12).

use serde::{Deserialize, Serialize};

use crate::chat::ChatMessage;
use crate::config::ContextConfig;
use crate::event::payload::CompactionStrategy;
use crate::ids::ContentRef;

/// Converts text and histories into token counts.
///
/// Estimates, not invoice figures: the loop only compares the number against a
/// budget, so *consistency* between the writer of `request/context@1` and the
/// budget check matters more than accuracy (§12).
pub trait TokenEstimator: Send + Sync {
    fn estimate_text(&self, text: &str) -> u32;
    fn estimate_messages(&self, history: &[ChatMessage]) -> u32;
}

/// The default estimator: `chars / chars_per_token`, the usual heuristic.
///
/// Lives in `harness-core` so every crate that has to agree on a token count —
/// the projection cache included — uses one arithmetic rather than a private
/// copy. `harness-context` re-exports it and offers a BPE-accurate alternative
/// behind its `tiktoken` feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CharRatioEstimator {
    pub chars_per_token: usize,
}

impl CharRatioEstimator {
    pub const DEFAULT_CHARS_PER_TOKEN: usize = 4;

    pub fn new() -> Self {
        Self {
            chars_per_token: Self::DEFAULT_CHARS_PER_TOKEN,
        }
    }

    fn divide(&self, chars: usize) -> u32 {
        let per = self.chars_per_token.max(1);
        (chars / per).max(1) as u32
    }
}

impl Default for CharRatioEstimator {
    fn default() -> Self {
        Self::new()
    }
}

impl TokenEstimator for CharRatioEstimator {
    fn estimate_text(&self, text: &str) -> u32 {
        self.divide(text.len())
    }

    /// Counts message text plus tool-call payloads, since both are sent to the
    /// model and both are stored in the history the budget is measured on.
    fn estimate_messages(&self, history: &[ChatMessage]) -> u32 {
        let mut chars = 0usize;
        for m in history {
            if let Some(text) = m.content.as_text() {
                chars += text.len();
            }
            for tc in &m.tool_calls {
                chars += tc.name.len() + tc.arguments.to_string().len();
            }
        }
        self.divide(chars)
    }
}

/// The canonical estimate every core-internal derivation must agree on (§12):
/// the projection cache, [`crate::session::history_tokens`] and the loop's
/// fallback when no estimator was injected. Written as a function so a cached
/// projection and a fresh replay can never disagree by arithmetic.
pub fn estimate_history_tokens(history: &[ChatMessage]) -> u32 {
    CharRatioEstimator::new().estimate_messages(history)
}

/// Cumulative tokens spent by a session or a single turn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageTracker {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

impl UsageTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, input: u64, output: u64) {
        self.input_tokens += input;
        self.output_tokens += output;
    }

    pub fn merge(&mut self, other: &UsageTracker) {
        self.add(other.input_tokens, other.output_tokens);
    }

    pub fn total(&self) -> u64 {
        self.input_tokens + self.output_tokens
    }
}

/// How much context a request may carry.
///
/// `reserve_output_tokens` is held back for the answer, so compaction triggers
/// on `used > available` rather than on the raw window (§12, §29).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    pub window_tokens: u32,
    pub reserve_output_tokens: u32,
    pub used_tokens: u32,
}

impl Budget {
    pub fn new(cfg: &ContextConfig, used_tokens: u32) -> Self {
        Self {
            window_tokens: cfg.window_tokens as u32,
            reserve_output_tokens: cfg.reserve_output_tokens as u32,
            used_tokens,
        }
    }

    /// Tokens usable for the derived history.
    pub fn available(&self) -> u32 {
        self.window_tokens
            .saturating_sub(self.reserve_output_tokens)
    }

    pub fn over(&self) -> bool {
        self.used_tokens > self.available()
    }

    /// How far over the usable budget the history currently is.
    pub fn excess(&self) -> u32 {
        self.used_tokens.saturating_sub(self.available())
    }

    pub fn remaining(&self) -> u32 {
        self.available().saturating_sub(self.used_tokens)
    }
}

/// A concrete proposal to fold one stretch of the history into a summary.
#[derive(Debug, Clone, PartialEq)]
pub struct CompactionPlan {
    /// Inclusive `(first, last)` **indices into the history handed to
    /// `maybe_apply`**. The loop turns them into event `seq`s when it writes
    /// §17.3 `compaction/apply@1`, because replay needs to know which events
    /// produced the replaced messages, not which slot they occupied.
    pub range: (u64, u64),
    /// The message that stands in for the folded range.
    pub replacement: ChatMessage,
    /// Tokens the fold saves, reported for observability (§17.3).
    pub saved_tokens: u32,
    /// Where the summary body lives outside the log (§12 spill).
    pub summary_ref: ContentRef,
}

/// Produces at most one fold per call; the loop re-derives and re-checks.
pub trait Compaction: Send + Sync {
    fn strategy(&self) -> CompactionStrategy;
    fn maybe_apply(&self, history: &[ChatMessage], budget: &Budget) -> Option<CompactionPlan>;

    /// Whether the loop may offer the history to this compactor again on later
    /// steps of the *same* turn, instead of folding at most once and holding.
    ///
    /// The default `false` preserves the historical single-fold-per-turn
    /// semantics: a window-driven `Basic` fold frees most of the window in one
    /// shot, so re-folding inside one turn would only churn the log. A
    /// size-triggered strategy like `tool_result_prune` overrides this to `true`,
    /// because a long tool-heavy turn keeps reading new giant results after the
    /// first fold — only progressive re-folding actually caps the re-feed cost
    /// (§12). The self-paying guard inside `maybe_apply` still stops a fold that
    /// would not shrink the view, so this cannot loop on empty folds.
    fn refit_each_step(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::payload::ToolCallRef;
    use serde_json::json;

    #[test]
    fn the_ratio_estimator_counts_text_and_tool_arguments() {
        let est = CharRatioEstimator::new();
        assert_eq!(
            est.estimate_text(""),
            1,
            "an empty string still costs a token"
        );
        assert_eq!(est.estimate_text(&"x".repeat(8)), 2);
        assert_eq!(
            est.estimate_text(&"x".repeat(4)),
            CharRatioEstimator::default().estimate_text(&"x".repeat(4))
        );
        // A configurable ratio changes the number, not the shape.
        let coarse = CharRatioEstimator { chars_per_token: 8 };
        assert_eq!(coarse.estimate_text(&"x".repeat(8)), 1);
        assert_eq!(est.estimate_messages(&[]), 1, "clamped to a token minimum");
    }

    #[test]
    fn a_wider_ratio_estimates_fewer_tokens() {
        let text = "the quick brown fox jumps over the lazy dog ".repeat(20);
        let fine = CharRatioEstimator { chars_per_token: 2 };
        let coarse = CharRatioEstimator {
            chars_per_token: 16,
        };
        assert!(coarse.estimate_text(&text) < fine.estimate_text(&text));
    }

    #[test]
    fn tool_calls_count_towards_the_history() {
        let est = CharRatioEstimator::new();
        let plain = vec![ChatMessage::user("aaaaaaaa")];
        let mut with_call = ChatMessage::assistant("aaaaaaaa");
        with_call.tool_calls.push(ToolCallRef {
            tool_call_id: crate::ids::ToolCallId::new(),
            name: "fs.read".into(),
            arguments: json!({"path": "some/deep/file.txt"}),
        });
        assert!(est.estimate_messages(&[with_call]) > est.estimate_messages(&plain));
    }

    #[test]
    fn the_budget_holds_output_back_from_the_window() {
        let cfg = ContextConfig {
            window_tokens: 1000,
            reserve_output_tokens: 400,
            ..ContextConfig::default()
        };
        let under = Budget::new(&cfg, 600);
        assert_eq!(under.available(), 600);
        assert!(!under.over(), "exactly at the usable budget still fits");
        let over = Budget::new(&cfg, 601);
        assert!(over.over());
        assert_eq!(over.excess(), 1);
        assert_eq!(over.remaining(), 0);
        assert_eq!(under.remaining(), 0);
    }

    #[test]
    fn usage_accumulates_across_turns() {
        let mut u = UsageTracker::new();
        u.add(10, 3);
        let mut other = UsageTracker::new();
        other.add(5, 2);
        u.merge(&other);
        assert_eq!((u.input_tokens, u.output_tokens), (15, 5));
        assert_eq!(u.total(), 20);
    }
}
