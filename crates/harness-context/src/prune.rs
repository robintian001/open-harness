//! The §12 `tool_result_prune` compaction: fold old, oversized
//! `assistant(tool_calls) + tool results` step blocks into one summary that
//! keeps the prose and the shape of what was read, but drops the bulk tool
//! output that would otherwise be re-sent on every subsequent step.
//!
//! This is deliberately *not* a `Budget::over()` trigger. A tool-heavy turn
//! pays a quadratic re-feed cost long before the window is exhausted: one big
//! `fs.read` (tens of KB) is carried, verbatim, into every later request. The
//! `Basic` fold only fires once the derived history crosses the model window,
//! so it never bites that cost (§12, and the compaction A/B finding). Here the
//! trigger is the size of *stale* tool output, and the newest `keep_last` step
//! blocks are protected so the model can still see what it just read.
//!
//! Folding is safe against the OpenAI tool-pairing rule (an assistant
//! `tool_calls` entry must be answered by a `tool` message): the fold unit is a
//! whole block, so the call and its result leave together and no dangling
//! tool_call survives in the reduced history.
//!
//! Like `Basic`, the fold is a pure function of `(history, policy)`, so a
//! replay of the recorded `compaction/apply@1` rebuilds the same context.

use std::sync::Arc;

use harness_core::chat::{ChatMessage, Role};
use harness_core::context::{Budget, Compaction, CompactionPlan, TokenEstimator};
use harness_core::event::payload::CompactionStrategy;

use crate::spill::SpillStore;

/// How much of a message's text a summary quotes.
const SNIPPET_CHARS: usize = 120;
/// Upper bound on the summary body, so folding many blocks cannot invent a new
/// budget problem (§12).
const SUMMARY_BYTES: usize = 4 * 1024;

/// Folds stale, oversized tool-output step blocks into a summary, keeping the
/// newest `keep_last` blocks verbatim.
pub struct ToolResultPrune {
    estimator: Arc<dyn TokenEstimator>,
    spill: Arc<SpillStore>,
    keep_last: usize,
    min_bytes: usize,
}

/// A contiguous `assistant(tool_calls) + following tool results` run, plus the
/// total bytes its tool outputs carry.
struct Block {
    start: usize,
    end: usize,
    tool_bytes: usize,
}

impl ToolResultPrune {
    pub fn new(
        estimator: Arc<dyn TokenEstimator>,
        spill: Arc<SpillStore>,
        keep_last: usize,
        min_bytes: usize,
    ) -> Self {
        Self {
            estimator,
            spill,
            keep_last,
            min_bytes,
        }
    }

    /// Override how many recent step blocks survive untouched.
    pub fn with_keep_last(mut self, n: usize) -> Self {
        self.keep_last = n;
        self
    }

    /// Override the byte threshold below which a block is never worth folding.
    pub fn with_min_bytes(mut self, n: usize) -> Self {
        self.min_bytes = n;
        self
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

    /// Walk the history into step blocks. A block starts at an assistant
    /// message that requested tools and absorbs the consecutive tool results
    /// that answer it; everything else (user, plain assistant prose, system)
    /// is left out of blocks and is never folded on its own.
    fn blocks(history: &[ChatMessage]) -> Vec<Block> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < history.len() {
            let m = &history[i];
            if m.role == Role::Assistant && !m.tool_calls.is_empty() {
                let start = i;
                let mut end = i;
                let mut j = i + 1;
                while j < history.len() && history[j].role == Role::Tool {
                    end = j;
                    j += 1;
                }
                let tool_bytes = history[start + 1..=end]
                    .iter()
                    .map(|t| t.content.as_text().map(str::len).unwrap_or(0))
                    .sum();
                out.push(Block {
                    start,
                    end,
                    tool_bytes,
                });
                i = j;
            } else {
                i += 1;
            }
        }
        out
    }

    /// Describe one folded message: an assistant call names its tools (and any
    /// prose), a tool result reports its offloaded size rather than its body.
    fn describe(message: &ChatMessage) -> String {
        match message.role {
            Role::Assistant => {
                let names: Vec<String> = message
                    .tool_calls
                    .iter()
                    .map(|c| format!("{}({})", c.name, Self::snippet(&c.arguments.to_string())))
                    .collect();
                let prose = message
                    .content
                    .as_text()
                    .filter(|t| !t.is_empty())
                    .map(Self::snippet)
                    .map(|s| format!(" — {s}"))
                    .unwrap_or_default();
                format!("assistant called {}{prose}", names.join(", "))
            }
            Role::Tool => {
                let bytes = message.content.as_text().map(str::len).unwrap_or(0);
                format!("tool output ({bytes} bytes) — already reviewed; re-read only to cite exact bytes")
            }
            Role::User => format!(
                "user: {}",
                Self::snippet(message.content.as_text().unwrap_or(""))
            ),
            Role::System => format!(
                "system: {}",
                Self::snippet(message.content.as_text().unwrap_or(""))
            ),
        }
    }

    fn summary_for(&self, folded: &[ChatMessage], from: usize, to: usize) -> String {
        let mut text = format!(
            "[tool-result prune] {count} earlier step message(s) #{from}..#{to} (large tool \
             outputs) were folded to keep the conversation lean; the model's reasoning and the \
             tool calls it made are described below, but the raw tool bodies were dropped from \
             context. You have already reviewed these, so carry on from your own analysis and \
             only re-read a specific file if you must quote its exact bytes.\n",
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

impl Compaction for ToolResultPrune {
    fn strategy(&self) -> CompactionStrategy {
        CompactionStrategy::ToolResultPrune
    }

    /// A long tool-heavy turn keeps issuing big reads after the first fold, so a
    /// single fold per turn leaves the newest giant blocks re-fed on every later
    /// step (the real-model A/B only recovered ~10% under a one-shot fold). This
    /// strategy is size-triggered and self-paying, so re-offering it each step is
    /// what actually holds the context flat; the loop only re-derives and calls
    /// `maybe_apply`, which returns `None` once nothing stale is left to fold.
    fn refit_each_step(&self) -> bool {
        true
    }

    /// Deliberately independent of `budget.over()`: a stale giant tool dump is
    /// worth pruning even when the window has room to spare, because that is
    /// exactly the re-feed cost this strategy exists to remove.
    fn maybe_apply(&self, history: &[ChatMessage], _budget: &Budget) -> Option<CompactionPlan> {
        let blocks = Self::blocks(history);
        if blocks.is_empty() {
            return None;
        }
        // Protect the newest `keep_last` blocks; only older ones are candidates.
        let candidate_end = blocks.len().saturating_sub(self.keep_last);
        let candidates = &blocks[..candidate_end];
        // Which candidates actually carry a large enough tool output to fold?
        let prunable: Vec<&Block> = candidates
            .iter()
            .filter(|b| b.tool_bytes > self.min_bytes)
            .collect();
        if prunable.is_empty() {
            return None;
        }
        // Fold one contiguous stretch from the first to the last prunable block.
        let from = prunable.first()?.start;
        let to = prunable.last()?.end;
        if from >= to {
            return None;
        }
        let folded = &history[from..=to];
        let summary = ChatMessage::system(self.summary_for(folded, from, to));
        // Folding must pay for itself; summarising small output to a big note
        // would only add an event (§12, the same self-paying guard as Basic).
        let dropped = self.estimator.estimate_messages(folded);
        let cost = self
            .estimator
            .estimate_messages(std::slice::from_ref(&summary));
        if dropped <= cost {
            return None;
        }
        let reference = self.spill.write_content_ref(&summary).ok()?;
        Some(CompactionPlan {
            range: (from as u64, to as u64),
            replacement: summary,
            saved_tokens: dropped - cost,
            summary_ref: reference,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::chat::ChatMessage;
    use harness_core::config::ContextConfig;
    use harness_core::context::{Budget, CharRatioEstimator};
    use harness_core::event::payload::{Content, ToolCallRef};
    use harness_core::ids::ToolCallId;
    use harness_core::session::CompactionResolver;
    use serde_json::json;

    fn pruner(dir: &std::path::Path, keep_last: usize, min_bytes: usize) -> ToolResultPrune {
        let spill = Arc::new(SpillStore::new(dir.join("spill")));
        ToolResultPrune::new(
            Arc::new(CharRatioEstimator::new()),
            spill,
            keep_last,
            min_bytes,
        )
    }

    fn budget() -> Budget {
        Budget::new(&ContextConfig::default(), 0)
    }

    /// A big enough tool body that a fold clears the summary's own cost.
    fn big() -> String {
        "x".repeat(4_000)
    }

    /// Append one `assistant(tool_calls) + tool result` block of `body` bytes.
    fn block(history: &mut Vec<ChatMessage>, body: &str) {
        let id = ToolCallId::new();
        let call = ToolCallRef {
            tool_call_id: id,
            name: "fs.read".into(),
            arguments: json!({ "path": "src/main.rs" }),
        };
        history.push(ChatMessage::assistant_with_tools(
            Content::text("reading the file"),
            vec![call],
        ));
        history.push(ChatMessage::tool(id, Content::text(body)));
    }

    #[test]
    fn folds_old_large_blocks_and_protects_the_recent_one() {
        let dir = tempfile::tempdir().unwrap();
        let p = pruner(dir.path(), 1, 1_000);
        let mut h = vec![ChatMessage::user("the task")];
        block(&mut h, &big()); // block 0 (old, foldable)
        block(&mut h, &big()); // block 1 (old, foldable)
        block(&mut h, &big()); // block 2 (recent, protected by keep_last=1)
        let plan = p.maybe_apply(&h, &budget()).expect("old large blocks fold");
        assert!(plan.saved_tokens > 0);
        // A fold always starts on an assistant call and ends on a tool result, so
        // no assistant tool_call is ever left without its paired response.
        assert_eq!(h[plan.range.0 as usize].role, Role::Assistant);
        assert_eq!(h[plan.range.1 as usize].role, Role::Tool);
        // The newest block (start index 5) sits past the folded range: it survives.
        assert!(plan.range.1 < 5, "recent block kept verbatim: {plan:?}");
        let text = plan.replacement.content.as_text().unwrap();
        assert!(text.starts_with("[tool-result prune]"), "{text}");
        assert!(text.contains("fs.read"), "{text}");
        assert!(p.spill.resolve(&plan.summary_ref).is_some());
    }

    #[test]
    fn too_few_blocks_leaves_the_recent_window_whole() {
        let dir = tempfile::tempdir().unwrap();
        let p = pruner(dir.path(), 1, 1_000);
        let mut h = vec![ChatMessage::user("task")];
        block(&mut h, &big()); // only block, protected by keep_last=1
        assert!(p.maybe_apply(&h, &budget()).is_none());
    }

    #[test]
    fn small_tool_outputs_are_never_folded() {
        let dir = tempfile::tempdir().unwrap();
        let p = pruner(dir.path(), 0, 10_000); // keep_last 0, but min_bytes above any body
        let mut h = vec![ChatMessage::user("task")];
        block(&mut h, "tiny");
        block(&mut h, "tiny");
        block(&mut h, "tiny");
        assert!(p.maybe_apply(&h, &budget()).is_none());
    }

    #[test]
    fn a_history_without_tool_blocks_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let p = pruner(dir.path(), 0, 1_000);
        let h = vec![
            ChatMessage::user("hi"),
            ChatMessage::assistant("hello"),
            ChatMessage::user("bye"),
        ];
        assert!(p.maybe_apply(&h, &budget()).is_none());
    }

    #[test]
    fn a_fold_must_pay_for_itself() {
        let dir = tempfile::tempdir().unwrap();
        // Body only 40 bytes over a 10-byte threshold: a candidate, but the
        // summary header alone costs more than the raw output it would replace.
        let p = pruner(dir.path(), 1, 10);
        let mut h = vec![ChatMessage::user("task")];
        block(&mut h, &"y".repeat(40));
        block(&mut h, &"y".repeat(40));
        assert!(
            p.maybe_apply(&h, &budget()).is_none(),
            "summarising a 40-byte read into a longer note is not a saving"
        );
    }

    #[test]
    fn the_same_history_produces_the_same_fold() {
        let dir = tempfile::tempdir().unwrap();
        let mut h = vec![ChatMessage::user("task")];
        block(&mut h, &big());
        block(&mut h, &big());
        block(&mut h, &big());
        let a = pruner(dir.path(), 1, 1_000)
            .maybe_apply(&h, &budget())
            .unwrap();
        let b = pruner(dir.path(), 1, 1_000)
            .maybe_apply(&h, &budget())
            .unwrap();
        assert_eq!(a.range, b.range);
        assert_eq!(a.saved_tokens, b.saved_tokens);
        assert_eq!(a.replacement, b.replacement);
        assert_ne!(
            a.summary_ref, b.summary_ref,
            "each pass writes its own body"
        );
    }
}
