//! Context-window management for one turn (§12): derive → compact → re-derive.
//!
//! Split from `loop_engine.rs` (stage 3); `use super::*;` inherits the parent
//! imports and private helpers (`seq_range`, …).
use super::*;

impl AgentLoop {
    /// §12 derive → compact → derive: measure the history against the window and,
    /// when it no longer fits, record one fold and re-derive.
    ///
    /// The fold is written to the log as `compaction/apply@1` and the history is
    /// then re-derived, so what the loop sends is exactly what a later replay
    /// rebuilds — a patched-in-place view would drift from the log (§5.1).
    /// Returns the history to use and whether an event was written.
    pub(crate) async fn fit_history(
        &self,
        session: &Session,
        rec: &mut TurnRecorder<'_>,
        history: Vec<ChatMessage>,
    ) -> Result<(Vec<ChatMessage>, bool), LoopError> {
        let Some(compaction) = self.compaction.as_deref() else {
            return Ok((history, false));
        };
        // Whether a fold is warranted is the strategy's own call, not the loop's:
        // `Basic` triggers only once the history crosses the window, while
        // `ToolResultPrune` triggers on stale tool-output size even under budget.
        // The budget is still handed down so a window-aware strategy can consult
        // it; gating it here would recreate the bug where a tool-heavy turn never
        // compacts because the window was never full (§12, the compaction finding).
        // The range a compactor picks is expressed in message positions, so the
        // seqs behind them have to come from a cold replay.
        let (numbered, seqs) = session.derive_history_provenance().await?;
        let used = self.estimator.estimate_messages(&numbered);
        let Some(plan) = compaction.maybe_apply(&numbered, &Budget::new(&self.context, used))
        else {
            return Ok((history, false));
        };
        let (from, to) = seq_range(&seqs, plan.range);
        rec.emit(EventPayload::CompactionApply(CompactionApplyPayload {
            // Derived from the folded range rather than random, so the same fold
            // always carries the same id (§19 replay stability).
            compaction_id: CompactionId::new(format!("cmp_{from}_{to}")),
            strategy: compaction.strategy(),
            range: (from, to),
            summary_ref: plan.summary_ref.clone(),
            saved_tokens: plan.saved_tokens,
        }))
        .await?;
        tracing::info!(
            tokens_before = used,
            saved_tokens = plan.saved_tokens,
            range = ?(from, to),
            "compacted the derived history (§12)"
        );
        // §17.2: the fold is also stated on the system channel, so the model is told
        // in words that its context was shortened instead of only noticing a smaller
        // history. `prompt_segment` is the honest reason — the message exists because
        // of how this request was assembled, not because the user said anything.
        rec.emit(EventPayload::SystemMessage(SystemMessagePayload {
            message_id: MessageId::new(),
            content: Content::text(format!(
                "Context compacted: events {from}..{to} were folded into a summary, freeing \
                 about {} tokens. Earlier detail may be missing; ask for a specific range if \
                 you need it verbatim.",
                plan.saved_tokens
            )),
            reason: SystemMessageReason::PromptSegment,
        }))
        .await?;
        Ok((session.derive_history().await?, true))
    }
}
