//! §18: the numbers the event log cannot answer on its own.
//!
//! Everything else the observability layer counts is derived from appended events
//! (`harness-server` folds the bus into its instruments) or from the request path
//! the host itself serves. Token accounting is the exception: billed tokens live in
//! the loop's [`UsageTracker`](crate::loop_engine::UsageTracker) and the window
//! budget is the loop's own arithmetic, so a host that wants
//! `harness.token.{input,output,budget_remaining}` needs the loop to hand them over.
//!
//! This trait is that hand-over, and it is deliberately the *only* way metrics
//! cross the boundary: `harness-core` must not know about OpenTelemetry, so the
//! implementation lives in `harness-telemetry` (`impl UsageSink for Metrics`) and
//! the host injects it exactly like the estimator and the compactor.

/// A sink for per-turn token accounting (§18, fed by §12's metering).
pub trait UsageSink: Send + Sync {
    /// One turn finished. `input_tokens` / `output_tokens` are the *billed* tokens
    /// a provider reported — an adapter that stays silent about usage contributes
    /// zeros, which is the honest number rather than an estimate dressed up as one.
    /// `budget_remaining` is the usable context window left after the turn's
    /// derived history, saturating at zero — how much room the next step still has
    /// once §12's reserve for the answer is held back.
    fn record_turn_usage(&self, input_tokens: u64, output_tokens: u64, budget_remaining: i64);
}

/// A sink that drops the numbers, so a host with no telemetry attached pays
/// nothing and no call site has to branch.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoUsageSink;

impl UsageSink for NoUsageSink {
    fn record_turn_usage(&self, _input_tokens: u64, _output_tokens: u64, _budget_remaining: i64) {}
}
