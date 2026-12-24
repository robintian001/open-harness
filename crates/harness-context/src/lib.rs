//! `harness-context` — token metering, window budget and compaction (§12).
//!
//! The agent loop asks this crate two questions before every request:
//!   1. *how big is the derived history?* — `TokenEstimator`, fed by real
//!      `usage` from the adapter when the provider reports it and by a char
//!      ratio otherwise;
//!   2. *does it fit the window?* — `Budget`, which reserves room for model
//!      output and tool results before a request is allowed out.
//!
//! When the budget is exceeded, a `Compaction` strategy folds the oldest
//! messages into a summary, the summary body is spilled to disk and a
//! `compaction/apply@1` event is appended. The event log stays the single
//! source of truth: replay reproduces the pre-compaction history exactly.
