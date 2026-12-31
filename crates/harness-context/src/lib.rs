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
//!
//! The contracts themselves (`TokenEstimator`, `Budget`, `Compaction`,
//! `UsageTracker`) live in `harness-core`, because the loop is the only caller
//! and core must not depend back on this crate. Consumers normally reach for
//! [`ContextWiring::for_config`], which reads `HarnessConfig::context` and hands
//! back the three pieces already pointed at the same spill directory:
//!
//! ```text
//! // Illustrative wiring, not a doctest: `cfg`, `store`, `adapter` and
//! // `invoker` come from the consumer.
//! let wiring = ContextWiring::for_config(&cfg);
//! let manager = SessionManager::new(store).with_compaction_resolver(wiring.resolver());
//! let loop_ = wiring.apply_to(AgentLoop::new(adapter, invoker));
//! ```
//!
//! The `tiktoken` feature (off by default) adds [`TiktokenEstimator`], a
//! BPE-accurate estimator for callers that need the number to track a provider's
//! own count rather than just decide when a history stops fitting.

mod compaction;
mod prune;
mod spill;

#[cfg(feature = "tiktoken")]
mod estimator;

pub use compaction::BasicCompaction;
pub use prune::ToolResultPrune;
pub use spill::SpillStore;

#[cfg(feature = "tiktoken")]
pub use estimator::TiktokenEstimator;

// Re-exported so a consumer of this crate needs only one import to wire the
// budget, the estimator and the compaction policy together.
pub use harness_core::context::{
    estimate_history_tokens, Budget, CharRatioEstimator, Compaction, CompactionPlan,
    TokenEstimator, UsageTracker,
};
pub use harness_core::session::CompactionResolver;

use std::sync::Arc;

use harness_core::config::{CompactionPolicy, ContextConfig, HarnessConfig};
use harness_core::loop_engine::AgentLoop;

/// The estimator, spill store and compaction policy a configuration asks for,
/// built once and shared by the session manager and the agent loop.
pub struct ContextWiring {
    estimator: Arc<dyn TokenEstimator>,
    spill: Arc<SpillStore>,
    compaction: Option<Arc<dyn Compaction>>,
    config: ContextConfig,
}

impl ContextWiring {
    /// Char-ratio estimator plus the policy named by `cfg.context.compaction`,
    /// spilling into `cfg.context.spill_dir`.
    pub fn for_config(cfg: &HarnessConfig) -> Self {
        Self::for_context(&cfg.context)
    }

    pub fn for_context(cfg: &ContextConfig) -> Self {
        let estimator: Arc<dyn TokenEstimator> = Arc::new(CharRatioEstimator::new());
        let spill = Arc::new(SpillStore::new(cfg.spill_dir.clone()));
        let compaction = match cfg.compaction {
            CompactionPolicy::Off => None,
            CompactionPolicy::Basic => Some(Arc::new(BasicCompaction::new(
                estimator.clone(),
                spill.clone(),
            )) as Arc<dyn Compaction>),
            CompactionPolicy::ToolResultPrune => Some(Arc::new(ToolResultPrune::new(
                estimator.clone(),
                spill.clone(),
                cfg.prune_keep_last_steps,
                cfg.prune_min_bytes,
            )) as Arc<dyn Compaction>),
        };
        Self {
            estimator,
            spill,
            compaction,
            config: cfg.clone(),
        }
    }

    pub fn estimator(&self) -> Arc<dyn TokenEstimator> {
        self.estimator.clone()
    }

    pub fn spill(&self) -> Arc<SpillStore> {
        self.spill.clone()
    }

    pub fn compaction(&self) -> Option<Arc<dyn Compaction>> {
        self.compaction.clone()
    }

    pub fn config(&self) -> &ContextConfig {
        &self.config
    }

    /// The handle a `SessionManager` needs to turn `summary_ref` back into the
    /// summary message during replay (§12).
    pub fn resolver(self: &Arc<Self>) -> Arc<dyn CompactionResolver> {
        self.spill.clone()
    }

    /// Attach the estimator, the window budget and the compaction policy to a
    /// loop, leaving every other setting untouched.
    pub fn apply_to(&self, loopy: AgentLoop) -> AgentLoop {
        let loopy = loopy
            .with_estimator(self.estimator.clone())
            .with_context(&self.config);
        match self.compaction.clone() {
            Some(compaction) => loopy.with_compaction(compaction),
            None => loopy,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::chat::ChatMessage;
    use harness_core::config::HarnessConfig;
    use std::path::PathBuf;

    fn config(dir: &std::path::Path) -> HarnessConfig {
        HarnessConfig {
            workspace: PathBuf::from(dir),
            context: ContextConfig {
                window_tokens: 50,
                reserve_output_tokens: 10,
                compaction: CompactionPolicy::Basic,
                spill_dir: dir.join("spill"),
                ..ContextConfig::default()
            },
            ..HarnessConfig::default()
        }
    }

    #[test]
    fn the_basic_policy_builds_a_compactor_and_a_shared_spill_dir() {
        let dir = tempfile::tempdir().unwrap();
        let wiring = ContextWiring::for_config(&config(dir.path()));
        assert!(wiring.compaction().is_some());
        assert_eq!(wiring.spill().dir(), dir.path().join("spill"));
        // The estimator the wiring hands out is the one the compactor measures with.
        assert!(
            wiring
                .estimator()
                .estimate_messages(&[ChatMessage::user("hello world")])
                > 0
        );
    }

    #[test]
    fn turning_the_policy_off_leaves_the_history_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.context.compaction = CompactionPolicy::Off;
        assert!(ContextWiring::for_config(&cfg).compaction().is_none());
    }

    #[test]
    fn the_resolver_sees_bodies_written_through_the_same_handle() {
        let dir = tempfile::tempdir().unwrap();
        let wiring = Arc::new(ContextWiring::for_context(&config(dir.path()).context));
        let reference = wiring
            .spill()
            .write_content_ref(&ChatMessage::system("folded"))
            .unwrap();
        assert_eq!(
            wiring.resolver().resolve(&reference).unwrap().content,
            ChatMessage::system("folded").content
        );
    }
}
