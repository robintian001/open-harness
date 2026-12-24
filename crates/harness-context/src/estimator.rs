//! Optional BPE-accurate token estimation (§12).
//!
//! Off by default behind the `tiktoken` feature: the vocabulary is a large
//! download-time dependency and a ratio is good enough to decide when a history
//! no longer fits. Turn it on where the number has to match a provider's own
//! count closely.

#![cfg(feature = "tiktoken")]

use std::sync::OnceLock;

use harness_core::chat::ChatMessage;
use harness_core::context::TokenEstimator;
use tiktoken_rs::CoreBPE;

/// Counts real `cl100k_base` tokens for the text a request carries.
pub struct TiktokenEstimator;

impl TiktokenEstimator {
    pub fn new() -> Self {
        Self
    }

    fn bpe() -> &'static CoreBPE {
        static BPE: OnceLock<Option<CoreBPE>> = OnceLock::new();
        BPE.get_or_init(|| match tiktoken_rs::cl100k_base() {
            Ok(b) => Some(b),
            Err(e) => {
                tracing::warn!(error = %e, "tiktoken vocabulary unavailable");
                None
            }
        })
        .as_ref()
        .expect("cl100k_base is available once this feature is enabled")
    }
}

impl Default for TiktokenEstimator {
    fn default() -> Self {
        Self::new()
    }
}

impl TokenEstimator for TiktokenEstimator {
    fn estimate_text(&self, text: &str) -> u32 {
        // `encode_ordinary` tolerates special-token markup in user content
        // instead of raising on it.
        Self::bpe().encode_ordinary(text).len() as u32
    }

    fn estimate_messages(&self, history: &[ChatMessage]) -> u32 {
        let mut total = 0u32;
        for m in history {
            // Every message costs its role framing as well as its body.
            total += self.estimate_text(&format!("{:?}", m.role));
            if let Some(text) = m.content.as_text() {
                total += self.estimate_text(text);
            }
            for tc in &m.tool_calls {
                total += self.estimate_text(&tc.name);
                total += self.estimate_text(&tc.arguments.to_string());
            }
        }
        total.max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_counts_real_tokens_of_a_known_phrase() {
        let est = TiktokenEstimator::new();
        assert_eq!(est.estimate_text(""), 0);
        assert_eq!(est.estimate_text("hello world"), 2);
    }

    #[test]
    fn a_history_costs_more_than_its_text_alone() {
        let est = TiktokenEstimator::new();
        let history = vec![ChatMessage::user("hello world")];
        assert!(est.estimate_messages(&history) > est.estimate_text("hello world"));
    }
}
