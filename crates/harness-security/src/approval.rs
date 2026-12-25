//! Approval policy engine (§13, M3).
//!
//! Evaluates whether a tool invocation requires human confirmation, is
//! auto-allowed, or denied outright. Manages pending approvals via a concurrent
//! map so the server can resolve them asynchronously.

use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use globset::{Glob, GlobMatcher};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use harness_core::config::ApprovalPolicy;
use harness_core::ids::ApprovalId;

/// Result of evaluating a tool call against the approval rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApprovalDecision {
    /// No confirmation needed; proceed immediately.
    Allow,
    /// Deny the call outright.
    Deny,
    /// Require external confirmation; caller must await resolution on the
    /// returned channel. The `ApprovalId` links request/decision events.
    RequireConfirm(ApprovalId),
}

/// A single rule mapping a glob pattern to a policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalRule {
    /// Glob pattern matched against the tool name (e.g. "bash", "fs.write", "*").
    pub tool_pattern: String,
    /// Policy to apply when the pattern matches.
    pub policy: ApprovalPolicy,
    /// Timeout in seconds for pending confirmations. 0 means use the engine default.
    pub timeout_secs: u64,
}

/// Compiled form of an [`ApprovalRule`] with a pre-built matcher.
struct CompiledRule {
    matcher: GlobMatcher,
    policy: ApprovalPolicy,
    timeout: Duration,
}

/// The approval policy engine: holds an ordered list of rules and a default
/// policy. The first matching rule wins.
#[derive(Clone)]
pub struct ApprovalEngine {
    rules: Arc<Vec<CompiledRule>>,
    default_policy: ApprovalPolicy,
    default_timeout: Duration,
    pending: Arc<PendingApprovals>,
}

impl ApprovalEngine {
    /// Build from rules and a default policy.
    pub fn new(
        rules: Vec<ApprovalRule>,
        default_policy: ApprovalPolicy,
        default_timeout: Duration,
    ) -> Self {
        let compiled: Vec<CompiledRule> = rules
            .into_iter()
            .filter_map(|r| {
                let glob = Glob::new(&r.tool_pattern).ok()?;
                Some(CompiledRule {
                    matcher: glob.compile_matcher(),
                    policy: r.policy,
                    timeout: if r.timeout_secs > 0 {
                        Duration::from_secs(r.timeout_secs)
                    } else {
                        default_timeout
                    },
                })
            })
            .collect();
        Self {
            rules: Arc::new(compiled),
            default_policy,
            default_timeout,
            pending: Arc::new(PendingApprovals::new()),
        }
    }

    /// Convenience: create with a single default policy (no extra rules).
    pub fn with_default(policy: ApprovalPolicy, timeout: Duration) -> Self {
        Self::new(vec![], policy, timeout)
    }

    /// Evaluate a tool invocation.
    pub fn evaluate(&self, tool_name: &str) -> ApprovalOutcome {
        for rule in self.rules.iter() {
            if rule.matcher.is_match(tool_name) {
                return self.decide(rule.policy, rule.timeout);
            }
        }
        self.decide(self.default_policy, self.default_timeout)
    }

    fn decide(&self, policy: ApprovalPolicy, timeout: Duration) -> ApprovalOutcome {
        match policy {
            ApprovalPolicy::AutoAllow => ApprovalOutcome {
                decision: ApprovalDecision::Allow,
                timeout,
                approval_id: None,
                receiver: None,
            },
            ApprovalPolicy::Deny => ApprovalOutcome {
                decision: ApprovalDecision::Deny,
                timeout,
                approval_id: None,
                receiver: None,
            },
            ApprovalPolicy::RequireConfirm => {
                let id = ApprovalId::new();
                let (tx, rx) = oneshot::channel();
                self.pending.insert(id, tx);
                ApprovalOutcome {
                    decision: ApprovalDecision::RequireConfirm(id),
                    timeout,
                    approval_id: Some(id),
                    receiver: Some(rx),
                }
            }
        }
    }

    /// Access the pending approvals map (used by server handlers).
    pub fn pending(&self) -> &PendingApprovals {
        &self.pending
    }
}

/// Full result of an evaluation, including the receiver for pending confirmations.
pub struct ApprovalOutcome {
    pub decision: ApprovalDecision,
    pub timeout: Duration,
    pub approval_id: Option<ApprovalId>,
    /// Only populated when decision is RequireConfirm; `None` otherwise.
    pub receiver: Option<oneshot::Receiver<Verdict>>,
}

/// The verdict sent back by a confirming actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Allow,
    Deny,
}

/// Thread-safe registry of in-flight approval requests awaiting a response.
///
/// Each entry carries the moment it started waiting, because §18's
/// `harness.approval.duration_ms` is a human-latency number: it is only the gate
/// itself that knows when the request was raised.
pub struct PendingApprovals {
    map: DashMap<ApprovalId, (oneshot::Sender<Verdict>, Instant)>,
}

impl PendingApprovals {
    pub fn new() -> Self {
        Self {
            map: DashMap::new(),
        }
    }

    fn insert(&self, id: ApprovalId, tx: oneshot::Sender<Verdict>) {
        self.map.insert(id, (tx, Instant::now()));
    }

    /// Resolve a pending approval by id. Returns true if found.
    pub fn resolve(&self, id: &ApprovalId, verdict: Verdict) -> bool {
        self.resolve_timed(id, verdict).is_some()
    }

    /// [`Self::resolve`], returning how long the request had been pending — the
    /// approval wait §18 measures.
    pub fn resolve_timed(&self, id: &ApprovalId, verdict: Verdict) -> Option<Duration> {
        let (_, started) = self.map.remove(id)?;
        // The receiver may already have been dropped (e.g. timeout); that's ok.
        let _ = started.0.send(verdict);
        Some(started.1.elapsed())
    }

    /// Resolve whichever approval is pending (arbitrary order), returning its id
    /// if one existed. Handy for tests and single-request frontends that learn
    /// the id only from the published `approval/request@1` event.
    pub fn resolve_any(&self, verdict: Verdict) -> Option<ApprovalId> {
        self.resolve_any_timed(verdict).map(|(id, _)| id)
    }

    /// [`Self::resolve_any`] together with the time that request had been waiting.
    pub fn resolve_any_timed(&self, verdict: Verdict) -> Option<(ApprovalId, Duration)> {
        let id = *self.map.iter().next()?.key();
        self.resolve_timed(&id, verdict).map(|d| (id, d))
    }

    /// Number of currently pending approvals.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

impl Default for PendingApprovals {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::config::ApprovalPolicy;
    use std::time::Duration;

    #[test]
    fn auto_allow_needs_no_confirmation() {
        let engine =
            ApprovalEngine::with_default(ApprovalPolicy::AutoAllow, Duration::from_secs(30));
        let outcome = engine.evaluate("bash");
        assert_eq!(outcome.decision, ApprovalDecision::Allow);
    }

    #[test]
    fn deny_policy_blocks_immediately() {
        let engine = ApprovalEngine::with_default(ApprovalPolicy::Deny, Duration::from_secs(30));
        let outcome = engine.evaluate("bash");
        assert_eq!(outcome.decision, ApprovalDecision::Deny);
    }

    #[test]
    fn require_confirm_creates_pending() {
        let engine =
            ApprovalEngine::with_default(ApprovalPolicy::RequireConfirm, Duration::from_secs(30));
        let outcome = engine.evaluate("bash");
        match &outcome.decision {
            ApprovalDecision::RequireConfirm(id) => {
                assert_eq!(engine.pending().len(), 1);
                assert!(engine.pending().resolve(id, Verdict::Allow));
                assert_eq!(engine.pending().len(), 0);
            }
            other => panic!("expected RequireConfirm, got {other:?}"),
        }
    }

    #[test]
    fn rules_match_glob_pattern() {
        let rules = vec![
            ApprovalRule {
                tool_pattern: "bash".into(),
                policy: ApprovalPolicy::RequireConfirm,
                timeout_secs: 10,
            },
            ApprovalRule {
                tool_pattern: "fs.*".into(),
                policy: ApprovalPolicy::AutoAllow,
                timeout_secs: 0,
            },
        ];
        let engine = ApprovalEngine::new(rules, ApprovalPolicy::Deny, Duration::from_secs(60));

        let bash_outcome = engine.evaluate("bash");
        assert!(matches!(
            bash_outcome.decision,
            ApprovalDecision::RequireConfirm(_)
        ));
        assert_eq!(engine.evaluate("fs.read").decision, ApprovalDecision::Allow);
        assert_eq!(engine.evaluate("unknown").decision, ApprovalDecision::Deny);
    }

    #[test]
    fn resolve_nonexistent_returns_false() {
        let pending = PendingApprovals::new();
        assert!(!pending.resolve(&ApprovalId::new(), Verdict::Allow));
    }

    /// §18: only the gate knows how long a confirmation sat unanswered, so the
    /// timed resolve has to report that wait — and report nothing when there is no
    /// request to resolve.
    #[test]
    fn resolving_reports_how_long_the_request_waited() {
        let engine =
            ApprovalEngine::with_default(ApprovalPolicy::RequireConfirm, Duration::from_secs(30));
        let id = match engine.evaluate("bash").decision {
            ApprovalDecision::RequireConfirm(id) => id,
            other => panic!("expected RequireConfirm, got {other:?}"),
        };
        std::thread::sleep(Duration::from_millis(20));
        let waited = engine
            .pending()
            .resolve_timed(&id, Verdict::Deny)
            .expect("the request was pending");
        assert!(
            waited >= Duration::from_millis(20),
            "the wait must be measured, not assumed: {waited:?}"
        );
        assert_eq!(engine.pending().len(), 0);
        assert!(engine.pending().resolve_any_timed(Verdict::Allow).is_none());
    }
}
