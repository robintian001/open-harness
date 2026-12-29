//! §18 metrics: every instrument name in one place.
//!
//! The rule this file exists to enforce is that no call site may invent a metric
//! name — a `harness.tool.latency` in one place and a `harness.tool.latency_ms` in
//! another is worse than no metric. Names follow the §18 table verbatim.
//!
//! Recording happens in the hosts (`harness-server`, `harness-mcp`,
//! `harness-cli`), never inside `harness-core`, which keeps no OTel dependency:
//! [`Metrics::record_event`] turns an appended [`SessionEvent`] into the counters
//! and histograms §18 asks for, so a host that subscribes to the [`EventBus`]
//! needs one line to stay complete. The one number the log cannot give — billed
//! tokens against the window budget — arrives through
//! [`harness_core::observability::UsageSink`], which [`Metrics`] implements.

use std::sync::atomic::AtomicU64;

use harness_core::event::payload::{
    ApprovalVerdict, CheckpointTransition, EventPayload, ToolResultStatus,
};
use harness_core::event::SessionEvent;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter, UpDownCounter};
use opentelemetry::{global, KeyValue};

/// Meter name; the instrumentation scope §18's dashboards group by.
pub const METER_NAME: &str = "harness";

// --- instrument names (§18) ------------------------------------------------

pub const TOKEN_INPUT: &str = "harness.token.input";
pub const TOKEN_OUTPUT: &str = "harness.token.output";
pub const TOKEN_BUDGET_REMAINING: &str = "harness.token.budget_remaining";
pub const TOOL_LATENCY_MS: &str = "harness.tool.latency_ms";
pub const TOOL_FAILURE_TOTAL: &str = "harness.tool.failure_total";
pub const EVENTS_APPEND_TOTAL: &str = "harness.events.append_total";
pub const SESSIONS_ACTIVE: &str = "harness.sessions.active";
pub const COMPACTION_TOTAL: &str = "harness.compaction_total";
pub const APPROVAL_DURATION_MS: &str = "harness.approval.duration_ms";
pub const APPROVAL_VERDICT_TOTAL: &str = "harness.approval.verdict_total";
pub const CHECKPOINT_WAITING: &str = "harness.checkpoint.waiting";
pub const TOOL_CALL_TOTAL: &str = "harness.tool.call_total";
// §18 / §11 (M7 A5): the self-update flow. `check`/`rollback` count occurrences,
// `apply` is a duration because moving a binary aside is the slow, irreversible
// step, and `manifest.invalid` is the reject counter the fetch/verify path feeds.
pub const UPDATE_CHECK_TOTAL: &str = "harness.update.check.count";
pub const UPDATE_APPLY_DURATION_MS: &str = "harness.update.apply.duration_ms";
pub const UPDATE_ROLLBACK_TOTAL: &str = "harness.update.rollback.count";
pub const UPDATE_MANIFEST_INVALID: &str = "harness.update.manifest.invalid";

/// The instruments of §18, built from one [`Meter`].
///
/// Cheap to clone: the SDK instruments are handles into the provider's aggregate
/// state, so `Metrics::global()` per call site is fine.
#[derive(Clone)]
pub struct Metrics {
    token_input: Counter<u64>,
    token_output: Counter<u64>,
    budget_remaining: Gauge<i64>,
    tool_latency: Histogram<u64>,
    tool_failures: Counter<u64>,
    tool_calls: Counter<u64>,
    events_appended: Counter<u64>,
    sessions_active: Gauge<i64>,
    compactions: Counter<u64>,
    approval_duration: Histogram<u64>,
    approval_verdicts: Counter<u64>,
    checkpoint_waiters: UpDownCounter<i64>,
    update_checks: Counter<u64>,
    update_apply_duration: Histogram<u64>,
    update_rollbacks: Counter<u64>,
    update_manifest_invalid: Counter<u64>,
    /// Mirror of the last [`Self::set_sessions_active`] reading, so a host can log
    /// what it believes is live without an exporter attached.
    live_sessions: std::sync::Arc<AtomicU64>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::from_meter(global::meter(METER_NAME))
    }
}

impl Metrics {
    /// Bind to the process-wide meter provider (installed by
    /// [`crate::TelemetryPipeline`]).
    pub fn global() -> Self {
        Self::default()
    }

    pub fn from_meter(meter: Meter) -> Self {
        Self {
            token_input: meter.u64_counter(TOKEN_INPUT).build(),
            token_output: meter.u64_counter(TOKEN_OUTPUT).build(),
            budget_remaining: meter
                .i64_gauge(TOKEN_BUDGET_REMAINING)
                .with_description("context window left after the turn, last reading wins")
                .build(),
            tool_latency: meter.u64_histogram(TOOL_LATENCY_MS).build(),
            tool_failures: meter.u64_counter(TOOL_FAILURE_TOTAL).build(),
            tool_calls: meter
                .u64_counter(TOOL_CALL_TOTAL)
                .with_description("tool invocations, so failure_total has a denominator")
                .build(),
            events_appended: meter.u64_counter(EVENTS_APPEND_TOTAL).build(),
            sessions_active: meter
                .i64_gauge(SESSIONS_ACTIVE)
                .with_description("sessions the host is holding open")
                .build(),
            compactions: meter.u64_counter(COMPACTION_TOTAL).build(),
            approval_duration: meter.u64_histogram(APPROVAL_DURATION_MS).build(),
            approval_verdicts: meter.u64_counter(APPROVAL_VERDICT_TOTAL).build(),
            checkpoint_waiters: meter.i64_up_down_counter(CHECKPOINT_WAITING).build(),
            update_checks: meter.u64_counter(UPDATE_CHECK_TOTAL).build(),
            update_apply_duration: meter
                .u64_histogram(UPDATE_APPLY_DURATION_MS)
                .with_description("ms an apply spent swapping a binary aside")
                .build(),
            update_rollbacks: meter.u64_counter(UPDATE_ROLLBACK_TOTAL).build(),
            update_manifest_invalid: meter
                .u64_counter(UPDATE_MANIFEST_INVALID)
                .with_description("manifests refused by signature / digest / expiry")
                .build(),
            live_sessions: std::sync::Arc::new(AtomicU64::new(0)),
        }
    }

    /// Token accounting for a finished turn (§12 feeds §18). The loop reaches this
    /// through [`UsageSink`](harness_core::observability::UsageSink); a host with the
    /// numbers in hand may call it directly.
    ///
    /// The two billed totals are counters because they add up; the budget is a gauge
    /// because a turn does not *spend* `remaining`, it reports what was left.
    pub fn record_tokens(&self, input_tokens: u64, output_tokens: u64, budget_remaining: i64) {
        if input_tokens > 0 {
            self.token_input.add(input_tokens, &[]);
        }
        if output_tokens > 0 {
            self.token_output.add(output_tokens, &[]);
        }
        if budget_remaining != 0 {
            self.budget_remaining.record(budget_remaining, &[]);
        }
    }

    /// A tool call whose duration the caller measured itself (host-side wrapper).
    pub fn record_tool_call(&self, tool: &str, duration_ms: u64, failed: bool) {
        let kv = [KeyValue::new("tool", tool.to_string())];
        self.tool_calls.add(1, &kv);
        self.tool_latency.record(duration_ms, &kv);
        if failed {
            self.tool_failures.add(1, &kv);
        }
    }

    pub fn record_approval(&self, verdict: ApprovalVerdict, duration_ms: u64, policy: &str) {
        let kv = [
            KeyValue::new("verdict", verdict_label(verdict)),
            KeyValue::new("policy", policy.to_string()),
        ];
        self.approval_duration.record(duration_ms, &kv);
        self.approval_verdicts.add(1, &kv);
    }

    /// §18 `harness.sessions.active`, from an absolute reading of how many sessions
    /// the host is holding open. A gauge rather than a counter is what makes the
    /// reading mean something on paths the host does not observe one by one (a
    /// cached handle reused, an eviction, a restart): whoever last looked decides.
    pub fn set_sessions_active(&self, live: u64) {
        self.live_sessions
            .store(live, std::sync::atomic::Ordering::Relaxed);
        self.sessions_active.record(live as i64, &[]);
    }

    pub fn active_sessions(&self) -> u64 {
        self.live_sessions
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The number of turns parked on a checkpoint right now (§22.1).
    pub fn checkpoint_hit(&self) {
        self.checkpoint_waiters.add(1, &[]);
    }

    pub fn checkpoint_released(&self) {
        self.checkpoint_waiters.add(-1, &[]);
    }

    /// §18 / §11 (M7 A5): the update-flow counters the `update/*` handlers feed. Kept as
    /// four narrow methods so a call site cannot mislabel one instrument as another.
    pub fn record_update_check(&self) {
        self.update_checks.add(1, &[]);
    }

    pub fn record_update_apply(&self, duration_ms: u64) {
        self.update_apply_duration.record(duration_ms, &[]);
    }

    pub fn record_update_rollback(&self) {
        self.update_rollbacks.add(1, &[]);
    }

    pub fn record_update_manifest_invalid(&self) {
        self.update_manifest_invalid.add(1, &[]);
    }

    /// Fold one appended event into the counters (§18 event throughput).
    ///
    /// Idempotency is the caller's problem: this counts *appends*, so calling it
    /// twice for the same `event_id` double-counts.
    pub fn record_event(&self, ev: &SessionEvent) {
        let kind = event_kind(ev);
        self.events_appended
            .add(1, &[KeyValue::new("kind", kind.clone())]);
        match &ev.payload {
            EventPayload::ToolResult(r) => {
                // The per-tool breakdown is recorded at the invocation site with
                // [`Metrics::record_tool_call`], where the name is actually in hand;
                // an event only carries a `tool_call_id`, which would blow up
                // cardinality as a label.
                let kv = [KeyValue::new(
                    "status",
                    format!("{:?}", r.status).to_lowercase(),
                )];
                self.tool_latency.record(u64::from(r.duration_ms), &kv);
                self.tool_calls.add(1, &kv);
                if r.status == ToolResultStatus::Error {
                    self.tool_failures.add(1, &kv);
                }
            }
            EventPayload::CompactionApply(c) => {
                self.compactions.add(
                    1,
                    &[KeyValue::new(
                        "strategy",
                        format!("{:?}", c.strategy).to_lowercase(),
                    )],
                );
            }
            EventPayload::ApprovalDecision(d) => {
                self.approval_verdicts
                    .add(1, &[KeyValue::new("verdict", verdict_label(d.verdict))]);
            }
            EventPayload::CheckpointHit(h) => match h.transition {
                CheckpointTransition::Hit => self.checkpoint_hit(),
                CheckpointTransition::Released | CheckpointTransition::Cleared => {
                    self.checkpoint_released()
                }
            },
            _ => {}
        }
    }
}

/// §18: the loop hands its token accounting over through the core-side trait, so
/// `harness-core` never names this crate. A host injects `Metrics` exactly as it
/// injects the estimator (`AgentLoop::with_usage_sink`).
impl harness_core::observability::UsageSink for Metrics {
    fn record_turn_usage(&self, input_tokens: u64, output_tokens: u64, budget_remaining: i64) {
        self.record_tokens(input_tokens, output_tokens, budget_remaining);
    }
}

fn verdict_label(v: ApprovalVerdict) -> &'static str {
    match v {
        ApprovalVerdict::Allow => "allow",
        ApprovalVerdict::Deny => "deny",
        ApprovalVerdict::Timeout => "timeout",
    }
}

/// The `kind@version` string of an event, same spelling as §17.3's table.
fn event_kind(ev: &SessionEvent) -> String {
    serde_json::to_value(&ev.payload)
        .ok()
        .and_then(|j| j.get("kind").and_then(|k| k.as_str()).map(str::to_string))
        .unwrap_or_else(|| "unknown".into())
}
