//! §18 acceptance for the pipeline itself: the span tree keeps its parent links,
//! the metric names aggregate where they should, and sampling/exporting obey
//! `[telemetry]` rather than the operator's hopes.
//!
//! Everything here runs against [`TelemetryPipeline::in_memory`], so no socket is
//! opened and no global subscriber is touched — the exporter *is* the assertion.
//! The same tree produced by the real agent loop is asserted end-to-end in
//! `harness-server/tests/e2e.rs`, where a turn is driven over the wire.

use harness_core::config::HarnessConfig;
use harness_core::error::ErrorInfo;
use harness_core::event::payload::{
    ApprovalVerdict, CheckpointHitPayload, CheckpointTransition, CompactionApplyPayload,
    CompactionStrategy, Content, ToolResultPayload, ToolResultStatus,
};
use harness_core::event::{EventBuilder, EventPayload, SessionEvent};
use harness_core::ids::{
    ActorId, CheckpointId, CompactionId, ContentRef, EventId, SessionId, ToolCallId,
};
use harness_core::observability::UsageSink;
use harness_telemetry::metrics::{
    APPROVAL_DURATION_MS, APPROVAL_VERDICT_TOTAL, CHECKPOINT_WAITING, COMPACTION_TOTAL,
    EVENTS_APPEND_TOTAL, SESSIONS_ACTIVE, TOKEN_BUDGET_REMAINING, TOKEN_INPUT, TOKEN_OUTPUT,
    TOOL_CALL_TOTAL, TOOL_FAILURE_TOTAL, TOOL_LATENCY_MS, UPDATE_APPLY_DURATION_MS,
    UPDATE_CHECK_TOTAL, UPDATE_MANIFEST_INVALID, UPDATE_ROLLBACK_TOTAL,
};
use harness_telemetry::{
    request_span, turn_attributes, TelemetryPipeline, ATTR_INTENT_VERSION, ATTR_SCOPE,
    ATTR_SESSION_ID, ATTR_STEP_ID, ATTR_TASK_ID, ATTR_TOOL_NAME, ATTR_TURN_ID, SPAN_STEP,
    SPAN_TOOL, SPAN_TURN,
};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, ResourceMetrics};
use opentelemetry_sdk::trace::SpanData;

fn pipeline_at(sample_ratio: f64) -> TelemetryPipeline {
    let mut cfg = HarnessConfig::default();
    cfg.telemetry.enabled = true;
    cfg.telemetry.sample_ratio = sample_ratio;
    cfg.telemetry.filter = "info".into();
    TelemetryPipeline::in_memory(&cfg)
}

/// Open the §18 tree — `rpc` → `turn` → `step` → `tool` — with the attribute keys
/// the vocabulary declares, and hand the finished spans back.
fn capture_turn_tree(pipeline: &TelemetryPipeline) -> Vec<SpanData> {
    let subscriber = pipeline.subscriber();
    let session_id = SessionId::new().to_string();
    let turn_id = "turn-1".to_string();
    let attrs = turn_attributes(
        &session_id,
        "local/default",
        &turn_id,
        Some("task-9"),
        Some(3),
    );
    // The helper is the single spelling of the §18 attribute set; the tree below
    // must use exactly those keys, or a dashboard would silently miss a dimension.
    let keys: Vec<&str> = attrs.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(
        keys,
        vec![
            ATTR_SESSION_ID,
            ATTR_SCOPE,
            ATTR_TURN_ID,
            ATTR_TASK_ID,
            ATTR_INTENT_VERSION
        ]
    );

    tracing::subscriber::with_default(subscriber, || {
        let rpc = request_span("session/send", Some(&session_id), "local/default");
        let _rpc = rpc.enter();
        let turn = tracing::info_span!(
            "turn",
            session.id = %session_id,
            scope = "local/default",
            turn.id = %turn_id,
            task.id = "task-9",
            intent.version = 3i64,
        );
        let _turn = turn.enter();
        let step = tracing::info_span!(
            "step",
            session.id = %session_id,
            turn.id = %turn_id,
            step.id = 1i64,
        );
        let _step = step.enter();
        let tool = tracing::info_span!(
            "tool",
            session.id = %session_id,
            turn.id = %turn_id,
            step.id = 1i64,
            tool.name = "fs.read",
        );
        let _tool = tool.enter();
    });
    pipeline.exported_spans()
}

fn attr(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        // `Value`'s Display is the plain attribute text for every kind, so an
        // integer field reads back as "3" rather than `AnyValue(3)`.
        .map(|kv| kv.value.to_string())
}

fn find<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|s| s.name.as_ref() == name)
        .unwrap_or_else(|| panic!("no {name:?} span in {:?}", names(spans)))
}

fn names(spans: &[SpanData]) -> Vec<String> {
    spans.iter().map(|s| s.name.to_string()).collect()
}

/// §18: the tree has to be a tree. A flat list of spans tells an operator nothing
/// about which step a slow tool call belonged to.
#[test]
fn the_turn_tree_keeps_its_parent_links() {
    let pipeline = pipeline_at(1.0);
    let spans = capture_turn_tree(&pipeline);
    let rpc = find(&spans, "rpc");
    let turn = find(&spans, SPAN_TURN);
    let step = find(&spans, SPAN_STEP);
    let tool = find(&spans, SPAN_TOOL);

    assert_eq!(turn.parent_span_id, rpc.span_context.span_id());
    assert_eq!(step.parent_span_id, turn.span_context.span_id());
    assert_eq!(tool.parent_span_id, step.span_context.span_id());
    // One trace id throughout, so a collector can rebuild the tree from any node.
    let trace = turn.span_context.trace_id();
    assert_eq!(step.span_context.trace_id(), trace);
    assert_eq!(tool.span_context.trace_id(), trace);
}

/// §18 names the attributes of the tree. A missing `scope` merges two tenants into
/// one dashboard row; a missing `step.id` orphans a tool call.
#[test]
fn the_tree_carries_the_agreed_attributes() {
    let pipeline = pipeline_at(1.0);
    let spans = capture_turn_tree(&pipeline);
    let turn = find(&spans, SPAN_TURN);
    for key in [
        ATTR_SESSION_ID,
        ATTR_SCOPE,
        ATTR_TURN_ID,
        ATTR_TASK_ID,
        ATTR_INTENT_VERSION,
    ] {
        assert!(
            attr(turn, key).is_some(),
            "turn span lacks {key}: {:?}",
            turn.attributes
                .iter()
                .map(|kv| kv.key.as_str())
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(attr(turn, ATTR_SCOPE).as_deref(), Some("local/default"));
    assert_eq!(attr(turn, ATTR_INTENT_VERSION).as_deref(), Some("3"));
    let tool = find(&spans, SPAN_TOOL);
    assert_eq!(attr(tool, ATTR_TOOL_NAME).as_deref(), Some("fs.read"));
    assert_eq!(attr(tool, ATTR_STEP_ID).as_deref(), Some("1"));
    assert_eq!(attr(tool, ATTR_TURN_ID).as_deref(), Some("turn-1"));
}

/// `sample_ratio = 0` must drop whole traces, not individual spans: a `step`
/// without its `turn` is worse than no trace at all (§18).
#[test]
fn sampling_drops_the_whole_tree_rather_than_a_branch() {
    let pipeline = pipeline_at(0.0);
    assert!(
        capture_turn_tree(&pipeline).is_empty(),
        "a zero ratio left spans behind"
    );
}

/// §18: with `[telemetry].enabled = false` the pipeline is a log subscriber only —
/// no tracer provider exists, so nothing can be exported anywhere.
#[test]
fn disabled_telemetry_builds_no_exporter() {
    let cfg = HarnessConfig::default();
    assert!(!cfg.telemetry.enabled, "the default must stay off");
    let pipeline = TelemetryPipeline::from_config(&cfg).unwrap();
    assert!(pipeline.tracer_provider().is_none());
    assert!(pipeline.exported_spans().is_empty());
}

/// An operator writes either `127.0.0.1:4318` or a full URL; a half-written URL
/// with a path but no scheme is refused rather than silently dialled wrong.
#[test]
fn otlp_endpoint_forms_are_normalised_or_refused() {
    let mut cfg = HarnessConfig::default();
    cfg.telemetry.enabled = true;
    cfg.telemetry.otlp_endpoint = Some("127.0.0.1:4318".into());
    let pipeline = TelemetryPipeline::from_config(&cfg).expect("bare host:port should build");
    assert!(pipeline.tracer_provider().is_some());

    cfg.telemetry.otlp_endpoint = Some("127.0.0.1:4318/v1/traces".into());
    let err = match TelemetryPipeline::from_config(&cfg) {
        Ok(_) => panic!("a scheme-less URL with a path must not be dialled silently"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("needs a scheme"), "unexpected error: {err}");
}

fn metric<'a>(batches: &'a [ResourceMetrics], name: &str) -> Option<&'a Metric> {
    batches
        .iter()
        .flat_map(|b| b.scope_metrics())
        .flat_map(|s| s.metrics())
        .find(|m| m.name() == name)
}

/// §18 metrics: the counters an operator greps for in an incident, asserted on the
/// in-memory aggregate rather than on a log line.
#[test]
fn metrics_aggregate_under_the_agreed_names() {
    let pipeline = pipeline_at(1.0);
    let m = pipeline.metrics();

    m.set_sessions_active(2);
    m.set_sessions_active(1);
    m.record_approval(ApprovalVerdict::Allow, 250, "require_confirm");
    m.record_tool_call("fs.read", 12, false);
    m.record_tool_call("bash", 40, true);
    let ev = tool_result_event(ToolResultStatus::Error);
    m.record_event(&ev);
    m.record_event(&ev);

    let batches = pipeline.exported_metrics();
    assert!(!batches.is_empty(), "no metric batch was collected");

    let active = metric(&batches, SESSIONS_ACTIVE).expect("sessions.active");
    let AggregatedMetrics::I64(data) = active.data() else {
        panic!("sessions.active should aggregate as i64");
    };
    let opentelemetry_sdk::metrics::data::MetricData::Gauge(g) = data else {
        panic!("sessions.active is a gauge");
    };
    // Two absolute readings, one attribute set: the gauge holds the last one rather
    // than an accumulation, which is the whole reason it is not a counter.
    let readings: Vec<i64> = g.data_points().map(|p| p.value()).collect();
    assert_eq!(
        readings,
        vec![1],
        "sessions.active must report the latest reading"
    );

    let latency = metric(&batches, TOOL_LATENCY_MS).expect("tool.latency_ms");
    let AggregatedMetrics::U64(data) = latency.data() else {
        panic!("tool.latency_ms should aggregate as u64");
    };
    let opentelemetry_sdk::metrics::data::MetricData::Histogram(h) = data else {
        panic!("tool.latency_ms is a histogram");
    };
    // two host-side calls plus one per recorded tool/result event.
    let samples: u64 = h.data_points().map(|p| p.count()).sum();
    assert_eq!(samples, 4, "tool latency sample count");

    let failures = metric(&batches, TOOL_FAILURE_TOTAL).expect("tool.failure_total");
    assert_eq!(counter_total(failures, &[("tool", "bash")]), 1);
    assert_eq!(counter_total(failures, &[("tool", "fs.read")]), 0);

    let appended = metric(&batches, EVENTS_APPEND_TOTAL).expect("events.append_total");
    assert_eq!(
        counter_total(appended, &[("kind", "tool/result@1")]),
        2,
        "every append counts exactly once"
    );

    // The gate's own two numbers (§18): how long it waited and what it decided.
    let waited = metric(&batches, APPROVAL_DURATION_MS).expect("approval.duration_ms");
    let AggregatedMetrics::U64(data) = waited.data() else {
        panic!("approval.duration_ms should aggregate as u64");
    };
    let opentelemetry_sdk::metrics::data::MetricData::Histogram(h) = data else {
        panic!("approval.duration_ms is a histogram");
    };
    assert_eq!(h.data_points().map(|p| p.count()).sum::<u64>(), 1);
    let verdicts = metric(&batches, APPROVAL_VERDICT_TOTAL).expect("approval.verdict_total");
    assert_eq!(counter_total(verdicts, &[("verdict", "allow")]), 1);
}

/// §18: the token instruments are the ones `harness-core` has to hand over, so the
/// trait object is the production path and is tested as one — a host that injects
/// `Metrics` into the loop gets `harness.token.*` numbers, and an idle budget of
/// zero is not reported as if it were data.
#[test]
fn the_loop_reports_its_token_accounting_through_the_sink() {
    let pipeline = pipeline_at(1.0);
    let sink: std::sync::Arc<dyn UsageSink> = std::sync::Arc::new(pipeline.metrics());
    sink.record_turn_usage(30, 7, 1_024);
    sink.record_turn_usage(0, 0, 0);

    let batches = pipeline.exported_metrics();
    assert_eq!(
        counter_total(metric(&batches, TOKEN_INPUT).expect("token.input"), &[]),
        30
    );
    assert_eq!(
        counter_total(metric(&batches, TOKEN_OUTPUT).expect("token.output"), &[]),
        7
    );
    let remaining = metric(&batches, TOKEN_BUDGET_REMAINING).expect("token.budget_remaining");
    let AggregatedMetrics::I64(data) = remaining.data() else {
        panic!("token.budget_remaining should aggregate as i64");
    };
    let opentelemetry_sdk::metrics::data::MetricData::Gauge(g) = data else {
        panic!("token.budget_remaining is a gauge");
    };
    let readings: Vec<i64> = g.data_points().map(|p| p.value()).collect();
    assert_eq!(
        readings,
        vec![1_024],
        "an idle zero reading must not overwrite the budget"
    );
}

/// Sum a u64 instrument's data points whose attributes contain all of `want`.
fn counter_total(metric: &Metric, want: &[(&str, &str)]) -> u64 {
    let AggregatedMetrics::U64(data) = metric.data() else {
        panic!("{} is not a u64 instrument", metric.name());
    };
    let opentelemetry_sdk::metrics::data::MetricData::Sum(sum) = data else {
        panic!("{} is not a sum", metric.name());
    };
    sum.data_points()
        .filter(|p| {
            want.iter().all(|(k, v)| {
                p.attributes()
                    .any(|kv| kv.key.as_str() == *k && kv.value.as_str() == *v)
            })
        })
        .map(|p| p.value())
        .sum()
}

/// §36.1: an instrument that nothing records is a dead channel, so the names the
/// test above leaves out are asserted here on the *production* path — the event
/// fold a host performs per append, plus the host-side tool wrapper. A compaction,
/// a checkpoint parked and released, and an invocation each move their own number.
#[test]
fn the_remaining_instruments_move_when_their_event_lands() {
    let pipeline = pipeline_at(1.0);
    let m = pipeline.metrics();

    m.record_event(&compaction_event());
    m.record_event(&checkpoint_event(CheckpointTransition::Hit));
    m.record_event(&checkpoint_event(CheckpointTransition::Hit));
    m.record_event(&checkpoint_event(CheckpointTransition::Released));
    m.record_tool_call("fs.write", 5, false);

    let batches = pipeline.exported_metrics();

    let compactions = metric(&batches, COMPACTION_TOTAL).expect("compaction_total");
    assert_eq!(
        counter_total(compactions, &[("strategy", "basic")]),
        1,
        "compaction/apply@1 must reach harness.compaction_total"
    );

    // call_total exists so failure_total has a denominator, and both ways an
    // invocation is reported count into it.
    let calls = metric(&batches, TOOL_CALL_TOTAL).expect("tool.call_total");
    assert_eq!(counter_total(calls, &[("tool", "fs.write")]), 1);

    // Two turns parked, one let go: the gauge-like counter must follow both
    // directions, or an operator watching it would see waiters pile up forever.
    let waiters = metric(&batches, CHECKPOINT_WAITING).expect("checkpoint.waiting");
    assert_eq!(delta_total(waiters), 1, "hit parks, release unparks");
}

/// §18 / §11 (M7 A5): the four self-update instruments are host-recorded directly by the
/// `update/*` handlers, so they are asserted here on that production path — none may be a
/// dead channel. `apply` is a histogram (a duration), the other three are counters.
#[test]
fn the_update_instruments_move_when_the_flow_runs() {
    let pipeline = pipeline_at(1.0);
    let m = pipeline.metrics();

    m.record_update_check();
    m.record_update_check();
    m.record_update_apply(12);
    m.record_update_rollback();
    m.record_update_manifest_invalid();

    let batches = pipeline.exported_metrics();

    assert_eq!(
        counter_total(
            metric(&batches, UPDATE_CHECK_TOTAL).expect("update.check.count"),
            &[]
        ),
        2,
        "each check counts once"
    );
    assert_eq!(
        counter_total(
            metric(&batches, UPDATE_ROLLBACK_TOTAL).expect("update.rollback.count"),
            &[]
        ),
        1
    );
    assert_eq!(
        counter_total(
            metric(&batches, UPDATE_MANIFEST_INVALID).expect("update.manifest.invalid"),
            &[]
        ),
        1
    );

    let apply = metric(&batches, UPDATE_APPLY_DURATION_MS).expect("update.apply.duration_ms");
    let AggregatedMetrics::U64(data) = apply.data() else {
        panic!("update.apply.duration_ms should aggregate as u64");
    };
    let opentelemetry_sdk::metrics::data::MetricData::Histogram(h) = data else {
        panic!("update.apply.duration_ms is a histogram");
    };
    assert_eq!(h.data_points().map(|p| p.count()).sum::<u64>(), 1);
}

/// Sum an i64 instrument's data points — the `UpDownCounter` case, where the value
/// only means something because both directions were recorded.
fn delta_total(metric: &Metric) -> i64 {
    let AggregatedMetrics::I64(data) = metric.data() else {
        panic!("{} is not an i64 instrument", metric.name());
    };
    let opentelemetry_sdk::metrics::data::MetricData::Sum(sum) = data else {
        panic!("{} is not a sum", metric.name());
    };
    sum.data_points().map(|p| p.value()).sum()
}

fn compaction_event() -> SessionEvent {
    EventBuilder::new(4, 1_700_000_000, SessionId::new()).build(EventPayload::CompactionApply(
        CompactionApplyPayload {
            compaction_id: CompactionId::new("cmp_0_1"),
            strategy: CompactionStrategy::Basic,
            range: (1, 2),
            summary_ref: ContentRef::new("cmp"),
            saved_tokens: 128,
        },
    ))
}

fn checkpoint_event(transition: CheckpointTransition) -> SessionEvent {
    EventBuilder::new(4, 1_700_000_000, SessionId::new()).build(EventPayload::CheckpointHit(
        CheckpointHitPayload {
            checkpoint_id: CheckpointId::new(),
            at_event_id: EventId::new(),
            transition,
            actor: ActorId::new(),
            next: None,
        },
    ))
}

fn tool_result_event(status: ToolResultStatus) -> SessionEvent {
    EventBuilder::new(4, 1_700_000_000, SessionId::new()).build(EventPayload::ToolResult(
        ToolResultPayload {
            tool_call_id: ToolCallId::new(),
            status,
            output: Content::text("boom"),
            truncated: false,
            duration_ms: 7,
            error: Some(ErrorInfo::new(1, "denied", false)),
        },
    ))
}
