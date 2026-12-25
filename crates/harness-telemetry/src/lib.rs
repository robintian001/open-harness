//! §18 observability: the OTel trace/metric pipeline.
//!
//! Dependency direction is deliberate: this crate sits *on top of* `harness-core`
//! and is consumed by the hosts (`harness-server`, `harness-mcp`, `harness-cli`).
//! Nothing below it knows OpenTelemetry exists — the span tree (§18 `turn → step →
//! tool`) is written with plain `tracing` macros inside `harness-core`, and
//! `tracing-opentelemetry` translates those spans into OTel spans here. A host that
//! installs no pipeline therefore pays nothing.
//!
//! Three layers, matching §18:
//! - **trace** — [`traces`]: the pipeline plus the span vocabulary (names,
//!   attribute keys) the loop and the hosts agree on.
//! - **metrics** — [`metrics`]: every instrument name in one file, so a metric
//!   is never invented twice at a call site.
//! - **audit** — *not here*: the append-only, tamper-evident audit channel is a
//!   durable store and lives in `harness-persist` (§18, §16 scope isolation).

pub mod metrics;
pub mod traces;

use std::sync::Arc;

use harness_core::config::HarnessConfig;
use harness_core::error::{CoreError, Result};
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData};
use tracing::Subscriber;
use tracing_subscriber::fmt::writer::BoxMakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::{EnvFilter, Layer, Registry};

/// Instrumentation scope name for the OTLP pipeline (§18).
pub const OTEL_SCOPE: &str = "harness";

/// Does a collected data point carry every requested attribute? An empty request
/// matches every point, which is what a name-only assertion wants.
fn matches_attrs<'a, I>(attrs: I, want: &[(&str, &str)]) -> bool
where
    I: Iterator<Item = &'a opentelemetry::KeyValue>,
{
    // The SDK hands back an opaque non-Clone iterator and a point has a handful of
    // attributes, so materialising it is cheaper than reasoning about the borrow.
    let attrs: Vec<&'a opentelemetry::KeyValue> = attrs.collect();
    want.iter().all(|(k, v)| {
        attrs
            .iter()
            .any(|kv| kv.key.as_str() == *k && kv.value.as_str() == *v)
    })
}

/// An assembled pipeline: the subscriber to install plus the providers that own
/// whatever exporters it selected.
///
/// Binaries call [`Self::install`]; a test uses [`tracing::subscriber::with_default`]
/// with [`Self::subscriber`] because a process can only ever hold one *global*
/// subscriber, and the in-memory constructors need to stay per-test.
pub struct TelemetryPipeline {
    subscriber: Arc<dyn Subscriber + Send + Sync>,
    tracer: Option<SdkTracerProvider>,
    meter: SdkMeterProvider,
    /// Read side of an in-memory metric pipeline ([`TelemetryPipeline::in_memory`]).
    metric_exporter: Option<InMemoryMetricExporter>,
    /// Read side of an in-memory span pipeline.
    span_exporter: Option<InMemorySpanExporter>,
}

impl TelemetryPipeline {
    /// Build from `[telemetry]` (§29).
    ///
    /// `enabled = false` yields the structured-log subscriber only and builds no
    /// OTel objects at all — the default exporter really is `none`, so nothing
    /// leaves the process unless `otlp_endpoint` is set.
    pub fn from_config(cfg: &HarnessConfig) -> Result<Self> {
        Self::from_config_to(cfg, LogTarget::Stdout)
    }

    /// As [`Self::from_config`], but choosing where the log layer writes.
    ///
    /// The CLI reaches for [`init_from_config_to_stderr`] because its stdout *is*
    /// its `--json` event stream; a warning printed there corrupts the output
    /// rather than merely cluttering it.
    pub fn from_config_to(cfg: &HarnessConfig, target: LogTarget) -> Result<Self> {
        let t = &cfg.telemetry;
        let base = base_subscriber(&t.filter, target);

        let endpoint = t
            .otlp_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(otlp_endpoint)
            .transpose()?;

        let mut tracer: Option<SdkTracerProvider> = None;
        // Metrics are always aggregated in-process; they only *leave* when an
        // endpoint exists (§18: the default exporter is `none`).
        let mut meter = SdkMeterProvider::builder().build();
        let subscriber: Arc<dyn Subscriber + Send + Sync> = if !t.enabled {
            Arc::new(base)
        } else {
            let Some(url) = endpoint.as_deref() else {
                return Ok(Self {
                    subscriber: Arc::new(base),
                    tracer: None,
                    meter,
                    metric_exporter: None,
                    span_exporter: None,
                });
            };
            let exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_http()
                .with_endpoint(trace_url(url))
                .with_protocol(Protocol::HttpBinary)
                .build()
                .map_err(|e| CoreError::Config(format!("otlp span exporter: {e}")))?;
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(exporter)
                .with_sampler(sampler(t.sample_ratio))
                .with_resource(resource())
                .build();
            let otel: Box<dyn Layer<BaseSub> + Send + Sync> =
                Box::new(tracing_opentelemetry::layer().with_tracer(provider.tracer(OTEL_SCOPE)));
            let layered = base.with(otel);
            tracer = Some(provider);

            let metric_exporter = opentelemetry_otlp::MetricExporter::builder()
                .with_http()
                .with_endpoint(metrics_url(url))
                .with_protocol(Protocol::HttpBinary)
                .build()
                .map_err(|e| CoreError::Config(format!("otlp metric exporter: {e}")))?;
            meter = SdkMeterProvider::builder()
                .with_resource(resource())
                .with_reader(periodic_reader(
                    metric_exporter,
                    std::time::Duration::from_secs(t.metric_flush_secs),
                ))
                .build();
            Arc::new(layered)
        };

        Ok(Self {
            subscriber,
            tracer,
            meter,
            metric_exporter: None,
            span_exporter: None,
        })
    }

    /// Keep every span and metric in memory so a test can assert on the
    /// `turn → step → tool` tree and the metric totals (§18 acceptance).
    pub fn in_memory(cfg: &HarnessConfig) -> Self {
        let span_exporter = InMemorySpanExporter::default();
        let tracer = SdkTracerProvider::builder()
            .with_simple_exporter(span_exporter.clone())
            .with_sampler(sampler(cfg.telemetry.sample_ratio))
            .with_resource(resource())
            .build();
        let metric_exporter = InMemoryMetricExporter::default();
        let meter = SdkMeterProvider::builder()
            .with_resource(resource())
            .with_periodic_exporter(metric_exporter.clone())
            .build();
        let base = base_subscriber(&cfg.telemetry.filter, LogTarget::Stdout);
        let otel: Box<dyn Layer<BaseSub> + Send + Sync> =
            Box::new(tracing_opentelemetry::layer().with_tracer(tracer.tracer(OTEL_SCOPE)));
        let subscriber: Arc<dyn Subscriber + Send + Sync> = Arc::new(base.with(otel));
        Self {
            subscriber,
            tracer: Some(tracer),
            meter,
            metric_exporter: Some(metric_exporter),
            span_exporter: Some(span_exporter),
        }
    }

    pub fn subscriber(&self) -> Arc<dyn Subscriber + Send + Sync> {
        self.subscriber.clone()
    }

    /// Install as the process-wide subscriber and the global providers.
    ///
    /// Only this path touches `opentelemetry::global`, so a pipeline built for a
    /// test never quietly redirects somebody else's instruments.
    pub fn install(self) -> Result<TelemetryGuard> {
        self.install_global()?;
        Ok(TelemetryGuard {
            tracer: self.tracer.clone(),
            meter: Some(self.meter.clone()),
        })
    }

    /// Install without consuming the pipeline, for the one case that needs to read
    /// the exporters *after* the work is done: an integration test holding an
    /// in-memory pipeline in a `OnceLock` while a server run fills it.
    ///
    /// A process can hold exactly one global subscriber, so the second call fails
    /// rather than silently leaving the first pipeline in charge.
    pub fn install_global(&self) -> Result<()> {
        if let Some(tracer) = &self.tracer {
            opentelemetry::global::set_tracer_provider(tracer.clone());
        }
        opentelemetry::global::set_meter_provider(self.meter.clone());
        tracing::subscriber::set_global_default(self.subscriber.clone())
            .map_err(|e| CoreError::Config(format!("telemetry subscriber: {e}")))
    }

    /// Finished spans held by an in-memory pipeline.
    pub fn exported_spans(&self) -> Vec<SpanData> {
        self.span_exporter
            .as_ref()
            .and_then(|e| e.get_finished_spans().ok())
            .unwrap_or_default()
    }

    /// Collected metric batches held by an in-memory pipeline.
    pub fn exported_metrics(&self) -> Vec<ResourceMetrics> {
        let Some(exporter) = &self.metric_exporter else {
            return Vec::new();
        };
        // The periodic reader is what aggregates; force it before reading.
        let _ = self.meter.force_flush();
        exporter.get_finished_metrics().unwrap_or_default()
    }

    pub fn meter_provider(&self) -> SdkMeterProvider {
        self.meter.clone()
    }

    /// Total of one collected sum instrument (`counter` or `up_down_counter`), over
    /// the data points whose attributes contain all of `want`. `None` means the
    /// instrument never recorded, which is a different answer from zero — and the
    /// answer a §18 acceptance test usually wants.
    ///
    /// Gauges are read through [`Self::gauge_metric`], histograms through
    /// [`Self::histogram_samples`].
    pub fn sum_metric(&self, name: &str, want: &[(&str, &str)]) -> Option<i64> {
        let mut total: Option<i64> = None;
        for metric in self
            .exported_metrics()
            .iter()
            .flat_map(|b| b.scope_metrics())
            .flat_map(|s| s.metrics())
        {
            if metric.name() != name {
                continue;
            }
            let part = match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                    .data_points()
                    .filter(|p| matches_attrs(p.attributes(), want))
                    .map(|p| p.value() as i64)
                    .sum::<i64>(),
                AggregatedMetrics::I64(MetricData::Sum(sum)) => sum
                    .data_points()
                    .filter(|p| matches_attrs(p.attributes(), want))
                    .map(|p| p.value())
                    .sum::<i64>(),
                _ => continue,
            };
            total = Some(total.unwrap_or(0) + part);
        }
        total
    }

    /// How many samples a collected histogram holds, over the points whose
    /// attributes contain all of `want` (§18's two latency instruments). `None`
    /// means the instrument was never recorded to.
    pub fn histogram_samples(&self, name: &str, want: &[(&str, &str)]) -> Option<u64> {
        let mut total: Option<u64> = None;
        for metric in self
            .exported_metrics()
            .iter()
            .flat_map(|b| b.scope_metrics())
            .flat_map(|s| s.metrics())
        {
            if metric.name() != name {
                continue;
            }
            let part = match metric.data() {
                AggregatedMetrics::U64(MetricData::Histogram(h)) => h
                    .data_points()
                    .filter(|p| matches_attrs(p.attributes(), want))
                    .map(|p| p.count())
                    .sum::<u64>(),
                AggregatedMetrics::I64(MetricData::Histogram(h)) => h
                    .data_points()
                    .filter(|p| matches_attrs(p.attributes(), want))
                    .map(|p| p.count())
                    .sum::<u64>(),
                _ => continue,
            };
            total = Some(total.unwrap_or(0) + part);
        }
        total
    }

    /// The reading a collected gauge last held, over the points whose attributes
    /// contain all of `want` (§18's `harness.sessions.active` and
    /// `harness.token.budget_remaining`). A gauge is not additive, so this reports the
    /// last batch's value rather than a sum; `None` means nothing was ever observed.
    pub fn gauge_metric(&self, name: &str, want: &[(&str, &str)]) -> Option<i64> {
        let mut last = None;
        for metric in self
            .exported_metrics()
            .iter()
            .flat_map(|b| b.scope_metrics())
            .flat_map(|s| s.metrics())
        {
            if metric.name() != name {
                continue;
            }
            let AggregatedMetrics::I64(MetricData::Gauge(g)) = metric.data() else {
                continue;
            };
            for point in g
                .data_points()
                .filter(|p| matches_attrs(p.attributes(), want))
            {
                last = Some(point.value());
            }
        }
        last
    }

    /// Instruments bound to *this* pipeline rather than the process-wide provider,
    /// which is what lets two tests record independently in one process.
    pub fn metrics(&self) -> metrics::Metrics {
        metrics::Metrics::from_meter(self.meter.meter(metrics::METER_NAME))
    }

    pub fn tracer_provider(&self) -> Option<SdkTracerProvider> {
        self.tracer.clone()
    }

    /// Whether this pipeline actually moves data somewhere (`otlp_endpoint` set, or
    /// an in-memory collector in a test). A pipeline built with `enabled = true` but
    /// no endpoint holds no exporter, so a host that wants its counters to land
    /// *somewhere* has to fall back to the process-wide provider instead (§29).
    pub fn is_exporting(&self) -> bool {
        self.tracer.is_some()
    }
}

/// Flush-and-shutdown handle for an installed pipeline.
///
/// Dropping it flushes best effort, so a panic path cannot silently swallow the
/// last spans of a turn.
#[derive(Clone)]
pub struct TelemetryGuard {
    tracer: Option<SdkTracerProvider>,
    meter: Option<SdkMeterProvider>,
}

impl TelemetryGuard {
    /// Nothing was installed (`[telemetry].enabled = false`).
    pub fn disabled() -> Self {
        Self {
            tracer: None,
            meter: None,
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.tracer.is_some() || self.meter.is_some()
    }

    /// Push whatever is buffered at the exporters.
    pub fn flush(&self) -> Result<()> {
        if let Some(tracer) = &self.tracer {
            tracer
                .force_flush()
                .map_err(|e| CoreError::Config(format!("trace flush: {e}")))?;
        }
        if let Some(meter) = &self.meter {
            meter
                .force_flush()
                .map_err(|e| CoreError::Config(format!("metric flush: {e}")))?;
        }
        Ok(())
    }

    /// Flush and release the providers (call it on orderly shutdown).
    pub fn shutdown(self) -> Result<()> {
        self.flush()?;
        if let Some(tracer) = &self.tracer {
            let _ = tracer.shutdown();
        }
        if let Some(meter) = &self.meter {
            let _ = meter.shutdown();
        }
        Ok(())
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

fn env_filter(spec: &str) -> EnvFilter {
    // `RUST_LOG` still wins over `[telemetry].filter`, which is how every harness
    // binary behaved before §18 existed; an unusable spec degrades to `info`
    // rather than taking the process down.
    let from_env = std::env::var("RUST_LOG")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    let (spec, source) = match from_env {
        Some(v) => (v, "RUST_LOG"),
        None => (spec.to_string(), "[telemetry].filter"),
    };
    EnvFilter::try_new(&spec).unwrap_or_else(|_| {
        tracing::warn!(
            filter = spec,
            from = source,
            "invalid telemetry filter; using info"
        );
        EnvFilter::new("info")
    })
}

/// The log layer, boxed so that choosing a destination stays a runtime decision:
/// `Layer<S>` is generic over the writer, and naming that type from the outside is
/// both noisy and pointless once the OTel layer is boxed anyway.
fn fmt_layer(target: LogTarget) -> FmtBox {
    let writer = match target {
        LogTarget::Stdout => BoxMakeWriter::new(std::io::stdout),
        LogTarget::Stderr => BoxMakeWriter::new(std::io::stderr),
    };
    Box::new(
        tracing_subscriber::fmt::layer()
            .with_target(true)
            .with_ansi(false)
            .with_writer(writer),
    )
}

/// Where the structured log layer writes. A daemon wants stdout (its supervisor
/// collects it); a CLI whose stdout is machine-readable data wants stderr (§18).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogTarget {
    #[default]
    Stdout,
    Stderr,
}

/// `Registry` with the env filter layered on.
type Filtered = tracing_subscriber::layer::Layered<EnvFilter, Registry>;
/// The boxed log layer, erased over its writer.
type FmtBox = Box<dyn Layer<Filtered> + Send + Sync>;
/// The log-only subscriber shape: env filter + structured fmt layer on a registry.
/// Named because the OTel layer gets boxed against exactly this type.
type BaseSub = tracing_subscriber::layer::Layered<FmtBox, Filtered>;

fn base_subscriber(filter: &str, target: LogTarget) -> BaseSub {
    Registry::default()
        .with(env_filter(filter))
        .with(fmt_layer(target))
}

/// The metric reader cadence from `[telemetry].metric_flush_secs` (§29): an
/// operator who sets it expects exports on that interval, not the SDK default.
fn periodic_reader(
    exporter: opentelemetry_otlp::MetricExporter,
    interval: std::time::Duration,
) -> opentelemetry_sdk::metrics::PeriodicReader<opentelemetry_otlp::MetricExporter> {
    opentelemetry_sdk::metrics::PeriodicReader::builder(exporter)
        .with_interval(interval)
        .build()
}

/// Parent-follows-child sampling, so a `step` never appears without its `turn`
/// and a ratio never breaks the tree in half (§18).
fn sampler(ratio: f64) -> Box<dyn opentelemetry_sdk::trace::ShouldSample> {
    let ratio = ratio.clamp(0.0, 1.0);
    let root = if ratio >= 1.0 {
        Sampler::AlwaysOn
    } else if ratio <= 0.0 {
        Sampler::AlwaysOff
    } else {
        Sampler::TraceIdRatioBased(ratio)
    };
    Box::new(Sampler::ParentBased(Box::new(root)))
}

fn resource() -> opentelemetry_sdk::Resource {
    opentelemetry_sdk::Resource::builder()
        .with_service_name(OTEL_SCOPE)
        .build()
}

/// `[telemetry].otlp_endpoint` is operator input: accept a bare `host:port` as
/// cleartext localhost and pass a full URL through untouched.
fn otlp_endpoint(raw: &str) -> Result<String> {
    let raw = raw.trim();
    if raw.starts_with("http://") || raw.starts_with("https://") {
        return Ok(raw.trim_end_matches('/').to_string());
    }
    if raw.contains('/') {
        return Err(CoreError::Config(format!(
            "[telemetry].otlp_endpoint {raw:?} needs a scheme (http:// or https://)"
        )));
    }
    Ok(format!("http://{raw}"))
}

/// Signal paths follow the OTLP HTTP convention (`…/v1/traces`, `…/v1/metrics`);
/// a URL that already carries a path is left alone.
fn trace_url(base: &str) -> String {
    signal_url(base, "/v1/traces")
}

fn metrics_url(base: &str) -> String {
    signal_url(base, "/v1/metrics")
}

fn signal_url(base: &str, suffix: &str) -> String {
    match url::Url::parse(base) {
        Ok(u) if u.path() != "/" && !u.path().is_empty() => base.to_string(),
        _ => format!("{base}{suffix}"),
    }
}

/// Initialise tracing and, when `[telemetry].enabled`, the OTel pipeline.
///
/// This is the single entry point a host needs: with the defaults it installs the
/// structured-log subscriber and nothing else, so a stock harness binary makes no
/// outbound connection and opens no extra port (§18, §29).
pub fn init_from_config(cfg: &HarnessConfig) -> Result<TelemetryGuard> {
    TelemetryPipeline::from_config(cfg)?.install()
}

/// As [`init_from_config`], logging to stderr — what a CLI whose stdout carries
/// data wants (§18).
pub fn init_from_config_to_stderr(cfg: &HarnessConfig) -> Result<TelemetryGuard> {
    TelemetryPipeline::from_config_to(cfg, LogTarget::Stderr)?.install()
}

pub use traces::{
    request_span, turn_attributes, ATTR_INTENT_VERSION, ATTR_MODEL, ATTR_SCOPE, ATTR_SESSION_ID,
    ATTR_STEP_ID, ATTR_TASK_ID, ATTR_TOOL_NAME, ATTR_TURN_ID, SPAN_APPROVAL, SPAN_COMPACTION,
    SPAN_LLM_REQUEST, SPAN_STEP, SPAN_SUBAGENT_SPAWN, SPAN_TOOL, SPAN_TURN,
};
