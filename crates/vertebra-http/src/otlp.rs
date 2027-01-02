//! Pure-Rust OpenTelemetry OTLP gRPC tracing export (`--features otel-otlp`).
//!
//! Provides `OtlpConfig`, `OtlpGuard`, `build_otlp_layer`, and W3C `traceparent`
//! parent-context bridging reusable by `vertebra-server` and pure-Rust crates
//! such as `vertebra-wire` with zero `libpython` or `openssl` dependencies.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use opentelemetry::trace::TracerProvider as _;
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry_otlp::{SpanExporter, WithExportConfig, WithTonicConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{SdkTracer, SdkTracerProvider};
use tonic::metadata::{MetadataKey, MetadataMap, MetadataValue};
use tonic::transport::ClientTlsConfig;
use tracing_opentelemetry::{OpenTelemetryLayer, OpenTelemetrySpanExt};
use tracing_subscriber::registry::LookupSpan;
use vertebra_core::telemetry::W3cTraceContext;

const DEFAULT_SERVICE_NAME: &str = "vertebra-http";
const DEFAULT_EXPORT_TIMEOUT_MS: u64 = 10_000;

static ACTIVE_OTLP_GUARDS: AtomicUsize = AtomicUsize::new(0);

/// Return `true` while at least one [`OtlpGuard`] is active and has not shut down.
#[inline]
pub fn is_active() -> bool {
    ACTIVE_OTLP_GUARDS.load(Ordering::Acquire) > 0
}

/// Errors raised while constructing or flushing the OTLP gRPC span exporter.
#[derive(Debug, thiserror::Error)]
pub enum OtlpError {
    #[error("failed to build OTLP gRPC span exporter: {0}")]
    ExporterBuild(String),
    #[error("failed to build OTLP exporter runtime: {0}")]
    RuntimeBuild(String),
    #[error("failed to flush OTLP spans: {0}")]
    Flush(String),
}

/// Configuration for pure-Rust OTLP gRPC trace export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpConfig {
    pub endpoint: String,
    pub service_name: String,
    pub headers: Vec<(String, String)>,
    pub export_timeout: Duration,
}

impl OtlpConfig {
    /// Load OTLP trace export configuration from standard `OTEL_*` environment variables.
    ///
    /// Returns `None` when neither `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` nor
    /// `OTEL_EXPORTER_OTLP_ENDPOINT` is set to a non-blank value.
    pub fn from_env() -> Option<Self> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Resolve `OtlpConfig` from an arbitrary environment lookup function.
    pub(crate) fn from_lookup<F>(lookup: F) -> Option<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let endpoint = non_blank(lookup("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
            .or_else(|| non_blank(lookup("OTEL_EXPORTER_OTLP_ENDPOINT")))?;
        let service_name = non_blank(lookup("OTEL_SERVICE_NAME"))
            .unwrap_or_else(|| DEFAULT_SERVICE_NAME.to_owned());
        let raw_headers = non_blank(lookup("OTEL_EXPORTER_OTLP_TRACES_HEADERS"))
            .or_else(|| non_blank(lookup("OTEL_EXPORTER_OTLP_HEADERS")));
        let headers = raw_headers
            .as_deref()
            .map(parse_otlp_headers)
            .unwrap_or_default();
        let timeout_ms = non_blank(lookup("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT"))
            .or_else(|| non_blank(lookup("OTEL_EXPORTER_OTLP_TIMEOUT")))
            .and_then(|raw| raw.parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .unwrap_or(DEFAULT_EXPORT_TIMEOUT_MS);

        Some(Self {
            endpoint,
            service_name,
            headers,
            export_timeout: Duration::from_millis(timeout_ms),
        })
    }
}

fn non_blank(value: Option<String>) -> Option<String> {
    value.and_then(|raw| {
        let trimmed = raw.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_owned())
    })
}

fn parse_otlp_headers(raw: &str) -> Vec<(String, String)> {
    raw.split(',')
        .filter_map(|entry| {
            let (key, val) = entry.split_once('=')?;
            let key = key.trim();
            let val = val.trim();
            if key.is_empty() || val.is_empty() {
                return None;
            }
            Some((key.to_owned(), val.to_owned()))
        })
        .collect()
}

/// Lifetime guard owning an OpenTelemetry `SdkTracerProvider` and optional private exporter runtime.
pub struct OtlpGuard {
    provider: SdkTracerProvider,
    shutdown_called: AtomicBool,
    export_timeout: Duration,
    owned_runtime: Option<tokio::runtime::Runtime>,
}

impl std::fmt::Debug for OtlpGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpGuard")
            .field(
                "shutdown_called",
                &self.shutdown_called.load(Ordering::Acquire),
            )
            .field("export_timeout", &self.export_timeout)
            .finish()
    }
}

impl OtlpGuard {
    /// Flush pending batched spans synchronously to the configured OTLP collector.
    pub fn force_flush(&self) -> Result<(), OtlpError> {
        let _enter = self
            .owned_runtime
            .as_ref()
            .map(tokio::runtime::Runtime::enter);
        self.provider
            .force_flush()
            .map_err(|err| OtlpError::Flush(err.to_string()))
    }

    /// Flush and shut down the tracer provider idempotently (safe to call multiple times).
    pub fn shutdown(&self) {
        if self.shutdown_called.swap(true, Ordering::AcqRel) {
            return;
        }
        ACTIVE_OTLP_GUARDS.fetch_sub(1, Ordering::Release);
        let _enter = self
            .owned_runtime
            .as_ref()
            .map(tokio::runtime::Runtime::enter);
        if let Err(err) = self.provider.shutdown_with_timeout(self.export_timeout) {
            tracing::warn!(error = %err, "OTLP tracer provider shutdown reported an error");
        }
    }
}

fn shutdown_owned_runtime(rt: tokio::runtime::Runtime, timeout: Duration) {
    if tokio::runtime::Handle::try_current().is_ok() {
        rt.shutdown_background();
    } else {
        rt.shutdown_timeout(timeout);
    }
}

impl Drop for OtlpGuard {
    fn drop(&mut self) {
        self.shutdown();
        if let Some(rt) = self.owned_runtime.take() {
            shutdown_owned_runtime(rt, self.export_timeout);
        }
    }
}

/// Build a composable `tracing_opentelemetry::OpenTelemetryLayer` and [`OtlpGuard`] backed
/// by the pure-Rust `opentelemetry-otlp` gRPC Tonic span exporter.
pub fn build_otlp_layer<S>(
    config: &OtlpConfig,
) -> Result<(OpenTelemetryLayer<S, SdkTracer>, OtlpGuard), OtlpError>
where
    S: tracing::Subscriber + for<'span> LookupSpan<'span>,
{
    let owned_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .thread_name("vtb-otlp")
        .build()
        .map_err(|err| OtlpError::RuntimeBuild(err.to_string()))?;
    let _enter = owned_runtime.enter();

    let mut metadata = MetadataMap::new();
    for (key, value) in &config.headers {
        let Ok(meta_key) = MetadataKey::from_bytes(key.to_ascii_lowercase().as_bytes()) else {
            continue;
        };
        let Ok(meta_val) = MetadataValue::try_from(value.as_str()) else {
            continue;
        };
        metadata.append(meta_key, meta_val);
    }

    let mut exporter_builder = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(config.endpoint.clone())
        .with_timeout(config.export_timeout)
        .with_metadata(metadata);
    if config
        .endpoint
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        exporter_builder =
            exporter_builder.with_tls_config(ClientTlsConfig::new().with_enabled_roots());
    }
    let exporter = match exporter_builder.build() {
        Ok(exporter) => exporter,
        Err(err) => {
            drop(_enter);
            shutdown_owned_runtime(owned_runtime, config.export_timeout);
            return Err(OtlpError::ExporterBuild(err.to_string()));
        }
    };

    let resource = Resource::builder()
        .with_service_name(config.service_name.clone())
        .build();
    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();
    let tracer = provider.tracer("vertebra-http");
    let layer = tracing_opentelemetry::layer().with_tracer(tracer);
    drop(_enter);
    ACTIVE_OTLP_GUARDS.fetch_add(1, Ordering::AcqRel);
    let guard = OtlpGuard {
        provider,
        shutdown_called: AtomicBool::new(false),
        export_timeout: config.export_timeout,
        owned_runtime: Some(owned_runtime),
    };
    Ok((layer, guard))
}

/// Convert a parsed [`W3cTraceContext`] into a remote OpenTelemetry [`opentelemetry::Context`].
pub fn w3c_to_otel_context(ctx: &W3cTraceContext) -> opentelemetry::Context {
    let span_ctx = SpanContext::new(
        TraceId::from_bytes(ctx.trace_id),
        SpanId::from_bytes(ctx.span_id),
        TraceFlags::new(ctx.trace_flags),
        true,
        TraceState::default(),
    );
    opentelemetry::Context::new().with_remote_span_context(span_ctx)
}

/// Attach a parsed W3C `traceparent` parent context to `span` when present.
pub fn attach_w3c_parent(span: &tracing::Span, ctx: Option<&W3cTraceContext>) {
    if span.is_disabled() {
        return;
    }
    if let Some(trace_ctx) = ctx {
        let _ = span.set_parent(w3c_to_otel_context(trace_ctx));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn otlp_config_from_lookup_parses_env_precedence_headers_and_timeout() {
        assert_eq!(OtlpConfig::from_lookup(|_| None), None);

        let blank_env = HashMap::from([("OTEL_EXPORTER_OTLP_ENDPOINT", "   ")]);
        assert_eq!(
            OtlpConfig::from_lookup(|k| blank_env.get(k).map(|v| (*v).to_owned())),
            None
        );

        let base_env = HashMap::from([
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"),
            (
                "OTEL_EXPORTER_OTLP_HEADERS",
                "x-api-key=secret, bad-entry, =missing, x-env=prod",
            ),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "2500"),
        ]);
        let base_cfg =
            OtlpConfig::from_lookup(|k| base_env.get(k).map(|v| (*v).to_owned())).unwrap();
        assert_eq!(base_cfg.endpoint, "http://127.0.0.1:4317");
        assert_eq!(base_cfg.service_name, "vertebra-http");
        assert_eq!(
            base_cfg.headers,
            vec![
                ("x-api-key".to_owned(), "secret".to_owned()),
                ("x-env".to_owned(), "prod".to_owned()),
            ]
        );
        assert_eq!(base_cfg.export_timeout, Duration::from_millis(2500));

        let override_env = HashMap::from([
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"),
            (
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "http://127.0.0.1:14317",
            ),
            ("OTEL_SERVICE_NAME", "vertebra-flight"),
            (
                "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
                "authorization=Bearer tok",
            ),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "not-a-number"),
        ]);
        let override_cfg =
            OtlpConfig::from_lookup(|k| override_env.get(k).map(|v| (*v).to_owned())).unwrap();
        assert_eq!(override_cfg.endpoint, "http://127.0.0.1:14317");
        assert_eq!(override_cfg.service_name, "vertebra-flight");
        assert_eq!(
            override_cfg.headers,
            vec![("authorization".to_owned(), "Bearer tok".to_owned())]
        );
        assert_eq!(override_cfg.export_timeout, Duration::from_millis(10_000));
    }

    #[test]
    fn w3c_to_otel_context_preserves_bytes_flags_and_remote_bit() {
        let parsed = W3cTraceContext::parse_traceparent(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )
        .expect("valid traceparent");
        let otel_cx = w3c_to_otel_context(&parsed);
        let span = otel_cx.span();
        let sc = span.span_context();
        assert_eq!(sc.trace_id().to_bytes(), parsed.trace_id);
        assert_eq!(sc.span_id().to_bytes(), parsed.span_id);
        assert_eq!(sc.trace_flags().to_u8(), 0x01);
        assert!(sc.is_remote());
        assert!(sc.is_valid());
    }

    #[test]
    fn build_otlp_layer_configures_https_roots_and_tracks_active_guard() {
        let cfg = OtlpConfig {
            endpoint: "HTTPS://otel-collector.example.com:4317".to_owned(),
            service_name: "vertebra-https-test".to_owned(),
            headers: vec![("x-tenant".to_owned(), "prod".to_owned())],
            export_timeout: Duration::from_millis(250),
        };
        let (_layer, guard) =
            build_otlp_layer::<tracing_subscriber::Registry>(&cfg).expect("https OTLP layer");
        assert!(is_active());
        guard.shutdown();
        drop(guard);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn otlp_guard_drop_inside_current_thread_runtime_does_not_panic_or_deadlock() {
        let cfg = OtlpConfig {
            endpoint: "http://127.0.0.1:1".to_owned(),
            service_name: "vertebra-rt-drop-test".to_owned(),
            headers: Vec::new(),
            export_timeout: Duration::from_millis(250),
        };
        let (_layer, guard) =
            build_otlp_layer::<tracing_subscriber::Registry>(&cfg).expect("OTLP layer in rt");
        assert!(is_active());
        drop(guard);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn build_otlp_layer_error_inside_current_thread_runtime_does_not_panic() {
        let cfg = OtlpConfig {
            endpoint: "http://[::1".to_owned(),
            service_name: "vertebra-rt-err-test".to_owned(),
            headers: Vec::new(),
            export_timeout: Duration::from_millis(250),
        };
        let err = match build_otlp_layer::<tracing_subscriber::Registry>(&cfg) {
            Ok(_) => panic!("malformed endpoint must fail cleanly"),
            Err(err) => err,
        };
        assert!(matches!(err, OtlpError::ExporterBuild(_)));
    }
}
