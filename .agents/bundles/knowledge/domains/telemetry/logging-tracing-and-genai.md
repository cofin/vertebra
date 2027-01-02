---
type: Guide
title: "Logging, Trace Context, SQL Trace Propagation & GenAI Metrics"
description: "The Rust log queue and trace-context primitives in vertebra-core, plus the Python vertebra.telemetry package and @vertebra/client/telemetry subpath for structured logging, W3C trace context, span buffering, SQL trace propagation, and GenAI metrics."
status: stable
tags:
  - domains
  - telemetry
  - logging
  - tracing
  - genai
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-executor
    at: "2027-01-02T02:56:00Z"
    commit: "6e515d6d8"
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:flow-executor
    at: "2026-11-28T22:42:42.598631+00:00"
    commit: 4c730da7
  - by: agent:flow-executor
    at: "2026-11-28T21:51:20.416256+00:00"
    commit: fb76b2b6
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: agent-provider-adapters
    resource: repo:python/vertebra/agent/providers/__init__.py
    title: Native and compatible provider adapter exports
  - id: agent-genai-telemetry
    resource: repo:python/vertebra/agent/telemetry.py
    title: Agent telemetry and optional OpenTelemetry integration
  - id: src-vertebra-core-src-logger-rs
    resource: repo:crates/vertebra-core/src/logger.rs
    title: "Rust implementation module (crates/vertebra-core/src/logger.rs)"
  - id: src-vertebra-core-src-telemetry-rs
    resource: repo:crates/vertebra-core/src/telemetry.rs
    title: "Rust implementation module (crates/vertebra-core/src/telemetry.rs)"
  - id: src-vertebra-py-src-telemetry-rs
    resource: repo:crates/vertebra-py/src/telemetry.rs
    title: "Rust implementation module (crates/vertebra-py/src/telemetry.rs)"
  - id: src-vertebra-http-src-access-log-rs
    resource: repo:crates/vertebra-http/src/access_log.rs
    title: "Rust implementation module (crates/vertebra-http/src/access_log.rs)"
  - id: src-vertebra-http-src-otlp-rs
    resource: repo:crates/vertebra-http/src/otlp.rs
    title: "Pure-Rust OTLP gRPC tracing layer and W3C parent bridge (crates/vertebra-http/src/otlp.rs)"
  - id: src-telemetry-init-py
    resource: repo:python/vertebra/telemetry/__init__.py
    title: "Python implementation module (python/vertebra/telemetry/__init__.py)"
  - id: src-telemetry-logger-py
    resource: repo:python/vertebra/telemetry/logger.py
    title: "Python implementation module (python/vertebra/telemetry/logger.py)"
  - id: src-telemetry-logging-setup-py
    resource: repo:python/vertebra/telemetry/logging_setup.py
    title: "Zero-dependency root logger setup and ANSI/structured/JSON formatters (python/vertebra/telemetry/logging_setup.py)"
  - id: src-telemetry-otel-py
    resource: repo:python/vertebra/telemetry/otel.py
    title: "Python implementation module (python/vertebra/telemetry/otel.py)"
  - id: src-telemetry-genai-py
    resource: repo:python/vertebra/telemetry/genai.py
    title: "Python implementation module (python/vertebra/telemetry/genai.py)"
  - id: src-telemetry-db-propagation-py
    resource: repo:python/vertebra/telemetry/db_propagation.py
    title: "Python implementation module (python/vertebra/telemetry/db_propagation.py)"
  - id: src-src-telemetry-ts
    resource: repo:js/vertebra-client/src/telemetry.ts
    title: "TypeScript client module (js/vertebra-client/src/telemetry.ts)"
  - id: src-tests-unit-telemetry-test-logger-py
    resource: repo:tests/unit/telemetry/test_logger.py
    title: "Telemetry logger unit tests (tests/unit/telemetry/test_logger.py)"
  - id: src-tests-unit-telemetry-test-otel-py
    resource: repo:tests/unit/telemetry/test_otel.py
    title: "Telemetry OTel, span ring, pool, event-loop, DB trace propagation, and GenAI unit tests (tests/unit/telemetry/test_otel.py)"
  - id: src-tests-unit-telemetry-test-plugin-py
    resource: repo:tests/unit/telemetry/test_plugin.py
    title: "Telemetry plugin unit tests (tests/unit/telemetry/test_plugin.py)"
---

# Logging, Trace Context, SQL Trace Propagation & GenAI Metrics

<!-- truth: start -->
- `vertebra-core` provides batched JSONL logging (`AsyncLogCore`), W3C `traceparent` parsing and formatting (`W3cTraceContext`), and SQL literal sanitization (`sanitize_sql_statement`), exposed to Python through `vertebra._vertebra`.
- `vertebra.telemetry` exposes `LogSink`, `LogHandler`, `TraceContext`, `SpanExporter`, `SqlTracePropagator` (`sqlcommenter`), `DbPoolRecorder`, `GenAiUsage`, and `GenAiRecorder`, plus zero-dependency root logger setup (`configure_logging`, `configure_logging_from_env`, `DevFormatter`, `StructuredFormatter`, `JsonFormatter`) in `vertebra.telemetry.logging_setup`, consumed across `agent`, `cli`, `db`, `embeddings`, `extensions`, `framework.queues`, `server.lanes`, and `supervisor`.
- `SpanExporter`, `GenAiRecorder`, and `DbPoolRecorder` guard their ring/sample buffers with per-instance `threading.Lock` instances for free-threaded safety, and `telemetry/genai.py` places its tuple `__all__` directly after top-level imports.
- `TelemetryPlugin` supports optional native OpenTelemetry `TracerProvider` and `MeterProvider` integration, invokes `on_open_span_evicted` outside `_open_spans_lock` prior to replacement insertion (setting `vertebra.span.evicted=True` on evicted SDK spans), and closes open spans and `http.server.active_requests` on direct-submit streaming responses via `_RequestSpanHook.on_direct_submit`.
- Cargo feature `otel-otlp` in `crates/vertebra-http` provides pure-Rust OTLP gRPC span export via `vertebra_http::otlp` (`OtlpConfig`, `OtlpGuard`, `build_otlp_layer`, `w3c_to_otel_context`, `attach_w3c_parent`), wired to `W3cTraceContext` in `dispatch_request` and `main.rs::init_tracing` with zero `openssl` or `libpython` dependencies [^src-vertebra-http-src-otlp-rs].
<!-- truth: end -->

Telemetry spans `vertebra-core` and `vertebra-py` Rust FFI primitives, the Python [`vertebra.telemetry`](../../../../../python/vertebra/telemetry/__init__.py)[^src-telemetry-init-py] package, and the TypeScript `@vertebra/client/telemetry` subpath. In production Python code, `vertebra.telemetry` is consumed across `vertebra.agent` (`AgentTelemetryRecorder`, `AgentRuntime`, `AgentChatController`, `MCPStreamableHttpClient`, and `MCPToolBridge`), `vertebra.cli` and `vertebra.supervisor` (`logging_setup.py`), `vertebra.db` (`_common.py` and the BigQuery and Spanner adapters via `TraceContext` and `SqlTracePropagator`), `vertebra.embeddings` (`GenAiUsage`), `vertebra.extensions` (`broker/plugin.py` `DbPoolRecorder` and `ords/{client,duality}.py` `inject_w3c_trace_context`), `vertebra.framework.queues` (`TraceContext` propagation), and `vertebra.server.lanes` (`SpanData`, `SpanExporter`, `TraceContext`), with unit coverage across [`test_logger.py`](../../../../../tests/unit/telemetry/test_logger.py)[^src-tests-unit-telemetry-test-logger-py], [`test_otel.py`](../../../../../tests/unit/telemetry/test_otel.py)[^src-tests-unit-telemetry-test-otel-py] (covering trace context, span rings, DB pool, event-loop, DB trace propagation, and GenAI recorders), and [`test_plugin.py`](../../../../../tests/unit/telemetry/test_plugin.py)[^src-tests-unit-telemetry-test-plugin-py].

## 1. Rust Primitives (`vertebra-core`, `vertebra-py`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`OverflowPolicy`](../../../../../crates/vertebra-core/src/logger.rs)[^src-vertebra-core-src-logger-rs] | `logger.rs` | `DropOldest`, `DropNewest`, `BlockTimeoutMs(u64)`. |
| `BoundedLogQueue` / `LoggerMetrics` | `logger.rs` | `Mutex<QueueState>` (`VecDeque<Vec<u8>>` plus monotonic `write_seq`, `evicted_seq`, `flushed_seq`, and `worker_busy`) with `not_empty`, `not_full`, and `flushed_cv` condvars. `push` applies the overflow policy; `drain_batch(max, timeout)` waits once and pops up to `max`; `mark_flushed(count)` advances `flushed_seq` and `metrics.flushed` only after `BufWriter::flush` completes and wakes `wait_flushed(timeout)` callers; `pending_len` reports exact un-flushed accepted records. |
| `AsyncLogCore` | `logger.rs` | `spawn(capacity, policy, flush_interval, sink)` starts a dedicated OS thread that drains batches of 256 into a 64 KiB `BufWriter`, appends a newline when one is missing, flushes the `BufWriter`, and then calls `mark_flushed`. Provides `write_bytes`, `flush`, `queue`, and `shutdown` (`Drop` calls `shutdown`). |
| [`W3cTraceContext`](../../../../../crates/vertebra-core/src/telemetry.rs)[^src-vertebra-core-src-telemetry-rs] | `telemetry.rs` | Byte-level `parse_traceparent` (rejects version `ff` and all-zero trace or span ids), `format_traceparent` (lowercase hex), `is_sampled`; bound in `vertebra._vertebra` (`parse_traceparent`, `format_traceparent`). |
| `sanitize_sql_statement` | `telemetry.rs` | Collapses `IN (...)` to `IN (?)` with paren-depth tracking (`vertebra._vertebra.sanitize_sql`). |
| `AccessLogger` / `AccessLogFormat` / `format_utc_clf_timestamp` | `vertebra-http/src/access_log.rs` | `AccessLogger::new` writes access records to `stderr`. `AccessLogFormat` covers `Common`, `Combined`, `Json`, `Custom`, and `Tty { color }`, a concise terminal line with optional ANSI styling. `format_utc_clf_timestamp` is the Common Log Format UTC timestamp helper. Environment resolution is in [Rust HTTP Ingress](../http/server-and-dispatch.md). |
| [`OtlpConfig` / `OtlpGuard` / `build_otlp_layer` / `attach_w3c_parent`](../../../../../crates/vertebra-http/src/otlp.rs)[^src-vertebra-http-src-otlp-rs] | `vertebra-http/src/otlp.rs` (`--features otel-otlp`) | Pure-Rust OTLP gRPC trace exporter built on `opentelemetry-otlp` (`grpc-tonic`, `tls-aws-lc`, `tls-webpki-roots`), reading `OTEL_EXPORTER_OTLP[_TRACES]_ENDPOINT`, `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP[_TRACES]_HEADERS`, and `OTEL_EXPORTER_OTLP[_TRACES]_TIMEOUT`. `w3c_to_otel_context` and `attach_w3c_parent` link `http.server.request` tracing spans to incoming `W3cTraceContext` headers, and `OtlpGuard` flushes and shuts down the `SdkTracerProvider` idempotently. |

## 2. Python Logging (`logger.py` & `logging_setup.py`)

| Symbol | Responsibility |
|---|---|
| `LogOverflowPolicy` | `Literal["drop_oldest", "drop_newest", "block"]`. |
| [`LoggingConfig`](../../../../../python/vertebra/telemetry/logger.py)[^src-telemetry-logger-py] | Frozen struct: `level`, `json_format`, `queue_capacity=8192`, `overflow_policy`, `access_log_enabled`, `access_log_format`, `log_format="auto"` (`VALID_LOG_FORMATS = {"auto", "plain", "json", "pretty"}`). `from_pyproject(path)` reads `[tool.vertebra.logging]` and replaces unknown policies with `drop_oldest`. `log_format` comes from the `format` key; without it an explicit `json_format` selects `json` or `plain`, and otherwise the value stays `auto`. `extract_litestar_formatter` (static) rebuilds a callable formatter from a Litestar `LoggingConfig`: it uses `formatter`, then the `standard` entry of `formatters`, then a default format. |
| `LogSink` | Non-blocking byte sink backed by [`vertebra._vertebra.LogSink`](../../../../../crates/vertebra-py/src/telemetry.rs)[^src-vertebra-py-src-telemetry-rs] (`AsyncLogCore`, off-GIL `emit`, Condvar-synchronized `flush` / `drain`, `enqueued_count`, `dropped_count`). `build_structlog_processor` returns a final structlog processor that adds `level`, `timestamp`, `trace_id`, `span_id` and encodes with `encode_json_bytes`. `build_structlog_sink` accepts `bytes`, `str`, or `dict`. |
| `LogHandler` | `logging.Handler` that encodes `{timestamp, level, logger, message, trace_id?, span_id?, exception?, stack_info?}` with `encode_json_bytes` into a `LogSink`. `exception` carries the formatted traceback when the record has `exc_info`, and `stack_info` carries the formatted stack when the record has one. Trace ids come from record attributes, then `TraceContext.current()`. |
| [`configure_logging` / `configure_logging_from_env`](../../../../../python/vertebra/telemetry/logging_setup.py)[^src-telemetry-logging-setup-py] | Zero-dependency root logger setup for CLI and worker processes (`DevFormatter` for ANSI `pretty` dev output with optional `tracebacks_show_locals`, `StructuredFormatter` for `plain` text, and `JsonFormatter` for `json` lines), reading `VERTEBRA_LOG_LEVEL`, `VERTEBRA_LOG_FORMAT`, `VERTEBRA_DEV`, and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` while honoring `preserve_user_handlers`. |

## 3. Python Trace Context, Spans, Pool & GenAI Metrics (`otel.py`, `genai.py`)

| Symbol | Responsibility |
|---|---|
| [`TraceContext`](../../../../../python/vertebra/telemetry/otel.py)[^src-telemetry-otel-py] | `msgspec.Struct(frozen=True, gc=False, kw_only=True, cache_hash=True)`: `trace_id`, `span_id` (lowercase hex), `trace_flags=1`, `version=0`. `parse(header)` validates field lengths and hex and rejects version `ff` and zero ids. Also `generate(sampled=)`, `new_child()`, `format()`, `is_sampled`. |
| `TraceContext.current` / `set_current` (static) | Read and bind the module-level `ContextVar` `_ACTIVE_TRACE_CTX`. `set_current` returns the reset `Token`. |
| `SpanData` / `SpanExporter` | Frozen `msgspec.Struct(gc=False, kw_only=True)` span record. `SpanExporter` wraps a `deque(maxlen=capacity)` (default 4096) guarded by `self._lock = threading.Lock()` across `record_span`, `get_spans`, and `drain_spans`; when full, the oldest span is evicted silently. |
| `DbPoolMetricSample` / `DbPoolRecorder` | Records lease acquisition duration, active leases, and wait queue metrics for `vertebra.extensions.broker`; `samples`, `record_sample`, and `drain_samples` synchronize `self._samples` under `self._lock = threading.Lock()`. |
| `GenAiMetricSample` / `GenAiRecorder` / [`GenAiUsage`](../../../../../python/vertebra/telemetry/genai.py)[^src-telemetry-genai-py] | OpenTelemetry `gen_ai.client.token.usage` and `gen_ai.client.operation.duration` sample/histogram types (`GenAiDurationHistogram`, `ModelPricing`, `inject_w3c_trace_context`). `GenAiRecorder` guards its bounded `deque(maxlen=max_samples)` with `self._lock = threading.Lock()` across `samples`, `record_generation`, `duration_histogram`, `total_cost`, `total_tokens`, and `drain`, and `telemetry/genai.py` places its tuple `__all__` at module top immediately after imports. |

Agent model inference emits one logical sample per model operation with provider, resolved model, first-chunk timing, retry count and terminal status. Known usage retains cache and reasoning detail and unknown costs remain unset. The optional OpenTelemetry recorder uses the application's trace and meter providers and activates the exported span for downstream instrumentation. [^agent-genai-telemetry]

Adapters publish only measured token information. OpenRouter can return the actual billed cost, Anthropic maps cache writes separately, and Ollama reports cached input when present. Opaque reasoning state is scoped to the provider endpoint and model. [^agent-provider-adapters]

## 4. SQL Trace Propagation (`db_propagation.py`)

[`SqlTracePropagator`](../../../../../python/vertebra/telemetry/db_propagation.py)[^src-telemetry-db-propagation-py] has only static methods:

- `apply_oracle_trace(conn, trace, *, module, action, client_identifier)` sets `python-oracledb` connection attributes `module` (48 chars), `action` (64), `ecid` (`trace_id:span_id`, 64), and optionally `client_identifier`. These attributes are sent with the next round trip, so tagging costs no extra RTT.
- `append_sqlcommenter(sql, trace, *, db_driver, route, controller)` appends a sorted, URL-quoted sqlcommenter comment (`db_driver`, `traceparent`, optional `controller`/`route`) before a trailing `;`. SQL that already contains `/*traceparent=` is returned unchanged.
- `sanitize_sql(sql)` uses regexes with `\b` boundaries: `IN (...)` → `IN (?)`, and multi-row `VALUES (...), (...)` → `VALUES (?)`. Lists containing nested parentheses are not collapsed. This Python version differs from the Rust `sanitize_sql_statement`.

## 5. TypeScript Client (`@vertebra/client/telemetry`)

[`js/vertebra-client/src/telemetry.ts`](../../../../../js/vertebra-client/src/telemetry.ts)[^src-src-telemetry-ts] exports `TraceContext` (`parse`, `format`, static `format`, `injectHeader`), consumed by `MCPClient` and `A2AClient` in `@vertebra/client/agent` and re-exported from both `./telemetry` and the root `@vertebra/client` index.

Provenance sources: [^src-vertebra-http-src-access-log-rs].

[^src-vertebra-core-src-logger-rs]: `crates/vertebra-core/src/logger.rs` — Rust implementation module (crates/vertebra-core/src/logger.rs).
[^src-vertebra-core-src-telemetry-rs]: `crates/vertebra-core/src/telemetry.rs` — Rust implementation module (crates/vertebra-core/src/telemetry.rs).
[^src-vertebra-py-src-telemetry-rs]: `crates/vertebra-py/src/telemetry.rs` — Rust implementation module (crates/vertebra-py/src/telemetry.rs).
[^src-vertebra-http-src-access-log-rs]: `crates/vertebra-http/src/access_log.rs` — Rust implementation module (crates/vertebra-http/src/access_log.rs).
[^src-vertebra-http-src-otlp-rs]: `crates/vertebra-http/src/otlp.rs` — Pure-Rust OTLP gRPC tracing layer and W3C parent bridge.
[^src-telemetry-init-py]: `python/vertebra/telemetry/__init__.py` — Python implementation module (python/vertebra/telemetry/__init__.py).
[^src-telemetry-logger-py]: `python/vertebra/telemetry/logger.py` — Python implementation module (python/vertebra/telemetry/logger.py).
[^src-telemetry-logging-setup-py]: `python/vertebra/telemetry/logging_setup.py` — Zero-dependency root logger setup and ANSI/structured/JSON formatters.
[^src-telemetry-otel-py]: `python/vertebra/telemetry/otel.py` — Python implementation module (python/vertebra/telemetry/otel.py).
[^src-telemetry-genai-py]: `python/vertebra/telemetry/genai.py` — Python implementation module (python/vertebra/telemetry/genai.py).
[^src-telemetry-db-propagation-py]: `python/vertebra/telemetry/db_propagation.py` — Python implementation module (python/vertebra/telemetry/db_propagation.py).
[^src-src-telemetry-ts]: `js/vertebra-client/src/telemetry.ts` — TypeScript client module (js/vertebra-client/src/telemetry.ts).
[^src-tests-unit-telemetry-test-logger-py]: `tests/unit/telemetry/test_logger.py` — Telemetry logger unit tests (tests/unit/telemetry/test_logger.py).
[^src-tests-unit-telemetry-test-otel-py]: `tests/unit/telemetry/test_otel.py` — Telemetry OTel, span ring, pool, event-loop, DB trace propagation, and GenAI unit tests.
[^src-tests-unit-telemetry-test-plugin-py]: `tests/unit/telemetry/test_plugin.py` — Telemetry plugin unit tests (tests/unit/telemetry/test_plugin.py).

[^agent-genai-telemetry]: `python/vertebra/agent/telemetry.py` — agent model and tool observability with optional SDK export.

[^agent-provider-adapters]: `python/vertebra/agent/providers/__init__.py` — native provider adapter exports.
