"""Application initialization plugin for Vertebra OpenTelemetry spans, metrics, and logging."""

from __future__ import annotations

import time
from collections.abc import Generator, Mapping
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import Request
from vertebra._vertebra import Response as NativeResponse
from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Provider
from vertebra.telemetry.logger import LoggingConfig, LogHandler
from vertebra.telemetry.otel import (
    DbPoolRecorder,
    GenAiRecorder,
    SpanExporter,
    TraceContext,
)

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig

__all__ = (
    "TelemetryConfig",
    "TelemetryPlugin",
)


_LAST_REQUEST_TRACE: ContextVar[tuple[int, TraceContext, str | None, int] | None] = ContextVar(
    "_LAST_REQUEST_TRACE",
    default=None,
)


class TelemetryConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for TelemetryPlugin span buffering, W3C trace propagation, and logging."""

    service_name: str = "vertebra"
    span_capacity: int = 4096
    propagate_trace_headers: bool = True
    record_http_spans: bool = True
    configure_logging: bool = False
    logging_config: LoggingConfig | None = None


class TelemetryPlugin(InitPlugin):
    """Init plugin wiring SpanExporter, GenAiRecorder, DbPoolRecorder, TraceContext DI, and logging."""

    __slots__ = (
        "_config",
        "_db_pool_recorder",
        "_genai_recorder",
        "_log_handler",
        "_span_exporter",
    )

    def __init__(
        self,
        config: TelemetryConfig | None = None,
        *,
        span_exporter: SpanExporter | None = None,
        genai_recorder: GenAiRecorder | None = None,
        db_pool_recorder: DbPoolRecorder | None = None,
    ) -> None:
        """Initialize the telemetry plugin with configuration and optional pre-built recorders."""
        self._config = config or TelemetryConfig()
        self._span_exporter = (
            span_exporter if span_exporter is not None else SpanExporter(capacity=self._config.span_capacity)
        )
        self._genai_recorder = genai_recorder if genai_recorder is not None else GenAiRecorder()
        self._db_pool_recorder = db_pool_recorder if db_pool_recorder is not None else DbPoolRecorder()
        self._log_handler: LogHandler | None = None

    @property
    def config(self) -> TelemetryConfig:
        """Return the active TelemetryConfig."""
        return self._config

    @property
    def span_exporter(self) -> SpanExporter:
        """Return the native ring-backed SpanExporter."""
        return self._span_exporter

    @property
    def genai_recorder(self) -> GenAiRecorder:
        """Return the GenAI token and latency recorder."""
        return self._genai_recorder

    @property
    def db_pool_recorder(self) -> DbPoolRecorder:
        """Return the database pool metric recorder."""
        return self._db_pool_recorder

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register telemetry exporters, recorders, request TraceContext DI, and span hooks."""
        app_config.state["telemetry_plugin"] = self
        app_config.state["telemetry_config"] = self._config
        app_config.state["span_exporter"] = self._span_exporter
        app_config.state["genai_recorder"] = self._genai_recorder
        app_config.state["db_pool_recorder"] = self._db_pool_recorder

        app_config.dependencies.setdefault(
            TelemetryConfig,
            Provider.value(self._config, key=TelemetryConfig, scope="app"),
        )
        app_config.dependencies.setdefault(
            SpanExporter,
            Provider.value(self._span_exporter, key=SpanExporter, scope="app"),
        )
        app_config.dependencies.setdefault(
            "span_exporter",
            Provider.value(self._span_exporter, key="span_exporter", scope="app"),
        )
        app_config.dependencies.setdefault(
            GenAiRecorder,
            Provider.value(self._genai_recorder, key=GenAiRecorder, scope="app"),
        )
        app_config.dependencies.setdefault(
            "genai_recorder",
            Provider.value(self._genai_recorder, key="genai_recorder", scope="app"),
        )
        app_config.dependencies.setdefault(
            DbPoolRecorder,
            Provider.value(self._db_pool_recorder, key=DbPoolRecorder, scope="app"),
        )
        app_config.dependencies.setdefault(
            "db_pool_recorder",
            Provider.value(self._db_pool_recorder, key="db_pool_recorder", scope="app"),
        )
        app_config.dependencies.setdefault(
            TraceContext,
            Provider(_provide_trace_context, key=TraceContext, scope="request"),
        )
        app_config.dependencies.setdefault(
            "trace_context",
            Provider(_provide_trace_context, key="trace_context", scope="request"),
        )

        if self._config.record_http_spans or self._config.propagate_trace_headers:
            app_config.before_send.append(self._make_before_send_hook())

        if self._config.configure_logging or self._config.logging_config is not None:
            resolved_logging = self._config.logging_config or LoggingConfig()
            self._log_handler = resolved_logging.configure_stdlib()
            app_config.state["log_handler"] = self._log_handler
            app_config.on_shutdown.append(self._close_logging)

        return app_config

    def _close_logging(self) -> None:
        """Flush and close the non-blocking LogHandler on application shutdown."""
        if self._log_handler is not None:
            self._log_handler.close()
            self._log_handler = None

    def _make_before_send_hook(self) -> Any:
        """Build a before_send hook recording HTTP spans and propagating W3C traceparent headers."""
        exporter = self._span_exporter
        service_name = self._config.service_name
        record_spans = self._config.record_http_spans
        propagate = self._config.propagate_trace_headers

        def record_and_propagate(response: Any, request: Any) -> Any:
            active_ctx = TraceContext.current()
            parent_span_id: str | None = None
            start_ns = time.time_ns()
            stashed = _LAST_REQUEST_TRACE.get()
            if stashed is not None and request is not None and stashed[0] == id(request):
                _, active_ctx, parent_span_id, start_ns = stashed
                _LAST_REQUEST_TRACE.set(None)
            elif active_ctx is None:
                inbound = _extract_header_value(getattr(request, "headers", None), "traceparent")
                parsed = TraceContext.parse(inbound) if inbound else None
                if parsed is not None:
                    parent_span_id = parsed.span_id
                    active_ctx = parsed.new_child()
                else:
                    active_ctx = TraceContext.generate()

            if record_spans:
                method = str(getattr(request, "method", "GET") or "GET")
                path = str(getattr(request, "path", "/") or "/")
                status = int(getattr(response, "status", 200) or 200)
                end_ns = time.time_ns()
                exporter.record_fields(
                    f"{method} {path}",
                    active_ctx.trace_id,
                    active_ctx.span_id,
                    parent_span_id,
                    start_ns,
                    max(0, end_ns - start_ns),
                    status,
                    {
                        "service.name": service_name,
                        "http.method": method,
                        "http.target": path,
                        "http.status_code": status,
                    },
                )

            if propagate and hasattr(response, "headers"):
                str_headers = [
                    (
                        name.decode("latin-1") if isinstance(name, bytes | bytearray) else str(name),
                        val.decode("latin-1") if isinstance(val, bytes | bytearray) else str(val),
                    )
                    for name, val in response.headers
                ]
                if not any(name.lower() == "traceparent" for name, _ in str_headers):
                    str_headers.append(("traceparent", active_ctx.format()))
                    if isinstance(response, NativeResponse):
                        return NativeResponse(
                            status=response.status,
                            body=bytes(response.body),
                            headers=str_headers,
                            request_id=int(getattr(response, "request_id", 0) or 0),
                        )
                    response.headers = str_headers
            return None

        return record_and_propagate


def _provide_trace_context(request: Request | None = None) -> Generator[TraceContext, None, None]:
    """Resolve or generate a request-scoped W3C TraceContext and bind it for the active scope."""
    inbound = _extract_header_value(getattr(request, "headers", None), "traceparent") if request is not None else ""
    parsed = TraceContext.parse(inbound) if inbound else None
    parent_span_id = parsed.span_id if parsed is not None else None
    ctx = parsed.new_child() if parsed is not None else TraceContext.generate()
    start_ns = time.time_ns()
    token = TraceContext.set_current(ctx)
    try:
        yield ctx
    finally:
        if request is not None:
            _LAST_REQUEST_TRACE.set((id(request), ctx, parent_span_id, start_ns))
        TraceContext.reset_current(token)


def _extract_header_value(raw_headers: Any, target_name: str) -> str:
    if raw_headers is None:
        return ""
    lowered = target_name.lower()
    if isinstance(raw_headers, Mapping):
        direct = raw_headers.get(target_name) or raw_headers.get(lowered)
        if direct:
            return str(direct)
        for key, value in raw_headers.items():
            if str(key).lower() == lowered:
                return str(value)
        return ""
    items = raw_headers.items() if hasattr(raw_headers, "items") else raw_headers
    if hasattr(items, "__iter__"):
        for entry in items:
            if isinstance(entry, tuple) and len(entry) == 2:
                k, v = entry
                k_str = k.decode("latin-1") if isinstance(k, bytes | bytearray) else str(k)
                if k_str.lower() == lowered:
                    return v.decode("latin-1") if isinstance(v, bytes | bytearray) else str(v)
    return ""
