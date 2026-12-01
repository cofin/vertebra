"""Application initialization plugin for Vertebra OpenTelemetry spans, metrics, and logging."""

from __future__ import annotations

import functools
import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Generator
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import Request
from vertebra._vertebra import Response as NativeResponse
from vertebra.framework._plugins import InitPlugin, RouteLabels
from vertebra.framework.di import Provider, TypeDependency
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


class TelemetryConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for TelemetryPlugin span buffering, W3C trace propagation, and logging."""

    service_name: str = "vertebra"
    span_capacity: int = 4096
    open_span_capacity: int = 4096
    """Maximum number of request spans held open at once; the oldest is dropped beyond it."""
    propagate_trace_headers: bool = True
    record_http_spans: bool = True
    configure_logging: bool = False
    logging_config: LoggingConfig | None = None


class TelemetryPlugin(InitPlugin):
    """Init plugin wiring SpanExporter, GenAiRecorder, DbPoolRecorder, TraceContext DI, and logging."""

    __slots__ = (
        "_clock_ns",
        "_config",
        "_db_pool_recorder",
        "_genai_recorder",
        "_log_handler",
        "_logging_apps",
        "_open_spans",
        "_open_spans_lock",
        "_route_labels",
        "_span_exporter",
    )

    def __init__(
        self,
        config: TelemetryConfig | None = None,
        *,
        span_exporter: SpanExporter | None = None,
        genai_recorder: GenAiRecorder | None = None,
        db_pool_recorder: DbPoolRecorder | None = None,
        clock_ns: Callable[[], int] = time.time_ns,
    ) -> None:
        """Initialize the telemetry plugin with configuration and optional pre-built recorders.

        Args:
            config: Span, propagation, and logging settings; defaults apply when omitted.
            span_exporter: Exporter receiving completed request spans.
            genai_recorder: Recorder for GenAI token and latency samples.
            db_pool_recorder: Recorder for database pool samples.
            clock_ns: Wall clock in nanoseconds read at span start and end.
        """
        self._config = config or TelemetryConfig()
        self._span_exporter = (
            span_exporter if span_exporter is not None else SpanExporter(capacity=self._config.span_capacity)
        )
        self._genai_recorder = genai_recorder if genai_recorder is not None else GenAiRecorder()
        self._db_pool_recorder = db_pool_recorder if db_pool_recorder is not None else DbPoolRecorder()
        self._clock_ns = clock_ns
        self._route_labels = RouteLabels()
        self._open_spans: OrderedDict[int, tuple[int, TraceContext, str | None, int]] = OrderedDict()
        self._open_spans_lock = threading.Lock()
        self._log_handler: LogHandler | None = None
        self._logging_apps: set[object] = set()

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

    @property
    def log_handler(self) -> LogHandler | None:
        """Return the root-logger handler while an application using this plugin is started."""
        return self._log_handler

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
            Provider(self._provide_trace_context, key=TraceContext, scope="request"),
        )
        app_config.dependencies.setdefault(
            "trace_context",
            Provider(TelemetryPlugin._alias_trace_context, key="trace_context", scope="request"),
        )

        if self._config.record_http_spans or self._config.propagate_trace_headers:
            app_config.guards.insert(0, self._open_request_span)
            app_config.on_app_ready.append(self._route_labels.bind)
            app_config.before_send.append(self._make_before_send_hook())

        if self._config.configure_logging or self._config.logging_config is not None:
            started_app = object()
            app_config.on_startup.append(functools.partial(self._install_log_handler, started_app))
            app_config.on_shutdown.append(functools.partial(self._remove_log_handler, started_app))

        return app_config

    def _install_log_handler(self, started_app: object) -> None:
        """Attach one LogHandler to the root logger when the first application using this plugin starts."""
        self._logging_apps.add(started_app)
        if self._log_handler is None:
            self._log_handler = (self._config.logging_config or LoggingConfig()).configure_stdlib()

    def _remove_log_handler(self, started_app: object) -> None:
        """Detach and close the LogHandler once the last started application using this plugin shuts down."""
        self._logging_apps.discard(started_app)
        if self._logging_apps:
            return
        handler, self._log_handler = self._log_handler, None
        if handler is not None:
            logging.getLogger().removeHandler(handler)
            handler.close()

    def _open_request_span(self, request: Request) -> bool:
        """Open the request span as the first application guard, before other guards and the handler.

        The request id, span context, parent span id, and start time are kept under ``id(request)``
        until the before_send hook closes the span. A new request always replaces whatever an
        earlier request left under the same address, and the oldest open span is dropped once
        ``open_span_capacity`` is reached, so responses that never reach before_send (streaming,
        SSE, Arrow, and storage responses) cannot grow the map.
        """
        context, parent_span_id = self._start_context(request)
        opened = (request.request_id, context, parent_span_id, self._clock_ns())
        key = id(request)
        open_spans = self._open_spans
        capacity = max(1, self._config.open_span_capacity)
        with self._open_spans_lock:
            open_spans.pop(key, None)
            if len(open_spans) >= capacity:
                open_spans.popitem(last=False)
            open_spans[key] = opened
        return True

    def _provide_trace_context(self, request: Request | None = None) -> Generator[TraceContext, None, None]:
        """Yield the context the request guard opened and bind it as current for the request scope.

        A context is created here only when no guard opened one for the request: span recording and
        header propagation are both disabled, or the dependency is resolved outside dispatch.
        """
        opened = None
        if request is not None:
            with self._open_spans_lock:
                opened = self._open_spans.get(id(request))
            if opened is not None and opened[0] != request.request_id:
                opened = None
        context = opened[1] if opened is not None else self._start_context(request)[0]
        token = TraceContext.set_current(context)
        try:
            yield context
        finally:
            TraceContext.reset_current(token)

    def _make_before_send_hook(self) -> Callable[[Any, Any], None]:
        """Build the before_send hook that closes request spans and propagates W3C traceparent headers."""
        record_span = self._span_exporter.record_fields
        service_name = self._config.service_name
        record_spans = self._config.record_http_spans
        propagate = self._config.propagate_trace_headers
        label_for = self._route_labels.label_for
        open_spans = self._open_spans
        open_spans_lock = self._open_spans_lock
        clock_ns = self._clock_ns
        start_context = self._start_context
        append_trace_header = self._append_trace_header

        def close_request_span(response: Any, request: Any) -> None:
            """Close the span the guard opened for ``request`` and add ``traceparent`` to ``response``.

            The span is named by the route label, so the number of span names equals the number of
            routes; the concrete path stays in ``http.target``. A request that matched no indexed
            route (for example a 404) never reached the guard: it gets a new context, a span named
            by its HTTP method, and a zero-length duration. So does a matched request that was
            rejected before its guards ran (for example by parameter validation): an open span is
            used only when it was opened under the same request id, which keeps a span left by an
            earlier request at the same address from being closed here. The native response is
            updated in place and keeps a ``traceparent`` header it already carries.
            """
            label = label_for(request)
            opened = None
            if label is not None:
                with open_spans_lock:
                    opened = open_spans.pop(id(request), None)
                if opened is not None and opened[0] != request.request_id:
                    opened = None
            end_ns = clock_ns()
            if opened is None:
                context, parent_span_id = start_context(request)
                start_ns = end_ns
            else:
                _request_id, context, parent_span_id, start_ns = opened

            if record_spans:
                method = request.method
                status = response.status
                attributes = {
                    "service.name": service_name,
                    "http.method": method,
                    "http.target": request.path,
                    "http.status_code": status,
                }
                if label is not None:
                    attributes["http.route"] = label.partition(" ")[2]
                record_span(
                    label or method,
                    context.trace_id,
                    context.span_id,
                    parent_span_id,
                    start_ns,
                    max(0, end_ns - start_ns),
                    status,
                    attributes,
                )

            if propagate:
                if isinstance(response, NativeResponse):
                    response.set_header_if_absent("traceparent", context.format())
                else:
                    append_trace_header(response, context.format())

        return close_request_span

    @staticmethod
    def _alias_trace_context(context: TypeDependency[TraceContext]) -> TraceContext:
        """Resolve the named ``trace_context`` key to the typed TraceContext dependency."""
        return context

    @staticmethod
    def _start_context(request: Request | None) -> tuple[TraceContext, str | None]:
        """Return a span context for ``request`` and the parent span id from its inbound ``traceparent``."""
        inbound = request.headers.get("traceparent") if request is not None else None
        parsed = TraceContext.parse(inbound) if inbound else None
        if parsed is None:
            return TraceContext.generate(), None
        return parsed.new_child(), parsed.span_id

    @staticmethod
    def _append_trace_header(response: Any, traceparent: str) -> None:
        """Append ``traceparent`` to a non-native response's mutable header list unless one is present."""
        headers = getattr(response, "headers", None)
        if not isinstance(headers, list):
            return
        binary = False
        for name, _value in headers:
            binary = isinstance(name, bytes | bytearray)
            if (name.decode("latin-1") if binary else str(name)).lower() == "traceparent":
                return
        headers.append((b"traceparent", traceparent.encode("ascii")) if binary else ("traceparent", traceparent))
