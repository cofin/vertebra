"""Application initialization plugin for Vertebra OpenTelemetry spans, metrics, and logging."""

import functools
import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Generator
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import Request
from vertebra._vertebra import Response as NativeResponse
from vertebra.di import Provider, TypeDependency
from vertebra.framework.plugins import InitPlugin, RouteLabels
from vertebra.server.dispatch.exceptions import mark_observation_before_send
from vertebra.telemetry.logger import LoggingConfig, LogHandler, RequestLoggingConfig
from vertebra.telemetry.otel import (
    UNKNOWN_PROVIDER,
    DbPoolRecorder,
    GenAiRecorder,
    SpanExporter,
    TraceContext,
    tracer_provider_ready,
)
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig

__all__ = (
    "OpenSpanInfo",
    "TelemetryConfig",
    "TelemetryPlugin",
)

_logger = logging.getLogger(__name__)


class OpenSpanInfo(FrozenBaseStruct, frozen=True):
    """Snapshot of an open request span evicted before normal completion."""

    request_id: int
    """Request identifier recorded when the span was opened."""
    context: TraceContext
    """W3C trace context assigned to the open span."""
    parent_span_id: str | None
    """Inbound parent span identifier extracted from ``traceparent``, if any."""
    start_ns: int
    """Wall-clock timestamp in nanoseconds when the span opened."""


class TelemetryConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for TelemetryPlugin span buffering, W3C trace propagation, and logging."""

    service_name: str = "vertebra"
    """Logical service name recorded in exported span attributes."""
    span_capacity: int = 4096
    """Maximum number of completed spans retained in the native ring exporter."""
    open_span_capacity: int = 4096
    """Maximum number of request spans held open at once; the oldest is dropped beyond it."""
    propagate_trace_headers: bool = True
    """Whether to inject W3C ``traceparent`` headers on outgoing responses."""
    record_http_spans: bool = True
    """Whether to record HTTP request spans into ``SpanExporter`` and OpenTelemetry."""
    configure_logging: bool = False
    """Whether to attach a structured ``LogHandler`` to the root logger on startup."""
    logging_config: LoggingConfig | None = None
    """Optional structured logging configuration used when logging is enabled."""
    request_logging_config: RequestLoggingConfig | None = None
    """Optional structured HTTP request/response logging configuration."""
    emit_otel: bool = False
    """Whether to emit OpenTelemetry HTTP server spans and metrics through the OTel API."""
    exclude_paths: tuple[str, ...] = ()
    """Exact request paths (trailing slash ignored) that get no span, HTTP metrics, or ``traceparent`` header."""


class TelemetryPlugin(InitPlugin):
    """Init plugin wiring SpanExporter, GenAiRecorder, DbPoolRecorder, TraceContext DI, OTel, and logging."""

    __slots__ = (
        "_clock_ns",
        "_config",
        "_db_pool_recorder",
        "_excluded_paths",
        "_genai_recorder",
        "_log_handler",
        "_logging_apps",
        "_logging_lock",
        "_on_open_span_evicted_cb",
        "_open_spans",
        "_open_spans_lock",
        "_otel",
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
        on_open_span_evicted: Callable[[int, OpenSpanInfo], None] | None = None,
        emit_otel: bool = False,
        tracer_provider: Any | None = None,
        meter_provider: Any | None = None,
    ) -> None:
        """Initialize the telemetry plugin with configuration and optional pre-built recorders.

        Args:
            config: Span, propagation, OpenTelemetry, and logging settings; defaults apply when omitted.
            span_exporter: Exporter receiving completed request spans.
            genai_recorder: Recorder for GenAI token and latency samples.
            db_pool_recorder: Recorder for database pool samples.
            clock_ns: Wall clock in nanoseconds read at span start and end.
            on_open_span_evicted: Optional callback invoked when an open span is evicted before completion.
            emit_otel: Enable native OpenTelemetry span and HTTP metric emission.
            tracer_provider: Optional OpenTelemetry ``TracerProvider``; implies ``emit_otel=True``.
            meter_provider: Optional OpenTelemetry ``MeterProvider``; implies ``emit_otel=True``.
        """
        self._config = config or TelemetryConfig()
        self._span_exporter = (
            span_exporter if span_exporter is not None else SpanExporter(capacity=self._config.span_capacity)
        )
        self._genai_recorder = genai_recorder if genai_recorder is not None else GenAiRecorder()
        self._db_pool_recorder = db_pool_recorder if db_pool_recorder is not None else DbPoolRecorder()
        self._clock_ns = clock_ns
        self._on_open_span_evicted_cb = on_open_span_evicted
        self._excluded_paths = frozenset(self._normalize_path(path) for path in self._config.exclude_paths)
        self._route_labels = RouteLabels()
        self._open_spans: OrderedDict[int, _OpenSpanEntry] = OrderedDict()
        self._open_spans_lock = threading.Lock()
        self._log_handler: LogHandler | None = None
        self._logging_apps: set[object] = set()
        self._logging_lock = threading.Lock()
        otel_enabled = bool(
            emit_otel or self._config.emit_otel or tracer_provider is not None or meter_provider is not None
        )
        self._otel: _HttpOpenTelemetry | None = (
            _HttpOpenTelemetry(tracer_provider=tracer_provider, meter_provider=meter_provider) if otel_enabled else None
        )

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
        with self._logging_lock:
            return self._log_handler

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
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
            Provider(
                TelemetryPlugin._alias_trace_context,
                key="trace_context",
                scope="request",
                sync_to_thread=False,
            ),
        )

        if self._config.record_http_spans or self._config.propagate_trace_headers:
            app_config.guards.insert(0, self._open_request_span)
            app_config.on_app_ready.append(self._route_labels.bind)
            if self._otel is not None and self._config.record_http_spans:
                app_config.after_exception.append(self._on_request_exception)
            app_config.before_send.append(self._make_before_send_hook())
            app_config.on_shutdown.append(self._flush_open_spans)

        if self._config.configure_logging or self._config.logging_config is not None:
            started_app = object()
            app_config.on_startup.append(functools.partial(self._install_log_handler, started_app))
            app_config.on_shutdown.append(functools.partial(self._remove_log_handler, started_app))

        if self._config.request_logging_config is not None and app_config.request_logging_config is None:
            app_config.request_logging_config = self._config.request_logging_config

        return app_config

    def on_open_span_evicted(self, key: int, span: OpenSpanInfo) -> None:
        """Handle an open request span evicted before normal completion.

        Invoked outside the open-span lock and before any replacement span is started or
        inserted. Subclasses may override this method, or callers may pass an
        ``on_open_span_evicted`` callback to ``TelemetryPlugin``.
        """
        if self._on_open_span_evicted_cb is not None:
            self._on_open_span_evicted_cb(key, span)

    def _install_log_handler(self, started_app: object) -> None:
        """Attach one LogHandler to the root logger when the first application using this plugin starts."""
        with self._logging_lock:
            self._logging_apps.add(started_app)
            if self._log_handler is None:
                self._log_handler = (self._config.logging_config or LoggingConfig()).configure_stdlib()

    def _remove_log_handler(self, started_app: object) -> None:
        """Detach and close the LogHandler once the last started application using this plugin shuts down."""
        with self._logging_lock:
            self._logging_apps.discard(started_app)
            if self._logging_apps:
                return
            handler, self._log_handler = self._log_handler, None
        if handler is not None:
            logging.getLogger().removeHandler(handler)
            handler.close()

    def _evict_entries(self, entries: "list[tuple[int, _OpenSpanEntry]]", now_ns: int) -> None:
        """Finalize evicted OpenTelemetry spans/metrics and invoke the eviction hook outside the lock."""
        otel = self._otel
        for evicted_key, entry in entries:
            if otel is not None:
                if entry.sdk_span is not None:
                    try:
                        entry.sdk_span.set_attribute("vertebra.span.evicted", True)
                    except Exception:
                        _logger.debug("Failed to mark evicted OpenTelemetry span", exc_info=True)
                    try:
                        entry.sdk_span.end(end_time=now_ns)
                    except Exception:
                        _logger.debug("Failed to end evicted OpenTelemetry span", exc_info=True)
                if entry.active_counted:
                    try:
                        otel.dec_active_requests(entry.method)
                    except Exception:
                        _logger.debug("Failed to decrement active request counter on eviction", exc_info=True)
            try:
                self.on_open_span_evicted(evicted_key, entry.to_info())
            except Exception:
                _logger.warning("Open-span eviction callback failed", exc_info=True)

    def _flush_open_spans(self) -> None:
        """Evict and finalize any spans still held open when the application shuts down."""
        if not self._open_spans:
            return
        with self._open_spans_lock:
            remaining = list(self._open_spans.items())
            self._open_spans.clear()
        if remaining:
            self._evict_entries(remaining, self._clock_ns())

    def _on_request_exception(self, exc: BaseException, request: Any) -> None:
        """Record an unhandled request exception on the active OpenTelemetry span."""
        if request is None or not self._open_spans:
            return
        with self._open_spans_lock:
            opened = self._open_spans.get(id(request))
        if opened is None or opened.request_id != request.request_id:
            return
        opened.error_type = type(exc).__qualname__
        if opened.sdk_span is not None:
            try:
                opened.sdk_span.record_exception(exc)
            except Exception:
                _logger.debug("Failed to record exception on OpenTelemetry span", exc_info=True)

    def _pop_evictions_locked(
        self,
        key: int,
        capacity: int,
    ) -> "list[tuple[int, _OpenSpanEntry]]":
        """Pop any displaced same-key or oldest over-capacity entries while holding ``_open_spans_lock``."""
        open_spans = self._open_spans
        evicted: list[tuple[int, _OpenSpanEntry]] = []
        replaced = open_spans.pop(key, None)
        if replaced is not None:
            evicted.append((key, replaced))
        while len(open_spans) >= capacity:
            evicted.append(open_spans.popitem(last=False))
        return evicted

    def _evict_before_insert(self, key: int, capacity: int, now_ns: int) -> None:
        """Evict any displaced same-key or over-capacity spans outside the lock before starting a new span."""
        if not self._open_spans:
            return
        with self._open_spans_lock:
            evicted = self._pop_evictions_locked(key, capacity)
        if evicted:
            self._evict_entries(evicted, now_ns)

    def _insert_open_span(self, key: int, entry: "_OpenSpanEntry", capacity: int, now_ns: int) -> None:
        """Insert ``entry`` under ``key`` and finalize any raced evictions outside the lock."""
        with self._open_spans_lock:
            evicted = self._pop_evictions_locked(key, capacity)
            self._open_spans[key] = entry
        if evicted:
            self._evict_entries(evicted, now_ns)

    def _open_request_span(self, request: Request) -> bool:
        """Open the request span as the first application guard, before other guards and the handler.

        The request id, span context, parent span id, and start time are kept under ``id(request)``
        until the before_send hook closes the span. Any displaced same-key or over-capacity entry is
        evicted and finalized outside the lock before starting or inserting the new span.
        """
        if self._excluded_paths and self._normalize_path(request.path) in self._excluded_paths:
            return True
        key = id(request)
        open_spans = self._open_spans
        capacity = max(1, self._config.open_span_capacity)
        start_ns = self._clock_ns()
        otel = self._otel

        if otel is None or not self._config.record_http_spans:
            parent = self._parse_inbound_context(request)
            parent_span_id = parent.span_id if parent is not None else None
            context = parent.new_child() if parent is not None else TraceContext.generate()
            entry = _OpenSpanEntry(
                request_id=request.request_id,
                handler_id=request.handler_id,
                context=context,
                parent_span_id=parent_span_id,
                start_ns=start_ns,
                method="",
                sdk_span=None,
                active_counted=False,
            )
            with self._open_spans_lock:
                if key not in open_spans and len(open_spans) < capacity:
                    open_spans[key] = entry
                    return True
                evicted = self._pop_evictions_locked(key, capacity)
            if evicted:
                self._evict_entries(evicted, start_ns)
            self._insert_open_span(key, entry, capacity, start_ns)
            return True

        self._evict_before_insert(key, capacity, start_ns)

        parent = self._parse_inbound_context(request)
        parent_span_id = parent.span_id if parent is not None else None
        method = request.method
        context_opt: TraceContext | None = None
        sdk_span: Any = None
        active_counted = False

        if otel.provider_ready():
            try:
                sdk_span = otel.start_server_span(method, parent, start_ns)
                derived = otel.to_native_context(sdk_span.get_span_context())
                if derived is not None and derived != parent:
                    context_opt = derived
            except Exception:
                _logger.debug("Failed to start OpenTelemetry server span", exc_info=True)
        if otel.meter_ready():
            try:
                otel.inc_active_requests(method)
                active_counted = True
            except Exception:
                _logger.debug("Failed to increment active request counter", exc_info=True)

        resolved_context = (
            context_opt
            if context_opt is not None
            else (parent.new_child() if parent is not None else TraceContext.generate())
        )

        entry = _OpenSpanEntry(
            request_id=request.request_id,
            handler_id=request.handler_id,
            context=resolved_context,
            parent_span_id=parent_span_id,
            start_ns=start_ns,
            method=method,
            sdk_span=sdk_span,
            active_counted=active_counted,
        )

        self._insert_open_span(key, entry, capacity, start_ns)
        return True

    def _provide_trace_context(self, request: Request | None = None) -> Generator[TraceContext, None, None]:
        """Yield the context the request guard opened and bind it as current for the request scope.

        A context is created here only when no guard opened one for the request: span recording and
        header propagation are both disabled, or the dependency is resolved outside dispatch.
        """
        opened: _OpenSpanEntry | None = None
        if request is not None and self._open_spans:
            with self._open_spans_lock:
                opened = self._open_spans.get(id(request))
            if opened is not None and opened.request_id != request.request_id:
                opened = None
        context = opened.context if opened is not None else self._start_context(request)[0]
        sdk_span = opened.sdk_span if opened is not None else None
        token = TraceContext.set_current(context)
        sdk_scope = self._otel.activate_span(sdk_span) if (self._otel is not None and sdk_span is not None) else None
        if sdk_scope is not None:
            sdk_scope.__enter__()
        try:
            yield context
        finally:
            try:
                if sdk_scope is not None:
                    sdk_scope.__exit__(None, None, None)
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
        parse_inbound_context = self._parse_inbound_context
        append_trace_header = self._append_trace_header
        evict_entries = self._evict_entries
        otel = self._otel
        excluded_paths = self._excluded_paths
        normalize_path = self._normalize_path

        def finalize_request_span(request: Any, status: int, response: Any | None) -> bytes | None:
            """Finalize the span opened for ``request`` and optionally propagate ``traceparent``.

            Requests whose path is listed in ``TelemetryConfig.exclude_paths`` are left untouched.
            When ``response`` is ``None`` and ``propagate_trace_headers`` is enabled, returns the
            compact binary ``traceparent`` header frame for direct-submit responses.
            """
            if excluded_paths and normalize_path(request.path) in excluded_paths:
                return None
            label = label_for(request)
            opened: _OpenSpanEntry | None = None
            stale_evicted: tuple[int, _OpenSpanEntry] | None = None
            req_key = id(request)
            candidate: _OpenSpanEntry | None = None
            if open_spans:
                with open_spans_lock:
                    candidate = open_spans.pop(req_key, None)
            if candidate is not None:
                if candidate.request_id == request.request_id and candidate.handler_id == request.handler_id:
                    opened = candidate
                else:
                    stale_evicted = (req_key, candidate)
            end_ns = clock_ns()
            if stale_evicted is not None:
                evict_entries([stale_evicted], end_ns)

            method = request.method
            if opened is None:
                context, parent_span_id, start_ns, sdk_span, active_counted, error_type, open_method = (
                    _resolve_unopened_span(
                        otel,
                        request,
                        label,
                        method,
                        end_ns,
                        record_spans,
                        parse_inbound_context,
                    )
                )
            else:
                context = opened.context
                parent_span_id = opened.parent_span_id
                start_ns = opened.start_ns
                sdk_span = opened.sdk_span
                active_counted = opened.active_counted
                error_type = opened.error_type
                open_method = opened.method

            if record_spans:
                route = label.partition(" ")[2] if label is not None else None
                span_name = label or method
                duration_ns = max(0, end_ns - start_ns)
                attributes = {
                    "service.name": service_name,
                    "http.method": method,
                    "http.target": request.path,
                    "http.status_code": status,
                }
                if route is not None:
                    attributes["http.route"] = route
                record_span(
                    span_name,
                    context.trace_id,
                    context.span_id,
                    parent_span_id,
                    start_ns,
                    duration_ns,
                    status,
                    attributes,
                )
                if otel is not None:
                    resolved_error_type = error_type or (str(status) if status >= 500 else None)
                    metric_attrs = _record_request_metrics(
                        otel,
                        method=method,
                        status=status,
                        route=route,
                        error_type=resolved_error_type,
                        duration_ns=duration_ns,
                    )
                    _finish_otel_span(
                        otel,
                        sdk_span,
                        span_name=span_name,
                        method=method,
                        path=request.path,
                        status=status,
                        route=route,
                        error_type=resolved_error_type,
                        end_ns=end_ns,
                        active_counted=active_counted,
                        open_method=open_method,
                        record_spans=True,
                        base_attrs=metric_attrs,
                    )
            elif otel is not None:
                _finish_otel_span(
                    otel,
                    sdk_span,
                    span_name=label or method,
                    method=method,
                    path=request.path,
                    status=status,
                    route=None,
                    error_type=None,
                    end_ns=end_ns,
                    active_counted=active_counted,
                    open_method=open_method,
                    record_spans=False,
                    base_attrs=None,
                )

            if propagate:
                return _format_traceparent_header(context, response, append_trace_header)
            return None

        def propagate_direct_headers(request: Any, response: Any) -> None:
            """Propagate ``traceparent`` onto a direct-submit or streaming header carrier without closing the span."""
            if not propagate or response is None:
                return
            if excluded_paths and normalize_path(request.path) in excluded_paths:
                return
            req_key = id(request)
            opened: _OpenSpanEntry | None = None
            if open_spans:
                with open_spans_lock:
                    candidate = open_spans.get(req_key)
                    if candidate is not None and candidate.request_id == request.request_id:
                        opened = candidate
            if opened is not None:
                traceparent = opened.context.format()
            else:
                parent = parse_inbound_context(request)
                context = parent.new_child() if parent is not None else TraceContext.generate()
                traceparent = context.format()
            if isinstance(response, NativeResponse):
                response.set_header_if_absent("traceparent", traceparent)
            else:
                append_trace_header(response, traceparent)

        def record_direct_error(request: Any, exc: BaseException) -> None:
            """Record a streaming failure on the active span before completion finalization."""
            self._on_request_exception(exc, request)

        return mark_observation_before_send(
            _RequestSpanHook(
                finalize_request_span,
                propagate_direct_headers,
                record_direct_error,
                emits_headers=propagate,
            ),
            emits_headers=propagate,
        )

    @staticmethod
    def _normalize_path(path: str) -> str:
        """Return ``path`` without a trailing slash, keeping the root path as ``/``."""
        return path.rstrip("/") or "/"

    @staticmethod
    def _alias_trace_context(context: TypeDependency[TraceContext]) -> TraceContext:
        """Resolve the named ``trace_context`` key to the typed TraceContext dependency."""
        return context

    @staticmethod
    def _parse_inbound_context(request: Request | None) -> TraceContext | None:
        """Parse an inbound W3C ``traceparent`` header from ``request``, if present and valid."""
        inbound = request.headers.get("traceparent") if request is not None else None
        return TraceContext.parse(inbound) if inbound else None

    @staticmethod
    def _start_context(request: Request | None) -> tuple[TraceContext, str | None]:
        """Return a span context for ``request`` and the parent span id from its inbound ``traceparent``."""
        parsed = TelemetryPlugin._parse_inbound_context(request)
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


class _OpenSpanEntry:
    """Mutable in-flight span metadata tracked between request guard and before_send."""

    __slots__ = (
        "active_counted",
        "context",
        "error_type",
        "handler_id",
        "method",
        "parent_span_id",
        "request_id",
        "sdk_span",
        "start_ns",
    )

    def __init__(
        self,
        *,
        request_id: int,
        handler_id: int,
        context: TraceContext,
        parent_span_id: str | None,
        start_ns: int,
        method: str,
        sdk_span: Any = None,
        active_counted: bool = False,
    ) -> None:
        self.request_id = request_id
        self.handler_id = handler_id
        self.context = context
        self.parent_span_id = parent_span_id
        self.start_ns = start_ns
        self.method = method
        self.sdk_span = sdk_span
        self.active_counted = active_counted
        self.error_type: str | None = None

    def to_info(self) -> OpenSpanInfo:
        """Return an immutable ``OpenSpanInfo`` snapshot for eviction hooks."""
        return OpenSpanInfo(
            request_id=self.request_id,
            context=self.context,
            parent_span_id=self.parent_span_id,
            start_ns=self.start_ns,
        )


class _HttpOpenTelemetry:
    """Lazy OpenTelemetry tracer and meter bridge for HTTP server request spans."""

    __slots__ = (
        "_active_requests",
        "_context_cls",
        "_follows_global",
        "_meter_follows_global",
        "_meter_internal",
        "_meter_ready",
        "_metrics",
        "_placeholder_meters",
        "_placeholder_providers",
        "_ready",
        "_request_duration",
        "_trace",
        "_tracer",
    )

    def __init__(self, tracer_provider: Any | None, meter_provider: Any | None) -> None:
        self._trace = ensure_module("opentelemetry.trace", package="opentelemetry-api")
        self._metrics = ensure_module("opentelemetry.metrics", package="opentelemetry-api")
        otel_context = ensure_module("opentelemetry.context", package="opentelemetry-api")
        self._context_cls = otel_context.Context

        self._tracer = self._trace.get_tracer("vertebra.http", tracer_provider=tracer_provider)
        self._placeholder_providers = (self._trace.ProxyTracerProvider, self._trace.NoOpTracerProvider)
        self._follows_global = tracer_provider is None or isinstance(tracer_provider, self._trace.ProxyTracerProvider)
        self._ready = not self._follows_global and not isinstance(tracer_provider, self._trace.NoOpTracerProvider)
        if self._follows_global:
            self._trace.get_tracer_provider()
            self.provider_ready()

        self._meter_internal = getattr(self._metrics, "_internal", None)
        proxy_meter_cls = getattr(self._meter_internal, "_ProxyMeterProvider", None)
        noop_meter_cls = getattr(self._metrics, "NoOpMeterProvider", None)
        self._placeholder_meters: tuple[type, ...] = tuple(
            cls for cls in (proxy_meter_cls, noop_meter_cls) if isinstance(cls, type)
        )
        self._meter_follows_global = meter_provider is None or (
            isinstance(proxy_meter_cls, type) and isinstance(meter_provider, proxy_meter_cls)
        )
        self._meter_ready = not self._meter_follows_global and not (
            isinstance(noop_meter_cls, type) and isinstance(meter_provider, noop_meter_cls)
        )
        meter = self._metrics.get_meter("vertebra.http", meter_provider=meter_provider)
        if self._meter_follows_global:
            self._metrics.get_meter_provider()
            self.meter_ready()

        self._active_requests = meter.create_up_down_counter("http.server.active_requests", unit="{request}")
        self._request_duration = meter.create_histogram("http.server.request.duration", unit="s")

    @staticmethod
    def to_native_context(context: Any) -> TraceContext | None:
        """Convert an OpenTelemetry ``SpanContext`` into a Vertebra ``TraceContext``."""
        if context is None or not context.is_valid:
            return None
        return TraceContext(
            trace_id=f"{context.trace_id:032x}",
            span_id=f"{context.span_id:016x}",
            trace_flags=int(context.trace_flags),
        )

    def provider_ready(self) -> bool:
        """Return whether HTTP spans reach a configured, non-placeholder ``TracerProvider``."""
        if self._ready:
            return True
        if not self._follows_global:
            return False
        if not tracer_provider_ready(self._trace, self._placeholder_providers):
            return False
        self._ready = True
        return True

    def meter_ready(self) -> bool:
        """Return whether HTTP metrics reach a configured, non-placeholder ``MeterProvider``."""
        if self._meter_ready:
            return True
        if not self._meter_follows_global:
            return False
        internal = self._meter_internal
        provider = (
            internal.__dict__.get("_METER_PROVIDER", UNKNOWN_PROVIDER) if internal is not None else UNKNOWN_PROVIDER
        )
        if provider is None:
            return False
        if provider is UNKNOWN_PROVIDER:
            provider = self._metrics.get_meter_provider()
        if self._placeholder_meters and isinstance(provider, self._placeholder_meters):
            return False
        self._meter_ready = True
        return True

    def start_server_span(self, name: str, parent: TraceContext | None, start_ns: int) -> Any:
        """Start an OpenTelemetry ``SERVER`` span without attaching a dangling global context token."""
        parent_context = self._context_cls()
        if parent is not None:
            otel_parent = self._trace.SpanContext(
                trace_id=int(parent.trace_id, 16),
                span_id=int(parent.span_id, 16),
                is_remote=True,
                trace_flags=self._trace.TraceFlags(parent.trace_flags),
            )
            parent_context = self._trace.set_span_in_context(
                self._trace.NonRecordingSpan(otel_parent),
                context=parent_context,
            )
        return self._tracer.start_span(
            name,
            context=parent_context,
            kind=self._trace.SpanKind.SERVER,
            start_time=start_ns,
        )

    def activate_span(self, span: Any) -> AbstractContextManager[Any]:
        """Return a context manager binding ``span`` as current without ending it on exit."""
        try:
            scope: AbstractContextManager[Any] = self._trace.use_span(
                span,
                end_on_exit=False,
                record_exception=False,
                set_status_on_exception=False,
            )
        except TypeError:
            fallback: AbstractContextManager[Any] = self._trace.use_span(span, end_on_exit=False)
            return fallback
        else:
            return scope

    def finish_server_span(
        self,
        span: Any,
        *,
        name: str,
        attributes: dict[str, Any],
        status_code: int,
        end_ns: int,
    ) -> None:
        """Update span name, HTTP attributes, and error status, then end the span."""
        try:
            span.update_name(name)
            span.set_attributes(attributes)
            if status_code >= 500:
                span.set_status(self._trace.StatusCode.ERROR)
        finally:
            span.end(end_time=end_ns)

    def inc_active_requests(self, method: str) -> None:
        """Increment ``http.server.active_requests`` for an incoming HTTP request."""
        self._active_requests.add(1, {"http.request.method": method})

    def dec_active_requests(self, method: str) -> None:
        """Decrement ``http.server.active_requests`` when an HTTP request closes or is evicted."""
        self._active_requests.add(-1, {"http.request.method": method})

    def record_request_duration(self, duration_seconds: float, attributes: dict[str, Any]) -> None:
        """Record ``http.server.request.duration`` in seconds."""
        self._request_duration.record(duration_seconds, attributes)


class _RequestSpanHook:
    """Callable before_send hook that also handles direct-submit streaming headers and span cleanup."""

    __slots__ = (
        "__vertebra_observation_emits_headers__",
        "__vertebra_observation_only__",
        "_finalize",
        "_propagate_headers",
        "_record_error",
    )

    def __init__(
        self,
        finalize: Callable[[Any, int, Any | None], bytes | None],
        propagate_headers: Callable[[Any, Any], None] | None = None,
        record_error: Callable[[Any, BaseException], None] | None = None,
        *,
        emits_headers: bool = False,
    ) -> None:
        self._finalize = finalize
        self._propagate_headers = propagate_headers
        self._record_error = record_error
        self.__vertebra_observation_only__ = True
        self.__vertebra_observation_emits_headers__ = emits_headers

    def __call__(self, response: Any, request: Any) -> None:
        """Close the open request span for a buffered response and propagate trace headers."""
        self._finalize(request, response.status, response)

    def on_direct_headers(self, response: Any, request: Any) -> None:
        """Propagate trace headers before flushing a streaming or direct-submit response without closing the span."""
        if self._propagate_headers is not None:
            self._propagate_headers(request, response)

    def on_direct_error(self, request: Any, exc: BaseException) -> None:
        """Record a mid-stream error on the active request span."""
        if self._record_error is not None:
            self._record_error(request, exc)

    def on_direct_submit(self, request: Any, status_code: int) -> bytes | None:
        """Close the open request span for a direct-submit response and return compact traceparent bytes if enabled."""
        return self._finalize(request, status_code, None)


def _resolve_unopened_span(
    otel: _HttpOpenTelemetry | None,
    request: Any,
    label: str | None,
    method: str,
    end_ns: int,
    record_spans: bool,
    parse_inbound_context: Callable[[Request | None], TraceContext | None],
) -> tuple[TraceContext, str | None, int, Any, bool, str | None, str]:
    """Build span metadata when finalizing a request that had no open guard entry."""
    parent = parse_inbound_context(request)
    parent_span_id = parent.span_id if parent is not None else None
    sdk_span: Any = None
    context: TraceContext | None = None
    if otel is not None and record_spans and otel.provider_ready():
        try:
            sdk_span = otel.start_server_span(label or method, parent, end_ns)
            derived = otel.to_native_context(sdk_span.get_span_context())
            if derived is not None and derived != parent:
                context = derived
        except Exception:
            _logger.debug("Failed to start OpenTelemetry server span during finalization", exc_info=True)
    if context is None:
        context = parent.new_child() if parent is not None else TraceContext.generate()
    return context, parent_span_id, end_ns, sdk_span, False, None, method


def _record_request_metrics(
    otel: _HttpOpenTelemetry,
    *,
    method: str,
    status: int,
    route: str | None,
    error_type: str | None,
    duration_ns: int,
) -> dict[str, Any] | None:
    """Record request duration metrics when the meter provider is ready and return the metric attributes."""
    if not otel.meter_ready():
        return None
    metric_attrs: dict[str, Any] = {
        "http.request.method": method,
        "http.response.status_code": status,
    }
    if route is not None:
        metric_attrs["http.route"] = route
    if error_type is not None:
        metric_attrs["error.type"] = error_type
    try:
        otel.record_request_duration(duration_ns / 1_000_000_000.0, metric_attrs)
    except Exception:
        _logger.debug("Failed to record HTTP request duration metric", exc_info=True)
    return metric_attrs


def _finish_otel_span(
    otel: _HttpOpenTelemetry,
    sdk_span: Any,
    *,
    span_name: str,
    method: str,
    path: str,
    status: int,
    route: str | None,
    error_type: str | None,
    end_ns: int,
    active_counted: bool,
    open_method: str,
    record_spans: bool,
    base_attrs: dict[str, Any] | None,
) -> None:
    """Finish an OpenTelemetry span and decrement the active request counter with logged error isolation."""
    if sdk_span is not None:
        if record_spans:
            if base_attrs is not None:
                otel_attrs = {**base_attrs, "url.path": path}
            else:
                otel_attrs = {
                    "http.request.method": method,
                    "http.response.status_code": status,
                    "url.path": path,
                }
                if route is not None:
                    otel_attrs["http.route"] = route
                if error_type is not None:
                    otel_attrs["error.type"] = error_type
            try:
                otel.finish_server_span(
                    sdk_span,
                    name=span_name,
                    attributes=otel_attrs,
                    status_code=status,
                    end_ns=end_ns,
                )
            except Exception:
                _logger.debug("Failed to finish OpenTelemetry server span", exc_info=True)
        else:
            try:
                sdk_span.end(end_time=end_ns)
            except Exception:
                _logger.debug("Failed to end OpenTelemetry server span", exc_info=True)
    if active_counted:
        try:
            otel.dec_active_requests(open_method)
        except Exception:
            _logger.debug("Failed to decrement active request counter", exc_info=True)


def _format_traceparent_header(
    context: TraceContext,
    response: Any | None,
    append_trace_header: Callable[[Any, str], None],
) -> bytes | None:
    """Attach ``traceparent`` to ``response`` or return its compact binary direct-submit frame."""
    traceparent = context.format()
    if response is not None:
        if isinstance(response, NativeResponse):
            response.set_header_if_absent("traceparent", traceparent)
        else:
            append_trace_header(response, traceparent)
        return None
    encoded = traceparent.encode("ascii")
    if len(encoded) == 55:
        return b"\x0btraceparent\x37\x00" + encoded
    return b"\x0btraceparent" + len(encoded).to_bytes(2, "little") + encoded
