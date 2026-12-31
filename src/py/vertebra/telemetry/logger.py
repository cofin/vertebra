"""Non-blocking GIL-releasing structured logger and Litestar LoggingConfig bridge."""

import io
import logging
import logging.config
import time
import tomllib
import traceback
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, Literal, cast, overload

import msgspec

from vertebra import _vertebra
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.config_tools import FALSE_VALUES, TRUE_VALUES
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "TRACE_LEVEL",
    "VALID_LOG_FORMATS",
    "VALID_LOG_LEVELS",
    "LogHandler",
    "LogOverflowPolicy",
    "LogSink",
    "LoggingConfig",
    "RequestLoggingConfig",
    "RequestLoggingOffloadSpec",
)

TRACE_LEVEL: Final[int] = 5
logging.addLevelName(TRACE_LEVEL, "TRACE")

VALID_LOG_FORMATS: Final[frozenset[str]] = frozenset({"auto", "plain", "json", "pretty"})
VALID_LOG_LEVELS: Final[frozenset[str]] = frozenset({"trace", "debug", "info", "warn", "warning", "error", "critical"})

type LogOverflowPolicy = Literal["drop_oldest", "drop_newest", "block"]

_STANDARD_LOG_RECORD_ATTRS: frozenset[str] = frozenset(
    logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys()
) | {"message", "asctime", "color_message", "taskName"}
_CONTEXT_FIELDS: Final[tuple[str, ...]] = ("request_id", "method", "path", "trace_id", "span_id")
_LOG_HANDLER_RESERVED_FIELDS: frozenset[str] = frozenset(
    {"timestamp", "level", "logger", "message", "trace_id", "span_id", "exception", "stack_info"}
)


class RequestLoggingOffloadSpec(msgspec.Struct, frozen=True, gc=False):
    """Framework-neutral structured request/response logging specification for Rust vertebra-http."""

    enabled: bool = True
    request_fields: tuple[str, ...] = ()
    response_fields: tuple[str, ...] = ()
    obfuscate_headers: tuple[str, ...] = ()
    obfuscate_cookies: tuple[str, ...] = ()
    redacted_value: str = "***"
    exclude_paths: tuple[str, ...] = ()
    format: str | None = None


class LoggingConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for Vertebra's non-blocking structured and access logging."""

    level: str = "INFO"
    json_format: bool = True
    queue_capacity: int = 8192
    overflow_policy: LogOverflowPolicy = "drop_oldest"
    access_log_enabled: bool = True
    access_log_format: str = '%h - - "%m %U %H" %s %b "%R" "%A" %D'
    log_format: str = "auto"

    def __post_init__(self) -> None:
        """Validate logging level and format values."""
        normalized_level = self.level.strip().lower()
        if normalized_level not in VALID_LOG_LEVELS:
            msg = f"Unsupported log level {self.level!r}; expected one of {sorted(VALID_LOG_LEVELS)}"
            raise ValueError(msg)
        normalized_format = self.log_format.strip().lower()
        if normalized_format not in VALID_LOG_FORMATS:
            msg = f"Unsupported log format {self.log_format!r}; expected one of {sorted(VALID_LOG_FORMATS)}"
            raise ValueError(msg)

    @classmethod
    def from_pyproject(cls, pyproject_path: str | Path = "pyproject.toml") -> "LoggingConfig":
        """Load [tool.vertebra.logging] settings from pyproject.toml.

        ``log_format`` comes from the ``format`` key when present. Otherwise an
        explicit ``json_format`` selects ``"json"`` or ``"plain"``, and a
        section with neither key keeps ``"auto"``.
        """
        path = Path(pyproject_path)
        if not path.is_file():
            return cls()
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
        section = raw.get("tool", {}).get("vertebra", {}).get("logging", {})
        if not isinstance(section, dict):
            return cls()
        raw_policy = str(section.get("overflow_policy", "drop_oldest"))
        policy_map: dict[str, LogOverflowPolicy] = {
            "drop_oldest": "drop_oldest",
            "drop_newest": "drop_newest",
            "block": "block",
        }
        policy: LogOverflowPolicy = policy_map.get(raw_policy, "drop_oldest")
        json_format = (
            parse_strict_bool(section["json_format"], field="json_format") if "json_format" in section else True
        )
        access_log_enabled = (
            parse_strict_bool(section["access_log_enabled"], field="access_log_enabled")
            if "access_log_enabled" in section
            else True
        )
        if "format" in section:
            raw_format = section["format"]
            log_format = raw_format.strip().lower() if isinstance(raw_format, str) else str(raw_format).strip().lower()
            if log_format not in VALID_LOG_FORMATS:
                msg = f"Unsupported log format {raw_format!r}; expected one of {sorted(VALID_LOG_FORMATS)}"
                raise ValueError(msg)
        elif "json_format" in section:
            log_format = "json" if json_format else "plain"
        else:
            log_format = "auto"
        raw_level = section.get("level", "INFO")
        level = raw_level.strip().upper() if isinstance(raw_level, str) else str(raw_level).strip().upper()
        return cls(
            level=level,
            json_format=json_format,
            queue_capacity=int(section.get("queue_capacity", 8192)),
            overflow_policy=policy,
            access_log_enabled=access_log_enabled,
            access_log_format=str(section.get("access_log_format", '%h - - "%m %U %H" %s %b "%R" "%A" %D')),
            log_format=log_format,
        )

    @staticmethod
    def extract_litestar_formatter(
        logging_config: Any,
    ) -> Callable[[dict[str, Any]], str] | None:
        """Reconstruct the active formatter from a Litestar LoggingConfig or the ``litestar`` logger."""
        if logging_config is None:
            for handler in logging.getLogger("litestar").handlers:
                if not _is_user_handler(handler):
                    continue
                fmt_obj = handler.formatter
                if isinstance(fmt_obj, logging.Formatter):
                    raw_fmt = getattr(fmt_obj, "_fmt", None)
                    if isinstance(raw_fmt, str) and raw_fmt:
                        return _CallableLogFormatter(fmt=raw_fmt, datefmt=fmt_obj.datefmt)
            return None
        formatter_fn = getattr(logging_config, "formatter", None)
        if callable(formatter_fn):
            return cast("Callable[[dict[str, Any]], str]", formatter_fn)
        raw_formatters = getattr(logging_config, "formatters", None)
        formatters = _detach_logging_value(raw_formatters) if raw_formatters is not None else None
        if isinstance(formatters, dict):
            std_cfg = formatters.get("standard") or next(iter(formatters.values()), None)
            if isinstance(std_cfg, dict):
                fmt = std_cfg.get("format", "%(levelname)s - %(asctime)s - %(name)s - %(message)s")
                datefmt = std_cfg.get("datefmt")
                return _CallableLogFormatter(fmt=str(fmt), datefmt=datefmt)
        return _CallableLogFormatter("%(levelname)s - %(asctime)s - %(name)s - %(message)s")

    def resolved_log_format(self) -> Literal["json", "plain"]:
        """Resolve the effective off-GIL handler format from ``log_format`` and ``json_format``."""
        normalized = self.log_format.strip().lower()
        if normalized == "json":
            return "json"
        if normalized in {"plain", "text", "pretty"}:
            return "plain"
        if normalized == "auto":
            return "json" if self.json_format else "plain"
        return "json" if self.json_format else "plain"

    @overload
    def configure_stdlib(
        self,
        root_logger_name: str = "",
        *,
        preserve_user_handlers: Literal[False] = False,
    ) -> "LogHandler": ...

    @overload
    def configure_stdlib(
        self,
        root_logger_name: str = "",
        *,
        preserve_user_handlers: bool,
    ) -> "LogHandler | None": ...

    def configure_stdlib(
        self,
        root_logger_name: str = "",
        *,
        preserve_user_handlers: bool = False,
    ) -> "LogHandler | None":
        """Configure standard library logging to emit through LogSink off-GIL."""
        root = logging.getLogger(root_logger_name)
        if preserve_user_handlers and has_user_handlers(root):
            return None
        for existing in tuple(root.handlers):
            if isinstance(existing, LogHandler):
                root.removeHandler(existing)
                existing.close()
        sink = LogSink(
            capacity=self.queue_capacity,
            overflow_policy=self.overflow_policy,
            target="stdout",
        )
        log_level = resolve_log_level(self.level)
        handler = LogHandler(sink, log_format=self.resolved_log_format())
        handler.setLevel(log_level)
        root.setLevel(log_level)
        root.addHandler(handler)
        return handler

    def to_litestar_config(self) -> Any:
        """Create a Litestar-compatible logging configuration dictionary."""
        return {
            "version": 1,
            "disable_existing_loggers": False,
            "formatters": {
                "standard": {
                    "format": "%(levelname)s - %(name)s - %(message)s",
                },
            },
            "handlers": {
                "default": {
                    "class": "vertebra.telemetry.logger.LogHandler",
                    "level": self.level,
                },
            },
            "loggers": {
                "_root": {
                    "handlers": ["default"],
                    "level": self.level,
                },
            },
        }


class RequestLoggingConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for structured HTTP request and response logging."""

    enabled: bool = True
    request_fields: tuple[str, ...] = (
        "method",
        "path",
        "client_ip",
        "request_id",
        "trace_id",
        "span_id",
    )
    response_fields: tuple[str, ...] = ("status", "body_size", "duration_ms")
    obfuscate_headers: tuple[str, ...] = (
        "authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
        "proxy-authorization",
        "x-vertebra-stream-sentinel",
    )
    obfuscate_cookies: tuple[str, ...] = (
        "session",
        "__host-session",
        "csrf_token",
        "vtb_csrf",
        "__host-vtb-session-binding",
        "inertia_flash",
    )
    obfuscate_body_fields: tuple[str, ...] = (
        "password",
        "secret",
        "token",
        "access_token",
        "refresh_token",
        "api_key",
    )
    redacted_value: str = "***"
    exclude_paths: tuple[str, ...] = ()
    logger_name: str = "vertebra.access"
    log_level: int = logging.INFO
    sink: Callable[[dict[str, Any]], None] | None = None
    format: Literal["json", "text"] = "json"

    def __post_init__(self) -> None:
        """Normalize sequence fields to immutable tuples and validate log format."""
        log_format: object = self.format
        if log_format not in ("json", "text"):
            msg = f"Unsupported RequestLoggingConfig format {self.format!r}"
            raise ValueError(msg)
        for field_name in (
            "request_fields",
            "response_fields",
            "obfuscate_headers",
            "obfuscate_cookies",
            "obfuscate_body_fields",
            "exclude_paths",
        ):
            raw = getattr(self, field_name)
            if not isinstance(raw, tuple):
                msgspec.structs.force_setattr(self, field_name, tuple(raw))

    @property
    def can_offload_to_rust(self) -> bool:
        """Return True when this logging policy can execute natively in Rust without Python fallback."""
        if not self.enabled or self.sink is not None:
            return False
        body_fields = {"body", "request_body", "response_body"}
        if any(field.strip().lower() in body_fields for field in self.request_fields):
            return False
        return not any(field.strip().lower() in body_fields for field in self.response_fields)

    def to_offload_spec(self) -> RequestLoggingOffloadSpec:
        """Convert this configuration into a framework-neutral Rust offload specification."""
        return RequestLoggingOffloadSpec(
            enabled=self.enabled,
            request_fields=self.request_fields,
            response_fields=self.response_fields,
            obfuscate_headers=self.obfuscate_headers,
            obfuscate_cookies=self.obfuscate_cookies,
            redacted_value=self.redacted_value,
            exclude_paths=self.exclude_paths,
            format=self.format,
        )


class LogSink:
    """Bounded non-blocking byte queue backed by vertebra._vertebra.LogSink."""

    def __init__(
        self,
        capacity: int = 8192,
        overflow_policy: LogOverflowPolicy = "drop_oldest",
        target: str = "memory",
        flush_interval_ms: int = 100,
    ) -> None:
        self.capacity = max(1, capacity)
        self.overflow_policy: LogOverflowPolicy = overflow_policy
        self._target = target
        self._flush_interval_ms = flush_interval_ms
        self._native = _vertebra.LogSink(
            target=target,
            capacity=self.capacity,
            overflow_policy=overflow_policy,
            flush_interval_ms=flush_interval_ms,
        )

    @property
    def enqueued_count(self) -> int:
        """Return the number of enqueued log records."""
        return self._native.metrics()[0]

    @property
    def dropped_count(self) -> int:
        """Return the number of dropped log records."""
        return self._native.dropped_count()

    def write_bytes(self, payload: bytes) -> bool:
        """Enqueue pre-encoded UTF-8 JSON bytes without blocking."""
        try:
            self._native.emit(payload)
        except RuntimeError:
            return False
        else:
            return True

    def drain(self) -> list[bytes]:
        """Drain all queued byte payloads."""
        return self._native.drain()

    def flush(self) -> None:
        """Flush the native logger sink."""
        self._native.flush()

    def build_structlog_processor(
        self,
        trace_context_getter: Callable[[], TraceContext | tuple[str | None, str | None] | None] | None = None,
    ) -> Callable[[Any, str, dict[str, Any]], bytes]:
        """Build a final structlog processor that encodes event dicts directly to UTF-8 JSON bytes."""
        getter = trace_context_getter or TraceContext.current

        def _processor(_logger: Any, method_name: str, event_dict: dict[str, Any]) -> bytes:
            event_dict.setdefault("level", method_name.upper())
            event_dict.setdefault("timestamp", time.time())
            ctx = getter()
            if isinstance(ctx, TraceContext):
                event_dict.setdefault("trace_id", ctx.trace_id)
                event_dict.setdefault("span_id", ctx.span_id)
            elif isinstance(ctx, tuple) and len(ctx) == 2:
                trace_id, span_id = ctx
                if trace_id is not None:
                    event_dict.setdefault("trace_id", trace_id)
                if span_id is not None:
                    event_dict.setdefault("span_id", span_id)
            return encode_json_bytes(event_dict)

        return _processor

    def build_structlog_sink(self) -> Callable[[bytes | str | dict[str, Any]], bool]:
        """Build a zero-round-trip structlog sink that accepts pre-encoded UTF-8 JSON bytes directly."""

        def _write(event: bytes | str | dict[str, Any]) -> bool:
            if isinstance(event, bytes):
                return self.write_bytes(event)
            if isinstance(event, str):
                return self.write_bytes(event.encode("utf-8"))
            return self.write_bytes(encode_json_bytes(event))

        return _write


class LogHandler(logging.Handler):
    """Non-blocking logging.Handler encoding log records to UTF-8 JSON or plain text."""

    def __init__(
        self,
        sink: LogSink | None = None,
        *,
        trace_context_getter: Callable[[], TraceContext | tuple[str | None, str | None] | None] | None = None,
        log_format: str = "json",
    ) -> None:
        super().__init__()
        self.sink = sink or LogSink()
        self._trace_context_getter = trace_context_getter or TraceContext.current
        self.log_format: Literal["json", "plain"] = _normalize_log_handler_format(log_format)

    def emit(self, record: logging.LogRecord) -> None:
        """Encode record to UTF-8 JSON or plain text bytes and enqueue into self.sink."""
        if self.log_format == "plain":
            if self.formatter is not None:
                self.sink.write_bytes(self.formatter.format(record).encode("utf-8"))
                return
            trace_id, span_id = self._resolve_trace_context(record)
            extras = extract_extra_fields(record)
            plain_line = format_plain_record(record, trace_id, span_id, extras)
            self.sink.write_bytes(plain_line.encode("utf-8"))
            return

        trace_id, span_id = self._resolve_trace_context(record)
        payload: dict[str, Any] = {
            "timestamp": record.created,
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if trace_id is not None:
            payload["trace_id"] = trace_id
        if span_id is not None:
            payload["span_id"] = span_id
        if record.exc_info and record.exc_info[1] is not None:
            payload["exception"] = _format_exception_text(record, self.formatter)
        if record.stack_info:
            payload["stack_info"] = _format_stack_text(record, self.formatter)
        payload.update(extract_extra_fields(record))
        try:
            encoded = encode_json_bytes(payload)
        except (TypeError, RecursionError):
            encoded = encode_json_bytes(json_safe_mapping(payload))
        self.sink.write_bytes(encoded)

    def _resolve_trace_context(self, record: logging.LogRecord) -> tuple[str | None, str | None]:
        """Extract trace and span identifiers, preferring explicit record fields over ambient context."""
        raw_trace = getattr(record, "trace_id", None)
        raw_span = getattr(record, "span_id", None)
        trace_id = raw_trace if isinstance(raw_trace, str) and raw_trace else None
        span_id = raw_span if isinstance(raw_span, str) and raw_span else None
        if trace_id is not None and span_id is not None:
            return trace_id, span_id
        ctx = self._trace_context_getter()
        ctx_trace: str | None = None
        ctx_span: str | None = None
        if isinstance(ctx, TraceContext):
            ctx_trace = ctx.trace_id
            ctx_span = ctx.span_id
        elif isinstance(ctx, tuple) and len(ctx) == 2:
            ctx_trace, ctx_span = ctx
        return trace_id or ctx_trace, span_id or ctx_span


class _CallableLogFormatter(logging.Formatter):
    """Standard library logging.Formatter that is also callable on event dicts."""

    def __call__(self, record: dict[str, Any] | logging.LogRecord) -> str:
        """Format a structured event dictionary or logging.LogRecord into a string."""
        if isinstance(record, logging.LogRecord):
            return self.format(record)
        level_name = str(record.get("level", "INFO")).strip().upper()
        if level_name == "TRACE":
            level_no = TRACE_LEVEL
        elif level_name == "WARN":
            level_no = logging.WARNING
        else:
            level_no = int(logging.getLevelNamesMapping().get(level_name, logging.INFO))
        log_record = logging.LogRecord(
            name=str(record.get("logger", "vertebra")),
            level=level_no,
            pathname="",
            lineno=0,
            msg=str(record.get("message", record.get("event", ""))),
            args=(),
            exc_info=None,
        )
        return self.format(log_record)


def parse_strict_bool(value: object, *, field: str) -> bool:
    """Parse a boolean or strict boolean token string, rejecting ambiguous values."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in TRUE_VALUES:
            return True
        if normalized in FALSE_VALUES:
            return False
    msg = f"Invalid boolean value for {field}: {value!r}"
    raise ValueError(msg)


def _normalize_log_handler_format(log_format: str) -> Literal["json", "plain"]:
    """Normalize a LogHandler format string into ``json`` or ``plain``."""
    normalized = log_format.strip().lower()
    if normalized in {"plain", "text", "pretty"}:
        return "plain"
    return "json"


def resolve_log_level(level: str) -> int:
    """Resolve a logging level name (including ``TRACE`` and ``WARN``) to its integer threshold."""
    normalized = level.strip().lower()
    if normalized not in VALID_LOG_LEVELS:
        msg = f"Unsupported log level {level!r}; expected one of {sorted(VALID_LOG_LEVELS)}"
        raise ValueError(msg)
    if normalized == "trace":
        return TRACE_LEVEL
    if normalized == "warn":
        return logging.WARNING
    return int(logging.getLevelNamesMapping()[normalized.upper()])


def _detach_logging_value(value: Any) -> Any:
    """Copy ``logging.config`` converting containers into plain builtins and drop stdio ``TextIOWrapper`` refs."""
    if isinstance(value, io.TextIOWrapper):
        return None
    if isinstance(value, (logging.config.ConvertingDict, dict)):
        return {key: _detach_logging_value(item) for key, item in value.items()}
    if isinstance(value, (logging.config.ConvertingList, list)):
        return [_detach_logging_value(item) for item in value]
    if isinstance(value, (logging.config.ConvertingTuple, tuple)):
        return tuple(_detach_logging_value(item) for item in value)
    return value


def _is_user_handler(handler: logging.Handler) -> bool:
    """Return True for non-null handlers not owned by pytest or unittest capture machinery."""
    return not isinstance(handler, logging.NullHandler) and not type(handler).__module__.startswith(
        ("_pytest", "unittest._log")
    )


def has_user_handlers(root: logging.Logger) -> bool:
    """Return True when root or any non-internal named logger carries a user handler."""
    if any(_is_user_handler(handler) for handler in root.handlers):
        return True
    for entry in list(logging.Logger.manager.loggerDict.values()):
        if not isinstance(entry, logging.Logger):
            continue
        if entry.name in {"vertebra", "litestar", "django", "pyasn1"} or entry.name.startswith(
            ("vertebra.", "litestar.", "django.", "pyasn1.", "_pytest")
        ):
            continue
        if any(_is_user_handler(handler) for handler in entry.handlers):
            return True
    return False


def extract_extra_fields(
    record: logging.LogRecord,
    *,
    reserved: frozenset[str] = _LOG_HANDLER_RESERVED_FIELDS,
    include_context_fields: bool = False,
) -> dict[str, Any]:
    """Extract non-standard, non-reserved ``extra=`` attributes from a log record."""
    extras: dict[str, Any] = {
        key: value
        for key, value in record.__dict__.items()
        if key not in _STANDARD_LOG_RECORD_ATTRS
        and key not in reserved
        and not key.startswith("_")
        and value is not None
    }
    if include_context_fields:
        for field in _CONTEXT_FIELDS:
            if field not in reserved and field not in extras:
                value = getattr(record, field, None)
                if value is not None:
                    extras[field] = value
    return extras


def _format_timestamp_ms(created: float) -> str:
    """Format a UNIX epoch timestamp in UTC as ``YYYY-MM-DD HH:MM:SS.mmm``."""
    return datetime.fromtimestamp(created, tz=UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _format_extra_value(value: Any) -> str:
    """Format an extra log attribute value cleanly for single-line text logs."""
    text = str(value)
    if not text or any(ch.isspace() for ch in text) or "=" in text or '"' in text:
        escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "\\r")
        return f'"{escaped}"'
    return text


def format_extra_pairs(extras: Mapping[str, Any]) -> str:
    """Render mapping items as space-separated ``key=value`` pairs."""
    if not extras:
        return ""
    return " ".join(f"{key}={_format_extra_value(value)}" for key, value in extras.items())


def _format_exception_text(
    record: logging.LogRecord,
    formatter: logging.Formatter | None = None,
) -> str:
    """Format ``record.exc_info`` using ``formatter`` when supplied, otherwise ``traceback.format_exception``."""
    exc_info = record.exc_info
    if not exc_info or exc_info[1] is None:
        return ""
    if formatter is not None:
        return formatter.formatException(exc_info)
    return "".join(traceback.format_exception(*exc_info)).rstrip("\n")


def _format_stack_text(
    record: logging.LogRecord,
    formatter: logging.Formatter | None = None,
) -> str:
    """Format ``record.stack_info`` using ``formatter`` when supplied, otherwise ``str``."""
    if not record.stack_info:
        return ""
    if formatter is not None:
        return formatter.formatStack(record.stack_info)
    return str(record.stack_info)


def append_record_diagnostics(
    line: str,
    record: logging.LogRecord,
    *,
    formatter: logging.Formatter | None = None,
    cache_exc_text: bool = False,
) -> str:
    """Append formatted exception traceback and stack info lines to ``line`` when present on ``record``."""
    if record.exc_info and record.exc_info[1] is not None:
        exc_text = record.exc_text or _format_exception_text(record, formatter)
        if cache_exc_text:
            record.exc_text = exc_text
        line = f"{line}\n{exc_text}"
    if record.stack_info:
        line = f"{line}\n{_format_stack_text(record, formatter)}"
    return line


def format_plain_record(
    record: logging.LogRecord,
    trace_id: str | None = None,
    span_id: str | None = None,
    extras: Mapping[str, Any] | None = None,
    *,
    formatter: logging.Formatter | None = None,
    cache_exc_text: bool = False,
    level_width: int = 8,
) -> str:
    """Format a log record as structured plain text with extra fields and tracebacks."""
    ts = _format_timestamp_ms(record.created)
    level = record.levelname.ljust(level_width)
    line = f"{ts} | {level} | {record.name} | {record.getMessage()}"
    text_extras: dict[str, Any] = {}
    if trace_id is not None:
        text_extras["trace_id"] = trace_id
    if span_id is not None:
        text_extras["span_id"] = span_id
    if extras:
        text_extras.update(extras)
    extra_suffix = format_extra_pairs(text_extras)
    if extra_suffix:
        line = f"{line} | {extra_suffix}"
    return append_record_diagnostics(line, record, formatter=formatter, cache_exc_text=cache_exc_text)


def json_safe_mapping(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Convert all values in a log payload mapping to JSON-safe representations."""
    return {key: _json_safe_value(value) for key, value in payload.items()}


def _json_safe_value(value: Any, *, _seen: set[int] | None = None) -> Any:
    """Convert unencodable or cyclic values into JSON-safe representations."""
    if isinstance(value, (dict, list, tuple)):
        seen = set() if _seen is None else _seen
        obj_id = id(value)
        if obj_id in seen:
            return "<cycle>"
        seen.add(obj_id)
        try:
            if isinstance(value, dict):
                return {str(key): _json_safe_value(item, _seen=seen) for key, item in value.items()}
            return [_json_safe_value(item, _seen=seen) for item in value]
        finally:
            seen.remove(obj_id)
    try:
        encode_json_bytes(value)
    except TypeError:
        return str(value)
    return value
