"""Centralized log configuration for Vertebra CLI.

Configures logging based on mode (dev/prod) and format (auto/plain/json).
"""

import logging
import os
import sys
from datetime import UTC, datetime
from typing import Any

from rich.console import Console
from rich.logging import RichHandler

from vertebra.telemetry.logger import (
    VALID_LOG_FORMATS,
    _parse_strict_bool,
    _resolve_log_level,
)
from vertebra.utils.serializers import encode_json, encode_json_bytes

__all__ = (
    "JsonFormatter",
    "StructuredFormatter",
    "configure_logging",
    "configure_logging_from_env",
    "extract_extra_fields",
)

_CONTEXT_FIELDS = ("request_id", "method", "path", "trace_id", "span_id")
_DEV_ENV_VALUES = frozenset({"1", "true", "yes", "on"})
_STANDARD_LOG_RECORD_ATTRS: frozenset[str] = frozenset(
    logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys()
) | {"message", "asctime", "color_message", "taskName"}
_JSON_RESERVED_FIELDS: frozenset[str] = frozenset({"ts", "level", "logger", "msg", "exception", "stack_info"})
_TEXT_RESERVED_FIELDS: frozenset[str] = frozenset(
    {"timestamp", "level", "logger", "message", "exception", "stack_info"}
)


class StructuredFormatter(logging.Formatter):
    """Plain-text structured formatter for production logs.

    Format: ``YYYY-MM-DD HH:MM:SS.mmm | LEVEL    | logger.name | message``

    Non-reserved ``extra=`` attributes are appended as ``key=value`` pairs on
    the header line. Exception tracebacks and stack info follow the header
    line as plain Python text.
    """

    _LEVEL_WIDTH = 8

    def format(self, record: logging.LogRecord) -> str:
        """Format a log record into structured plain text."""
        ts = datetime.fromtimestamp(record.created, tz=UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        level = record.levelname.ljust(self._LEVEL_WIDTH)
        line = f"{ts} | {level} | {record.name} | {record.getMessage()}"
        extra_suffix = _format_extra_suffix(record)
        if extra_suffix:
            line = f"{line} | {extra_suffix}"
        if record.exc_info and record.exc_info[1] is not None:
            record.exc_text = record.exc_text or self.formatException(record.exc_info)
            line = f"{line}\n{record.exc_text}"
        if record.stack_info:
            line = f"{line}\n{self.formatStack(record.stack_info)}"
        return line


class JsonFormatter(logging.Formatter):
    """JSON structured formatter for production log ingestion."""

    def format(self, record: logging.LogRecord) -> str:
        """Format a log record as a JSON string."""
        ts = datetime.fromtimestamp(record.created, tz=UTC).isoformat()
        entry: dict[str, Any] = {
            "ts": ts,
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info and record.exc_info[1] is not None:
            entry["exception"] = self.formatException(record.exc_info)
        if record.stack_info:
            entry["stack_info"] = self.formatStack(record.stack_info)
        entry.update(extract_extra_fields(record, reserved=_JSON_RESERVED_FIELDS))
        try:
            return encode_json(entry)
        except TypeError:
            return encode_json({key: _json_safe_value(value) for key, value in entry.items()})


def extract_extra_fields(record: logging.LogRecord, *, reserved: frozenset[str]) -> dict[str, Any]:
    """Extract non-standard, non-reserved ``extra=`` attributes from a log record.

    Args:
        record: The log record to inspect.
        reserved: Field names owned by the caller that must not be overwritten.

    Returns:
        A mapping of user-supplied extra attribute names to non-``None`` values.
    """
    extras: dict[str, Any] = {
        key: value
        for key, value in record.__dict__.items()
        if key not in _STANDARD_LOG_RECORD_ATTRS
        and key not in reserved
        and not key.startswith("_")
        and value is not None
    }
    for field in _CONTEXT_FIELDS:
        if field not in reserved and field not in extras:
            value = getattr(record, field, None)
            if value is not None:
                extras[field] = value
    return extras


def configure_logging(
    *,
    level: str = "info",
    mode: str = "dev",
    log_format: str = "auto",
    tracebacks_show_locals: bool = False,
    rich_tracebacks: bool = False,
    preserve_user_handlers: bool = False,
) -> None:
    """Configure the root logger for Vertebra.

    Args:
        level: Log level name (trace, debug, info, warn, warning, error, critical).
        mode: ``"dev"`` for Rich output, ``"prod"`` for structured text.
        log_format: ``"auto"`` (mode-based), ``"plain"`` (structured text),
            ``"json"`` (JSON lines), or ``"rich"`` (Rich console output).
        tracebacks_show_locals: Show frame locals in Rich tracebacks.
        rich_tracebacks: Render boxed Rich tracebacks instead of plain
            Python tracebacks in Rich output.
        preserve_user_handlers: Leave the root logger untouched when it
            already carries a handler other than ``logging.NullHandler``.

    Raises:
        ValueError: If ``level`` is not in ``VALID_LOG_LEVELS`` or ``log_format``
            is not in ``VALID_LOG_FORMATS``.
    """
    effective_format = log_format.strip().lower()
    if effective_format not in VALID_LOG_FORMATS:
        msg = f"Unsupported log format {log_format!r}; expected one of {sorted(VALID_LOG_FORMATS)}"
        raise ValueError(msg)
    log_level = _resolve_log_level(level)

    root = logging.getLogger()
    if preserve_user_handlers and _has_user_handlers(root):
        return
    root.handlers.clear()
    root.setLevel(log_level)

    if effective_format == "auto":
        effective_format = "rich" if mode == "dev" else "plain"

    handler: logging.Handler
    if effective_format == "rich":
        handler = RichHandler(
            console=Console(stderr=True, highlight=False),
            show_path=False,
            show_time=True,
            rich_tracebacks=rich_tracebacks,
            tracebacks_show_locals=tracebacks_show_locals,
            markup=True,
            log_time_format="[%H:%M:%S]",
        )
        handler.setFormatter(_RichExtraFormatter())
    else:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(JsonFormatter() if effective_format == "json" else StructuredFormatter())
    handler.setLevel(log_level)
    root.addHandler(handler)


def _is_user_handler(handler: logging.Handler) -> bool:
    """Return True for non-null handlers not owned by pytest capture machinery."""
    return not isinstance(handler, logging.NullHandler) and not type(handler).__module__.startswith("_pytest")


def _has_user_handlers(root: logging.Logger) -> bool:
    """Return True when root or any non-internal named logger carries a user handler."""
    if any(_is_user_handler(handler) for handler in root.handlers):
        return True
    for entry in list(logging.Logger.manager.loggerDict.values()):
        if not isinstance(entry, logging.Logger):
            continue
        if entry.name in {"vertebra", "litestar"} or entry.name.startswith(("vertebra.", "litestar.", "_pytest")):
            continue
        if any(_is_user_handler(handler) for handler in entry.handlers):
            return True
    return False


def configure_logging_from_env(*, preserve_user_handlers: bool = True) -> None:
    """Configure the root logger from ``VERTEBRA_LOG_*`` environment variables.

    Reads ``VERTEBRA_LOG_LEVEL`` (default ``"info"``), ``VERTEBRA_LOG_FORMAT``
    (default ``"auto"``), ``VERTEBRA_DEV`` (``"1"``, ``"true"``, ``"yes"``, or ``"on"`` selects
    dev mode, anything else selects prod mode), ``VERTEBRA_RICH_TRACEBACKS`` (default ``False``),
    and ``VERTEBRA_TRACEBACKS_SHOW_LOCALS`` (default ``False``).

    Args:
        preserve_user_handlers: Leave the root logger untouched when it
            already carries a handler other than ``logging.NullHandler``.
    """
    dev = os.environ.get("VERTEBRA_DEV", "").strip().lower() in _DEV_ENV_VALUES
    rich_tracebacks = _parse_strict_bool(
        os.environ.get("VERTEBRA_RICH_TRACEBACKS", False),
        field="VERTEBRA_RICH_TRACEBACKS",
    )
    tracebacks_show_locals = _parse_strict_bool(
        os.environ.get("VERTEBRA_TRACEBACKS_SHOW_LOCALS", False),
        field="VERTEBRA_TRACEBACKS_SHOW_LOCALS",
    )
    configure_logging(
        level=os.environ.get("VERTEBRA_LOG_LEVEL", "info"),
        mode="dev" if dev else "prod",
        log_format=os.environ.get("VERTEBRA_LOG_FORMAT", "auto"),
        tracebacks_show_locals=tracebacks_show_locals,
        rich_tracebacks=rich_tracebacks,
        preserve_user_handlers=preserve_user_handlers,
    )


class _RichExtraFormatter(logging.Formatter):
    """Lightweight formatter that appends user ``extra=`` pairs for ``RichHandler``."""

    def formatMessage(self, record: logging.LogRecord) -> str:
        """Format the record message with non-reserved ``extra=`` ``key=value`` pairs."""
        message = super().formatMessage(record)
        extra_suffix = _format_extra_suffix(record)
        if not extra_suffix:
            return message
        return f"{message} | {extra_suffix}" if message else extra_suffix


def _format_extra_suffix(record: logging.LogRecord) -> str:
    """Render non-reserved extra record attributes as space-separated ``key=value`` pairs."""
    extras = extract_extra_fields(record, reserved=_TEXT_RESERVED_FIELDS)
    if not extras:
        return ""
    return " ".join(f"{key}={_format_extra_value(value)}" for key, value in extras.items())


def _format_extra_value(value: Any) -> str:
    """Format an extra log attribute value cleanly for single-line text logs."""
    text = str(value)
    if not text or any(ch.isspace() for ch in text) or "=" in text or '"' in text:
        escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "\\r")
        return f'"{escaped}"'
    return text


def _json_safe_value(value: Any) -> Any:
    """Convert unencodable values into JSON-safe representations."""
    try:
        encode_json_bytes(value)
    except TypeError:
        if isinstance(value, dict):
            return {str(key): _json_safe_value(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [_json_safe_value(item) for item in value]
        return str(value)
    return value
