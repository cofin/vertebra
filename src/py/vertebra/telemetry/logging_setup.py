"""Centralized zero-dependency log configuration for Vertebra.

Configures logging based on mode (dev/prod) and format (auto/plain/json/pretty).
"""

import logging
import os
import sys
import traceback
from datetime import UTC, datetime
from typing import Any

from vertebra.telemetry.logger import (
    VALID_LOG_FORMATS,
    append_record_diagnostics,
    format_extra_pairs,
    format_plain_record,
    has_user_handlers,
    json_safe_mapping,
    parse_strict_bool,
    resolve_log_level,
)
from vertebra.telemetry.logger import extract_extra_fields as extract_logger_extra_fields
from vertebra.utils.serializers import encode_json

__all__ = (
    "DevFormatter",
    "JsonFormatter",
    "StructuredFormatter",
    "configure_logging",
    "configure_logging_from_env",
    "extract_extra_fields",
)

_DEV_ENV_VALUES = frozenset({"1", "true", "yes", "on"})
_JSON_RESERVED_FIELDS: frozenset[str] = frozenset({"ts", "level", "logger", "msg", "exception", "stack_info"})
_TEXT_RESERVED_FIELDS: frozenset[str] = frozenset(
    {"timestamp", "level", "logger", "message", "exception", "stack_info"}
)
_ANSI_RESET = "\x1b[0m"
_ANSI_DIM = "\x1b[2m"
_LEVEL_COLORS: dict[str, str] = {
    "TRACE": "\x1b[2m",
    "DEBUG": "\x1b[2m",
    "INFO": "\x1b[36m",
    "WARNING": "\x1b[33m",
    "ERROR": "\x1b[31;1m",
    "CRITICAL": "\x1b[31;1m",
}


def _stderr_uses_color() -> bool:
    """Return True when ANSI colors should be emitted to ``sys.stderr``."""
    if os.environ.get("NO_COLOR") is not None:
        return False
    if os.environ.get("TERM", "").strip().lower() == "dumb":
        return False
    force_color = os.environ.get("FORCE_COLOR", "").strip()
    if force_color and force_color != "0":
        return True
    isatty = getattr(sys.stderr, "isatty", None)
    return bool(callable(isatty) and isatty())


class DevFormatter(logging.Formatter):
    """ANSI-styled formatter for local development logs with optional frame locals."""

    _LEVEL_WIDTH = 8

    def __init__(self, *, tracebacks_show_locals: bool = False, color: bool | None = None) -> None:
        super().__init__()
        self.tracebacks_show_locals = tracebacks_show_locals
        self._color = color

    def _use_color(self) -> bool:
        return _stderr_uses_color() if self._color is None else self._color

    def formatException(self, ei: Any) -> str:
        """Format an exception traceback using ``TracebackException``, optionally including locals."""
        exc_type, exc_value, exc_tb = ei
        te = traceback.TracebackException(
            exc_type,
            exc_value,
            exc_tb,
            capture_locals=self.tracebacks_show_locals,
        )
        formatted = "".join(te.format()).rstrip("\n")
        if not self._use_color():
            return formatted
        lines = formatted.splitlines()
        if lines:
            lines[-1] = f"\x1b[31;1m{lines[-1]}{_ANSI_RESET}"
        return "\n".join(lines)

    def format(self, record: logging.LogRecord) -> str:
        """Format a log record into concise ANSI development output."""
        use_color = self._use_color()
        ts = datetime.fromtimestamp(record.created, tz=UTC).strftime("[%H:%M:%S]")
        level_padded = record.levelname.ljust(self._LEVEL_WIDTH)
        if use_color:
            ts_part = f"{_ANSI_DIM}{ts}{_ANSI_RESET}"
            level_color = _LEVEL_COLORS.get(record.levelname, "")
            level_part = f"{level_color}{level_padded}{_ANSI_RESET}" if level_color else level_padded
            logger_part = f"{_ANSI_DIM}{record.name}{_ANSI_RESET}"
        else:
            ts_part = ts
            level_part = level_padded
            logger_part = record.name

        line = f"{ts_part} {level_part} {logger_part} {record.getMessage()}"
        extra_suffix = format_extra_pairs(extract_extra_fields(record, reserved=_TEXT_RESERVED_FIELDS))
        if extra_suffix:
            suffix_part = f"{_ANSI_DIM}| {extra_suffix}{_ANSI_RESET}" if use_color else f"| {extra_suffix}"
            line = f"{line} {suffix_part}"
        return append_record_diagnostics(line, record, formatter=self, cache_exc_text=True)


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
        return format_plain_record(
            record,
            extras=extract_extra_fields(record, reserved=_TEXT_RESERVED_FIELDS),
            formatter=self,
            cache_exc_text=True,
            level_width=self._LEVEL_WIDTH,
        )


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
        except (TypeError, RecursionError):
            return encode_json(json_safe_mapping(entry))


def extract_extra_fields(record: logging.LogRecord, *, reserved: frozenset[str]) -> dict[str, Any]:
    """Extract non-standard, non-reserved ``extra=`` attributes from a log record.

    Args:
        record: The log record to inspect.
        reserved: Field names owned by the caller that must not be overwritten.

    Returns:
        A mapping of user-supplied extra attribute names to non-``None`` values.
    """
    return extract_logger_extra_fields(record, reserved=reserved, include_context_fields=True)


def configure_logging(
    *,
    level: str = "info",
    mode: str = "dev",
    log_format: str = "auto",
    tracebacks_show_locals: bool = False,
    preserve_user_handlers: bool = False,
) -> None:
    """Configure the root logger for Vertebra.

    Args:
        level: Log level name (trace, debug, info, warn, warning, error, critical).
        mode: ``"dev"`` for ANSI pretty output, ``"prod"`` for structured text.
        log_format: ``"auto"`` (mode-based), ``"plain"`` (structured text),
            ``"json"`` (JSON lines), or ``"pretty"`` (ANSI development output).
        tracebacks_show_locals: Include frame locals in formatted tracebacks.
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
    log_level = resolve_log_level(level)

    root = logging.getLogger()
    if preserve_user_handlers and has_user_handlers(root):
        return
    for existing in tuple(root.handlers):
        root.removeHandler(existing)
        existing.close()
    root.handlers.clear()
    root.setLevel(log_level)

    if effective_format == "auto":
        effective_format = "pretty" if mode == "dev" else "plain"

    handler = logging.StreamHandler(sys.stderr)
    if effective_format == "pretty":
        handler.setFormatter(DevFormatter(tracebacks_show_locals=tracebacks_show_locals))
    elif effective_format == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(StructuredFormatter())
    handler.setLevel(log_level)
    root.addHandler(handler)


def configure_logging_from_env(*, preserve_user_handlers: bool = True) -> None:
    """Configure the root logger from ``VERTEBRA_LOG_*`` environment variables.

    Reads ``VERTEBRA_LOG_LEVEL`` (default ``"info"``), ``VERTEBRA_LOG_FORMAT``
    (default ``"auto"``), ``VERTEBRA_DEV`` (``"1"``, ``"true"``, ``"yes"``, or ``"on"`` selects
    dev mode, anything else selects prod mode), and ``VERTEBRA_TRACEBACKS_SHOW_LOCALS``
    (default ``False``).

    Args:
        preserve_user_handlers: Leave the root logger untouched when it
            already carries a handler other than ``logging.NullHandler``.
    """
    dev = os.environ.get("VERTEBRA_DEV", "").strip().lower() in _DEV_ENV_VALUES
    tracebacks_show_locals = parse_strict_bool(
        _env_or_default("VERTEBRA_TRACEBACKS_SHOW_LOCALS", "false"),
        field="VERTEBRA_TRACEBACKS_SHOW_LOCALS",
    )
    configure_logging(
        level=_env_or_default("VERTEBRA_LOG_LEVEL", "info"),
        mode="dev" if dev else "prod",
        log_format=_env_or_default("VERTEBRA_LOG_FORMAT", "auto"),
        tracebacks_show_locals=tracebacks_show_locals,
        preserve_user_handlers=preserve_user_handlers,
    )


def _env_or_default(name: str, default: str) -> str:
    raw = os.environ.get(name)
    if raw is None:
        return default
    stripped = raw.strip()
    return stripped or default
