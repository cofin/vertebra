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

from vertebra.utils.serializers import encode_json

__all__ = ("JsonFormatter", "StructuredFormatter", "configure_logging", "configure_logging_from_env")

_CONTEXT_FIELDS = ("request_id", "method", "path", "trace_id", "span_id")
_DEV_ENV_VALUES = frozenset({"1", "true", "yes", "on"})


class StructuredFormatter(logging.Formatter):
    """Plain-text structured formatter for production logs.

    Format: ``YYYY-MM-DD HH:MM:SS.mmm | LEVEL    | logger.name | message``

    Exception tracebacks and stack info follow the header line as plain
    Python text.
    """

    _LEVEL_WIDTH = 8

    def format(self, record: logging.LogRecord) -> str:
        """Format a log record into structured plain text."""
        ts = datetime.fromtimestamp(record.created, tz=UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        level = record.levelname.ljust(self._LEVEL_WIDTH)
        line = f"{ts} | {level} | {record.name} | {record.getMessage()}"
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
        for field in _CONTEXT_FIELDS:
            value = getattr(record, field, None)
            if value is not None:
                entry[field] = value
        return encode_json(entry)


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
        level: Log level name (debug, info, warning, error).
        mode: ``"dev"`` for Rich output, ``"prod"`` for structured text.
        log_format: ``"auto"`` (mode-based), ``"plain"`` (structured text),
            or ``"json"`` (JSON lines).
        tracebacks_show_locals: Show frame locals in Rich tracebacks.
        rich_tracebacks: Render boxed Rich tracebacks instead of plain
            Python tracebacks in Rich output.
        preserve_user_handlers: Leave the root logger untouched when it
            already carries a handler other than ``logging.NullHandler``.
    """
    root = logging.getLogger()
    if preserve_user_handlers and any(not isinstance(h, logging.NullHandler) for h in root.handlers):
        return
    log_level = getattr(logging, level.upper(), logging.INFO)
    root.handlers.clear()
    root.setLevel(log_level)

    effective_format = log_format
    if effective_format == "auto":
        effective_format = "rich" if mode == "dev" else "plain"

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
        handler.setLevel(log_level)
        root.addHandler(handler)
    elif effective_format == "json":
        handler_stream = logging.StreamHandler(sys.stderr)
        handler_stream.setFormatter(JsonFormatter())
        handler_stream.setLevel(log_level)
        root.addHandler(handler_stream)
    else:
        handler_stream = logging.StreamHandler(sys.stderr)
        handler_stream.setFormatter(StructuredFormatter())
        handler_stream.setLevel(log_level)
        root.addHandler(handler_stream)


def configure_logging_from_env(*, preserve_user_handlers: bool = True) -> None:
    """Configure the root logger from ``VERTEBRA_LOG_*`` environment variables.

    Reads ``VERTEBRA_LOG_LEVEL`` (default ``"info"``), ``VERTEBRA_LOG_FORMAT``
    (default ``"auto"``), and ``VERTEBRA_DEV`` (``"1"``, ``"true"``, ``"yes"``, or ``"on"`` selects
    dev mode, anything else selects prod mode).

    Args:
        preserve_user_handlers: Leave the root logger untouched when it
            already carries a handler other than ``logging.NullHandler``.
    """
    dev = os.environ.get("VERTEBRA_DEV", "").strip().lower() in _DEV_ENV_VALUES
    configure_logging(
        level=os.environ.get("VERTEBRA_LOG_LEVEL", "info"),
        mode="dev" if dev else "prod",
        log_format=os.environ.get("VERTEBRA_LOG_FORMAT", "auto"),
        preserve_user_handlers=preserve_user_handlers,
    )
