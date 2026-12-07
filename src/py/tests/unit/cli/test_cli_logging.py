"""Tests for Vertebra CLI logging configuration."""

from __future__ import annotations

import logging
import sys
from collections.abc import Generator
from typing import Any

import pytest
from rich.logging import RichHandler

from vertebra.cli._logging import (
    JsonFormatter,
    StructuredFormatter,
    configure_logging,
    configure_logging_from_env,
)
from vertebra.utils.serializers import decode_json


@pytest.fixture(autouse=True)
def _reset_root_logger() -> Generator[None, None, None]:
    """Save and restore root logger handlers and level around each test."""
    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    yield
    root.handlers = old_handlers
    root.level = old_level


def test_structured_formatter_includes_timestamp_and_fields() -> None:
    """Verify ``StructuredFormatter`` includes timestamp, level, logger, and message."""
    fmt = StructuredFormatter()
    record = logging.LogRecord("test", logging.INFO, "", 0, "hello", (), None)
    output = fmt.format(record)
    assert " | INFO" in output
    assert "| test |" in output
    assert "hello" in output


def test_structured_formatter_level_alignment() -> None:
    """Verify ``StructuredFormatter`` pads level names to a fixed width."""
    fmt = StructuredFormatter()
    info = logging.LogRecord("x", logging.INFO, "", 0, "msg", (), None)
    warn = logging.LogRecord("x", logging.WARNING, "", 0, "msg", (), None)
    info_out = fmt.format(info)
    warn_out = fmt.format(warn)
    assert "INFO    " in info_out
    assert "WARNING " in warn_out


def test_json_formatter_outputs_valid_json() -> None:
    """Verify ``JsonFormatter`` serializes log records as valid JSON."""
    fmt = JsonFormatter()
    record = logging.LogRecord("myapp", logging.ERROR, "", 0, "oops", (), None)
    output = fmt.format(record)
    data = decode_json(output)
    assert data["level"] == "ERROR"
    assert data["logger"] == "myapp"
    assert data["msg"] == "oops"
    assert "ts" in data


def _raise_value_error(message: str) -> None:
    raise ValueError(message)


def test_json_formatter_includes_exception() -> None:
    """Verify ``JsonFormatter`` includes formatted traceback when ``exc_info`` is present."""
    fmt = JsonFormatter()
    try:
        _raise_value_error("test error")
    except ValueError:
        record = logging.LogRecord("x", logging.ERROR, "", 0, "failed", (), sys.exc_info())
    output = fmt.format(record)
    data = decode_json(output)
    assert "exception" in data
    assert "ValueError" in data["exception"]


def test_configure_logging_dev_mode_installs_rich_handler() -> None:
    """Verify dev mode installs a ``RichHandler`` on the root logger."""
    configure_logging(level="info", mode="dev")
    root = logging.getLogger()
    handler_types = [type(h).__name__ for h in root.handlers]
    assert "RichHandler" in handler_types


def test_configure_logging_prod_mode_installs_structured_formatter() -> None:
    """Verify prod mode installs a ``StructuredFormatter`` by default."""
    configure_logging(level="info", mode="prod")
    root = logging.getLogger()
    assert len(root.handlers) == 1
    assert isinstance(root.handlers[0].formatter, StructuredFormatter)


def test_configure_logging_json_format_installs_json_formatter() -> None:
    """Verify ``log_format='json'`` installs a ``JsonFormatter``."""
    configure_logging(level="info", mode="prod", log_format="json")
    root = logging.getLogger()
    assert len(root.handlers) == 1
    assert isinstance(root.handlers[0].formatter, JsonFormatter)


def test_configure_logging_plain_format_overrides_dev_mode() -> None:
    """Verify ``log_format='plain'`` overrides dev mode with ``StructuredFormatter``."""
    configure_logging(level="info", mode="dev", log_format="plain")
    root = logging.getLogger()
    assert len(root.handlers) == 1
    assert isinstance(root.handlers[0].formatter, StructuredFormatter)


def test_configure_logging_sets_level() -> None:
    """Verify ``configure_logging()`` sets the requested log level."""
    configure_logging(level="debug", mode="dev")
    root = logging.getLogger()
    assert root.level == logging.DEBUG


def test_configure_logging_clears_existing_handlers() -> None:
    """Verify ``configure_logging()`` clears pre-existing handlers to avoid duplicates."""
    root = logging.getLogger()
    root.addHandler(logging.StreamHandler())
    root.addHandler(logging.StreamHandler())
    assert len(root.handlers) >= 2
    configure_logging(level="info", mode="dev")
    assert len(root.handlers) == 1


def test_structured_formatter_appends_plain_traceback() -> None:
    """Verify ``StructuredFormatter`` appends a plain Python traceback for ``exc_info``."""
    fmt = StructuredFormatter()
    try:
        _raise_value_error("boom")
    except ValueError:
        record = logging.LogRecord("svc", logging.ERROR, "", 0, "failed", (), sys.exc_info())
    lines = fmt.format(record).split("\n")
    assert lines[0].endswith("| svc | failed")
    assert lines[1] == "Traceback (most recent call last):"
    assert lines[-1] == "ValueError: boom"
    assert record.exc_text is not None
    assert record.exc_text.endswith("ValueError: boom")


def test_structured_formatter_appends_stack_info() -> None:
    """Verify ``StructuredFormatter`` appends ``stack_info`` after the header line."""
    fmt = StructuredFormatter()
    stack = 'Stack (most recent call last):\n  File "app.py", line 3, in handler'
    record = logging.LogRecord("svc", logging.WARNING, "", 0, "slow", (), None)
    record.stack_info = stack
    header, _, rest = fmt.format(record).partition("\n")
    assert header.endswith("| svc | slow")
    assert rest == stack


@pytest.mark.parametrize(
    ("extras", "expected"),
    [
        pytest.param(
            {"method": "GET", "path": "/items", "request_id": 42},
            {"method": "GET", "path": "/items", "request_id": 42},
            id="request-context",
        ),
        pytest.param(
            {"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7", "method": None},
            {"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7"},
            id="trace-context-skips-none",
        ),
        pytest.param({"unrelated": "value"}, {}, id="unknown-extra-ignored"),
    ],
)
def test_json_formatter_includes_stack_info_and_context(extras: dict[str, object], expected: dict[str, object]) -> None:
    """Verify ``JsonFormatter`` emits ``stack_info`` and only non-``None`` known context fields."""
    fmt = JsonFormatter()
    stack = 'Stack (most recent call last):\n  File "app.py", line 3, in handler'
    record = logging.LogRecord("svc", logging.INFO, "", 0, "served", (), None)
    record.stack_info = stack
    for key, value in extras.items():
        setattr(record, key, value)
    data = decode_json(fmt.format(record))
    assert data["stack_info"] == stack
    assert data["msg"] == "served"
    context = {
        key: data[key] for key in ("request_id", "method", "path", "trace_id", "span_id", "unrelated") if key in data
    }
    assert context == expected


def test_json_formatter_omits_stack_info_when_absent() -> None:
    """Verify ``JsonFormatter`` emits no ``stack_info`` key for ordinary records."""
    record = logging.LogRecord("svc", logging.INFO, "", 0, "served", (), None)
    assert "stack_info" not in decode_json(JsonFormatter().format(record))


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        pytest.param({}, False, id="default-plain-tracebacks"),
        pytest.param({"rich_tracebacks": True}, True, id="opt-in-rich-tracebacks"),
    ],
)
def test_configure_logging_rich_tracebacks_flag(kwargs: dict[str, Any], expected: bool) -> None:
    """Verify the ``RichHandler`` renders plain tracebacks unless ``rich_tracebacks`` is requested."""
    configure_logging(level="info", mode="dev", **kwargs)
    root = logging.getLogger()
    assert len(root.handlers) == 1
    handler = root.handlers[0]
    assert isinstance(handler, RichHandler)
    assert handler.rich_tracebacks is expected


def test_configure_logging_preserves_user_handlers() -> None:
    """Verify ``preserve_user_handlers=True`` leaves a user-configured root logger untouched."""
    root = logging.getLogger()
    user_handler = logging.StreamHandler()
    root.handlers = [logging.NullHandler(), user_handler]
    root.setLevel(logging.ERROR)
    before = root.handlers[:]
    configure_logging(level="debug", mode="prod", preserve_user_handlers=True)
    assert root.handlers == before
    assert root.level == logging.ERROR


@pytest.mark.parametrize(
    "existing",
    [
        pytest.param([], id="no-handlers"),
        pytest.param([logging.NullHandler()], id="null-handler-only"),
    ],
)
def test_configure_logging_preserve_replaces_non_user_handlers(existing: list[logging.Handler]) -> None:
    """Verify ``preserve_user_handlers=True`` still configures a root logger without user handlers."""
    root = logging.getLogger()
    root.handlers = list(existing)
    root.setLevel(logging.ERROR)
    configure_logging(level="debug", mode="prod", preserve_user_handlers=True)
    assert len(root.handlers) == 1
    assert isinstance(root.handlers[0].formatter, StructuredFormatter)
    assert root.level == logging.DEBUG


@pytest.mark.parametrize(
    ("env", "expected_level", "expected_kind"),
    [
        pytest.param(
            {"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "json"}, logging.DEBUG, "json", id="json-debug"
        ),
        pytest.param({}, logging.INFO, "plain", id="defaults-prod-plain"),
        pytest.param({"VERTEBRA_DEV": "1"}, logging.INFO, "rich", id="dev-flag-rich"),
        pytest.param({"VERTEBRA_DEV": "true", "VERTEBRA_LOG_LEVEL": "warning"}, logging.WARNING, "rich", id="dev-true"),
        pytest.param({"VERTEBRA_DEV": "yes"}, logging.INFO, "rich", id="dev-yes"),
        pytest.param({"VERTEBRA_DEV": " ON "}, logging.INFO, "rich", id="dev-on-padded"),
        pytest.param({"VERTEBRA_DEV": "0", "VERTEBRA_LOG_FORMAT": "plain"}, logging.INFO, "plain", id="dev-off-plain"),
    ],
)
def test_configure_logging_from_env(
    monkeypatch: pytest.MonkeyPatch, env: dict[str, str], expected_level: int, expected_kind: str
) -> None:
    """Verify ``configure_logging_from_env()`` maps ``VERTEBRA_LOG_*`` and ``VERTEBRA_DEV`` onto the root logger."""
    for name in ("VERTEBRA_LOG_LEVEL", "VERTEBRA_LOG_FORMAT", "VERTEBRA_DEV"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    root = logging.getLogger()
    root.handlers = []
    configure_logging_from_env()
    assert root.level == expected_level
    assert len(root.handlers) == 1
    handler = root.handlers[0]
    kinds = {
        "json": isinstance(handler.formatter, JsonFormatter),
        "plain": isinstance(handler.formatter, StructuredFormatter),
        "rich": isinstance(handler, RichHandler),
    }
    assert kinds[expected_kind]
    assert sum(kinds.values()) == 1


def test_configure_logging_from_env_preserves_user_handlers_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``configure_logging_from_env()`` keeps user handlers unless preservation is disabled."""
    monkeypatch.setenv("VERTEBRA_LOG_LEVEL", "debug")
    monkeypatch.setenv("VERTEBRA_LOG_FORMAT", "json")
    root = logging.getLogger()
    user_handler = logging.StreamHandler()
    root.handlers = [user_handler]
    root.setLevel(logging.ERROR)
    configure_logging_from_env()
    assert root.handlers == [user_handler]
    assert root.level == logging.ERROR
    configure_logging_from_env(preserve_user_handlers=False)
    assert len(root.handlers) == 1
    assert isinstance(root.handlers[0].formatter, JsonFormatter)
    assert root.level == logging.DEBUG
