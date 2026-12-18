"""Tests for Vertebra CLI logging configuration."""

import io
import logging
import os
import select
import signal
import subprocess
import sys
import time
from collections.abc import Generator
from pathlib import Path
from typing import Any

import msgspec
import pytest
from rich.logging import RichHandler

from vertebra.cli.logging_setup import (
    JsonFormatter,
    StructuredFormatter,
    configure_logging,
    configure_logging_from_env,
    extract_extra_fields,
)
from vertebra.supervisor._supervisor import EmbeddedPythonRuntime, find_server_binary
from vertebra.telemetry.logger import LoggingConfig
from vertebra.utils.serializers import decode_json


@pytest.fixture(autouse=True)
def _reset_root_logger() -> Generator[None, None, None]:
    """Save and restore root and named logger handlers and levels around each test."""
    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    named_state: dict[str, tuple[list[logging.Handler], int, bool]] = {
        name: (entry.handlers[:], entry.level, entry.propagate)
        for name, entry in list(logging.Logger.manager.loggerDict.items())
        if isinstance(entry, logging.Logger)
    }
    yield
    root.handlers = old_handlers
    root.level = old_level
    for name, entry in list(logging.Logger.manager.loggerDict.items()):
        if not isinstance(entry, logging.Logger):
            continue
        if name in named_state:
            handlers, level, propagate = named_state[name]
            entry.handlers = handlers
            entry.level = level
            entry.propagate = propagate
        else:
            entry.handlers.clear()
            entry.setLevel(logging.NOTSET)
            entry.propagate = True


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
        pytest.param(
            {"unrelated": "value", "tenant_id": "t1"},
            {"unrelated": "value", "tenant_id": "t1"},
            id="custom-extras-preserved",
        ),
    ],
)
def test_json_formatter_includes_stack_info_and_context(extras: dict[str, object], expected: dict[str, object]) -> None:
    """Verify ``JsonFormatter`` emits ``stack_info`` and all non-``None`` extra fields."""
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
        key: data[key]
        for key in ("request_id", "method", "path", "trace_id", "span_id", "unrelated", "tenant_id")
        if key in data
    }
    assert context == expected


class _OpaqueExtraValue:
    """Unserializable custom object for testing formatter fallback behavior."""

    def __str__(self) -> str:
        return "opaque extra\nline"


@pytest.mark.parametrize(
    ("log_format", "mode"),
    [
        pytest.param("plain", "prod", id="structured-plain"),
        pytest.param("json", "prod", id="json"),
        pytest.param("rich", "dev", id="rich"),
    ],
)
def test_configured_logging_preserves_extra_and_protects_reserved_fields(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    log_format: str,
    mode: str,
) -> None:
    """Verify configured logging formats emit user ``extra=`` fields without clobbering reserved keys."""
    monkeypatch.setenv("COLUMNS", "240")
    configure_logging(level="info", mode=mode, log_format=log_format)
    logger = logging.getLogger("vertebra.test.extras")
    logger.info(
        "served",
        extra={
            "request_id": "req-42",
            "user_id": "usr-7",
            "custom_tag": "with space",
            "skipped": None,
            "ts": "evil-ts",
            "timestamp": "evil-timestamp",
            "level": "FAKE",
            "logger": "evil.logger",
            "exception": "evil-exc",
            "_private": "hidden",
            "color_message": "ignored",
            "opaque": _OpaqueExtraValue(),
        },
    )
    stderr = capsys.readouterr().err
    if log_format == "json":
        payload = decode_json(stderr.strip())
        assert payload["level"] == "INFO"
        assert payload["logger"] == "vertebra.test.extras"
        assert payload["msg"] == "served"
        assert payload["ts"] != "evil-ts"
        assert payload["timestamp"] == "evil-timestamp"
        assert payload["request_id"] == "req-42"
        assert payload["user_id"] == "usr-7"
        assert payload["custom_tag"] == "with space"
        assert payload["opaque"] == "opaque extra\nline"
        assert "exception" not in payload
        assert "stack_info" not in payload
        assert "skipped" not in payload
        assert "_private" not in payload
        assert "color_message" not in payload
    else:
        assert "served" in stderr
        assert "request_id=req-42" in stderr
        assert "user_id=usr-7" in stderr
        assert 'custom_tag="with space"' in stderr
        assert 'opaque="opaque extra\\nline"' in stderr
        assert "FAKE" not in stderr
        assert "evil.logger" not in stderr
        assert "evil-timestamp" not in stderr
        assert "evil-exc" not in stderr
        assert "skipped=" not in stderr
        assert "_private=" not in stderr
        assert "color_message=" not in stderr


def test_extract_extra_fields_protects_msg_and_message_overrides() -> None:
    """Verify ``extract_extra_fields`` and formatters keep canonical ``msg`` and ``message`` intact."""
    record = logging.LogRecord("svc", logging.INFO, "", 0, "hello", (), None)
    record.message = "overridden-message"
    record.custom_key = "kept"
    assert extract_extra_fields(record, reserved=frozenset({"ts", "msg"})) == {"custom_key": "kept"}
    json_payload = decode_json(JsonFormatter().format(record))
    assert json_payload["msg"] == "hello"
    assert json_payload["custom_key"] == "kept"
    assert "message" not in json_payload
    text_output = StructuredFormatter().format(record)
    assert "hello | custom_key=kept" in text_output
    assert "overridden-message" not in text_output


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


@pytest.mark.parametrize(
    ("rich_tracebacks", "show_locals", "expect_box", "expect_locals"),
    [
        pytest.param(False, False, False, False, id="plain-traceback"),
        pytest.param(True, False, True, False, id="rich-boxed-traceback"),
        pytest.param(True, True, True, True, id="rich-boxed-traceback-with-locals"),
    ],
)
def test_rich_handler_renders_plain_vs_boxed_traceback_stream(
    monkeypatch: pytest.MonkeyPatch,
    rich_tracebacks: bool,
    show_locals: bool,
    expect_box: bool,
    expect_locals: bool,
) -> None:
    """Verify ``RichHandler`` stream output toggles boxed tracebacks and frame locals."""
    stream = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stream)
    monkeypatch.setenv("COLUMNS", "120")
    configure_logging(
        level="info",
        mode="dev",
        log_format="rich",
        rich_tracebacks=rich_tracebacks,
        tracebacks_show_locals=show_locals,
    )
    logger = logging.getLogger("vertebra.test.rich_traceback")
    try:
        local_secret = "-".join(("trace", "marker", "42"))
        _raise_value_error("boom")
    except ValueError:
        logger.exception("failed")
    output = stream.getvalue()
    assert "failed" in output
    assert "ValueError: boom" in output
    assert "Traceback (most recent call last)" in output
    assert ("╭" in output and "╰" in output) is expect_box
    assert (local_secret in output) is expect_locals
    assert ("locals" in output) is expect_locals


def test_logging_config_defaults() -> None:
    """Verify ``LoggingConfig`` preserves all documented default field values."""
    cfg = LoggingConfig()
    assert cfg.level == "INFO"
    assert cfg.json_format is True
    assert cfg.queue_capacity == 8192
    assert cfg.overflow_policy == "drop_oldest"
    assert cfg.access_log_enabled is True
    assert cfg.access_log_format == '%h - - "%m %U %H" %s %b "%R" "%A" %D'
    assert cfg.log_format == "auto"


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


def test_configure_logging_preserves_named_user_logger_handlers() -> None:
    """Verify ``preserve_user_handlers=True`` leaves root untouched when a named app logger has a handler."""
    root = logging.getLogger()
    root.handlers = []
    root.setLevel(logging.ERROR)
    named_logger = logging.getLogger("myapp.audit")
    user_handler = logging.StreamHandler(io.StringIO())
    named_logger.addHandler(user_handler)
    try:
        configure_logging(level="debug", mode="prod", preserve_user_handlers=True)
        assert root.handlers == []
        assert root.level == logging.ERROR
        assert named_logger.handlers == [user_handler]
    finally:
        named_logger.removeHandler(user_handler)


@pytest.mark.parametrize(
    ("logger_name", "handler_factory"),
    [
        pytest.param("myapp.null", logging.NullHandler, id="named-null-handler"),
        pytest.param("vertebra.worker.0", lambda: logging.StreamHandler(io.StringIO()), id="internal-vertebra-logger"),
        pytest.param("django", lambda: logging.StreamHandler(io.StringIO()), id="django-root-logger"),
        pytest.param("django.server", lambda: logging.StreamHandler(io.StringIO()), id="django-server-logger"),
        pytest.param("pyasn1", lambda: logging.StreamHandler(io.StringIO()), id="pyasn1-logger"),
    ],
)
def test_configure_logging_ignores_null_and_internal_named_handlers(
    logger_name: str,
    handler_factory: Any,
) -> None:
    """Verify ``preserve_user_handlers=True`` ignores ``NullHandler``, internal, and library default handlers."""
    root = logging.getLogger()
    root.handlers = []
    root.setLevel(logging.ERROR)
    named_logger = logging.getLogger(logger_name)
    ignored_handler = handler_factory()
    named_logger.addHandler(ignored_handler)
    try:
        configure_logging(level="debug", mode="prod", preserve_user_handlers=True)
        assert len(root.handlers) == 1
        assert isinstance(root.handlers[0].formatter, StructuredFormatter)
        assert root.level == logging.DEBUG
        assert root.handlers[0].level == logging.DEBUG
    finally:
        named_logger.removeHandler(ignored_handler)


@pytest.mark.parametrize("log_format", ["auto", "plain", "json", "rich"])
@pytest.mark.parametrize(
    ("level_name", "expected_level"),
    [
        pytest.param("trace", 5, id="trace"),
        pytest.param("debug", logging.DEBUG, id="debug"),
        pytest.param("info", logging.INFO, id="info"),
        pytest.param("warn", logging.WARNING, id="warn"),
        pytest.param("warning", logging.WARNING, id="warning"),
        pytest.param("error", logging.ERROR, id="error"),
        pytest.param("critical", logging.CRITICAL, id="critical"),
    ],
)
def test_configure_logging_aligns_root_and_handler_levels(
    capsys: pytest.CaptureFixture[str],
    log_format: str,
    level_name: str,
    expected_level: int,
) -> None:
    """Verify ``configure_logging()`` sets identical levels on both the root logger and its handler."""
    root = logging.getLogger()
    configure_logging(level=level_name, mode="prod", log_format=log_format)
    assert root.level == expected_level
    assert len(root.handlers) == 1
    assert root.handlers[0].level == expected_level
    if level_name == "trace":
        assert logging.getLevelName(root.level) == "TRACE"
        logging.getLogger("vertebra.test.trace").log(root.level, "traced")
        assert "TRACE" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("rich_raw", "locals_raw", "expected_rich", "expected_locals"),
    [
        pytest.param("1", "0", True, False, id="rich-1-locals-0"),
        pytest.param("true", "true", True, True, id="both-true"),
        pytest.param("false", "1", False, True, id="rich-false-locals-1"),
        pytest.param("0", "false", False, False, id="both-false"),
        pytest.param(" YES ", " ON ", True, True, id="yes-on-padded"),
        pytest.param("off", "no", False, False, id="off-no"),
    ],
)
def test_configure_logging_from_env_traceback_flags(
    monkeypatch: pytest.MonkeyPatch,
    rich_raw: str,
    locals_raw: str,
    expected_rich: bool,
    expected_locals: bool,
) -> None:
    """Verify ``configure_logging_from_env()`` parses ``VERTEBRA_RICH_TRACEBACKS`` and ``VERTEBRA_TRACEBACKS_SHOW_LOCALS``."""
    monkeypatch.setenv("VERTEBRA_DEV", "1")
    monkeypatch.setenv("VERTEBRA_LOG_FORMAT", "rich")
    monkeypatch.setenv("VERTEBRA_RICH_TRACEBACKS", rich_raw)
    monkeypatch.setenv("VERTEBRA_TRACEBACKS_SHOW_LOCALS", locals_raw)
    root = logging.getLogger()
    root.handlers = []
    configure_logging_from_env(preserve_user_handlers=False)
    assert len(root.handlers) == 1
    handler = root.handlers[0]
    assert isinstance(handler, RichHandler)
    assert handler.rich_tracebacks is expected_rich
    assert handler.tracebacks_show_locals is expected_locals


@pytest.mark.parametrize(
    ("env", "expect_box", "expect_locals"),
    [
        pytest.param({}, False, False, id="env-default-plain-traceback"),
        pytest.param({"VERTEBRA_RICH_TRACEBACKS": "1"}, True, False, id="env-rich-traceback"),
        pytest.param(
            {"VERTEBRA_RICH_TRACEBACKS": "1", "VERTEBRA_TRACEBACKS_SHOW_LOCALS": "1"},
            True,
            True,
            id="env-rich-traceback-locals",
        ),
    ],
)
def test_configure_logging_from_env_renders_traceback_options(
    monkeypatch: pytest.MonkeyPatch,
    env: dict[str, str],
    expect_box: bool,
    expect_locals: bool,
) -> None:
    """Verify ``configure_logging_from_env()`` renders plain vs Rich tracebacks and locals from env."""
    for name in ("VERTEBRA_RICH_TRACEBACKS", "VERTEBRA_TRACEBACKS_SHOW_LOCALS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("VERTEBRA_DEV", "1")
    monkeypatch.setenv("VERTEBRA_LOG_FORMAT", "rich")
    monkeypatch.setenv("COLUMNS", "120")
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    stream = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stream)
    root = logging.getLogger()
    root.handlers = []
    configure_logging_from_env(preserve_user_handlers=False)
    logger = logging.getLogger("vertebra.test.env_traceback")
    try:
        local_secret = "-".join(("env", "trace", "marker", "99"))
        _raise_value_error("env-boom")
    except ValueError:
        logger.exception("env-failed")
    output = stream.getvalue()
    assert "env-failed" in output
    assert "ValueError: env-boom" in output
    assert "Traceback (most recent call last)" in output
    assert ("╭" in output and "╰" in output) is expect_box
    assert (local_secret in output) is expect_locals
    assert ("locals" in output) is expect_locals


@pytest.mark.parametrize(
    "env",
    [
        pytest.param({"VERTEBRA_RICH_TRACEBACKS": "maybe"}, id="invalid-rich-tracebacks-bool"),
        pytest.param({"VERTEBRA_TRACEBACKS_SHOW_LOCALS": "2"}, id="invalid-show-locals-bool"),
        pytest.param({"VERTEBRA_LOG_FORMAT": "yaml"}, id="invalid-log-format"),
        pytest.param({"VERTEBRA_LOG_LEVEL": "bogus"}, id="invalid-log-level"),
    ],
)
def test_configure_logging_from_env_rejects_invalid_values(
    monkeypatch: pytest.MonkeyPatch,
    env: dict[str, str],
) -> None:
    """Verify ``configure_logging_from_env()`` rejects invalid boolean, format, and level env vars."""
    for name in (
        "VERTEBRA_LOG_LEVEL",
        "VERTEBRA_LOG_FORMAT",
        "VERTEBRA_DEV",
        "VERTEBRA_RICH_TRACEBACKS",
        "VERTEBRA_TRACEBACKS_SHOW_LOCALS",
    ):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        configure_logging_from_env(preserve_user_handlers=False)


@pytest.mark.parametrize(
    "env",
    [
        pytest.param(
            {
                "VERTEBRA_RICH_TRACEBACKS": "",
                "VERTEBRA_TRACEBACKS_SHOW_LOCALS": "   ",
                "VERTEBRA_LOG_LEVEL": "",
                "VERTEBRA_LOG_FORMAT": "   ",
            },
            id="empty-and-whitespace",
        ),
    ],
)
def test_configure_logging_from_env_treats_blank_values_as_defaults(
    monkeypatch: pytest.MonkeyPatch,
    env: dict[str, str],
) -> None:
    """Verify ``configure_logging_from_env()`` treats empty or whitespace env vars as defaults."""
    monkeypatch.setenv("VERTEBRA_DEV", "1")
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    root = logging.getLogger()
    root.handlers = []
    configure_logging_from_env(preserve_user_handlers=False)
    assert len(root.handlers) == 1
    handler = root.handlers[0]
    assert isinstance(handler, RichHandler)
    assert handler.rich_tracebacks is False
    assert handler.tracebacks_show_locals is False
    assert root.level == logging.INFO


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param({"log_format": "yaml"}, "Unsupported log format", id="invalid-format-yaml"),
        pytest.param({"log_format": "text"}, "Unsupported log format", id="invalid-format-text"),
        pytest.param({"level": "bogus"}, "Unsupported log level", id="invalid-level-bogus"),
        pytest.param({"level": ""}, "Unsupported log level", id="invalid-level-empty"),
    ],
)
def test_configure_logging_rejects_invalid_format_and_level(kwargs: dict[str, Any], match: str) -> None:
    """Verify ``configure_logging()`` raises ``ValueError`` for unsupported formats or levels."""
    with pytest.raises(ValueError, match=match):
        configure_logging(**kwargs)


def _resolve_test_server_binary() -> str:
    if explicit := os.environ.get("VERTEBRA_SERVER_BINARY"):
        return explicit
    repo_root = Path(__file__).resolve().parents[4]
    candidates = [repo_root / "src" / "rs" / "target" / profile / "vertebra-server" for profile in ("debug", "release")]
    existing = [path for path in candidates if path.is_file()]
    if existing:
        return str(max(existing, key=lambda path: path.stat().st_mtime_ns))
    try:
        return find_server_binary()
    except SystemExit as exc:
        pytest.skip(str(exc))


def _assert_all_stderr_lines_json(stderr: str) -> list[dict[str, Any]]:
    lines = [line for line in stderr.splitlines() if line.strip()]
    assert lines, "expected non-empty stderr output from vertebra-server"
    parsed: list[dict[str, Any]] = []
    for line in lines:
        obj = decode_json(line)
        assert isinstance(obj, dict), f"expected JSON object, got {line!r}"
        assert "level" in obj, f"missing level in JSON line: {line!r}"
        assert "timestamp" in obj or "ts" in obj, f"missing timestamp in JSON line: {line!r}"
        assert "fields" in obj or "msg" in obj, f"missing fields/msg in JSON line: {line!r}"
        parsed.append(obj)
    return parsed


@pytest.mark.parametrize(
    ("scenario", "extra_env", "expected_code"),
    [
        pytest.param(
            "config_failure",
            {"VERTEBRA_TLS_PROFILE": "strict"},
            1,
            id="fatal-config-error",
        ),
        pytest.param(
            "import_failure",
            {"VERTEBRA_APP": "missing_app_module_xyz:app"},
            78,
            id="app-import-failure",
        ),
    ],
)
def test_vertebra_server_json_logs_on_failure(
    scenario: str,
    extra_env: dict[str, str],
    expected_code: int,
) -> None:
    """Verify ``vertebra-server`` emits valid JSON lines on stderr for fatal and startup failures."""
    server_bin = _resolve_test_server_binary()
    env = os.environ.copy()
    EmbeddedPythonRuntime.detect().apply(env)
    for key in (
        "RUST_LOG",
        "VERTEBRA_TLS_CERT",
        "VERTEBRA_TLS_KEY",
        "VERTEBRA_TLS_PROFILE",
        "VERTEBRA_APP",
    ):
        env.pop(key, None)
    env.update(
        {
            "VERTEBRA_HOST": "127.0.0.1",
            "VERTEBRA_PORT": "0",
            "VERTEBRA_TOPOLOGY": "embedded",
            "VERTEBRA_WORKERS": "1",
            "VERTEBRA_LOG_FORMAT": "json",
            "VERTEBRA_LOG_LEVEL": "info",
        }
    )
    env.update(extra_env)
    result = subprocess.run(
        [server_bin],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == expected_code, result.stderr
    entries = _assert_all_stderr_lines_json(result.stderr)
    if scenario == "config_failure":
        assert any(
            entry.get("level") == "ERROR"
            and isinstance(entry.get("fields"), dict)
            and entry["fields"].get("message") == "vertebra-server failed"
            for entry in entries
        )
    else:
        assert any(
            entry.get("level") == "ERROR"
            and entry.get("logger") == "vertebra.server"
            and entry.get("app_path") == "missing_app_module_xyz:app"
            and "exception" in entry
            for entry in entries
        )


def test_vertebra_server_json_logs_on_clean_startup_and_shutdown(tmp_path: Path) -> None:
    """Verify ``vertebra-server`` emits only valid JSON lines on stderr during startup and SIGTERM."""
    server_bin = _resolve_test_server_binary()
    app_file = tmp_path / "json_smoke_app.py"
    app_file.write_text(
        "async def app(scope, receive, send):\n"
        "    await send({'type': 'http.response.start', 'status': 200, 'headers': []})\n"
        "    await send({'type': 'http.response.body', 'body': b'ok'})\n",
        encoding="utf-8",
    )
    env = os.environ.copy()
    EmbeddedPythonRuntime.detect().apply(env)
    env.pop("RUST_LOG", None)
    existing_pypath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{tmp_path}{os.pathsep}{existing_pypath}" if existing_pypath else str(tmp_path)
    env.update(
        {
            "VERTEBRA_HOST": "127.0.0.1",
            "VERTEBRA_PORT": "0",
            "VERTEBRA_APP": "json_smoke_app:app",
            "VERTEBRA_TOPOLOGY": "embedded",
            "VERTEBRA_WORKERS": "1",
            "VERTEBRA_LOG_FORMAT": "json",
            "VERTEBRA_LOG_LEVEL": "info",
        }
    )
    proc = subprocess.Popen(
        [server_bin],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    initial_stderr = ""
    try:
        assert proc.stderr is not None
        stderr_fd = proc.stderr.fileno()
        captured = bytearray()
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            remaining = max(0.0, deadline - time.monotonic())
            ready, _, _ = select.select([stderr_fd], [], [], min(0.15, remaining))
            if ready:
                chunk = os.read(stderr_fd, 4096)
                if not chunk:
                    break
                captured.extend(chunk)
                lines = captured.decode("utf-8", errors="replace").splitlines()
                if any(_line_is_startup_json(line) for line in lines):
                    time.sleep(0.05)
                    break
            if proc.poll() is not None:
                break
        initial_stderr = captured.decode("utf-8", errors="replace")
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
        _, tail_stderr = proc.communicate(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
    stderr = initial_stderr + tail_stderr
    assert proc.returncode == 0, stderr
    entries = _assert_all_stderr_lines_json(stderr)
    assert any(entry.get("level") == "INFO" for entry in entries)


def _line_is_startup_json(line: str) -> bool:
    stripped = line.strip()
    if not stripped:
        return False
    try:
        parsed = decode_json(stripped)
    except msgspec.DecodeError:
        return False
    return (
        isinstance(parsed, dict)
        and parsed.get("level") == "INFO"
        and isinstance(parsed.get("fields"), dict)
        and parsed["fields"].get("message") == "vertebra-server starting"
    )


def test_configure_logging_closes_replaced_handlers_and_json_formatter_handles_cycles() -> None:
    """Verify configure_logging closes existing root handlers before clearing and JsonFormatter breaks cycles."""
    closed: list[str] = []

    class _TrackingHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            _ = record

        def close(self) -> None:
            closed.append("closed")
            super().close()

    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    try:
        root.handlers = [_TrackingHandler()]
        configure_logging(level="info", mode="prod", log_format="json", preserve_user_handlers=False)
        assert closed == ["closed"]
    finally:
        for h in tuple(root.handlers):
            h.close()
        root.handlers = old_handlers
        root.level = old_level

    cyclic: list[Any] = [1]
    cyclic.append(cyclic)
    record = logging.LogRecord("test.cycle", logging.INFO, "", 0, "msg", (), None)
    record.cycle_data = cyclic
    rendered = JsonFormatter().format(record)
    parsed = decode_json(rendered)
    assert parsed["cycle_data"] == [1, "<cycle>"]
