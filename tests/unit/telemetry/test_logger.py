"""Unit tests for Vertebra non-blocking logger, LoggingConfig, and structlog sink."""

import io
import logging
import logging.config
import sys
import unittest._log
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NoReturn, cast

import msgspec
import pytest

import vertebra.telemetry.logger as logger_mod
from vertebra.telemetry import LoggingConfig, LogHandler, LogSink, TraceContext
from vertebra.telemetry.logger import TRACE_LEVEL, RequestLoggingConfig
from vertebra.telemetry.logging_setup import DevFormatter, JsonFormatter, StructuredFormatter
from vertebra.utils.serializers import decode_json


def test_w3c_traceparent_and_non_blocking_rust_log_handler() -> None:
    """Verify W3C traceparent parsing and non-blocking msgspec JSON log emission."""
    raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    parsed = TraceContext.parse(raw)
    assert parsed is not None
    assert parsed.is_sampled
    assert parsed.format() == raw

    TraceContext.set_current(parsed)
    assert TraceContext.current() == parsed
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(sink, trace_context_getter=TraceContext.current)
    logger = logging.getLogger("vertebra.test.stage10")
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        logger.info("request completed")
    finally:
        logger.removeHandler(handler)
        TraceContext.set_current(None)

    drained = sink.drain()
    assert len(drained) == 1
    decoded = msgspec.json.decode(drained[0])
    assert decoded["message"] == "request completed"
    assert decoded["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert decoded["span_id"] == "00f067aa0ba902b7"


@pytest.mark.parametrize(
    ("formatter", "expected_prefix"),
    [
        pytest.param(None, "Traceback (most recent call last):", id="no-formatter"),
        pytest.param(logging.Formatter("%(message)s"), "Traceback (most recent call last):", id="stdlib-formatter"),
    ],
)
def test_log_handler_emits_exception_traceback_and_stack_info(
    formatter: logging.Formatter | None, expected_prefix: str
) -> None:
    """Verify LogHandler payloads carry plain tracebacks and stack info."""
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(sink, trace_context_getter=lambda: None)
    if formatter is not None:
        handler.setFormatter(formatter)
    logger = logging.getLogger("vertebra.test.log_handler_tracebacks")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)

    def _raise_boom() -> None:
        raise ValueError("boom")

    try:
        try:
            _raise_boom()
        except ValueError:
            logger.exception("request failed", stack_info=True)
        logger.info("request completed")
    finally:
        logger.removeHandler(handler)
        logger.propagate = True

    records = [line for chunk in sink.drain() for line in chunk.splitlines()]
    assert len(records) == 2
    failed = msgspec.json.decode(records[0])
    assert failed["message"] == "request failed"
    assert failed["exception"].startswith(expected_prefix)
    assert failed["exception"].endswith("ValueError: boom")
    assert failed["stack_info"].startswith("Stack (most recent call last):")
    assert "test_log_handler_emits_exception_traceback_and_stack_info" in failed["stack_info"]
    completed = msgspec.json.decode(records[1])
    assert "exception" not in completed
    assert "stack_info" not in completed


@pytest.mark.parametrize(
    ("section", "expected_log_format", "expected_json_format"),
    [
        pytest.param(None, "auto", True, id="no-pyproject"),
        pytest.param("[tool.other]\nname = 1\n", "auto", True, id="absent-section"),
        pytest.param('[tool.vertebra.logging]\nlevel = "debug"\n', "auto", True, id="section-without-format"),
        pytest.param('[tool.vertebra.logging]\nformat = "plain"\n', "plain", True, id="explicit-format"),
        pytest.param(
            '[tool.vertebra.logging]\nformat = "json"\njson_format = false\n', "json", False, id="format-wins"
        ),
        pytest.param("[tool.vertebra.logging]\njson_format = true\n", "json", True, id="json-format-true"),
        pytest.param("[tool.vertebra.logging]\njson_format = false\n", "plain", False, id="json-format-false"),
    ],
)
def test_logging_config_from_pyproject_log_format(
    tmp_path: Path, section: str | None, expected_log_format: str, expected_json_format: bool
) -> None:
    """Verify LoggingConfig.from_pyproject resolves log_format without regressing defaults."""
    pyproject = tmp_path / "pyproject.toml"
    if section is not None:
        pyproject.write_text(section, encoding="utf-8")
    cfg = LoggingConfig.from_pyproject(pyproject)
    assert cfg.log_format == expected_log_format
    assert cfg.json_format is expected_json_format
    assert cfg.queue_capacity == 8192
    assert cfg.overflow_policy == "drop_oldest"
    assert cfg.access_log_enabled is True
    assert LoggingConfig().log_format == "auto"


def test_structlog_zero_round_trip_bytes_sink(tmp_path: Path) -> None:
    """Verify structlog processor emits msgspec bytes directly to LogSink."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        '[tool.vertebra.logging]\nlevel = "debug"\nqueue_capacity = 2048\n',
        encoding="utf-8",
    )
    cfg = LoggingConfig.from_pyproject(pyproject)
    assert cfg.level == "DEBUG"
    assert cfg.queue_capacity == 2048

    formatter = LoggingConfig.extract_litestar_formatter(
        SimpleNamespace(formatters={"standard": {"format": "%(levelname)s:%(message)s"}})
    )
    assert formatter is not None
    assert "INFO:boot" in formatter({"level": "INFO", "message": "boot"})

    sink = LogSink(capacity=8)
    processor = sink.build_structlog_processor(lambda: ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"))
    write_fn = sink.build_structlog_sink()
    for seq in range(32):
        encoded_bytes = processor(None, "info", {"event": "db.connected", "seq": seq})
        assert isinstance(encoded_bytes, bytes)
        assert write_fn(encoded_bytes)
        drained = sink.drain()
        assert len(drained) >= 1
        record = msgspec.json.decode(drained[0])
        assert record["event"] == "db.connected"
        assert record["seq"] == seq
        assert record["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"


class _OpaqueTelemetryExtra:
    """Unserializable custom object for testing LogHandler JSON fallback."""

    def __str__(self) -> str:
        return "opaque-telemetry-value"


@pytest.mark.parametrize(
    ("extra", "expected_extras"),
    [
        pytest.param(
            {"request_id": "req-1", "method": "POST", "path": "/orders", "tenant": "acme", "ignored": None},
            {"request_id": "req-1", "method": "POST", "path": "/orders", "tenant": "acme"},
            id="context-and-custom-extras",
        ),
        pytest.param(
            {
                "request_id": "req-2",
                "timestamp": 0,
                "level": "FAKE",
                "logger": "evil.logger",
                "exception": "evil-exc",
                "_private": "hidden",
                "color_message": "ignored",
                "opaque": _OpaqueTelemetryExtra(),
            },
            {"request_id": "req-2", "opaque": "opaque-telemetry-value"},
            id="reserved-keys-protected-and-opaque-stringified",
        ),
    ],
)
def test_log_handler_preserves_extra_and_protects_reserved_fields(
    extra: dict[str, object],
    expected_extras: dict[str, object],
) -> None:
    """Verify LogHandler emits user ``extra=`` fields while protecting canonical payload keys."""
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(
        sink,
        trace_context_getter=lambda: ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"),
    )
    logger = logging.getLogger("vertebra.test.log_handler_extras")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    try:
        logger.info("request handled", extra=extra)
    finally:
        logger.removeHandler(handler)
        logger.propagate = True

    drained = sink.drain()
    assert len(drained) == 1
    decoded = msgspec.json.decode(drained[0])
    assert isinstance(decoded["timestamp"], float)
    assert decoded["timestamp"] > 0
    assert decoded["level"] == "INFO"
    assert decoded["logger"] == "vertebra.test.log_handler_extras"
    assert decoded["message"] == "request handled"
    assert decoded["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert decoded["span_id"] == "00f067aa0ba902b7"
    assert "exception" not in decoded
    assert "stack_info" not in decoded
    for key, value in expected_extras.items():
        assert decoded[key] == value
    for omitted in ("ignored", "_private", "color_message"):
        assert omitted not in decoded


@pytest.mark.parametrize(
    ("log_format", "json_format", "expected"),
    [
        pytest.param("json", False, "json", id="explicit-json-wins"),
        pytest.param("plain", True, "plain", id="explicit-plain-wins"),
        pytest.param("pretty", True, "plain", id="pretty-falls-back-to-plain"),
        pytest.param("auto", True, "json", id="auto-with-json-true"),
        pytest.param("auto", False, "plain", id="auto-with-json-false"),
    ],
)
def test_logging_config_resolved_log_format(log_format: str, json_format: bool, expected: str) -> None:
    """Verify LoggingConfig.resolved_log_format resolves effective off-GIL handler formats."""
    cfg = LoggingConfig(log_format=log_format, json_format=json_format)
    assert cfg.resolved_log_format() == expected


@pytest.mark.parametrize(
    ("section", "expected_json_format", "expected_access_log", "expected_log_format"),
    [
        pytest.param(
            '[tool.vertebra.logging]\njson_format = "false"\naccess_log_enabled = "false"\n',
            False,
            False,
            "plain",
            id="string-false",
        ),
        pytest.param(
            '[tool.vertebra.logging]\njson_format = "False"\naccess_log_enabled = "no"\n',
            False,
            False,
            "plain",
            id="string-mixedcase-no",
        ),
        pytest.param(
            '[tool.vertebra.logging]\njson_format = "0"\naccess_log_enabled = "off"\n',
            False,
            False,
            "plain",
            id="string-zero-off",
        ),
        pytest.param(
            '[tool.vertebra.logging]\njson_format = "yes"\naccess_log_enabled = "1"\n',
            True,
            True,
            "json",
            id="string-yes-one",
        ),
    ],
)
def test_logging_config_from_pyproject_strict_booleans(
    tmp_path: Path,
    section: str,
    expected_json_format: bool,
    expected_access_log: bool,
    expected_log_format: str,
) -> None:
    """Verify LoggingConfig.from_pyproject parses string boolean tokens strictly."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(section, encoding="utf-8")
    cfg = LoggingConfig.from_pyproject(pyproject)
    assert cfg.json_format is expected_json_format
    assert cfg.access_log_enabled is expected_access_log
    assert cfg.log_format == expected_log_format


@pytest.mark.parametrize(
    "section",
    [
        pytest.param('[tool.vertebra.logging]\njson_format = "maybe"\n', id="invalid-json-format-str"),
        pytest.param("[tool.vertebra.logging]\njson_format = 1\n", id="invalid-json-format-int"),
        pytest.param('[tool.vertebra.logging]\naccess_log_enabled = "maybe"\n', id="invalid-access-log-str"),
        pytest.param("[tool.vertebra.logging]\naccess_log_enabled = 0\n", id="invalid-access-log-int"),
        pytest.param('[tool.vertebra.logging]\nformat = "yaml"\n', id="invalid-format-yaml"),
        pytest.param('[tool.vertebra.logging]\nformat = ""\n', id="invalid-format-empty"),
        pytest.param('[tool.vertebra.logging]\nlevel = "bogus"\n', id="invalid-level-bogus"),
        pytest.param('[tool.vertebra.logging]\nlevel = ""\n', id="invalid-level-empty"),
    ],
)
def test_logging_config_from_pyproject_rejects_invalid_values(tmp_path: Path, section: str) -> None:
    """Verify LoggingConfig.from_pyproject rejects invalid booleans, formats, and levels."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(section, encoding="utf-8")
    with pytest.raises(ValueError):
        LoggingConfig.from_pyproject(pyproject)


@pytest.mark.parametrize(
    ("kwargs", "should_raise"),
    [
        pytest.param({"level": "info"}, False, id="lowercase-info"),
        pytest.param({"level": "trace", "log_format": "pretty"}, False, id="lowercase-trace-pretty"),
        pytest.param({"level": "warn", "log_format": "auto"}, False, id="lowercase-warn-auto"),
        pytest.param({"level": "bogus"}, True, id="invalid-level"),
        pytest.param({"log_format": "yaml"}, True, id="invalid-format-yaml"),
        pytest.param({"log_format": "text"}, True, id="invalid-format-text"),
    ],
)
def test_logging_config_validation_accepts_case_insensitive_and_rejects_invalid(
    kwargs: dict[str, Any],
    should_raise: bool,
) -> None:
    """Verify LoggingConfig validates level and log_format case-insensitively."""
    if should_raise:
        with pytest.raises(ValueError):
            LoggingConfig(**kwargs)
    else:
        cfg = LoggingConfig(**kwargs)
        assert cfg.level == kwargs.get("level", "INFO")


@pytest.mark.parametrize(
    ("log_format", "expected_mode"),
    [
        pytest.param("json", "json", id="json"),
        pytest.param("auto", "json", id="auto-defaults-json"),
        pytest.param("plain", "plain", id="plain"),
        pytest.param("text", "plain", id="text"),
        pytest.param("pretty", "plain", id="pretty-fallback-plain"),
    ],
)
def test_log_handler_formats_json_and_plain_with_extras_and_tracebacks(
    log_format: str,
    expected_mode: str,
) -> None:
    """Verify LogHandler encodes JSON or structured plain text lines with extras and tracebacks."""
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(
        sink,
        trace_context_getter=lambda: ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"),
        log_format=log_format,
    )
    assert handler.log_format == expected_mode
    logger = logging.getLogger("vertebra.test.log_handler_formats")
    logger.setLevel(TRACE_LEVEL)
    logger.propagate = False
    logger.addHandler(handler)

    def _raise_boom() -> None:
        raise ValueError("boom")

    try:
        try:
            _raise_boom()
        except ValueError:
            logger.log(
                TRACE_LEVEL,
                "trace failed",
                exc_info=True,
                stack_info=True,
                extra={"request_id": "req-9", "note": "two words"},
            )
    finally:
        logger.removeHandler(handler)
        logger.propagate = True
        handler.close()

    drained = sink.drain()
    assert len(drained) == 1
    if expected_mode == "json":
        payload = msgspec.json.decode(drained[0])
        assert payload["level"] == "TRACE"
        assert payload["logger"] == "vertebra.test.log_handler_formats"
        assert payload["message"] == "trace failed"
        assert payload["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
        assert payload["span_id"] == "00f067aa0ba902b7"
        assert payload["request_id"] == "req-9"
        assert payload["note"] == "two words"
        assert "ValueError: boom" in payload["exception"]
        assert "stack_info" in payload
    else:
        text = drained[0].decode("utf-8")
        lines = text.splitlines()
        assert " | TRACE    | vertebra.test.log_handler_formats | trace failed | " in lines[0]
        assert "trace_id=4bf92f3577b34da6a3ce929d0e0e4736" in lines[0]
        assert "span_id=00f067aa0ba902b7" in lines[0]
        assert "request_id=req-9" in lines[0]
        assert 'note="two words"' in lines[0]
        assert "Traceback (most recent call last):" in text
        assert "ValueError: boom" in text
        assert "Stack (most recent call last):" in text


def test_log_handler_plain_uses_custom_formatter() -> None:
    """Verify LogHandler delegates plain formatting to an explicit stdlib Formatter when set."""
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(sink, trace_context_getter=lambda: None, log_format="text")
    handler.setFormatter(logging.Formatter("%(levelname)s::%(message)s"))
    logger = logging.getLogger("vertebra.test.log_handler_custom_formatter")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    try:
        logger.info("custom formatted")
    finally:
        logger.removeHandler(handler)
        logger.propagate = True
        handler.close()

    drained = sink.drain()
    assert len(drained) == 1
    assert drained[0].rstrip(b"\n") == b"INFO::custom formatted"


@pytest.mark.parametrize(
    ("level_name", "expected_level"),
    [
        pytest.param("TRACE", TRACE_LEVEL, id="trace"),
        pytest.param("DEBUG", logging.DEBUG, id="debug"),
        pytest.param("INFO", logging.INFO, id="info"),
        pytest.param("WARN", logging.WARNING, id="warn"),
        pytest.param("WARNING", logging.WARNING, id="warning"),
        pytest.param("ERROR", logging.ERROR, id="error"),
    ],
)
def test_logging_config_configure_stdlib_aligns_levels_and_replaces_stale(
    level_name: str,
    expected_level: int,
) -> None:
    """Verify configure_stdlib applies log_format, aligns logger/handler levels, and replaces stale LogHandlers."""
    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    root.handlers = []
    cfg = LoggingConfig(level=level_name, log_format="plain", json_format=True)
    first: LogHandler | None = None
    second: LogHandler | None = None
    try:
        first = cfg.configure_stdlib()
        second = cfg.configure_stdlib()
        assert second is not first
        assert second.log_format == "plain"
        assert second.level == expected_level
        assert root.level == expected_level
        log_handlers = [h for h in root.handlers if isinstance(h, LogHandler)]
        assert log_handlers == [second]
    finally:
        for h in (first, second):
            if h is not None:
                root.removeHandler(h)
                h.close()
        root.handlers = old_handlers
        root.level = old_level


def test_logging_config_configure_stdlib_preserves_named_user_handlers() -> None:
    """Verify configure_stdlib(preserve_user_handlers=True) respects named app handlers and ignores internal ones."""
    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    root.handlers = []
    root.setLevel(logging.ERROR)

    app_logger = logging.getLogger("myapp.audit.stdlib")
    app_handler = logging.StreamHandler(io.StringIO())
    app_logger.addHandler(app_handler)
    cfg = LoggingConfig(level="DEBUG", log_format="plain")
    installed: LogHandler | None = None
    try:
        skipped = cfg.configure_stdlib(preserve_user_handlers=True)
        assert skipped is None
        assert root.handlers == []
        assert root.level == logging.ERROR

        app_logger.removeHandler(app_handler)
        null_logger = logging.getLogger("myapp.null.stdlib")
        null_handler = logging.NullHandler()
        null_logger.addHandler(null_handler)
        internal_logger = logging.getLogger("vertebra.worker.test_stdlib")
        internal_handler = logging.StreamHandler(io.StringIO())
        internal_logger.addHandler(internal_handler)
        try:
            installed = cfg.configure_stdlib(preserve_user_handlers=True)
            assert installed is not None
            assert installed in root.handlers
            assert installed.level == logging.DEBUG
            assert root.level == logging.DEBUG
        finally:
            null_logger.removeHandler(null_handler)
            internal_logger.removeHandler(internal_handler)
    finally:
        app_logger.removeHandler(app_handler)
        if installed is not None:
            root.removeHandler(installed)
            installed.close()
        root.handlers = old_handlers
        root.level = old_level


@pytest.mark.parametrize("logger_name", ["django", "django.server", "pyasn1"])
def test_logging_config_configure_stdlib_ignores_django_default_handlers(logger_name: str) -> None:
    """Verify configure_stdlib(preserve_user_handlers=True) ignores library default handlers."""
    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    root.handlers = []
    root.setLevel(logging.ERROR)

    django_logger = logging.getLogger(logger_name)
    django_handler = logging.StreamHandler(io.StringIO())
    django_logger.addHandler(django_handler)
    cfg = LoggingConfig(level="DEBUG", log_format="plain")
    installed: LogHandler | None = None
    try:
        installed = cfg.configure_stdlib(preserve_user_handlers=True)
        assert installed is not None
        assert installed in root.handlers
        assert root.level == logging.DEBUG
    finally:
        django_logger.removeHandler(django_handler)
        if installed is not None:
            root.removeHandler(installed)
            installed.close()
        root.handlers = old_handlers
        root.level = old_level


@pytest.mark.parametrize(
    ("level_name", "expected_prefix"),
    [
        pytest.param("FATAL", "CRITICAL -", id="fatal"),
        pytest.param("NOTSET", "NOTSET -", id="notset"),
        pytest.param("TRACE", "TRACE -", id="trace"),
        pytest.param("WARN", "WARNING -", id="warn"),
    ],
)
def test_callable_log_formatter_accepts_fatal_and_notset_levels(level_name: str, expected_prefix: str) -> None:
    """Verify _CallableLogFormatter handles FATAL, NOTSET, TRACE, and WARN event levels."""
    formatter = logger_mod._CallableLogFormatter("%(levelname)s - %(message)s")
    rendered = formatter({"level": level_name, "message": "hello"})
    assert rendered == f"{expected_prefix} hello"


def test_log_handler_prefers_explicit_trace_fields_and_breaks_cycles() -> None:
    """Verify explicit record trace/span IDs beat ambient context and cyclic extras render '<cycle>'."""
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(
        sink,
        trace_context_getter=lambda: ("ambient-trace-id", "ambient-span-id"),
        log_format="json",
    )
    logger = logging.getLogger("vertebra.test.log_handler_precedence_and_cycle")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    cyclic: dict[str, Any] = {"name": "root"}
    cyclic["self"] = cyclic
    try:
        logger.info(
            "hello",
            extra={
                "trace_id": "explicit-trace-id",
                "span_id": "explicit-span-id",
                "graph": cyclic,
            },
        )
    finally:
        logger.removeHandler(handler)
        logger.propagate = True
        handler.close()

    drained = sink.drain()
    assert len(drained) == 1
    payload = msgspec.json.decode(drained[0])
    assert payload["trace_id"] == "explicit-trace-id"
    assert payload["span_id"] == "explicit-span-id"
    assert payload["graph"] == {"name": "root", "self": "<cycle>"}


def test_deduplicated_formatters_and_log_handler_preserve_exact_output() -> None:
    """LogHandler (plain/JSON), DevFormatter, StructuredFormatter, and JsonFormatter share helpers with exact parity."""

    def _fail() -> NoReturn:
        msg = "boom"
        raise ValueError(msg)

    try:
        _fail()
    except ValueError:
        exc_info: Any = sys.exc_info()

    record = logging.LogRecord(
        name="vertebra.parity",
        level=logging.ERROR,
        pathname="parity.py",
        lineno=10,
        msg="failed %s",
        args=("job",),
        exc_info=exc_info,
        sinfo="Stack (most recent call last):\n  frame",
    )
    record.created = 1_700_000_000.123
    record.trace_id = "trace-123"
    record.span_id = "span-456"
    record.user_note = "hello world"

    structured_out = StructuredFormatter().format(record)
    assert " | ERROR    | vertebra.parity | failed job | " in structured_out
    assert "trace_id=trace-123" in structured_out
    assert "span_id=span-456" in structured_out
    assert 'user_note="hello world"' in structured_out
    assert "ValueError: boom" in structured_out
    assert "Stack (most recent call last):" in structured_out

    dev_out = DevFormatter(color=False).format(record)
    assert "ERROR    vertebra.parity failed job | " in dev_out
    assert 'user_note="hello world"' in dev_out
    assert "ValueError: boom" in dev_out

    cyclic: dict[str, Any] = {}
    cyclic["self"] = cyclic
    record.cyclic = cyclic
    json_out = decode_json(JsonFormatter().format(record))
    assert json_out["level"] == "ERROR"
    assert json_out["msg"] == "failed job"
    assert json_out["trace_id"] == "trace-123"
    assert json_out["span_id"] == "span-456"
    assert json_out["cyclic"] == {"self": "<cycle>"}
    assert "ValueError: boom" in json_out["exception"]

    sink = LogSink(capacity=4)
    plain_handler = LogHandler(sink, log_format="plain")
    plain_handler.emit(record)
    plain_bytes = sink.drain()[0].decode("utf-8")
    assert " | ERROR    | vertebra.parity | failed job | " in plain_bytes
    assert "trace_id=trace-123" in plain_bytes
    assert "span_id=span-456" in plain_bytes
    assert 'user_note="hello world"' in plain_bytes
    assert "ValueError: boom" in plain_bytes


def test_extract_litestar_formatter_falls_back_to_litestar_logger_and_detaches_containers() -> None:
    """When logging_config is None, inspect litestar logger handlers while skipping internal handlers."""
    litestar_logger = logging.getLogger("litestar")
    original_handlers = list(litestar_logger.handlers)
    null_handler = logging.NullHandler()
    capturing_cls = cast("Any", unittest._log)._CapturingHandler
    unittest_handler = capturing_cls()
    custom_handler = logging.StreamHandler(io.StringIO())
    custom_handler.setFormatter(logging.Formatter("V3:%(levelname)s:%(message)s"))
    try:
        litestar_logger.handlers = [null_handler, unittest_handler, custom_handler]
        formatter = LoggingConfig.extract_litestar_formatter(None)
        assert formatter is not None
        assert formatter({"level": "INFO", "message": "ready"}) == "V3:INFO:ready"
    finally:
        litestar_logger.handlers = original_handlers

    base_cfg = logging.config.BaseConfigurator({"version": 1})
    conv_formatters = logging.config.ConvertingDict(
        {
            "standard": logging.config.ConvertingDict(
                {
                    "format": "%(levelname)s|%(message)s",
                    "stream": io.TextIOWrapper(io.BytesIO()),
                    "tags": logging.config.ConvertingList(["a", "b"]),
                    "pair": logging.config.ConvertingTuple(("x", "y")),
                }
            )
        }
    )
    cast("Any", conv_formatters).configurator = base_cfg
    cast("Any", conv_formatters["standard"]).configurator = base_cfg
    detached = LoggingConfig.extract_litestar_formatter(SimpleNamespace(formatters=conv_formatters))
    assert detached is not None
    assert detached({"level": "WARNING", "message": "ok"}) == "WARNING|ok"


def test_request_logging_config_obfuscates_stream_sentinel_header() -> None:
    """RequestLoggingConfig obfuscates the internal x-vertebra-stream-sentinel header by default."""
    cfg = RequestLoggingConfig()
    assert "x-vertebra-stream-sentinel" in cfg.obfuscate_headers
