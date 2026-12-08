"""Unit tests for Vertebra non-blocking logger, LoggingConfig, and structlog sink."""

from __future__ import annotations

import logging
from pathlib import Path
from types import SimpleNamespace

import msgspec
import pytest

from vertebra.telemetry import LoggingConfig, LogHandler, LogSink, TraceContext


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
