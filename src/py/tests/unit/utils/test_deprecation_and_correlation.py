"""Unit tests for vertebra.utils.correlation."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import pytest

from vertebra.utils.correlation import (
    CorrelationContext,
    CorrelationLoggerAdapter,
    correlation_context,
    get_correlation_adapter,
)

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(autouse=True)
def _reset_correlation_context() -> Iterator[None]:
    """Ensure CorrelationContext is clean before and after each test."""
    CorrelationContext.clear()
    yield
    CorrelationContext.clear()


@pytest.fixture
def correlation_logger_adapter() -> CorrelationLoggerAdapter:
    """Provide a CorrelationLoggerAdapter bound to the test logger."""
    base_logger = logging.getLogger("vertebra.test.correlation")
    return get_correlation_adapter(base_logger)


@pytest.mark.parametrize(
    ("headers", "expected_id"),
    [
        ({"X-Correlation-ID": "corr-123"}, "corr-123"),
        ({"x-request-id": "req-456"}, "req-456"),
        (
            {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
            "4bf92f3577b34da6a3ce929d0e0e4736",
        ),
        ([(b"x-correlation-id", b"bytes-789")], "bytes-789"),
        ({}, None),
    ],
)
def test_correlation_context_extract_from_headers(
    headers: Any,
    expected_id: str | None,
) -> None:
    """Verify CorrelationContext.extract_from_headers across mapping and ASGI raw headers."""
    assert CorrelationContext.extract_from_headers(headers) == expected_id


def test_correlation_context_lifecycle_and_logger_adapter(
    correlation_logger_adapter: CorrelationLoggerAdapter,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify CorrelationContext context manager, auto-generation, headers, and logger adapter."""
    assert CorrelationContext.get() is None
    assert CorrelationContext.to_headers() == {}

    generated = CorrelationContext.generate()
    assert len(generated) == 36

    with correlation_context("outer-id") as outer:
        assert outer == "outer-id"
        assert CorrelationContext.get() == "outer-id"
        assert CorrelationContext.to_headers() == {"x-correlation-id": "outer-id"}

        with CorrelationContext.context(auto_generate=True) as inner:
            assert inner is not None
            assert inner != "outer-id"
            assert CorrelationContext.get() == inner

        assert CorrelationContext.get() == "outer-id"

        with caplog.at_level(logging.INFO, logger="vertebra.test.correlation"):
            correlation_logger_adapter.info("hello correlation")
        assert len(caplog.records) == 1
        assert caplog.records[0].getMessage() == "[correlation_id=outer-id] hello correlation"
        assert getattr(caplog.records[0], "correlation_id", None) == "outer-id"

    assert CorrelationContext.get() is None
