"""Standalone PostgreSQL adapter benchmark capture."""

from __future__ import annotations

from tools.benchmarks.adapters.base import (
    AdapterBenchmarkReport,
    assert_free_threaded_gil_disabled,
    from_postgres_report,
)
from tools.benchmarks.adapters.sql.common import _validate_sampling
from tools.benchmarks.postgres import capture_live_report as capture_postgres_live_report

__all__ = ("capture_postgres_adapter_report",)


async def capture_postgres_adapter_report(
    dsn: str,
    *,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Delegate live PostgreSQL benchmarks to `tools.benchmarks.postgres` and convert to adapter schema."""
    _validate_sampling(iterations, warmup)
    assert_free_threaded_gil_disabled(strict=strict_free_threading)
    pg_report = await capture_postgres_live_report(
        dsn,
        iterations=iterations,
        warmup=warmup,
        include_external=include_external,
    )
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    return from_postgres_report(pg_report, gil_enabled=gil_enabled)
