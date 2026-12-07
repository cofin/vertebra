"""Standalone SQLite adapter benchmark capture."""

from __future__ import annotations

import sqlite3
from typing import Any, Final

from tools.benchmarks.adapters.base import (
    ADAPTER_SCHEMA_VERSION,
    AdapterBenchmarkCase,
    AdapterBenchmarkReport,
    assert_free_threaded_gil_disabled,
    compute_adapter_case_stats,
    redact_target_uri,
    sample_async,
    sample_sync,
)
from tools.benchmarks.adapters.sql.common import _utc_now_iso, _validate_sampling
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_sqlite_report",)

_SQLITE_MULTI_ROW_QUERY: Final[str] = (
    "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 10) SELECT x FROM cnt"
)


def _resolve_sqlite_config(database: str) -> SQLiteConfig:
    cfg = SQLiteConfig.from_url(database) if "://" in database else SQLiteConfig(database=database)
    if database == ":memory:" and cfg.pool_key() is not None:
        msg = "SQLiteConfig(database=':memory:').pool_key() must remain None for isolated in-memory databases"
        raise RuntimeError(msg)
    return cfg


async def capture_sqlite_report(
    database: str = ":memory:",
    *,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Measure Vertebra SQLite drivers and a reused native cursor against stdlib sqlite3 and optional aiosqlite."""
    _validate_sampling(iterations, warmup)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    cfg = _resolve_sqlite_config(database)
    db_path = str(cfg.path)
    cases: list[AdapterBenchmarkCase] = []

    with SyncSQLiteDriver(cfg) as sync_drv:
        sync_point = sample_sync(lambda: sync_drv.select_one("SELECT ?", (1,)), iterations=iterations, warmup=warmup)
        sync_multi = sample_sync(lambda: sync_drv.select(_SQLITE_MULTI_ROW_QUERY), iterations=iterations, warmup=warmup)
        native_cursor = sync_drv.cursor()
        try:
            sync_cursor_point = sample_sync(
                lambda: native_cursor.execute("SELECT ?", (1,)).fetchone(),
                iterations=iterations,
                warmup=warmup,
            )
        finally:
            native_cursor.close()
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-sqlite-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_point,
            gil_enabled=gil_enabled,
        )
    )
    cases.append(
        compute_adapter_case_stats(
            case="multi_row_select_10",
            driver="vertebra-sqlite-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_multi,
            gil_enabled=gil_enabled,
        )
    )
    cases.append(
        compute_adapter_case_stats(
            case="cursor_point_select_1",
            driver="vertebra-sqlite-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_cursor_point,
            gil_enabled=gil_enabled,
        )
    )

    async with AsyncSQLiteDriver(cfg) as async_drv:
        async_point = await sample_async(
            lambda: async_drv.select_one("SELECT ?", (1,)),
            iterations=iterations,
            warmup=warmup,
        )
        async_multi = await sample_async(
            lambda: async_drv.select(_SQLITE_MULTI_ROW_QUERY),
            iterations=iterations,
            warmup=warmup,
        )
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-sqlite-async",
            category="sql",
            driver_mode="async_native",
            latencies_ns=async_point,
            gil_enabled=gil_enabled,
        )
    )
    cases.append(
        compute_adapter_case_stats(
            case="multi_row_select_10",
            driver="vertebra-sqlite-async",
            category="sql",
            driver_mode="async_native",
            latencies_ns=async_multi,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        conn = sqlite3.connect(db_path)
        stdlib_cursor = conn.cursor()
        try:
            stdlib_point = sample_sync(
                lambda: conn.execute("SELECT ?", (1,)).fetchone(),
                iterations=iterations,
                warmup=warmup,
            )
            stdlib_multi = sample_sync(
                lambda: conn.execute(_SQLITE_MULTI_ROW_QUERY).fetchall(),
                iterations=iterations,
                warmup=warmup,
            )
            stdlib_cursor_point = sample_sync(
                lambda: stdlib_cursor.execute("SELECT ?", (1,)).fetchone(),
                iterations=iterations,
                warmup=warmup,
            )
        finally:
            stdlib_cursor.close()
            conn.close()
        cases.append(
            compute_adapter_case_stats(
                case="point_select_1",
                driver="sqlite3",
                category="sql",
                driver_mode="sync_blocking",
                latencies_ns=stdlib_point,
                gil_enabled=gil_enabled,
            )
        )
        cases.append(
            compute_adapter_case_stats(
                case="multi_row_select_10",
                driver="sqlite3",
                category="sql",
                driver_mode="sync_blocking",
                latencies_ns=stdlib_multi,
                gil_enabled=gil_enabled,
            )
        )
        cases.append(
            compute_adapter_case_stats(
                case="cursor_point_select_1",
                driver="sqlite3",
                category="sql",
                driver_mode="sync_blocking",
                latencies_ns=stdlib_cursor_point,
                gil_enabled=gil_enabled,
            )
        )

        aiosqlite_mod = import_optional("aiosqlite")
        if aiosqlite_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            async with aiosqlite_mod.connect(db_path) as aio_conn:

                async def _aio_point() -> Any:
                    async with aio_conn.execute("SELECT ?", (1,)) as cur:
                        return await cur.fetchone()

                async def _aio_multi() -> Any:
                    async with aio_conn.execute(_SQLITE_MULTI_ROW_QUERY) as cur:
                        return await cur.fetchall()

                aio_point_samples = await sample_async(_aio_point, iterations=iterations, warmup=warmup)
                aio_multi_samples = await sample_async(_aio_multi, iterations=iterations, warmup=warmup)

            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="aiosqlite",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=aio_point_samples,
                    gil_enabled=gil_enabled,
                )
            )
            cases.append(
                compute_adapter_case_stats(
                    case="multi_row_select_10",
                    driver="aiosqlite",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=aio_multi_samples,
                    gil_enabled=gil_enabled,
                )
            )

    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="sql",
        engine="sqlite",
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(database),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )
