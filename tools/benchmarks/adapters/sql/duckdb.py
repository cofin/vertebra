"""Standalone DuckDB adapter benchmark capture."""

from __future__ import annotations

from typing import Final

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
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_duckdb_report",)

_DUCKDB_SCAN_QUERY: Final[str] = "SELECT sum(i) FROM range(1000) t(i)"


def _resolve_duckdb_config(database: str) -> DuckDBConfig:
    cfg = DuckDBConfig.from_url(database) if "://" in database else DuckDBConfig(database=database)
    if database == ":memory:" and cfg.pool_key() is not None:
        msg = "DuckDBConfig(database=':memory:').pool_key() must remain None for isolated in-memory databases"
        raise RuntimeError(msg)
    return cfg


async def capture_duckdb_report(
    database: str = ":memory:",
    *,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Measure Vertebra DuckDB drivers against optional third-party `duckdb`."""
    _validate_sampling(iterations, warmup)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    cfg = _resolve_duckdb_config(database)
    db_path = cfg.resolved_path()
    cases: list[AdapterBenchmarkCase] = []

    with SyncDuckDBDriver(cfg) as sync_drv:
        sync_point = sample_sync(lambda: sync_drv.select_one("SELECT ?", (1,)), iterations=iterations, warmup=warmup)
        sync_scan = sample_sync(lambda: sync_drv.select_one(_DUCKDB_SCAN_QUERY), iterations=iterations, warmup=warmup)
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-duckdb-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_point,
            gil_enabled=gil_enabled,
        )
    )
    cases.append(
        compute_adapter_case_stats(
            case="analytical_scan_1000",
            driver="vertebra-duckdb-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_scan,
            gil_enabled=gil_enabled,
        )
    )

    async with AsyncDuckDBDriver(cfg) as async_drv:
        async_point = await sample_async(
            lambda: async_drv.select_one("SELECT ?", (1,)),
            iterations=iterations,
            warmup=warmup,
        )
        async_scan = await sample_async(
            lambda: async_drv.select_one(_DUCKDB_SCAN_QUERY),
            iterations=iterations,
            warmup=warmup,
        )
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-duckdb-async",
            category="sql",
            driver_mode="async_native",
            latencies_ns=async_point,
            gil_enabled=gil_enabled,
        )
    )
    cases.append(
        compute_adapter_case_stats(
            case="analytical_scan_1000",
            driver="vertebra-duckdb-async",
            category="sql",
            driver_mode="async_native",
            latencies_ns=async_scan,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        duckdb_mod = import_optional("duckdb")
        if duckdb_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            ext_conn = duckdb_mod.connect(db_path)
            try:
                ext_point = sample_sync(
                    lambda: ext_conn.execute("SELECT ?", [1]).fetchone(),
                    iterations=iterations,
                    warmup=warmup,
                )
                ext_scan = sample_sync(
                    lambda: ext_conn.execute(_DUCKDB_SCAN_QUERY).fetchone(),
                    iterations=iterations,
                    warmup=warmup,
                )
            finally:
                ext_conn.close()
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="duckdb",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=ext_point,
                    gil_enabled=gil_enabled,
                )
            )
            cases.append(
                compute_adapter_case_stats(
                    case="analytical_scan_1000",
                    driver="duckdb",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=ext_scan,
                    gil_enabled=gil_enabled,
                )
            )

    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="sql",
        engine="duckdb",
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(database),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )
