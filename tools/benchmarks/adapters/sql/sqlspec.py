"""Standalone SQLSpec adapter benchmark capture."""

from __future__ import annotations

from typing import Any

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
from tools.benchmarks.adapters.sql.common import _SQLSPEC_ENGINES, SqlSpecEngine, _utc_now_iso, _validate_sampling
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_sqlspec_report",)


def _sqlspec_connection_config(engine: SqlSpecEngine, dsn: str) -> dict[str, Any]:
    if engine in ("sqlite", "duckdb"):
        return {"url": dsn} if "://" in dsn else {"database": dsn}
    return {"dsn": dsn}


def _sqlspec_adapter_classes(engine: SqlSpecEngine) -> tuple[type[Any], type[Any]]:
    class_map: dict[SqlSpecEngine, tuple[str, str, str]] = {
        "sqlite": ("vertebra.extensions.sqlspec.adapters.sqlite", "SQLiteSyncConfig", "SQLiteAsyncConfig"),
        "duckdb": ("vertebra.extensions.sqlspec.adapters.duckdb", "DuckDBSyncConfig", "DuckDBAsyncConfig"),
        "postgres": ("vertebra.extensions.sqlspec.adapters.postgres", "PostgresSyncConfig", "PostgresAsyncConfig"),
        "mysql": ("vertebra.extensions.sqlspec.adapters.mysql", "MySQLSyncConfig", "MySQLAsyncConfig"),
        "oracle": ("vertebra.extensions.sqlspec.adapters.oracle", "OracleSyncConfig", "OracleAsyncConfig"),
        "mssql": ("vertebra.extensions.sqlspec.adapters.mssql", "MSSQLSyncConfig", "MSSQLAsyncConfig"),
    }
    module_name, sync_name, async_name = class_map[engine]
    mod = import_optional(module_name)
    if mod is None:
        msg = f"{module_name} is unavailable for capture_sqlspec_report"
        raise RuntimeError(msg)
    return getattr(mod, sync_name), getattr(mod, async_name)


async def _measure_upstream_sqlspec_cases(
    engine: SqlSpecEngine,
    dsn: str,
    query: str,
    *,
    iterations: int,
    warmup: int,
    gil_enabled: bool,
) -> list[AdapterBenchmarkCase]:
    cases: list[AdapterBenchmarkCase] = []
    if engine == "sqlite":
        sqlite_mod = import_optional("sqlspec.adapters.sqlite")
        if sqlite_mod is not None:
            upstream_cfg = sqlite_mod.SqliteConfig(connection_config={"database": dsn})
            with upstream_cfg.provide_session() as session:
                samples = sample_sync(lambda: session.select_one(query), iterations=iterations, warmup=warmup)
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="sqlspec-sqlite-sync",
                    category="orm",
                    driver_mode="sync_blocking",
                    latencies_ns=samples,
                    gil_enabled=gil_enabled,
                )
            )
    elif engine == "duckdb":
        duckdb_mod = import_optional("sqlspec.adapters.duckdb")
        if duckdb_mod is not None:
            upstream_cfg = duckdb_mod.DuckDBConfig(connection_config={"database": dsn})
            with upstream_cfg.provide_session() as session:
                samples = sample_sync(lambda: session.select_one(query), iterations=iterations, warmup=warmup)
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="sqlspec-duckdb-sync",
                    category="orm",
                    driver_mode="sync_blocking",
                    latencies_ns=samples,
                    gil_enabled=gil_enabled,
                )
            )
    elif engine == "postgres":
        asyncpg_mod = import_optional("sqlspec.adapters.asyncpg")
        if asyncpg_mod is not None:
            upstream_cfg = asyncpg_mod.AsyncpgConfig(connection_config={"dsn": dsn})
            async with upstream_cfg.provide_session() as session:
                samples = await sample_async(lambda: session.select_one(query), iterations=iterations, warmup=warmup)
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="sqlspec-asyncpg",
                    category="orm",
                    driver_mode="async_native",
                    latencies_ns=samples,
                    gil_enabled=gil_enabled,
                )
            )
    return cases


async def capture_sqlspec_report(
    engine: SqlSpecEngine,
    dsn: str,
    *,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Measure Vertebra SQLSpec sync and async adapters against optional upstream `sqlspec` comparators."""
    _validate_sampling(iterations, warmup)
    if engine not in _SQLSPEC_ENGINES:
        msg = f"Unsupported SQLSpec engine: {engine!r}"
        raise ValueError(msg)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)

    sqlspec_mod = import_optional("sqlspec")
    if sqlspec_mod is None:
        msg = "sqlspec is required to run capture_sqlspec_report"
        raise RuntimeError(msg)

    sync_cls, async_cls = _sqlspec_adapter_classes(engine)
    conn_cfg = _sqlspec_connection_config(engine, dsn)
    query = "SELECT 1 FROM DUAL" if engine == "oracle" else "SELECT 1"
    cases: list[AdapterBenchmarkCase] = []

    sync_cfg = sync_cls(connection_config=conn_cfg)
    with sync_cfg.provide_session() as sync_session:
        sync_samples = sample_sync(lambda: sync_session.select_one(query), iterations=iterations, warmup=warmup)
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver=f"vertebra-sqlspec-{engine}-sync",
            category="orm",
            driver_mode="sync_blocking",
            latencies_ns=sync_samples,
            gil_enabled=gil_enabled,
        )
    )

    async_cfg = async_cls(connection_config=conn_cfg)
    async with async_cfg.provide_session() as async_session:
        async_samples = await sample_async(
            lambda: async_session.select_one(query),
            iterations=iterations,
            warmup=warmup,
        )
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver=f"vertebra-sqlspec-{engine}-async",
            category="orm",
            driver_mode="async_native",
            latencies_ns=async_samples,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
        upstream_cases = await _measure_upstream_sqlspec_cases(
            engine,
            dsn,
            query,
            iterations=iterations,
            warmup=warmup,
            gil_enabled=gil_enabled,
        )
        cases.extend(upstream_cases)

    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="orm",
        engine=f"sqlspec:{engine}",
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(dsn),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )
