"""Standalone MySQL and MariaDB adapter benchmark capture."""

from __future__ import annotations

from typing import Any
from urllib.parse import unquote, urlsplit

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
from tools.benchmarks.adapters.sql.common import MySQLEngine, _utc_now_iso, _validate_sampling
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_mysql_report",)


def _mysql_connect_kwargs(dsn: str) -> dict[str, Any]:
    parsed = urlsplit(dsn)
    kwargs: dict[str, Any] = {
        "host": parsed.hostname or "127.0.0.1",
        "port": parsed.port or 3306,
    }
    if parsed.username:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password:
        kwargs["password"] = unquote(parsed.password)
    database = unquote(parsed.path.lstrip("/"))
    if database:
        kwargs["database"] = database
    return kwargs


async def capture_mysql_report(
    dsn: str,
    *,
    engine: MySQLEngine = "mysql",
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Measure Vertebra MySQL/MariaDB drivers against optional `aiomysql`, `pymysql`, and `MySQLdb`."""
    _validate_sampling(iterations, warmup)
    if engine not in ("mysql", "mariadb"):
        msg = f"Unsupported MySQL engine variant: {engine!r}"
        raise ValueError(msg)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    cfg = MySQLConfig.from_url(dsn)
    cases: list[AdapterBenchmarkCase] = []

    with SyncMySQLDriver(cfg) as sync_drv:
        sync_point = sample_sync(lambda: sync_drv.select_one("SELECT 1"), iterations=iterations, warmup=warmup)
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver=f"vertebra-{engine}-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_point,
            gil_enabled=gil_enabled,
        )
    )

    async with AsyncMySQLDriver(cfg) as async_drv:
        async_point = await sample_async(
            lambda: async_drv.select_one("SELECT 1"),
            iterations=iterations,
            warmup=warmup,
        )
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver=f"vertebra-{engine}-async",
            category="sql",
            driver_mode="async_native",
            latencies_ns=async_point,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        conn_kwargs = _mysql_connect_kwargs(dsn)

        aiomysql_mod = import_optional("aiomysql")
        if aiomysql_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            aio_kwargs = {k: v for k, v in conn_kwargs.items() if k != "database"}
            if "database" in conn_kwargs:
                aio_kwargs["db"] = conn_kwargs["database"]
            aio_conn = await aiomysql_mod.connect(**aio_kwargs)
            try:

                async def _aiomysql_select() -> Any:
                    async with aio_conn.cursor() as cur:
                        await cur.execute("SELECT 1")
                        return await cur.fetchone()

                aio_samples = await sample_async(_aiomysql_select, iterations=iterations, warmup=warmup)
            finally:
                aio_conn.close()
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="aiomysql",
                    category="sql",
                    driver_mode="async_native",
                    latencies_ns=aio_samples,
                    gil_enabled=gil_enabled,
                )
            )

        pymysql_mod = import_optional("pymysql")
        if pymysql_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            py_conn = pymysql_mod.connect(**conn_kwargs)
            try:

                def _pymysql_select() -> Any:
                    with py_conn.cursor() as cur:
                        cur.execute("SELECT 1")
                        return cur.fetchone()

                py_samples = sample_sync(_pymysql_select, iterations=iterations, warmup=warmup)
            finally:
                py_conn.close()
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="pymysql",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=py_samples,
                    gil_enabled=gil_enabled,
                )
            )

        mysqldb_mod = import_optional("MySQLdb")
        if mysqldb_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            c_kwargs = {k: v for k, v in conn_kwargs.items() if k != "database"}
            if "database" in conn_kwargs:
                c_kwargs["db"] = conn_kwargs["database"]
            c_conn = mysqldb_mod.connect(**c_kwargs)
            try:

                def _mysqldb_select() -> Any:
                    cur = c_conn.cursor()
                    try:
                        cur.execute("SELECT 1")
                        return cur.fetchone()
                    finally:
                        cur.close()

                c_samples = sample_sync(_mysqldb_select, iterations=iterations, warmup=warmup)
            finally:
                c_conn.close()
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="MySQLdb",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=c_samples,
                    gil_enabled=gil_enabled,
                )
            )

    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="sql",
        engine=engine,
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(dsn),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )
