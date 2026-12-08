"""Standalone MSSQL adapter benchmark capture."""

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
from tools.benchmarks.adapters.sql.common import _utc_now_iso, _validate_sampling
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_mssql_report",)


def _mssql_connect_kwargs(dsn: str) -> dict[str, Any]:
    parsed = urlsplit(dsn)
    kwargs: dict[str, Any] = {
        "server": parsed.hostname or "127.0.0.1",
        "port": parsed.port or 1433,
    }
    if parsed.username:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password:
        kwargs["password"] = unquote(parsed.password)
    database = unquote(parsed.path.lstrip("/"))
    if database:
        kwargs["database"] = database
    return kwargs


async def capture_mssql_report(
    dsn: str,
    *,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Measure Vertebra MSSQL drivers on `SELECT 1` against optional `pymssql` and `pyodbc`."""
    _validate_sampling(iterations, warmup)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    cfg = MSSQLConfig.from_url(dsn)
    cases: list[AdapterBenchmarkCase] = []

    with SyncMSSQLDriver(cfg) as sync_drv:
        sync_point = sample_sync(lambda: sync_drv.select_one("SELECT 1"), iterations=iterations, warmup=warmup)
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-mssql-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_point,
            gil_enabled=gil_enabled,
        )
    )

    async with AsyncMSSQLDriver(cfg) as async_drv:
        async_point = await sample_async(
            lambda: async_drv.select_one("SELECT 1"),
            iterations=iterations,
            warmup=warmup,
        )
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-mssql-async",
            category="sql",
            driver_mode="async_native",
            latencies_ns=async_point,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        ms_kwargs = _mssql_connect_kwargs(dsn)

        pymssql_mod = import_optional("pymssql")
        if pymssql_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            pyms_conn = pymssql_mod.connect(**ms_kwargs)
            try:

                def _pymssql_select() -> Any:
                    cur = pyms_conn.cursor()
                    try:
                        cur.execute("SELECT 1")
                        return cur.fetchone()
                    finally:
                        cur.close()

                pyms_samples = sample_sync(_pymssql_select, iterations=iterations, warmup=warmup)
            finally:
                pyms_conn.close()
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="pymssql",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=pyms_samples,
                    gil_enabled=gil_enabled,
                )
            )

        pyodbc_mod = import_optional("pyodbc")
        if pyodbc_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            conn_str_parts = [
                "DRIVER={ODBC Driver 18 for SQL Server}",
                f"SERVER={ms_kwargs['server']},{ms_kwargs['port']}",
                "TrustServerCertificate=yes",
            ]
            if "database" in ms_kwargs:
                conn_str_parts.append(f"DATABASE={ms_kwargs['database']}")
            if "user" in ms_kwargs:
                conn_str_parts.append(f"UID={ms_kwargs['user']}")
            if "password" in ms_kwargs:
                conn_str_parts.append(f"PWD={ms_kwargs['password']}")
            odbc_conn = pyodbc_mod.connect(";".join(conn_str_parts))
            try:

                def _pyodbc_select() -> Any:
                    cur = odbc_conn.cursor()
                    try:
                        cur.execute("SELECT 1")
                        return cur.fetchone()
                    finally:
                        cur.close()

                odbc_samples = sample_sync(_pyodbc_select, iterations=iterations, warmup=warmup)
            finally:
                odbc_conn.close()
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="pyodbc",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=odbc_samples,
                    gil_enabled=gil_enabled,
                )
            )

    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="sql",
        engine="mssql",
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(dsn),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )
