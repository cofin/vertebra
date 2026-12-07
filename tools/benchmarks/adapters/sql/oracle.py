"""Standalone Oracle adapter benchmark capture."""

from __future__ import annotations

from typing import Any
from urllib.parse import unquote, urlsplit

import msgspec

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
from vertebra.db.adapters.oracle import AsyncOracleDriver, OracleConfig, SyncOracleDriver
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_oracle_report",)


def _oracle_connect_kwargs(dsn: str) -> dict[str, Any]:
    parsed = urlsplit(dsn)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 1521
    service = unquote(parsed.path.lstrip("/")) or "FREEPDB1"
    kwargs: dict[str, Any] = {"dsn": f"{host}:{port}/{service}"}
    if parsed.username:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password:
        kwargs["password"] = unquote(parsed.password)
    return kwargs


async def capture_oracle_report(
    dsn: str,
    *,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
    enable_reset_relay: bool = True,
) -> AdapterBenchmarkReport:
    """Measure Vertebra Oracle drivers on `SELECT 1 FROM DUAL` against optional `oracledb`.

    Set `enable_reset_relay=False` to disable the in-process TNS relay on both Vertebra Oracle drivers.
    """
    _validate_sampling(iterations, warmup)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    cfg = msgspec.structs.replace(OracleConfig.from_url(dsn), enable_reset_relay=enable_reset_relay)
    cases: list[AdapterBenchmarkCase] = []

    with SyncOracleDriver(cfg) as sync_drv:
        sync_point = sample_sync(
            lambda: sync_drv.select_one("SELECT 1 FROM DUAL"),
            iterations=iterations,
            warmup=warmup,
        )
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-oracle-sync",
            category="sql",
            driver_mode="sync_blocking",
            latencies_ns=sync_point,
            gil_enabled=gil_enabled,
        )
    )

    async with AsyncOracleDriver(cfg) as async_drv:
        async_point = await sample_async(
            lambda: async_drv.select_one("SELECT 1 FROM DUAL"),
            iterations=iterations,
            warmup=warmup,
        )
    cases.append(
        compute_adapter_case_stats(
            case="point_select_1",
            driver="vertebra-oracle-async",
            category="sql",
            driver_mode="async_native",
            latencies_ns=async_point,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        oracledb_mod = import_optional("oracledb")
        if oracledb_mod is not None:
            gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
            ora_kwargs = _oracle_connect_kwargs(dsn)

            with oracledb_mod.connect(**ora_kwargs) as sync_conn:

                def _oracledb_sync() -> Any:
                    with sync_conn.cursor() as cur:
                        cur.execute("SELECT 1 FROM DUAL")
                        return cur.fetchone()

                sync_samples = sample_sync(_oracledb_sync, iterations=iterations, warmup=warmup)
            cases.append(
                compute_adapter_case_stats(
                    case="point_select_1",
                    driver="oracledb-sync",
                    category="sql",
                    driver_mode="sync_blocking",
                    latencies_ns=sync_samples,
                    gil_enabled=gil_enabled,
                )
            )

            connect_async: Any = getattr(oracledb_mod, "connect_async", None)
            if connect_async is not None:
                async_conn = await connect_async(**ora_kwargs)
                try:

                    async def _oracledb_async() -> Any:
                        with async_conn.cursor() as cur:
                            await cur.execute("SELECT 1 FROM DUAL")
                            return await cur.fetchone()

                    async_samples = await sample_async(_oracledb_async, iterations=iterations, warmup=warmup)
                finally:
                    await async_conn.close()
                cases.append(
                    compute_adapter_case_stats(
                        case="point_select_1",
                        driver="oracledb-async",
                        category="sql",
                        driver_mode="async_native",
                        latencies_ns=async_samples,
                        gil_enabled=gil_enabled,
                    )
                )

    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="sql",
        engine="oracle",
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(dsn),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )
