"""Standalone SQLAlchemy `+vtb` adapter benchmark capture."""

from __future__ import annotations

from typing import Any

from tools.benchmarks.adapters.base import (
    ADAPTER_SCHEMA_VERSION,
    AdapterBenchmarkCase,
    AdapterBenchmarkReport,
    assert_free_threaded_gil_disabled,
    compute_adapter_case_stats,
    redact_target_uri,
    sample_sync,
)
from tools.benchmarks.adapters.sql.common import _strip_vtb_dialect_suffix, _utc_now_iso, _validate_sampling
from vertebra.db.registry import DatabaseRegistry
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_sqlalchemy_report",)


async def capture_sqlalchemy_report(
    url: str,
    *,
    use_broker_pool: bool = False,
    broker: Any = None,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Measure SQLAlchemy `+vtb` dialect (with optional `SyncBrokerPool`) against vanilla SQLAlchemy."""
    _validate_sampling(iterations, warmup)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)

    sqlalchemy_mod = import_optional("sqlalchemy")
    sa_pool_mod = import_optional("sqlalchemy.pool")
    if sqlalchemy_mod is None or sa_pool_mod is None:
        msg = "sqlalchemy is required to run capture_sqlalchemy_report"
        raise RuntimeError(msg)

    vtb_sa_mod = import_optional("vertebra.extensions.sqlalchemy")
    vtb_pool_mod = import_optional("vertebra.extensions.sqlalchemy.pool")
    if vtb_sa_mod is None or vtb_pool_mod is None:
        msg = "vertebra.extensions.sqlalchemy is required to run capture_sqlalchemy_report"
        raise RuntimeError(msg)

    if use_broker_pool:
        resolved_broker = broker if broker is not None else DatabaseRegistry.default_broker()
        if resolved_broker is None:
            msg = "use_broker_pool=True requires an explicit broker or DatabaseRegistry.default_broker()"
            raise ValueError(msg)
        poolclass = vtb_pool_mod.SyncBrokerPool.bind_class(broker=resolved_broker, url=url)
    else:
        poolclass = sa_pool_mod.NullPool

    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    cases: list[AdapterBenchmarkCase] = []

    vtb_engine = sqlalchemy_mod.create_engine(url, poolclass=poolclass)
    try:
        with vtb_engine.connect() as conn:
            vtb_samples = sample_sync(
                lambda: conn.execute(sqlalchemy_mod.text("SELECT 1")).scalar_one(),
                iterations=iterations,
                warmup=warmup,
            )
    finally:
        vtb_engine.dispose()

    cases.append(
        compute_adapter_case_stats(
            case="sa_point_select_1",
            driver="sqlalchemy-vtb-sync",
            category="orm",
            driver_mode="sync_blocking",
            latencies_ns=vtb_samples,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        vanilla_url = _strip_vtb_dialect_suffix(url)
        vanilla_engine = sqlalchemy_mod.create_engine(vanilla_url, poolclass=sa_pool_mod.NullPool)
        try:
            with vanilla_engine.connect() as conn:
                vanilla_samples = sample_sync(
                    lambda: conn.execute(sqlalchemy_mod.text("SELECT 1")).scalar_one(),
                    iterations=iterations,
                    warmup=warmup,
                )
        finally:
            vanilla_engine.dispose()

        cases.append(
            compute_adapter_case_stats(
                case="sa_point_select_1",
                driver="sqlalchemy-vanilla-sync",
                category="orm",
                driver_mode="sync_blocking",
                latencies_ns=vanilla_samples,
                gil_enabled=gil_enabled,
            )
        )

    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="orm",
        engine="sqlalchemy",
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(url),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )
