"""CLI entrypoint and PostgreSQL capture for standalone SQL and ORM adapter benchmarks."""

import argparse
import asyncio
import sys
from pathlib import Path
from typing import Any

from tools.benchmarks.adapters.base import (
    ADAPTER_SCHEMA_VERSION,
    AdapterBenchmarkCase,
    AdapterBenchmarkReport,
    DriverMode,
    assert_free_threaded_gil_disabled,
    build_adapter_cli_parser,
    compute_adapter_case_stats,
    parse_adapter_report_bytes,
    redact_target_uri,
    run_compare_cli,
    sample_async,
    sample_sync,
    write_capture_report,
)
from tools.benchmarks.adapters.sql.advanced_alchemy import capture_advanced_alchemy_report
from tools.benchmarks.adapters.sql.common import (
    _ADVANCED_ALCHEMY_ENGINES,
    _SQLSPEC_ENGINES,
    SUPPORTED_SQL_ENGINES,
    AdvancedAlchemyEngine,
    MySQLEngine,
    SqlSpecEngine,
    _utc_now_iso,
    _validate_sampling,
)
from tools.benchmarks.adapters.sql.comparators import (
    ComparatorCheckOutcome,
    _format_comparator_outcome,
    check_report_against_comparators,
)
from tools.benchmarks.adapters.sql.duckdb import capture_duckdb_report
from tools.benchmarks.adapters.sql.gcp import capture_bigquery_report, capture_spanner_report
from tools.benchmarks.adapters.sql.mssql import capture_mssql_report
from tools.benchmarks.adapters.sql.mysql import capture_mysql_report
from tools.benchmarks.adapters.sql.oracle import capture_oracle_report
from tools.benchmarks.adapters.sql.sqlalchemy import capture_sqlalchemy_report
from tools.benchmarks.adapters.sql.sqlite import capture_sqlite_report
from tools.benchmarks.adapters.sql.sqlspec import capture_sqlspec_report
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.utils.module_loader import import_optional

__all__ = ("capture_postgres_adapter_report", "main")


async def capture_postgres_adapter_report(
    dsn: str,
    *,
    iterations: int = 100,
    warmup: int = 10,
    include_external: bool = True,
    strict_free_threading: bool = False,
) -> AdapterBenchmarkReport:
    """Measure Vertebra PostgreSQL drivers and optional ``psycopg``/``asyncpg`` baselines."""
    _validate_sampling(iterations, warmup)
    gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
    cfg = PostgreSQLConfig.from_url(dsn)
    cases: list[AdapterBenchmarkCase] = []

    cases.append(
        _measure_sync_vertebra_point_select(cfg, iterations=iterations, warmup=warmup, gil_enabled=gil_enabled)
    )
    cases.append(
        await _measure_async_vertebra_point_select(cfg, iterations=iterations, warmup=warmup, gil_enabled=gil_enabled)
    )
    cases.append(
        await _measure_async_vertebra_pipeline_batch(
            cfg,
            iterations=max(10, iterations // 5),
            warmup=warmup,
            gil_enabled=gil_enabled,
        )
    )

    if include_external:
        psycopg_mod = import_optional("psycopg")
        asyncpg_mod = import_optional("asyncpg")
        gil_enabled = assert_free_threaded_gil_disabled(strict=strict_free_threading)
        if psycopg_mod is not None:
            cases.append(
                _measure_psycopg_sync_point_select(
                    psycopg_mod, dsn, iterations=iterations, warmup=warmup, gil_enabled=gil_enabled
                )
            )
            cases.append(
                await _measure_psycopg_async_point_select(
                    psycopg_mod, dsn, iterations=iterations, warmup=warmup, gil_enabled=gil_enabled
                )
            )
        if asyncpg_mod is not None:
            cases.append(
                await _measure_asyncpg_point_select(
                    asyncpg_mod, dsn, iterations=iterations, warmup=warmup, gil_enabled=gil_enabled
                )
            )

    _, host, port, database, user, *_ = cfg.pool_key()
    prefix = f"{user}@" if user else ""
    return AdapterBenchmarkReport(
        schema_version=ADAPTER_SCHEMA_VERSION,
        category="sql",
        engine="postgres",
        generated_at=_utc_now_iso(),
        target_redacted=redact_target_uri(f"postgresql://{prefix}{host}:{port}/{database}"),
        gil_enabled=gil_enabled,
        cases=tuple(cases),
    )


def main(argv: list[str] | None = None) -> int:
    """Run CLI ``capture``, ``check``, or ``compare`` commands returning exit status ``0`` or non-zero."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "capture":
        if args.engine not in SUPPORTED_SQL_ENGINES:
            sys.stderr.write(
                f"Unsupported engine {args.engine!r}; expected one of: {', '.join(SUPPORTED_SQL_ENGINES)}\n"
            )
            return 2
        report = asyncio.run(_dispatch_capture(args))
        return write_capture_report(report, args.output)

    if args.command == "check":
        check_outcomes: list[ComparatorCheckOutcome] = []
        for report_path in args.report:
            report = parse_adapter_report_bytes(report_path.read_bytes())
            check_outcomes.extend(
                check_report_against_comparators(
                    report,
                    max_median_ratio=args.max_median_ratio,
                )
            )
        if not check_outcomes:
            sys.stderr.write("No Vertebra case with a known comparator found\n")
            return 2
        has_failure = False
        for check_outcome in check_outcomes:
            sys.stdout.write(_format_comparator_outcome(check_outcome) + "\n")
            if check_outcome.status == "fail" or (check_outcome.status == "missing" and not args.allow_missing):
                has_failure = True
        return 1 if has_failure else 0

    return run_compare_cli(args)


async def _dispatch_capture(args: argparse.Namespace) -> AdapterBenchmarkReport:
    engine: str = args.engine
    include_external = not args.no_external
    common_kwargs: dict[str, Any] = {
        "iterations": args.iterations,
        "warmup": args.warmup,
        "include_external": include_external,
        "strict_free_threading": args.strict_free_threading,
    }
    if engine == "postgres":
        return await capture_postgres_adapter_report(args.dsn, **common_kwargs)
    if engine == "sqlite":
        return await capture_sqlite_report(args.dsn, **common_kwargs)
    if engine == "duckdb":
        return await capture_duckdb_report(args.dsn, **common_kwargs)
    if engine in ("mysql", "mariadb"):
        mysql_variant: MySQLEngine = "mariadb" if engine == "mariadb" else "mysql"
        return await capture_mysql_report(args.dsn, engine=mysql_variant, **common_kwargs)
    if engine == "oracle":
        return await capture_oracle_report(
            args.dsn,
            enable_reset_relay=args.oracle_reset_relay == "on",
            **common_kwargs,
        )
    if engine == "mssql":
        return await capture_mssql_report(args.dsn, **common_kwargs)
    if engine == "spanner":
        return await capture_spanner_report(args.dsn, **common_kwargs)
    if engine == "bigquery":
        return await capture_bigquery_report(args.dsn, **common_kwargs)
    if engine == "sqlalchemy":
        return await capture_sqlalchemy_report(
            args.dsn,
            use_broker_pool=bool(args.use_broker_pool),
            **common_kwargs,
        )
    if engine == "sqlspec":
        sqlspec_engine: SqlSpecEngine = args.sqlspec_engine
        return await capture_sqlspec_report(sqlspec_engine, args.dsn, **common_kwargs)
    if engine == "advanced_alchemy":
        aa_engine: AdvancedAlchemyEngine = args.aa_engine
        return await capture_advanced_alchemy_report(aa_engine, args.dsn, **common_kwargs)
    msg = f"Unsupported SQL benchmark engine: {engine!r}"
    raise ValueError(msg)


def _configure_capture(capture_cmd: argparse.ArgumentParser) -> None:
    capture_cmd.add_argument("--engine", required=True, help="Target engine name.")
    capture_cmd.add_argument("--dsn", required=True, help="Target DSN, URL, or database path.")
    capture_cmd.add_argument(
        "--sqlspec-engine",
        choices=_SQLSPEC_ENGINES,
        default="sqlite",
        help="Underlying database engine when --engine=sqlspec.",
    )
    capture_cmd.add_argument(
        "--aa-engine",
        choices=_ADVANCED_ALCHEMY_ENGINES,
        default="sqlite",
        help="Underlying database engine when --engine=advanced_alchemy.",
    )
    capture_cmd.add_argument(
        "--use-broker-pool",
        action="store_true",
        help="Bind SQLAlchemy SyncBrokerPool when --engine=sqlalchemy.",
    )
    capture_cmd.add_argument(
        "--oracle-reset-relay",
        choices=("on", "off"),
        default="on",
        help="In-process TNS relay for Vertebra Oracle drivers when --engine=oracle.",
    )


def _configure_check_subparser(subparsers: Any) -> None:
    check_cmd = subparsers.add_parser(
        "check",
        help="Check Vertebra cases in captured reports against their comparator drivers.",
    )
    check_cmd.add_argument(
        "--report",
        action="append",
        type=Path,
        required=True,
        help="Captured adapter benchmark JSON report path (repeatable).",
    )
    check_cmd.add_argument(
        "--max-median-ratio",
        type=float,
        default=1.0,
        help="Maximum allowed Vertebra/comparator median latency ratio.",
    )
    check_cmd.add_argument(
        "--allow-missing",
        action="store_true",
        help="Do not fail when a Vertebra case has no comparator case in the report.",
    )


def _build_parser() -> argparse.ArgumentParser:
    return build_adapter_cli_parser(
        description="Standalone SQL and ORM adapter benchmark harness.",
        capture_help="Run SQL/ORM adapter benchmarks and emit JSON.",
        compare_help="Compare candidate and baseline adapter benchmark reports.",
        configure_capture=_configure_capture,
        configure_extra_subparsers=_configure_check_subparser,
    )


def _pg_case(
    *,
    case: str,
    driver: str,
    driver_mode: DriverMode,
    latencies_ns: list[int],
    gil_enabled: bool,
) -> AdapterBenchmarkCase:
    return compute_adapter_case_stats(
        case=case,
        driver=driver,
        category="sql",
        driver_mode=driver_mode,
        latencies_ns=latencies_ns,
        gil_enabled=gil_enabled,
    )


def _measure_sync_vertebra_point_select(
    config: PostgreSQLConfig,
    *,
    iterations: int,
    warmup: int,
    gil_enabled: bool,
) -> AdapterBenchmarkCase:
    with SyncPostgreSQLDriver(config) as driver:
        samples = sample_sync(
            lambda: driver.select_value("SELECT $1::int4", (42,), value_type=int),
            iterations=iterations,
            warmup=warmup,
        )
    return _pg_case(
        case="point_select_1",
        driver="vertebra-sync",
        driver_mode="sync_blocking",
        latencies_ns=samples,
        gil_enabled=gil_enabled,
    )


async def _measure_async_vertebra_point_select(
    config: PostgreSQLConfig,
    *,
    iterations: int,
    warmup: int,
    gil_enabled: bool,
) -> AdapterBenchmarkCase:
    async with AsyncPostgreSQLDriver(config) as driver:
        samples = await sample_async(
            lambda: driver.select_value("SELECT $1::int4", (42,), value_type=int),
            iterations=iterations,
            warmup=warmup,
        )
    return _pg_case(
        case="point_select_1",
        driver="vertebra-async",
        driver_mode="async_native",
        latencies_ns=samples,
        gil_enabled=gil_enabled,
    )


async def _measure_async_vertebra_pipeline_batch(
    config: PostgreSQLConfig,
    *,
    iterations: int,
    warmup: int,
    gil_enabled: bool,
) -> AdapterBenchmarkCase:
    async with AsyncPostgreSQLDriver(config) as driver:

        async def _run_batch() -> None:
            async with driver.pipeline() as pipe:
                for val in range(16):
                    pipe.select("SELECT $1::int4 AS val", (val,))
                await pipe.results()

        samples = await sample_async(_run_batch, iterations=iterations, warmup=warmup)
    return _pg_case(
        case="pipeline_select_16",
        driver="vertebra-async",
        driver_mode="async_native",
        latencies_ns=samples,
        gil_enabled=gil_enabled,
    )


def _measure_psycopg_sync_point_select(
    psycopg_mod: Any,
    dsn: str,
    *,
    iterations: int,
    warmup: int,
    gil_enabled: bool,
) -> AdapterBenchmarkCase:
    with psycopg_mod.connect(dsn) as conn:
        samples = sample_sync(
            lambda: conn.execute("SELECT %s::int4", (42,)).fetchone(),
            iterations=iterations,
            warmup=warmup,
        )
    return _pg_case(
        case="point_select_1",
        driver="psycopg-sync",
        driver_mode="sync_blocking",
        latencies_ns=samples,
        gil_enabled=gil_enabled,
    )


async def _measure_psycopg_async_point_select(
    psycopg_mod: Any,
    dsn: str,
    *,
    iterations: int,
    warmup: int,
    gil_enabled: bool,
) -> AdapterBenchmarkCase:
    async with await psycopg_mod.AsyncConnection.connect(dsn) as conn:

        async def _step() -> Any:
            cur = await conn.execute("SELECT %s::int4", (42,))
            return await cur.fetchone()

        samples = await sample_async(_step, iterations=iterations, warmup=warmup)
    return _pg_case(
        case="point_select_1",
        driver="psycopg-async",
        driver_mode="async_native",
        latencies_ns=samples,
        gil_enabled=gil_enabled,
    )


async def _measure_asyncpg_point_select(
    asyncpg_mod: Any,
    dsn: str,
    *,
    iterations: int,
    warmup: int,
    gil_enabled: bool,
) -> AdapterBenchmarkCase:
    conn = await asyncpg_mod.connect(dsn)
    try:
        samples = await sample_async(
            lambda: conn.fetchval("SELECT $1::int4", 42),
            iterations=iterations,
            warmup=warmup,
        )
    finally:
        await conn.close()
    return _pg_case(
        case="point_select_1",
        driver="asyncpg",
        driver_mode="async_native",
        latencies_ns=samples,
        gil_enabled=gil_enabled,
    )
