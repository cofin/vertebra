"""CLI entrypoint for standalone SQL and ORM adapter benchmarks."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path
from typing import Any

from tools.benchmarks.adapters.base import (
    DEFAULT_MAX_LATENCY_RATIO,
    DEFAULT_MIN_THROUGHPUT_RATIO,
    AdapterBenchmarkReport,
    DriverMode,
    compare_adapter_reports,
    format_adapter_report_bytes,
    parse_adapter_report_bytes,
)
from tools.benchmarks.adapters.sql.advanced_alchemy import capture_advanced_alchemy_report
from tools.benchmarks.adapters.sql.common import (
    _ADVANCED_ALCHEMY_ENGINES,
    _SQLSPEC_ENGINES,
    SUPPORTED_SQL_ENGINES,
    AdvancedAlchemyEngine,
    MySQLEngine,
    SqlSpecEngine,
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
from tools.benchmarks.adapters.sql.postgres import capture_postgres_adapter_report
from tools.benchmarks.adapters.sql.sqlalchemy import capture_sqlalchemy_report
from tools.benchmarks.adapters.sql.sqlite import capture_sqlite_report
from tools.benchmarks.adapters.sql.sqlspec import capture_sqlspec_report

__all__ = ("main",)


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


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Standalone SQL and ORM adapter benchmark harness.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    capture_cmd = subparsers.add_parser("capture", help="Run SQL/ORM adapter benchmarks and emit JSON.")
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
    capture_cmd.add_argument("--iterations", type=int, default=100, help="Measured iterations per workload.")
    capture_cmd.add_argument("--warmup", type=int, default=10, help="Warmup iterations per workload.")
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
    capture_cmd.add_argument(
        "--no-external",
        action="store_true",
        help="Benchmark Vertebra drivers only without optional third-party comparators.",
    )
    capture_cmd.add_argument(
        "--strict-free-threading",
        action="store_true",
        help="Fail if the Python GIL is enabled or re-enabled during capture.",
    )
    capture_cmd.add_argument("--output", type=Path, default=None, help="Optional output file path.")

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

    compare_cmd = subparsers.add_parser("compare", help="Compare candidate and baseline adapter benchmark reports.")
    compare_cmd.add_argument("--candidate", type=Path, required=True, help="Candidate JSON report path.")
    compare_cmd.add_argument("--baseline", type=Path, required=True, help="Baseline JSON report path.")
    compare_cmd.add_argument("--candidate-driver", default=None, help="Candidate driver label within report.")
    compare_cmd.add_argument("--baseline-driver", default=None, help="Baseline driver label within report.")
    compare_cmd.add_argument(
        "--driver-mode",
        choices=("async_native", "sync_blocking"),
        default=None,
        help="Optional driver mode filter for comparison.",
    )
    compare_cmd.add_argument(
        "--min-throughput-ratio",
        type=float,
        default=DEFAULT_MIN_THROUGHPUT_RATIO,
        help="Minimum allowed candidate/baseline ops/sec ratio.",
    )
    compare_cmd.add_argument(
        "--max-latency-ratio",
        type=float,
        default=DEFAULT_MAX_LATENCY_RATIO,
        help="Maximum allowed candidate/baseline p99 latency ratio.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run CLI `capture`, `check`, or `compare` commands returning exit status `0` (pass) or non-zero (failure)."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "capture":
        if args.engine not in SUPPORTED_SQL_ENGINES:
            sys.stderr.write(
                f"Unsupported engine {args.engine!r}; expected one of: {', '.join(SUPPORTED_SQL_ENGINES)}\n"
            )
            return 2
        report = asyncio.run(_dispatch_capture(args))
        encoded = format_adapter_report_bytes(report)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_bytes(encoded + b"\n")
        else:
            sys.stdout.write(encoded.decode("utf-8") + "\n")
        return 0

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

    candidate_report = parse_adapter_report_bytes(args.candidate.read_bytes())
    baseline_report = parse_adapter_report_bytes(args.baseline.read_bytes())
    driver_mode: DriverMode | None = args.driver_mode
    outcomes = compare_adapter_reports(
        candidate_report,
        baseline_report,
        candidate_driver=args.candidate_driver,
        baseline_driver=args.baseline_driver,
        driver_mode=driver_mode,
        min_throughput_ratio=args.min_throughput_ratio,
        max_latency_ratio=args.max_latency_ratio,
    )
    failures = [outcome for outcome in outcomes if not outcome.passed]
    for outcome in outcomes:
        status = "PASS" if outcome.passed else "FAIL"
        line = (
            f"[{status}] {outcome.case} ({outcome.candidate_driver} vs {outcome.baseline_driver}): "
            f"throughput_ratio={outcome.throughput_ratio:.3f}, p99_ratio={outcome.p99_ratio:.3f}"
        )
        if outcome.reason:
            line += f" ({outcome.reason})"
        sys.stdout.write(line + "\n")
    return 1 if failures else 0
