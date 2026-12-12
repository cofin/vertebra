"""Comparator pairings, allow-list rules, and report checking for SQL adapter benchmarks."""

from __future__ import annotations

import math
from typing import Final, Literal

import msgspec

from tools.benchmarks.adapters.base import AdapterBenchmarkCase, AdapterBenchmarkReport

__all__ = (
    "COMPARATORLESS_CASES",
    "COMPARATOR_ALLOW_LIST",
    "COMPARATOR_PAIRS",
    "ComparatorCheckOutcome",
    "ComparatorStatus",
    "_format_comparator_outcome",
    "check_report_against_comparators",
)

type ComparatorStatus = Literal["pass", "fail", "allowed", "missing", "skipped"]

COMPARATOR_PAIRS: Final[dict[str, tuple[str, ...]]] = {
    "vertebra-sqlite-sync": ("sqlite3",),
    "vertebra-sqlite-async": ("aiosqlite",),
    "vertebra-duckdb-sync": ("duckdb",),
    "vertebra-mysql-sync": ("pymysql", "MySQLdb"),
    "vertebra-mariadb-sync": ("pymysql", "MySQLdb"),
    "vertebra-mysql-async": ("aiomysql",),
    "vertebra-mariadb-async": ("aiomysql",),
    "vertebra-oracle-sync": ("oracledb-sync",),
    "vertebra-oracle-async": ("oracledb-async",),
    "vertebra-mssql-sync": ("pymssql", "pyodbc"),
    "vertebra-spanner-sync": ("google-cloud-spanner-sync",),
    "vertebra-bigquery-sync": ("google-cloud-bigquery-sync",),
    "sqlalchemy-vtb-sync": ("sqlalchemy-vanilla-sync",),
    "vertebra-sqlspec-sqlite-sync": ("sqlspec-sqlite-sync",),
    "vertebra-sqlspec-duckdb-sync": ("sqlspec-duckdb-sync",),
    "vertebra-sqlspec-postgres-async": ("sqlspec-asyncpg",),
    "vertebra-aa-sqlite-sync": ("vanilla-aa-sqlite-sync",),
    "vertebra-aa-sqlite-async": ("vanilla-aa-sqlite-async",),
    "vertebra-aa-postgres-sync": ("vanilla-aa-postgres-sync",),
    "vertebra-aa-postgres-async": ("vanilla-aa-postgres-async",),
    "vertebra-sync": ("psycopg-sync",),
    "vertebra-async": ("asyncpg",),
}

COMPARATOR_ALLOW_LIST: Final[dict[str, str]] = {
    "vertebra-bigquery-sync": "Emulator round trip dominates and drifts with job history.",
    "vertebra-spanner-sync": "Emulator round trip dominates the measurement.",
    "vertebra-mssql-sync": "Nearly all time is inside the engine round trip; results sit within run-to-run variation.",
    "vertebra-duckdb-sync": "Each call re-parses and re-prepares its SQL; the driver does not reuse prepared statements.",
    "vertebra-sqlspec-duckdb-sync": (
        "Each call re-parses and re-prepares its SQL; the driver does not reuse prepared statements."
    ),
    "vertebra-oracle-sync": (
        "Upstream oracle/rust-oracledb#101 clears the statement cache when AUTH_MAX_OPEN_CURSORS is absent."
    ),
    "vertebra-oracle-async": (
        "Upstream oracle/rust-oracledb#101 clears the statement cache when AUTH_MAX_OPEN_CURSORS is absent."
    ),
}

COMPARATORLESS_CASES: Final[dict[tuple[str, str], str]] = {
    ("vertebra-async", "pipeline_select_16"): "No comparator driver runs a pipelined statement case.",
}


class ComparatorCheckOutcome(msgspec.Struct, frozen=True, gc=False):
    """Comparison outcome between one Vertebra case and its comparator driver."""

    engine: str
    case: str
    vertebra_driver: str
    comparator_driver: str | None
    vertebra_median_ms: float
    comparator_median_ms: float | None
    median_ratio: float | None
    status: ComparatorStatus
    reason: str | None = None


def check_report_against_comparators(
    report: AdapterBenchmarkReport,
    *,
    max_median_ratio: float = 1.0,
) -> tuple[ComparatorCheckOutcome, ...]:
    """Compare each paired Vertebra case in a captured report against its comparator driver(s)."""
    if not math.isfinite(max_median_ratio) or max_median_ratio <= 0.0:
        msg = f"max_median_ratio must be finite and > 0 (got {max_median_ratio!r})"
        raise ValueError(msg)

    cases_by_key: dict[tuple[str, str], AdapterBenchmarkCase] = {
        (item.case, item.driver): item for item in report.cases
    }
    outcomes: list[ComparatorCheckOutcome] = []

    for item in report.cases:
        comparator_labels = COMPARATOR_PAIRS.get(item.driver)
        if comparator_labels is None:
            continue

        matched = [
            cases_by_key[(item.case, label)] for label in comparator_labels if (item.case, label) in cases_by_key
        ]
        if not matched:
            skip_reason = COMPARATORLESS_CASES.get((item.driver, item.case))
            if skip_reason is not None:
                missing_status: ComparatorStatus = "skipped"
                missing_reason = skip_reason
            else:
                missing_status = "missing"
                missing_reason = "no comparator case in report"
            outcomes.append(
                ComparatorCheckOutcome(
                    engine=report.engine,
                    case=item.case,
                    vertebra_driver=item.driver,
                    comparator_driver=None,
                    vertebra_median_ms=item.median_ms,
                    comparator_median_ms=None,
                    median_ratio=None,
                    status=missing_status,
                    reason=missing_reason,
                )
            )
            continue

        for comparator in matched:
            ratio = item.median_ms / comparator.median_ms
            if ratio <= max_median_ratio:
                status: ComparatorStatus = "pass"
                reason: str | None = None
            elif item.driver in COMPARATOR_ALLOW_LIST:
                status = "allowed"
                reason = COMPARATOR_ALLOW_LIST[item.driver]
            else:
                status = "fail"
                reason = f"median_ratio {ratio:.3f} > {max_median_ratio:.3f}"
            outcomes.append(
                ComparatorCheckOutcome(
                    engine=report.engine,
                    case=item.case,
                    vertebra_driver=item.driver,
                    comparator_driver=comparator.driver,
                    vertebra_median_ms=item.median_ms,
                    comparator_median_ms=comparator.median_ms,
                    median_ratio=ratio,
                    status=status,
                    reason=reason,
                )
            )

    return tuple(outcomes)


def _format_comparator_outcome(outcome: ComparatorCheckOutcome) -> str:
    if outcome.status == "missing":
        return f"[MISSING] {outcome.engine} {outcome.case} ({outcome.vertebra_driver}): {outcome.reason}"
    if outcome.status == "skipped":
        return f"[SKIP] {outcome.engine} {outcome.case} ({outcome.vertebra_driver}): {outcome.reason}"

    tag = {"pass": "PASS", "allowed": "ALLOW", "fail": "FAIL"}[outcome.status]
    ratio = outcome.median_ratio if outcome.median_ratio is not None else 0.0
    line = (
        f"[{tag}] {outcome.engine} {outcome.case} "
        f"({outcome.vertebra_driver} vs {outcome.comparator_driver}): median_ratio={ratio:.3f}"
    )
    if outcome.reason:
        line += f" ({outcome.reason})"
    return line
