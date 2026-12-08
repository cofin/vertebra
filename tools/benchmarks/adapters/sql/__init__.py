"""Standalone SQL, SQLAlchemy `+vtb`, and SQLSpec adapter benchmark comparators."""

from __future__ import annotations

from tools.benchmarks.adapters.sql.advanced_alchemy import capture_advanced_alchemy_report
from tools.benchmarks.adapters.sql.cli import main
from tools.benchmarks.adapters.sql.common import (
    SUPPORTED_SQL_ENGINES,
    AdvancedAlchemyEngine,
    MySQLEngine,
    SqlSpecEngine,
)
from tools.benchmarks.adapters.sql.comparators import (
    COMPARATOR_ALLOW_LIST,
    COMPARATOR_PAIRS,
    COMPARATORLESS_CASES,
    ComparatorCheckOutcome,
    ComparatorStatus,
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

__all__ = (
    "COMPARATORLESS_CASES",
    "COMPARATOR_ALLOW_LIST",
    "COMPARATOR_PAIRS",
    "SUPPORTED_SQL_ENGINES",
    "AdvancedAlchemyEngine",
    "ComparatorCheckOutcome",
    "ComparatorStatus",
    "MySQLEngine",
    "SqlSpecEngine",
    "capture_advanced_alchemy_report",
    "capture_bigquery_report",
    "capture_duckdb_report",
    "capture_mssql_report",
    "capture_mysql_report",
    "capture_oracle_report",
    "capture_postgres_adapter_report",
    "capture_spanner_report",
    "capture_sqlalchemy_report",
    "capture_sqlite_report",
    "capture_sqlspec_report",
    "check_report_against_comparators",
    "main",
)
