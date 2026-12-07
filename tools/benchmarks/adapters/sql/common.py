"""Shared types, engine registries, and sampling helpers for SQL adapter benchmarks."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Final, Literal

__all__ = (
    "SUPPORTED_SQL_ENGINES",
    "AdvancedAlchemyEngine",
    "MySQLEngine",
    "SqlSpecEngine",
    "_strip_vtb_dialect_suffix",
    "_utc_now_iso",
    "_validate_sampling",
)

type MySQLEngine = Literal["mysql", "mariadb"]
type SqlSpecEngine = Literal["sqlite", "duckdb", "postgres", "mysql", "oracle", "mssql"]
type AdvancedAlchemyEngine = Literal["sqlite", "postgres"]

SUPPORTED_SQL_ENGINES: Final[tuple[str, ...]] = (
    "postgres",
    "mysql",
    "mariadb",
    "sqlite",
    "duckdb",
    "oracle",
    "mssql",
    "spanner",
    "bigquery",
    "sqlalchemy",
    "sqlspec",
    "advanced_alchemy",
)

_SQLSPEC_ENGINES: Final[tuple[SqlSpecEngine, ...]] = (
    "sqlite",
    "duckdb",
    "postgres",
    "mysql",
    "oracle",
    "mssql",
)
_ADVANCED_ALCHEMY_ENGINES: Final[tuple[AdvancedAlchemyEngine, ...]] = (
    "sqlite",
    "postgres",
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _validate_sampling(iterations: int, warmup: int) -> None:
    if iterations < 1 or warmup < 0:
        msg = f"iterations must be >= 1 and warmup must be >= 0 (got iterations={iterations}, warmup={warmup})"
        raise ValueError(msg)


def _strip_vtb_dialect_suffix(url: str) -> str:
    if "://" not in url:
        return url
    scheme, remainder = url.split("://", 1)
    if "+" not in scheme:
        return url
    base_scheme, driver_part = scheme.split("+", 1)
    if driver_part not in {"vtb", "vtb_async"}:
        return url
    return f"{base_scheme}://{remainder}"
