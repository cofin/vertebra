"""Shared constants, PL/SQL guards, and storage-mode helpers for Oracle ADK stores."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any, Final

from vertebra.extensions.sqlspec._adk._exec import ADKSQLDialect
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    escape_oracle_literal,
    oracle_resolve_json_storage_mode,
    oracle_table_feature_clause,
)

__all__ = (
    "ORACLE_ADK_DIALECT",
    "ORACLE_ADK_EXTENSION_OPTIONS",
    "detect_storage_mode_async",
    "detect_storage_mode_sync",
    "oracle_adk_table_features",
    "plsql_ignore_exists",
    "plsql_ignore_missing",
)

ORACLE_ADK_DIALECT: Final = ADKSQLDialect("colon", named_params=True, limit_style="offset_fetch")

_logger = logging.getLogger(__name__)
ORACLE_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "app_state_table_options",
        "compress_events",
        "compression",
        "events_table_options",
        "fts_operator",
        "in_memory",
        "inmemory",
        "json_storage",
        "memory_retention_days",
        "memory_table_options",
        "partitioning",
        "retention_days",
        "session_table_options",
        "table_options",
        "use_fts",
        "user_state_table_options",
        "vector_dimensions",
        "vector_index_type",
    }
)


def plsql_ignore_exists(stmt: str) -> str:
    """Wrap an Oracle DDL statement to ignore ``ORA-00955`` name-already-used."""
    escaped = escape_oracle_literal(stmt)
    return (
        "BEGIN\n"
        f"    EXECUTE IMMEDIATE '{escaped}';\n"
        "EXCEPTION\n"
        "    WHEN OTHERS THEN IF SQLCODE != -955 THEN RAISE; END IF;\n"
        "END;"
    )


def plsql_ignore_missing(stmt: str, *, code: int = -942) -> str:
    """Wrap an Oracle DROP statement to ignore ``ORA-00942`` (``-942``) or ``ORA-01418`` (``-1418``)."""
    escaped = escape_oracle_literal(stmt)
    return (
        "BEGIN\n"
        f"    EXECUTE IMMEDIATE '{escaped}';\n"
        "EXCEPTION\n"
        f"    WHEN OTHERS THEN IF SQLCODE != {code} THEN RAISE; END IF;\n"
        "END;"
    )


def detect_storage_mode_sync(config: Any, override: str | None) -> str:
    """Resolve Oracle JSON storage mode synchronously using pool version cache or data dictionary."""
    cached = _cached_storage_mode(config, override)
    if cached is not None:
        return cached
    cache = getattr(config, "_oracle_version_cache", None)
    try:
        with config.provide_session() as driver:
            version_info = driver.data_dictionary.get_version(driver)
        if cache is not None:
            cache.set(version_info)
        return oracle_resolve_json_storage_mode(version_info)
    except Exception:
        _logger.debug("Oracle JSON storage mode detection failed", exc_info=True)
        return oracle_resolve_json_storage_mode(None)


async def detect_storage_mode_async(config: Any, override: str | None) -> str:
    """Resolve Oracle JSON storage mode asynchronously using pool version cache or data dictionary."""
    cached = _cached_storage_mode(config, override)
    if cached is not None:
        return cached
    cache = getattr(config, "_oracle_version_cache", None)
    try:
        async with config.provide_session() as driver:
            version_info = await driver.data_dictionary.get_version(driver)
        if cache is not None:
            cache.set(version_info)
        return oracle_resolve_json_storage_mode(version_info)
    except Exception:
        _logger.debug("Oracle JSON storage mode detection failed", exc_info=True)
        return oracle_resolve_json_storage_mode(None)


def oracle_adk_table_features(adk_cfg: Mapping[str, Any], table_kind: str) -> str:
    """Normalize Oracle ``INMEMORY``, compression, and per-table option DDL clauses."""
    normalized: dict[str, Any] = {}
    if adk_cfg.get("in_memory") or adk_cfg.get("inmemory"):
        normalized["in_memory"] = True
    compression = adk_cfg.get("compression")
    if isinstance(compression, str) and compression.strip():
        normalized["compression"] = compression.strip()
    elif isinstance(compression, Mapping) and compression.get("enabled"):
        algorithm = str(compression.get("algorithm") or "advanced").lower()
        normalized["compression"] = _ORACLE_COMPRESSION_CLAUSES.get(algorithm, "ROW STORE COMPRESS ADVANCED")
    elif table_kind == "events" and adk_cfg.get("compress_events"):
        normalized["compression"] = "ROW STORE COMPRESS ADVANCED"
    table_options = adk_cfg.get(f"{table_kind}_table_options") or adk_cfg.get("table_options")
    if isinstance(table_options, str) and table_options.strip():
        normalized["table_options"] = table_options.strip()
    return oracle_table_feature_clause(normalized)


_ORACLE_COMPRESSION_CLAUSES: Final[dict[str, str]] = {
    "basic": "ROW STORE COMPRESS BASIC",
    "oltp": "ROW STORE COMPRESS ADVANCED",
    "advanced": "ROW STORE COMPRESS ADVANCED",
    "query_low": "COLUMN STORE COMPRESS FOR QUERY LOW",
    "query_high": "COLUMN STORE COMPRESS FOR QUERY HIGH",
    "archive_low": "COLUMN STORE COMPRESS FOR ARCHIVE LOW",
    "archive_high": "COLUMN STORE COMPRESS FOR ARCHIVE HIGH",
}


def _cached_storage_mode(config: Any, override: str | None) -> str | None:
    if override is not None:
        return oracle_resolve_json_storage_mode(None, override=override)
    cache = getattr(config, "_oracle_version_cache", None)
    if cache is not None and cache.resolved:
        return oracle_resolve_json_storage_mode(cache.version, compatible_major=cache.compatible_major)
    return None
