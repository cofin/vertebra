"""Shared SQLite PRAGMA setup, error detection, and option constants for ADK stores."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from vertebra.extensions.sqlspec._adk import adk_settings, resolve_json_codecs
from vertebra.extensions.sqlspec._adk._exec import ADKSQLDialect
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    SQLITE_TABLE_NOT_FOUND_TEXT,
    apply_pragmas_async,
    apply_pragmas_sync,
    extension_pragma_statements,
)
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "SQLITE_ADK_DIALECT",
    "SQLITE_ADK_EXTENSION_OPTIONS",
    "_SQLiteADKCommonMixin",
    "is_missing_table_error",
)

SQLITE_ADK_DIALECT: Final = ADKSQLDialect("qmark")

SQLITE_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "pragma_overrides",
        "fts_tokenize",
        "fts_detail",
        "memory_retention_days",
        "use_fts",
    }
)


def is_missing_table_error(exc: BaseException) -> bool:
    """Return ``True`` when an exception reports a missing SQLite table."""
    return SQLITE_TABLE_NOT_FOUND_TEXT in str(exc).lower()


class _SQLiteADKCommonMixin:
    """Shared SQLite PRAGMA setup and error detection for synchronous and asynchronous ADK stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_sqlite"

    if TYPE_CHECKING:
        _configured_driver_ids: set[int]
        _json_deserializer: Any
        _json_serializer: Any
        _pragma_statements: list[str]

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_json_codecs(config)
        self._pragma_statements = self._adk_pragma_statements(config)
        self._configured_driver_ids = set()

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_missing_table_error(exc)

    def _prepare_driver_sync(self, driver: Any) -> None:
        if id(driver) not in self._configured_driver_ids:
            apply_pragmas_sync(driver, self._pragma_statements)
            self._configured_driver_ids.add(id(driver))

    async def _prepare_driver_async(self, driver: Any) -> None:
        if id(driver) not in self._configured_driver_ids:
            await apply_pragmas_async(driver, self._pragma_statements)
            self._configured_driver_ids.add(id(driver))

    @staticmethod
    def _adk_pragma_statements(config: Any) -> list[str]:
        """Build validated SQLite PRAGMA statements for ADK connections."""
        adk_cfg = adk_settings(config)
        overrides = adk_cfg.get("pragma_overrides")
        if overrides is not None and not isinstance(overrides, Mapping):
            msg = "extension_config['adk']['pragma_overrides'] must be a mapping of PRAGMA names to values"
            raise ImproperConfigurationError(msg)
        merged: list[str] = list(_SESSION_BASE_PRAGMAS)
        if overrides is not None:
            synthetic_cfg = cast(
                "Any", type("_TmpCfg", (), {"extension_config": {"adk": {"pragma_overrides": overrides}}})()
            )
            merged.extend(extension_pragma_statements(synthetic_cfg, "adk"))
        return merged


_SESSION_BASE_PRAGMAS: Final[tuple[str, ...]] = (
    "PRAGMA foreign_keys = ON",
    "PRAGMA cache_size = -64000",
    "PRAGMA mmap_size = 30000000",
    "PRAGMA journal_size_limit = 67108864",
)
