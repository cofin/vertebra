"""Databricks SQL synchronous and asynchronous SQLSpec drivers over pure-Rust Vertebra drivers."""

from typing import Any, ClassVar

from sqlspec.core import ParameterStyle, StatementConfig

from vertebra.extensions.sqlspec.adapters.databricks.core import (
    default_statement_config,
    map_databricks_exception,
)
from vertebra.extensions.sqlspec.adapters.databricks.data_dictionary import (
    DatabricksAsyncDataDictionary,
    DatabricksSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = ("DatabricksAsyncDriver", "DatabricksSyncDriver")


class _DatabricksDriverMixin:
    """Shared dialect helpers inherited by synchronous and asynchronous Databricks drivers."""

    __slots__ = ()

    dialect: Any = "databricks"
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return ``None`` because Databricks SQL does not report ``lastrowid``."""
        _ = cursor
        return None

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default Databricks `StatementConfig` targeting `ParameterStyle.QMARK`."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        """Map Databricks native and transport errors to SQLSpec exception subclasses."""
        return map_databricks_exception(exc)


class DatabricksSyncDriver(_DatabricksDriverMixin, BaseSyncDriver):
    """Synchronous Databricks SQL SQLSpec driver backed by Vertebra `SyncDatabricksDriver`."""

    __slots__ = ()

    _data_dictionary_cls = DatabricksSyncDataDictionary

    def _cache_hit_owner(self) -> type[BaseSyncDriver]:
        """Return `DatabricksSyncDriver` because it overrides `resolve_last_inserted_id`."""
        return DatabricksSyncDriver

    def begin(self) -> None:
        """Begin a Databricks transaction, mapping stateless REST `NotSupportedError` to `DialectNotSupportedError`."""
        try:
            super().begin()
        except Exception as exc:
            mapped = self._map_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise


class DatabricksAsyncDriver(_DatabricksDriverMixin, BaseAsyncDriver):
    """Asynchronous Databricks SQL SQLSpec driver backed by Vertebra `AsyncDatabricksDriver`."""

    __slots__ = ()

    _data_dictionary_cls = DatabricksAsyncDataDictionary

    def _cache_hit_owner(self) -> type[BaseAsyncDriver]:
        """Return `DatabricksAsyncDriver` because it overrides `resolve_last_inserted_id`."""
        return DatabricksAsyncDriver

    async def begin(self) -> None:
        """Begin a Databricks transaction asynchronously, mapping `NotSupportedError` to `DialectNotSupportedError`."""
        try:
            await super().begin()
        except Exception as exc:
            mapped = self._map_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise
