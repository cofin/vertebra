"""Databricks SQL synchronous and asynchronous SQLSpec drivers over pure-Rust Vertebra drivers."""

from typing import TYPE_CHECKING, Any, ClassVar, cast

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

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.databricks._typing import DatabricksDriverFeatures

__all__ = ("DatabricksAsyncDriver", "DatabricksSyncDriver")


class _DatabricksDriverMixin:
    """Shared dialect helpers inherited by synchronous and asynchronous Databricks drivers."""

    __slots__ = ()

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

    __slots__ = ("_data_dictionary",)

    dialect: str = "databricks"
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "DatabricksDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the synchronous Databricks SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: DatabricksSyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> DatabricksSyncDataDictionary:
        """Return lazily instantiated synchronous Databricks data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = DatabricksSyncDataDictionary()
        return self._data_dictionary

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

    __slots__ = ("_data_dictionary",)

    dialect: str = "databricks"
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "DatabricksDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the asynchronous Databricks SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: DatabricksAsyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> DatabricksAsyncDataDictionary:
        """Return lazily instantiated asynchronous Databricks data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = DatabricksAsyncDataDictionary()
        return self._data_dictionary

    async def begin(self) -> None:
        """Begin a Databricks transaction asynchronously, mapping `NotSupportedError` to `DialectNotSupportedError`."""
        try:
            await super().begin()
        except Exception as exc:
            mapped = self._map_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise
