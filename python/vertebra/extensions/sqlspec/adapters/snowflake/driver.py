"""Snowflake SQL synchronous and asynchronous SQLSpec drivers over pure-Rust Vertebra drivers."""

from typing import Any, ClassVar

from sqlspec.core import ParameterStyle, StatementConfig

from vertebra.extensions.sqlspec.adapters.snowflake.core import (
    default_statement_config,
    map_snowflake_exception,
)
from vertebra.extensions.sqlspec.adapters.snowflake.data_dictionary import (
    SnowflakeAsyncDataDictionary,
    SnowflakeSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = ("SnowflakeAsyncDriver", "SnowflakeSyncDriver")


class _SnowflakeDriverMixin:
    """Shared dialect helpers inherited by synchronous and asynchronous Snowflake drivers."""

    __slots__ = ()

    dialect: Any = "snowflake"
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return ``None`` because Snowflake SQL does not report ``lastrowid``."""
        _ = cursor
        return None

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default Snowflake ``StatementConfig`` targeting ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        """Map Snowflake native and transport errors to SQLSpec exception subclasses."""
        return map_snowflake_exception(exc)


class SnowflakeSyncDriver(_SnowflakeDriverMixin, BaseSyncDriver):
    """Synchronous Snowflake SQL SQLSpec driver backed by Vertebra ``SyncSnowflakeDriver``."""

    __slots__ = ()

    _data_dictionary_cls = SnowflakeSyncDataDictionary

    def begin(self) -> None:
        """Begin a Snowflake transaction, mapping stateless REST ``NotSupportedError`` to ``DialectNotSupportedError``."""
        try:
            super().begin()
        except Exception as exc:
            mapped = self._map_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise

    def _cache_hit_owner(self) -> type[BaseSyncDriver]:
        """Return ``SnowflakeSyncDriver`` because it overrides ``resolve_last_inserted_id``."""
        return SnowflakeSyncDriver


class SnowflakeAsyncDriver(_SnowflakeDriverMixin, BaseAsyncDriver):
    """Asynchronous Snowflake SQL SQLSpec driver backed by Vertebra ``AsyncSnowflakeDriver``."""

    __slots__ = ()

    _data_dictionary_cls = SnowflakeAsyncDataDictionary

    async def begin(self) -> None:
        """Begin a Snowflake transaction asynchronously, mapping ``NotSupportedError`` to ``DialectNotSupportedError``."""
        try:
            await super().begin()
        except Exception as exc:
            mapped = self._map_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise

    def _cache_hit_owner(self) -> type[BaseAsyncDriver]:
        """Return ``SnowflakeAsyncDriver`` because it overrides ``resolve_last_inserted_id``."""
        return SnowflakeAsyncDriver
