"""IBM Db2 LUW synchronous and asynchronous SQLSpec drivers and data dictionaries over Vertebra DRDA."""

from typing import Any, ClassVar

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.data_dictionary.dialects.db2 import Db2VersionInfo
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2AsyncDataDictionary as _UpstreamDb2AsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2SyncDataDictionary as _UpstreamDb2SyncDataDictionary,
)

from vertebra.extensions.sqlspec.adapters.db2.core import (
    default_statement_config,
    map_db2_exception,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = (
    "DB2AsyncDataDictionary",
    "DB2AsyncDriver",
    "DB2SyncDataDictionary",
    "DB2SyncDriver",
    "Db2VersionInfo",
)


class DB2SyncDataDictionary(_UpstreamDb2SyncDataDictionary):
    """Synchronous IBM Db2 data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "db2"


class DB2AsyncDataDictionary(_UpstreamDb2AsyncDataDictionary):
    """Asynchronous IBM Db2 data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "db2"


class _DB2DriverMixin:
    """Shared dialect hooks inherited by synchronous and asynchronous IBM Db2 drivers."""

    __slots__ = ()

    dialect: Any = "db2"
    _cache_hit_supports_list_names: ClassVar[bool] = True
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK
    _SAVEPOINT_SQL: ClassVar[tuple[str, str, str]] = (
        "SAVEPOINT {name} ON ROLLBACK RETAIN CURSORS",
        "RELEASE SAVEPOINT {name}",
        "ROLLBACK TO SAVEPOINT {name}",
    )

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default IBM Db2 ``StatementConfig`` targeting ``db2`` and ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_db2_exception(exc)


class DB2SyncDriver(_DB2DriverMixin, BaseSyncDriver):
    """Synchronous IBM Db2 SQLSpec driver backed by Vertebra ``SyncDB2Driver``."""

    __slots__ = ()

    _data_dictionary_cls = DB2SyncDataDictionary


class DB2AsyncDriver(_DB2DriverMixin, BaseAsyncDriver):
    """Asynchronous IBM Db2 SQLSpec driver backed by Vertebra ``AsyncDB2Driver``."""

    __slots__ = ()

    _data_dictionary_cls = DB2AsyncDataDictionary
