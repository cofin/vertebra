"""IBM Db2 LUW synchronous and asynchronous data dictionaries."""

from typing import ClassVar

from sqlspec.data_dictionary.dialects.db2 import Db2VersionInfo
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2AsyncDataDictionary as _UpstreamDb2AsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2SyncDataDictionary as _UpstreamDb2SyncDataDictionary,
)

__all__ = (
    "DB2AsyncDataDictionary",
    "DB2SyncDataDictionary",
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
