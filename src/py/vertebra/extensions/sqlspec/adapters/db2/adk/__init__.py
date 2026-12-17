"""IBM Db2 LUW ADK session, event, memory, and artifact stores."""

from typing import TYPE_CHECKING, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.db2.adk.artifact import (
    DB2AsyncADKArtifactStore,
    DB2SyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.db2.adk.artifact import (
    _DB2ADKArtifactSQLMixin as _DB2ADKArtifactSQLMixin,
)
from vertebra.extensions.sqlspec.adapters.db2.adk.memory import (
    DB2AsyncADKMemoryStore,
    DB2SyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.db2.adk.memory import (
    _DB2ADKMemorySQLMixin as _DB2ADKMemorySQLMixin,
)
from vertebra.extensions.sqlspec.adapters.db2.adk.session import (
    DB2AsyncADKStore,
    DB2SyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.db2.adk.session import (
    _DB2ADKSessionSQLMixin as _DB2ADKSessionSQLMixin,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "DB2ADKConfig",
    "DB2AsyncADKArtifactStore",
    "DB2AsyncADKMemoryStore",
    "DB2AsyncADKStore",
    "DB2SyncADKArtifactStore",
    "DB2SyncADKMemoryStore",
    "DB2SyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class DB2ADKConfig(ADKConfig, total=False):
    """IBM Db2 ADK extension settings under ``extension_config['adk']``."""

    memory_retention_days: NotRequired[int]
    """Optional retention window in days for ADK memory entries."""
