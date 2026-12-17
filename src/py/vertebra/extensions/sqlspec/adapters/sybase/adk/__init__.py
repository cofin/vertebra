"""SAP ASE / Sybase ADK session, event, memory, and artifact stores."""

from typing import TYPE_CHECKING, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.sybase.adk.artifact import (
    SybaseAsyncADKArtifactStore,
    SybaseSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.sybase.adk.artifact import (
    _SybaseADKArtifactSQLMixin as _SybaseADKArtifactSQLMixin,
)
from vertebra.extensions.sqlspec.adapters.sybase.adk.memory import (
    SybaseAsyncADKMemoryStore,
    SybaseSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.sybase.adk.memory import (
    _SybaseADKMemorySQLMixin as _SybaseADKMemorySQLMixin,
)
from vertebra.extensions.sqlspec.adapters.sybase.adk.session import (
    SybaseAsyncADKStore,
    SybaseSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.sybase.adk.session import (
    _SybaseADKSessionSQLMixin as _SybaseADKSessionSQLMixin,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "SybaseADKConfig",
    "SybaseAsyncADKArtifactStore",
    "SybaseAsyncADKMemoryStore",
    "SybaseAsyncADKStore",
    "SybaseSyncADKArtifactStore",
    "SybaseSyncADKMemoryStore",
    "SybaseSyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class SybaseADKConfig(ADKConfig, total=False):
    """SAP ASE / Sybase ADK extension settings under ``extension_config['adk']``."""

    memory_retention_days: NotRequired[int]
    """Optional retention window in days for ADK memory entries."""
