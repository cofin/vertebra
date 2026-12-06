"""SQL Server (MSSQL) ADK session, event, memory, and artifact stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.mssql.adk.artifact import (
    MSSQLAsyncADKArtifactStore,
    MSSQLSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk.artifact import (
    _MSSQLADKArtifactSQLMixin as _MSSQLADKArtifactSQLMixin,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk.memory import (
    MSSQLAsyncADKMemoryStore,
    MSSQLSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk.memory import (
    _MSSQLADKMemorySQLMixin as _MSSQLADKMemorySQLMixin,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk.session import (
    MSSQLAsyncADKStore,
    MSSQLSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk.session import (
    _MSSQLADKSessionSQLMixin as _MSSQLADKSessionSQLMixin,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "MSSQLADKConfig",
    "MSSQLAsyncADKArtifactStore",
    "MSSQLAsyncADKMemoryStore",
    "MSSQLAsyncADKStore",
    "MSSQLSyncADKArtifactStore",
    "MSSQLSyncADKMemoryStore",
    "MSSQLSyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class MSSQLADKConfig(ADKConfig, total=False):
    """SQL Server ADK extension settings under ``extension_config['adk']``."""

    native_json: NotRequired[bool]
    """Force native ``JSON`` column storage when ``True`` or ``NVARCHAR(MAX)`` when ``False``."""

    json_type: NotRequired[Literal["JSON", "NVARCHAR(MAX)"]]
    """Explicit SQL Server JSON column type (``'JSON'`` or ``'NVARCHAR(MAX)'``)."""

    memory_retention_days: NotRequired[int]
    """Optional retention window in days for ADK memory entries."""

    use_fts: NotRequired[bool]
    """Optional full-text enablement flag aliased to ``memory_use_fts``."""
