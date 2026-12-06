"""MySQL and MariaDB ADK session, event, memory (`FULLTEXT`/native `VECTOR`), and artifact metadata stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.mysql.adk.artifact import (
    MySQLAsyncADKArtifactStore,
    MySQLSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.mysql.adk.memory import (
    MySQLAsyncADKMemoryStore,
    MySQLSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.mysql.adk.session import (
    MySQLAsyncADKStore,
    MySQLSyncADKStore,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "MySQLADKConfig",
    "MySQLAsyncADKArtifactStore",
    "MySQLAsyncADKMemoryStore",
    "MySQLAsyncADKStore",
    "MySQLSyncADKArtifactStore",
    "MySQLSyncADKMemoryStore",
    "MySQLSyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class MySQLADKConfig(ADKConfig, total=False):
    """MySQL-specific ADK extension configuration keys under ``extension_config['adk']``."""

    enable_event_generated_columns: NotRequired[bool]
    """Create MySQL generated columns and indexes for event author and node path JSON fields."""

    enable_covering_indexes: NotRequired[bool]
    """Include ``invocation_id`` inside ADK event replay indexes."""

    session_table_options: NotRequired[str]
    """Raw MySQL table options appended to the ADK sessions table DDL."""

    events_table_options: NotRequired[str]
    """Raw MySQL table options appended to the ADK events table DDL."""

    app_state_table_options: NotRequired[str]
    """Raw MySQL table options appended to the ADK app state table DDL."""

    user_state_table_options: NotRequired[str]
    """Raw MySQL table options appended to the ADK user state table DDL."""

    memory_table_options: NotRequired[str]
    """Raw MySQL table options appended to the ADK memory table DDL."""

    artifact_table_options: NotRequired[str]
    """Raw MySQL table options appended to the ADK artifact metadata table DDL."""

    enable_vector_index: NotRequired[bool]
    """Enable native ``VECTOR(dims)`` column and distance search when server supports it."""

    use_vector_type: NotRequired[bool]
    """Enable native ``VECTOR(dims)`` column and SQL cosine distance when supported by server version."""

    vector_dimensions: NotRequired[int]
    """Dimensionality of embedding vectors stored in native ``VECTOR(N)`` columns."""

    memory_retention_days: NotRequired[int]
    """Optional retention window in days for ADK memory entries."""

    use_fts: NotRequired[bool]
    """Optional ``FULLTEXT`` search flag aliased to ``memory_use_fts``."""

    server_version: NotRequired[str]
    """Optional explicit MySQL or MariaDB version string overriding ``SELECT VERSION()`` probing."""
