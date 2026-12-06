"""Oracle ADK session, 23ai vector/FTS memory, and artifact stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, NotRequired, TypedDict

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.oracle.adk.artifact import (
    OracleAsyncADKArtifactStore,
    OracleSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk.artifact import (
    _OracleADKArtifactSQLMixin as _OracleADKArtifactSQLMixin,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk.memory import (
    OracleAsyncADKMemoryStore,
    OracleSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk.memory import (
    _OracleADKMemorySQLMixin as _OracleADKMemorySQLMixin,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk.session import (
    OracleAsyncADKStore,
    OracleSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk.session import (
    _OracleADKSessionSQLMixin as _OracleADKSessionSQLMixin,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "OracleADKCompressionConfig",
    "OracleADKConfig",
    "OracleADKPartitionConfig",
    "OracleAsyncADKArtifactStore",
    "OracleAsyncADKMemoryStore",
    "OracleAsyncADKStore",
    "OracleSyncADKArtifactStore",
    "OracleSyncADKMemoryStore",
    "OracleSyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class OracleADKCompressionConfig(TypedDict):
    """Oracle-specific ADK table compression settings."""

    enabled: NotRequired[bool]
    """Enable Oracle table compression clauses."""

    algorithm: NotRequired[str]
    """Oracle compression algorithm key."""


class OracleADKPartitionConfig(TypedDict):
    """Oracle-specific ADK table partitioning settings."""

    strategy: NotRequired[str]
    """Partitioning strategy, such as ``hash`` or ``range``."""

    partition_count: NotRequired[int]
    """Hash partition count."""

    partitions: NotRequired[int]
    """Alias for ``partition_count``."""

    interval: NotRequired[str]
    """Range partition interval key."""

    initial_less_than: NotRequired[str]
    """Initial range partition upper bound expression."""

    partition_key: NotRequired[str]
    """Default partition key for all ADK tables."""

    session_partition_key: NotRequired[str]
    """Partition key override for the session table."""

    events_partition_key: NotRequired[str]
    """Partition key override for the events table."""

    app_state_partition_key: NotRequired[str]
    """Partition key override for the app state table."""

    user_state_partition_key: NotRequired[str]
    """Partition key override for the user state table."""

    memory_partition_key: NotRequired[str]
    """Partition key override for the memory table."""


class OracleADKConfig(ADKConfig, total=False):
    """Oracle-specific ADK extension settings under ``extension_config['adk']``."""

    compress_events: NotRequired[bool]
    """Enable Oracle row-store compression on the ADK events table."""

    retention_days: NotRequired[int | None]
    """Default retention window in days for ADK memory and event maintenance."""

    memory_retention_days: NotRequired[int | None]
    """Optional memory-specific retention window in days."""

    use_fts: NotRequired[bool]
    """Enable Oracle Text ``CTXSYS.CONTEXT`` full-text indexing on memory content."""

    fts_operator: NotRequired[str]
    """Oracle Text boolean combination operator (defaults to ``'ACCUM'``)."""

    vector_index_type: NotRequired[str]
    """Vector index algorithm for Oracle 23ai memory embeddings."""

    vector_dimensions: NotRequired[int]
    """Dimensionality of embedding vectors stored in Oracle 23ai ``VECTOR`` columns."""

    inmemory: NotRequired[bool]
    """Enable Oracle ``INMEMORY`` table clauses on ADK tables."""

    in_memory: NotRequired[bool]
    """Upstream alias enabling Oracle ``INMEMORY`` clauses on ADK tables."""

    json_storage: NotRequired[str]
    """Override Oracle JSON column storage mode (``'json'``, ``'blob_json'``, ``'blob_plain'``)."""

    compression: NotRequired[OracleADKCompressionConfig | str]
    """Oracle ADK table compression clause or configuration mapping."""

    partitioning: NotRequired[OracleADKPartitionConfig]
    """Oracle ADK table partitioning settings."""

    table_options: NotRequired[str]
    """Default raw Oracle table storage options applied across ADK tables."""

    session_table_options: NotRequired[str]
    """Raw Oracle table options for the ADK session table."""

    events_table_options: NotRequired[str]
    """Raw Oracle table options for the ADK events table."""

    app_state_table_options: NotRequired[str]
    """Raw Oracle table options for the ADK app state table."""

    user_state_table_options: NotRequired[str]
    """Raw Oracle table options for the ADK user state table."""

    memory_table_options: NotRequired[str]
    """Raw Oracle table options for the ADK memory table."""
