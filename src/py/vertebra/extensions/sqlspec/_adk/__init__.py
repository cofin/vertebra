"""Shared template-method ADK session, memory, and artifact store bases for SQLSpec adapters."""

from __future__ import annotations

from vertebra.extensions.sqlspec._adk._exec import (
    ADKCreateSessionPlan,
    ADKParams,
    ADKRowWritePlan,
    ReturningStatement,
    WriteStatement,
    WriteThenSelectStatements,
    adk_bind_args,
    adk_settings,
    decode_json_dict,
    ensure_utc,
    explicit_write_tx_async,
    explicit_write_tx_sync,
    implicit_write_tx_async,
    implicit_write_tx_sync,
    is_renewal_requested,
    item_embedding,
    resolve_json_codecs,
    returns_when_table_missing,
    returns_when_table_missing_async,
    rows_affected,
    validate_event_scope,
)
from vertebra.extensions.sqlspec._adk.artifact import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    CloudAsyncADKArtifactStore,
    CloudSyncADKArtifactStore,
    StoredArtifact,
)
from vertebra.extensions.sqlspec._adk.memory import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
)
from vertebra.extensions.sqlspec._adk.session import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    merge_scoped_state,
)

__all__ = (
    "ADKCreateSessionPlan",
    "ADKParams",
    "ADKRowWritePlan",
    "AdapterAsyncADKArtifactStore",
    "AdapterAsyncADKMemoryStore",
    "AdapterAsyncADKStore",
    "AdapterSyncADKArtifactStore",
    "AdapterSyncADKMemoryStore",
    "AdapterSyncADKStore",
    "CloudAsyncADKArtifactStore",
    "CloudSyncADKArtifactStore",
    "ReturningStatement",
    "StoredArtifact",
    "StoredMemory",
    "WriteStatement",
    "WriteThenSelectStatements",
    "adk_bind_args",
    "adk_settings",
    "decode_json_dict",
    "ensure_utc",
    "explicit_write_tx_async",
    "explicit_write_tx_sync",
    "implicit_write_tx_async",
    "implicit_write_tx_sync",
    "is_renewal_requested",
    "item_embedding",
    "merge_scoped_state",
    "resolve_json_codecs",
    "returns_when_table_missing",
    "returns_when_table_missing_async",
    "rows_affected",
    "validate_event_scope",
)
