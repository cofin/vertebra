"""Shared-memory RPC provider host and zero-copy Arrow IPC buffer for SQLSpec drivers."""

from __future__ import annotations

from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.broker import (
    AsyncBrokerLeaseSource,
    SyncBrokerLeaseSource,
)
from vertebra.extensions.sqlspec.provider._async import SQLSpecAsyncProvider
from vertebra.extensions.sqlspec.provider._base import _BaseSQLSpecProvider as _BaseSQLSpecProvider
from vertebra.extensions.sqlspec.provider._sync import SQLSpecSyncProvider
from vertebra.extensions.sqlspec.provider.arrow import (
    _coerce_pyarrow_table as _coerce_pyarrow_table,
)
from vertebra.extensions.sqlspec.provider.arrow import (
    _unlink_arrow_shm as _unlink_arrow_shm,
)
from vertebra.extensions.sqlspec.provider.rpc import (
    BrokerRpcRequest,
    BrokerRpcResponse,
)

__all__ = (
    "ArrowCursor",
    "AsyncBrokerLeaseSource",
    "BrokerRpcRequest",
    "BrokerRpcResponse",
    "SQLSpecAsyncProvider",
    "SQLSpecSyncProvider",
    "SyncBrokerLeaseSource",
)
