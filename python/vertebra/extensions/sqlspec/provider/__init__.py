"""Shared-memory RPC provider host and zero-copy Arrow IPC buffer for SQLSpec drivers."""

from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.broker import (
    AsyncBrokerLeaseSource,
    SyncBrokerLeaseSource,
)
from vertebra.extensions.sqlspec.provider._async import SQLSpecAsyncProvider
from vertebra.extensions.sqlspec.provider._common import BaseSQLSpecProvider as BaseSQLSpecProvider
from vertebra.extensions.sqlspec.provider._sync import SQLSpecSyncProvider
from vertebra.extensions.sqlspec.provider.arrow import coerce_pyarrow_table as coerce_pyarrow_table
from vertebra.extensions.sqlspec.provider.arrow import unlink_arrow_shm as unlink_arrow_shm
from vertebra.extensions.sqlspec.provider.rpc import (
    BrokerRPCRequest,
    BrokerRPCResponse,
)

__all__ = (
    "ArrowCursor",
    "AsyncBrokerLeaseSource",
    "BrokerRPCRequest",
    "BrokerRPCResponse",
    "SQLSpecAsyncProvider",
    "SQLSpecSyncProvider",
    "SyncBrokerLeaseSource",
)
