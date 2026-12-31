"""Database connection broker and cross-process statement cache extension."""

from typing import TYPE_CHECKING

from vertebra.extensions.broker._config import (
    BrokerConfig,
    BrokerMetrics,
    ChannelMessage,
    PoolMetrics,
    StatementPlan,
)
from vertebra.extensions.broker._lease import (
    AsyncBrokerLeaseSource,
    AsyncConnectionLease,
    SyncBrokerLeaseSource,
    SyncConnectionLease,
)
from vertebra.extensions.broker._stream import (
    AsyncBrokerStream,
    SyncBrokerStream,
)
from vertebra.extensions.broker.dbrpc import (
    DBRPC_HEADER_SIZE,
    DBRPC_VERSION,
    DBRPCHeader,
    DBRPCOp,
    DBRPCRequest,
    DBRPCResponse,
)
from vertebra.extensions.broker.engines import BrokerEngineDiscovery
from vertebra.extensions.broker.errors import (
    BrokerAttachError,
    BrokerAuthenticationError,
    BrokerSegmentInUseError,
    LeaseQuarantinedError,
)
from vertebra.extensions.broker.host import BrokerHost, ShutdownReport
from vertebra.extensions.broker.transport import (
    AsyncBrokerTransport,
    SyncBrokerTransport,
)
from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.broker.plugin import BrokerPlugin

__all__ = (
    "DBRPC_HEADER_SIZE",
    "DBRPC_VERSION",
    "AsyncBrokerLeaseSource",
    "AsyncBrokerStream",
    "AsyncBrokerTransport",
    "AsyncConnectionLease",
    "BrokerAttachError",
    "BrokerAuthenticationError",
    "BrokerConfig",
    "BrokerEngineDiscovery",
    "BrokerHost",
    "BrokerMetrics",
    "BrokerPlugin",
    "BrokerSegmentInUseError",
    "ChannelMessage",
    "DBRPCHeader",
    "DBRPCOp",
    "DBRPCRequest",
    "DBRPCResponse",
    "LeaseQuarantinedError",
    "PoolMetrics",
    "ShutdownReport",
    "StatementPlan",
    "SyncBrokerLeaseSource",
    "SyncBrokerStream",
    "SyncBrokerTransport",
    "SyncConnectionLease",
)

__getattr__, __dir__ = lazy_exports(
    __name__,
    __all__,
    {"BrokerPlugin": ("vertebra.extensions.broker.plugin", "BrokerPlugin")},
)
