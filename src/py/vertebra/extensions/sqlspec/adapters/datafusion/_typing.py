"""Apache DataFusion SQLSpec adapter typed schemas and connection/session contexts."""

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict

from vertebra.db.adapters.datafusion.config import DataFusionMode, TableRegistration
from vertebra.extensions.sqlspec.driver import (
    _AdapterAsyncConnectionContext,
    _AdapterAsyncSessionContext,
    _AdapterSyncConnectionContext,
    _AdapterSyncSessionContext,
)
from vertebra.storage import SyncObjectStore

if TYPE_CHECKING:
    from vertebra.db.adapters.datafusion.driver import DataFusionEngine

    _SyncConnectionBase = _AdapterSyncConnectionContext[DataFusionEngine]
    _AsyncConnectionBase = _AdapterAsyncConnectionContext[DataFusionEngine]
    _SyncSessionBase = _AdapterSyncSessionContext[Any]
    _AsyncSessionBase = _AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = _AdapterSyncConnectionContext
    _AsyncConnectionBase = _AdapterAsyncConnectionContext
    _SyncSessionBase = _AdapterSyncSessionContext
    _AsyncSessionBase = _AdapterAsyncSessionContext

__all__ = (
    "DataFusionAsyncConnectionContext",
    "DataFusionAsyncSessionContext",
    "DataFusionConnectionParams",
    "DataFusionDriverFeatures",
    "DataFusionPoolParams",
    "DataFusionSyncConnectionContext",
    "DataFusionSyncSessionContext",
)


class DataFusionConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by `DataFusionSyncConfig` and `DataFusionAsyncConfig`."""

    dsn: NotRequired[str]
    """DataFusion connection DSN string."""
    url: NotRequired[str]
    """DataFusion `datafusion://` connection URL string."""
    mode: NotRequired[DataFusionMode]
    """Execution topology (`in_process`)."""
    target_partitions: NotRequired[int]
    """Target query execution parallelism across CPU partitions."""
    memory_limit_mb: NotRequired[int]
    """Per-context DataFusion execution memory pool cap in megabytes."""
    tables: NotRequired[
        Sequence[TableRegistration | Mapping[str, Any]] | Mapping[str, str | TableRegistration | Mapping[str, Any]]
    ]
    """File or remote table sources registered on engine creation."""
    arrow_tables: NotRequired[Mapping[str, Any]]
    """In-memory PyArrow tables registered on engine creation."""
    object_stores: NotRequired[Mapping[str, SyncObjectStore]]
    """Object-store backends bound to URI prefixes for remote table reads."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class DataFusionPoolParams(DataFusionConnectionParams, total=False):
    """Typed pool parameters extending `DataFusionConnectionParams`."""

    min_size: NotRequired[int]
    """Accepted for interface parity; ignored by embedded DataFusion."""
    max_size: NotRequired[int]
    """Accepted for interface parity; ignored by embedded DataFusion."""
    share_pool: NotRequired[bool]
    """Accepted for interface parity; embedded DataFusion engines are unpooled."""


class DataFusionDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for DataFusion SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established DataFusion engine."""
    reset_session_on_release: NotRequired[bool]
    """Accepted for interface parity with pooled adapters."""
    tables: NotRequired[
        Sequence[TableRegistration | Mapping[str, Any]] | Mapping[str, str | TableRegistration | Mapping[str, Any]]
    ]
    """File or remote table sources registered on engine creation."""
    arrow_tables: NotRequired[Mapping[str, Any]]
    """In-memory PyArrow tables registered on engine creation."""
    object_stores: NotRequired[Mapping[str, SyncObjectStore]]
    """Object-store backends bound to URI prefixes for remote table reads."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend implementation identifier."""


class DataFusionSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager yielding a configured `DataFusionEngine`."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DataFusion"


class DataFusionAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager yielding a configured `DataFusionEngine`."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DataFusion"


class DataFusionSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `DataFusionSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = DataFusionSyncConnectionContext
    _engine_label: ClassVar[str] = "DataFusion"


class DataFusionAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `DataFusionAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = DataFusionAsyncConnectionContext
    _engine_label: ClassVar[str] = "DataFusion"
