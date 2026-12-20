"""Valkey Streams queue backend with visibility timeout and DLQ routing."""

from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.framework.queues.backends.resp import (
    _PROMOTE_SCHEDULED_LUA as _PROMOTE_SCHEDULED_LUA,
)
from vertebra.framework.queues.backends.resp import (
    _RENEW_LEASE_LUA as _RENEW_LEASE_LUA,
)
from vertebra.framework.queues.backends.resp import (
    VALKEY_QUEUE_DIALECT,
    AsyncRESPStreamClient,
    RESPQueueDialect,
    RESPStreamQueueBackend,
    SyncRESPStreamClient,
    _BaseAsyncRESPStreamAdapter,
    _BaseSyncRESPStreamAdapter,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.valkey.notify import (
        AsyncValkeyNotificationSource,
        SyncValkeyNotificationSource,
    )
    from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig

__all__ = (
    "AsyncRESPStreamClient",
    "SyncRESPStreamClient",
    "ValkeyQueueBackend",
)


class ValkeyQueueBackend(RESPStreamQueueBackend):
    """Distributed task queue backend powered by Valkey Streams and Sorted Sets."""

    __slots__ = ()

    _DIALECT: ClassVar[RESPQueueDialect] = VALKEY_QUEUE_DIALECT

    def __init__(
        self,
        config: "QueueConfig | QueueBackendSettings | None" = None,
        *,
        client: AsyncRESPStreamClient | None = None,
        sync_client: SyncRESPStreamClient | None = None,
        notification_source: "AsyncValkeyNotificationSource | None" = None,
        sync_notification_source: "SyncValkeyNotificationSource | None" = None,
    ) -> None:
        """Bind the queue backend to Valkey Streams clients and notification sources."""
        super().__init__(
            config,
            client=client,
            sync_client=sync_client,
            notification_source=notification_source,
            sync_notification_source=sync_notification_source,
        )

    @classmethod
    def _wrap_async_client(cls, client: Any) -> AsyncRESPStreamClient:
        return _AsyncValkeyStreamAdapter(client)

    @classmethod
    def _wrap_sync_client(cls, client: Any) -> SyncRESPStreamClient:
        return _SyncValkeyStreamAdapter(client)


class _AsyncValkeyStreamAdapter(_BaseAsyncRESPStreamAdapter):
    """Adapter bridging AsyncValkeyClient to the AsyncRESPStreamClient protocol."""

    __slots__ = ()

    _AS_PAIRS: ClassVar[bool] = True
    _XRANGE_START_END: ClassVar[bool] = False
    _EVAL_ATTR: ClassVar[str] = "eval"
    _ASYNC_CLOSE: ClassVar[bool] = True


class _SyncValkeyStreamAdapter(_BaseSyncRESPStreamAdapter):
    """Adapter bridging SyncValkeyClient to the SyncRESPStreamClient protocol."""

    __slots__ = ()

    _AS_PAIRS: ClassVar[bool] = True
