"""Redis Streams queue backend with visibility timeout and DLQ routing."""

from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.framework.queues.backends.resp import (
    _PROMOTE_SCHEDULED_LUA as _PROMOTE_SCHEDULED_LUA,
)
from vertebra.framework.queues.backends.resp import (
    _RENEW_LEASE_LUA as _RENEW_LEASE_LUA,
)
from vertebra.framework.queues.backends.resp import (
    REDIS_QUEUE_DIALECT,
    AsyncRESPStreamClient,
    RESPQueueDialect,
    RESPStreamQueueBackend,
    SyncRESPStreamClient,
    _BaseAsyncRESPStreamAdapter,
    _BaseSyncRESPStreamAdapter,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.redis.notify import (
        AsyncRedisNotificationSource,
        SyncRedisNotificationSource,
    )
    from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig

__all__ = (
    "AsyncRESPStreamClient",
    "RedisQueueBackend",
    "SyncRESPStreamClient",
)


class RedisQueueBackend(RESPStreamQueueBackend):
    """Distributed task queue backend powered by Redis Streams and Sorted Sets."""

    __slots__ = ()

    _DIALECT: ClassVar[RESPQueueDialect] = REDIS_QUEUE_DIALECT

    def __init__(
        self,
        config: "QueueConfig | QueueBackendSettings | None" = None,
        *,
        client: AsyncRESPStreamClient | None = None,
        sync_client: SyncRESPStreamClient | None = None,
        notification_source: "AsyncRedisNotificationSource | None" = None,
        sync_notification_source: "SyncRedisNotificationSource | None" = None,
    ) -> None:
        """Bind the queue backend to Redis Streams clients and notification sources."""
        super().__init__(
            config,
            client=client,
            sync_client=sync_client,
            notification_source=notification_source,
            sync_notification_source=sync_notification_source,
        )

    @classmethod
    def _wrap_async_client(cls, client: Any) -> AsyncRESPStreamClient:
        return _AsyncRedisStreamAdapter(client)

    @classmethod
    def _wrap_sync_client(cls, client: Any) -> SyncRESPStreamClient:
        return _SyncRedisStreamAdapter(client)


class _AsyncRedisStreamAdapter(_BaseAsyncRESPStreamAdapter):
    """Adapter bridging AsyncRedisClient to the AsyncRESPStreamClient protocol."""

    __slots__ = ()

    _AS_PAIRS: ClassVar[bool] = False
    _XRANGE_START_END: ClassVar[bool] = True
    _EVAL_ATTR: ClassVar[str] = "eval_script"
    _ASYNC_CLOSE: ClassVar[bool] = False


class _SyncRedisStreamAdapter(_BaseSyncRESPStreamAdapter):
    """Adapter bridging SyncRedisClient to the SyncRESPStreamClient protocol."""

    __slots__ = ()

    _AS_PAIRS: ClassVar[bool] = False
