"""Synchronous and asynchronous native Redis drivers powered by vertebra.db.adapters.redis._native."""

from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.db.adapters.redis.config import RedisConfig
from vertebra.db.adapters.redis.core import (
    PubSubMessage,
    _reject_memory_url,
    build_redis_client_kwargs,
    hash_slot,
)
from vertebra.db.adapters.redis.notify import (
    AsyncRedisNotificationSource,
    RedisNotifyConfig,
    SyncRedisNotificationSource,
)
from vertebra.db.driver import REDIS_DIALECT_TAG
from vertebra.db.driver.resp import _AsyncRESPDriverBase, _SyncRESPDriverBase
from vertebra.db.driver.resp_queue import AsyncRESPQueueStore, SyncRESPQueueStore
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra.db.adapters.redis._native import (
        AsyncRedisClient,
        AsyncRedisListener,
        AsyncRedisPipeline,
        SyncRedisClient,
        SyncRedisListener,
        SyncRedisPipeline,
    )

__all__ = (
    "AsyncRedisDriver",
    "AsyncRedisQueueStore",
    "SyncRedisDriver",
    "SyncRedisQueueStore",
)


class SyncRedisDriver(_SyncRESPDriverBase[RedisConfig, "SyncRedisClient"]):
    """Synchronous native Redis driver powered by vertebra.db.adapters.redis._native."""

    __slots__ = ()

    dialect: ClassVar[str] = "redis"
    dialect_tag: ClassVar[int] = REDIS_DIALECT_TAG
    _config_cls: ClassVar[type[RedisConfig]] = RedisConfig
    _engine_label: ClassVar[str] = "Redis"
    _plain_scheme: ClassVar[str] = "redis"
    _tls_scheme: ClassVar[str] = "rediss"

    _active_listener: "SyncRedisListener | None"
    _client: "SyncRedisClient"

    @property
    def cached_keys(self) -> tuple[str, ...]:
        """Return the keys currently tracked in the local RESP3 client-side cache."""
        keys = self._client.cached_keys()
        if self._invalidation_listeners:
            invalidations = self._client.drain_invalidations()
            if invalidations:
                for listener in self._invalidation_listeners:
                    listener(invalidations)
        return tuple(keys)

    @staticmethod
    def hash_slot(key: str | bytes) -> int:
        """Compute the CRC16-XMODEM hash slot (0..16383) for a key."""
        return hash_slot(key)

    def handle_invalidation_push(self, keys: "Sequence[str | bytes] | None") -> int:
        """Process an invalidation push frame."""
        invalidations = list(self._client.drain_invalidations())
        if keys is not None:
            for k in keys:
                s = k.decode("utf-8") if isinstance(k, bytes) else str(k)
                if s not in invalidations:
                    invalidations.append(s)
        if self._invalidation_listeners and invalidations:
            for listener in self._invalidation_listeners:
                listener(invalidations)
        return len(invalidations)

    def delete(self, key: "str | Sequence[str]") -> bool:
        """Delete key from Redis, returning True if key was removed."""
        keys_arg = [key] if isinstance(key, str) else list(key)
        if self._token_provider is None:
            return bool(self._client.delete(keys_arg))
        return bool(self._call_with_retry("delete", keys_arg))

    def unlink(self, *keys: str) -> int:
        """Asynchronously unlink keys from Redis in background threads."""
        keys_list = list(keys)
        if self._token_provider is None:
            return self._client.unlink(keys_list)
        return cast("int", self._call_with_retry("unlink", keys_list))

    def eval_script(
        self,
        script: str,
        keys: "Sequence[str]" = (),
        args: "Sequence[bytes | str | int | float]" = (),
    ) -> Any:
        """Execute a Lua script via EVALSHA with automatic EVAL fallback."""
        keys_list = list(keys)
        args_list = list(args)
        if self._token_provider is None:
            return self._client.eval_script(script, keys_list, args_list)
        return self._call_with_retry("eval_script", script, keys_list, args_list)

    def execute_command(self, *parts: str | bytes | int) -> Any:
        """Execute a raw Redis command."""
        parts_list = list(parts)
        if self._token_provider is None:
            return self._client.execute_command(parts_list)
        return self._call_with_retry("execute_command", parts_list)

    def pipeline(self, atomic: bool = False) -> "SyncRedisPipeline":
        """Create a new command pipeline."""
        if self._token_provider is not None:
            self._ensure_token()
        return self._client.pipeline(atomic=atomic)

    def execute_pipeline(self, commands: "Sequence[Sequence[bytes | str | int]]") -> list[Any]:
        """Execute a batch of commands in a single pipeline."""
        if self._token_provider is None:
            pipe = self._client.pipeline(atomic=False)
            for cmd in commands:
                pipe.execute_command(list(cmd))
            return pipe.results()

        def _op(client: "SyncRedisClient") -> list[Any]:
            pipe = client.pipeline(atomic=False)
            for cmd in commands:
                pipe.execute_command(list(cmd))
            return pipe.results()

        return self._run_with_client(_op)

    def spublish(self, shard_channel: str, message: bytes | str) -> int:
        """Publish a message to a sharded pub/sub channel."""
        if self._token_provider is None:
            return self._client.spublish(shard_channel, message)
        return cast("int", self._call_with_retry("spublish", shard_channel, message))

    def drain_messages(self) -> list[PubSubMessage]:
        """Drain received pub/sub messages from the active listener."""
        messages: list[PubSubMessage] = []
        if self._active_listener is not None:
            while True:
                item = self._active_listener.next_message(timeout_ms=15 if not messages else 0)
                if item is None:
                    break
                kind, ch, payload, pat = item
                msg = PubSubMessage(kind=kind, channel=ch, payload=payload, pattern=pat)
                messages.append(msg)
                if self._broker is not None:
                    self._broker.publish(ch, payload)
        return messages

    def reconnect(self, password: str | None = None) -> None:
        """Reconnect to Redis with an optional updated password."""
        provider = self.config.effective_database_token_provider
        if password is not None or provider is None:
            self._client.reconnect(password=password)
            if password is not None:
                self._client_token = password
            return
        for attempt in (0, 1):
            if attempt > 0:
                invalidate_fn = getattr(provider, "invalidate", None)
                if callable(invalidate_fn):
                    invalidate_fn()
            token = str(provider.resolve_sync(force_refresh=(attempt > 0)))
            try:
                self._client.reconnect(password=token)
                self._client_token = token
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    continue
                raise
            else:
                return

    def notification_source(
        self,
        config: RedisNotifyConfig | None = None,
        *,
        change_feed: Any = None,
    ) -> SyncRedisNotificationSource:
        """Create a synchronous notification source bound to this driver."""
        return SyncRedisNotificationSource(self, config=config, change_feed=change_feed)

    @staticmethod
    def _validate_url(url: str) -> None:
        """Validate that the configured URL uses a supported Redis scheme."""
        _reject_memory_url(url)

    @classmethod
    def _create_client(
        cls,
        config: RedisConfig,
        *,
        resolved_password: str | None = None,
    ) -> "SyncRedisClient":
        """Create a native SyncRedisClient from RedisConfig."""
        mod = ensure_module("vertebra.db.adapters.redis._native", package="vertebra-core[redis]", extra="redis")
        password = resolved_password
        if password is None and (provider := config.effective_database_token_provider) is not None:
            password = str(provider.resolve_sync())
        kwargs = build_redis_client_kwargs(config, resolved_password=password)
        return cast("SyncRedisClient", mod.SyncRedisClient(**kwargs))

    @classmethod
    def _query_sentinel_master(cls, client: "SyncRedisClient", name: str) -> Any:
        """Query a Sentinel probe client for the primary address of `name`."""
        return client.execute_command(["SENTINEL", "get-master-addr-by-name", name])


class AsyncRedisDriver(_AsyncRESPDriverBase[RedisConfig, "AsyncRedisClient"]):
    """Asynchronous native Redis driver powered by vertebra.db.adapters.redis._native."""

    __slots__ = ()

    dialect: ClassVar[str] = "redis"
    dialect_tag: ClassVar[int] = REDIS_DIALECT_TAG
    _config_cls: ClassVar[type[RedisConfig]] = RedisConfig
    _engine_label: ClassVar[str] = "Redis"
    _plain_scheme: ClassVar[str] = "redis"
    _tls_scheme: ClassVar[str] = "rediss"

    _active_listener: "AsyncRedisListener | None"
    _client: "AsyncRedisClient"

    @property
    def cached_keys(self) -> tuple[str, ...]:
        """Return the keys currently tracked in the local RESP3 client-side cache."""
        keys = self._client.cached_keys()
        if self._invalidation_listeners:
            invalidations = self._client.drain_invalidations()
            if invalidations:
                for listener in self._invalidation_listeners:
                    listener(invalidations)
        return tuple(keys)

    @staticmethod
    def hash_slot(key: str | bytes) -> int:
        """Compute the CRC16-XMODEM hash slot (0..16383) for a key."""
        return hash_slot(key)

    def handle_invalidation_push(self, keys: "Sequence[str | bytes] | None") -> int:
        """Process an invalidation push frame."""
        invalidations = list(self._client.drain_invalidations())
        if keys is not None:
            for k in keys:
                s = k.decode("utf-8") if isinstance(k, bytes) else str(k)
                if s not in invalidations:
                    invalidations.append(s)
        if self._invalidation_listeners and invalidations:
            for listener in self._invalidation_listeners:
                listener(invalidations)
        return len(invalidations)

    async def delete(self, key: "str | Sequence[str]") -> bool:
        """Delete key from Redis, returning True if key was removed."""
        keys_arg = [key] if isinstance(key, str) else list(key)
        if self._token_provider is None:
            return bool(await self._client.delete(keys_arg))
        return bool(await self._call_with_retry("delete", keys_arg))

    async def unlink(self, *keys: str) -> int:
        """Asynchronously unlink keys from Redis in background threads."""
        keys_list = list(keys)
        if self._token_provider is None:
            return await self._client.unlink(keys_list)
        return cast("int", await self._call_with_retry("unlink", keys_list))

    async def eval_script(
        self,
        script: str,
        keys: "Sequence[str]" = (),
        args: "Sequence[bytes | str | int | float]" = (),
    ) -> Any:
        """Execute a Lua script via EVALSHA with automatic EVAL fallback."""
        keys_list = list(keys)
        args_list = list(args)
        if self._token_provider is None:
            return await self._client.eval_script(script, keys_list, args_list)
        return await self._call_with_retry("eval_script", script, keys_list, args_list)

    async def execute_command(self, *parts: str | bytes | int) -> Any:
        """Execute a raw Redis command."""
        parts_list = list(parts)
        if self._token_provider is None:
            return await self._client.execute_command(parts_list)
        return await self._call_with_retry("execute_command", parts_list)

    def pipeline(self, atomic: bool = False) -> "AsyncRedisPipeline":
        """Create a new asynchronous command pipeline."""
        return self._client.pipeline(atomic=atomic)

    async def execute_pipeline(self, commands: "Sequence[Sequence[bytes | str | int]]") -> list[Any]:
        """Execute a batch of commands in a single asynchronous pipeline."""
        if self._token_provider is None:
            pipe = self._client.pipeline(atomic=False)
            for cmd in commands:
                pipe.execute_command(list(cmd))
            return await pipe.results()

        async def _op(client: "AsyncRedisClient") -> list[Any]:
            pipe = client.pipeline(atomic=False)
            for cmd in commands:
                pipe.execute_command(list(cmd))
            return await pipe.results()

        return await self._run_with_client(_op)

    async def spublish(self, shard_channel: str, message: bytes | str) -> int:
        """Publish a message to a sharded pub/sub channel."""
        if self._token_provider is None:
            return await self._client.spublish(shard_channel, message)
        return cast("int", await self._call_with_retry("spublish", shard_channel, message))

    async def reconnect(self, password: str | None = None) -> None:
        """Reconnect to Redis with an optional updated password."""
        provider = self.config.effective_database_token_provider
        if password is not None or provider is None:
            await self._client.reconnect(password=password)
            if password is not None:
                self._client_token = password
            return
        for attempt in (0, 1):
            if attempt > 0:
                invalidate_fn = getattr(provider, "invalidate", None)
                if callable(invalidate_fn):
                    invalidate_fn()
            token = str(await provider.resolve_async(force_refresh=(attempt > 0)))
            try:
                await self._client.reconnect(password=token)
                self._client_token = token
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    continue
                raise
            else:
                return

    def notification_source(
        self,
        config: RedisNotifyConfig | None = None,
        *,
        change_feed: Any = None,
    ) -> AsyncRedisNotificationSource:
        """Create an asynchronous notification source bound to this driver."""
        return AsyncRedisNotificationSource(self, config=config, change_feed=change_feed)

    async def close(self) -> None:
        """Close connections and release client resources."""
        if self._active_listener is not None:
            self._active_listener.close()
            self._active_listener = None
        self._client.close()

    @staticmethod
    def _validate_url(url: str) -> None:
        """Validate that the configured URL uses a supported Redis scheme."""
        _reject_memory_url(url)

    @classmethod
    def _create_client(
        cls,
        config: RedisConfig,
        *,
        resolved_password: str | None = None,
    ) -> "AsyncRedisClient":
        """Create a native AsyncRedisClient from RedisConfig."""
        mod = ensure_module("vertebra.db.adapters.redis._native", package="vertebra-core[redis]", extra="redis")
        kwargs = build_redis_client_kwargs(config, resolved_password=resolved_password)
        return cast("AsyncRedisClient", mod.AsyncRedisClient(**kwargs))

    @classmethod
    async def _query_sentinel_master(cls, client: "AsyncRedisClient", name: str) -> Any:
        """Query a Sentinel probe client asynchronously for the primary address of `name`."""
        return await client.execute_command(["SENTINEL", "get-master-addr-by-name", name])

    @classmethod
    async def _close_client(cls, client: "AsyncRedisClient") -> None:
        """Close an asynchronous Redis client handle."""
        client.close()


class SyncRedisQueueStore(SyncRESPQueueStore):
    """Synchronous Redis queue store implementing SyncQueueStore over RESP3 Lua scripts."""

    __slots__ = ()

    def __init__(
        self,
        driver: SyncRedisDriver,
        *,
        notification_source: SyncRedisNotificationSource | None = None,
        key_prefix: str = "vtb:queue",
    ) -> None:
        """Initialize the Redis synchronous queue store."""
        super().__init__(driver, notification_source=notification_source, key_prefix=key_prefix)


class AsyncRedisQueueStore(AsyncRESPQueueStore):
    """Asynchronous Redis queue store implementing AsyncQueueStore over RESP3 Lua scripts."""

    __slots__ = ()

    def __init__(
        self,
        driver: AsyncRedisDriver,
        *,
        notification_source: AsyncRedisNotificationSource | None = None,
        key_prefix: str = "vtb:queue",
    ) -> None:
        """Initialize the Redis asynchronous queue store."""
        super().__init__(driver, notification_source=notification_source, key_prefix=key_prefix)
