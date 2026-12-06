"""Asynchronous native Redis driver powered by vertebra._redis."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.db.adapters._resp_driver import _AsyncRESPDriverBase
from vertebra.db.adapters.redis.config import RedisConfig
from vertebra.db.adapters.redis.core import (
    _reject_memory_url,
    build_redis_client_kwargs,
    hash_slot,
)
from vertebra.db.adapters.redis.notify import (
    AsyncRedisNotificationSource,
    RedisNotifyConfig,
)
from vertebra.db.driver import REDIS_DIALECT_TAG
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra._redis import (
        AsyncRedisClient,
        AsyncRedisListener,
        AsyncRedisPipeline,
    )

__all__ = ("AsyncRedisDriver",)


class AsyncRedisDriver(_AsyncRESPDriverBase[RedisConfig, "AsyncRedisClient"]):
    """Asynchronous native Redis driver powered by vertebra._redis."""

    __slots__ = (
        "_active_listener",
        "_client",
        "_client_token",
        "_invalidation_listeners",
        "_master_address",
        "_pubsub_queue",
    )

    dialect: ClassVar[str] = "redis"
    dialect_tag: ClassVar[int] = REDIS_DIALECT_TAG
    _config_cls: ClassVar[type[RedisConfig]] = RedisConfig
    _engine_label: ClassVar[str] = "Redis"
    _plain_scheme: ClassVar[str] = "redis"
    _tls_scheme: ClassVar[str] = "rediss"

    _active_listener: AsyncRedisListener | None
    _client: AsyncRedisClient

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

    def handle_invalidation_push(self, keys: Sequence[str | bytes] | None) -> int:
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

    async def delete(self, key: str) -> bool:
        """Delete key from Redis, returning True if key was removed."""
        keys_arg = [key] if isinstance(key, str) else list(key)
        return bool(await self._run_with_client(lambda client: client.delete(keys_arg)))

    async def unlink(self, *keys: str) -> int:
        """Asynchronously unlink keys from Redis in background threads."""
        keys_list = list(keys)
        return await self._run_with_client(lambda client: client.unlink(keys_list))

    async def eval_script(
        self,
        script: str,
        keys: Sequence[str] = (),
        args: Sequence[bytes | str | int | float] = (),
    ) -> Any:
        """Execute a Lua script via EVALSHA with automatic EVAL fallback."""
        keys_list = list(keys)
        args_list = list(args)
        return await self._run_with_client(lambda client: client.eval_script(script, keys_list, args_list))

    async def execute_command(self, *parts: str | bytes | int) -> Any:
        """Execute a raw Redis command."""
        parts_list = list(parts)
        return await self._run_with_client(lambda client: client.execute_command(parts_list))

    def pipeline(self, atomic: bool = False) -> AsyncRedisPipeline:
        """Create a new asynchronous command pipeline."""
        return self._client.pipeline(atomic=atomic)

    async def execute_pipeline(self, commands: Sequence[Sequence[bytes | str | int]]) -> list[Any]:
        """Execute a batch of commands in a single asynchronous pipeline."""

        async def _op(client: AsyncRedisClient) -> list[Any]:
            pipe = client.pipeline(atomic=False)
            for cmd in commands:
                pipe.execute_command(list(cmd))
            return await pipe.results()

        return await self._run_with_client(_op)

    async def spublish(self, shard_channel: str, message: bytes | str) -> int:
        """Publish a message to a sharded pub/sub channel."""
        return await self._run_with_client(lambda client: client.spublish(shard_channel, message))

    async def reconnect(self, password: str | None = None) -> None:
        """Reconnect to Redis with an optional updated password."""
        cfg = getattr(self, "config", None)
        provider = cfg.effective_database_token_provider if cfg is not None else None
        if password is not None or provider is None:
            await self._client.reconnect(password=password)
            if password is not None and cfg is not None:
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
                return
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    continue
                raise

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
    ) -> AsyncRedisClient:
        """Create a native AsyncRedisClient from RedisConfig."""
        mod = ensure_module("vertebra._redis", package="vertebra-core[redis]", extra="redis")
        kwargs = build_redis_client_kwargs(config, resolved_password=resolved_password)
        return cast("AsyncRedisClient", mod.AsyncRedisClient(**kwargs))

    @classmethod
    async def _query_sentinel_master(cls, client: AsyncRedisClient, name: str) -> Any:
        """Query a Sentinel probe client asynchronously for the primary address of `name`."""
        return await client.execute_command(["SENTINEL", "get-master-addr-by-name", name])

    @classmethod
    async def _close_client(cls, client: AsyncRedisClient) -> None:
        """Close an asynchronous Redis client handle."""
        client.close()
