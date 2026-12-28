"""Synchronous and asynchronous native Valkey drivers powered by vertebra.db.adapters.valkey._native."""

import contextlib
from typing import TYPE_CHECKING, Any, ClassVar, cast

import msgspec

from vertebra.db.adapters.valkey.config import ValkeyConfig
from vertebra.db.adapters.valkey.core import (
    PubSubMessage,
    ValkeyCore,
    _build_valkey_client_config,
    _decode_pubsub_item,
    _reject_valkey_url,
    hash_slot,
)
from vertebra.db.adapters.valkey.notify import (
    AsyncValkeyNotificationSource,
    SyncValkeyNotificationSource,
    ValkeyNotifyConfig,
)
from vertebra.db.driver import VALKEY_DIALECT_TAG
from vertebra.db.driver.resp import _AsyncRESPDriverBase, _SyncRESPDriverBase
from vertebra.db.driver.resp_queue import AsyncRESPQueueStore, SyncRESPQueueStore
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator, Sequence

    from vertebra.db.adapters.valkey._native import (
        AsyncValkeyClient,
        AsyncValkeyListener,
        AsyncValkeyPipeline,
        SyncValkeyClient,
        SyncValkeyListener,
        SyncValkeyPipeline,
    )

__all__ = (
    "AsyncValkeyDriver",
    "AsyncValkeyQueueStore",
    "SyncValkeyDriver",
    "SyncValkeyQueueStore",
)


class SyncValkeyDriver(_SyncRESPDriverBase[ValkeyConfig, "SyncValkeyClient"]):
    """Synchronous native Valkey driver powered by vertebra.db.adapters.valkey._native."""

    __slots__ = ()

    dialect: ClassVar[str] = "valkey"
    dialect_tag: ClassVar[int] = VALKEY_DIALECT_TAG
    _config_cls: ClassVar[type[ValkeyConfig]] = ValkeyConfig
    _engine_label: ClassVar[str] = "Valkey"
    _plain_scheme: ClassVar[str] = "valkey"
    _tls_scheme: ClassVar[str] = "valkeys"

    _active_listener: "SyncValkeyListener | None"
    _client: "SyncValkeyClient"

    @property
    def cached_keys(self) -> tuple[str, ...]:
        """Return the keys currently tracked in the local RESP3 client-side cache."""
        return tuple(self._client.cached_keys())

    @property
    def closed(self) -> bool:
        """Return True when the underlying client is closed."""
        return self._client.closed

    @staticmethod
    def hash_slot(key: str | bytes) -> int:
        """Compute the CRC16-XMODEM hash slot (0..16383) for a key."""
        return hash_slot(key)

    @staticmethod
    def encode_hello3_handshake(
        *,
        username: str | None = None,
        password: str | None = None,
        client_name: str | None = None,
    ) -> bytes:
        """Encode a RESP3 HELLO 3 handshake wire frame."""
        return ValkeyCore.encode_hello3_handshake(username=username, password=password, client_name=client_name)

    @staticmethod
    def encode_resp_command(*parts: str | bytes | int | float) -> bytes:
        """Encode arbitrary command parts into a RESP3 array of bulk strings."""
        return ValkeyCore.encode_resp_command(*parts)

    def handle_invalidation_push(self, keys: "Sequence[str | bytes] | None") -> int:
        """Process an invalidation push frame."""
        invalidated = self._client.invalidate_keys(keys)
        self._dispatch_invalidations()
        return invalidated

    def delete(self, key: str) -> bool:
        """Delete key from Valkey, returning True if key was removed."""
        if self._token_provider is None:
            return bool(self._client.delete(key))
        return bool(self._call_with_retry("delete", key))

    def unlink(self, *keys: str) -> int:
        """Asynchronously unlink keys from Valkey in background threads."""
        if self._token_provider is None:
            return self._client.unlink(*keys)
        return cast("int", self._call_with_retry("unlink", *keys))

    def eval_script(
        self,
        script: str,
        keys: "Sequence[str | bytes]" = (),
        args: "Sequence[bytes | str | int | float]" = (),
    ) -> Any:
        """Execute a Lua script via EVALSHA with automatic EVAL fallback."""
        key_seq = [k.encode("utf-8") if isinstance(k, str) else k for k in keys]
        arg_seq = [a if isinstance(a, bytes) else str(a).encode("utf-8") for a in args]
        if self._token_provider is None:
            return self._client.eval(script, key_seq, arg_seq)
        return self._call_with_retry("eval", script, key_seq, arg_seq)

    def execute_command(self, *parts: str | bytes | int) -> Any:
        """Execute a raw Valkey command."""
        if self._token_provider is None:
            res = self._client.execute_command(*parts)
        else:
            res = self._call_with_retry("execute_command", *parts)
        self._dispatch_invalidations()
        return res

    def pipeline(self, atomic: bool = False) -> "SyncValkeyPipeline":
        """Create a new command pipeline."""
        if self._token_provider is not None:
            self._ensure_token()
        return self._client.pipeline(transaction=atomic)

    def execute_pipeline(self, commands: "Sequence[Sequence[bytes | str | int]]") -> list[Any]:
        """Execute a batch of commands in a single pipeline."""
        if self._token_provider is None:
            pipe = self._client.pipeline(transaction=False)
            for cmd in commands:
                pipe.execute_command(*cmd)
            return pipe.execute()

        def _op(client: "SyncValkeyClient") -> list[Any]:
            pipe = client.pipeline(transaction=False)
            for cmd in commands:
                pipe.execute_command(*cmd)
            return pipe.execute()

        return self._run_with_client(_op)

    def hexpire(
        self,
        key: str | bytes,
        ttl_seconds: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set relative expiration in seconds for specific hash fields."""
        if self._token_provider is None:
            return self._client.hexpire(key, ttl_seconds, *fields, condition=condition)
        return cast("list[int]", self._call_with_retry("hexpire", key, ttl_seconds, *fields, condition=condition))

    def hpexpire(
        self,
        key: str | bytes,
        ttl_ms: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set relative expiration in milliseconds for specific hash fields."""
        if self._token_provider is None:
            return self._client.hpexpire(key, ttl_ms, *fields, condition=condition)
        return cast("list[int]", self._call_with_retry("hpexpire", key, ttl_ms, *fields, condition=condition))

    def hexpireat(
        self,
        key: str | bytes,
        unix_time_seconds: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set absolute expiration at Unix timestamp in seconds for specific hash fields."""
        if self._token_provider is None:
            return self._client.hexpireat(key, unix_time_seconds, *fields, condition=condition)
        return cast(
            "list[int]", self._call_with_retry("hexpireat", key, unix_time_seconds, *fields, condition=condition)
        )

    def hpexpireat(
        self,
        key: str | bytes,
        unix_time_ms: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set absolute expiration at Unix timestamp in milliseconds for specific hash fields."""
        if self._token_provider is None:
            return self._client.hpexpireat(key, unix_time_ms, *fields, condition=condition)
        return cast("list[int]", self._call_with_retry("hpexpireat", key, unix_time_ms, *fields, condition=condition))

    def httl(
        self,
        key: str | bytes,
        *fields: "str | bytes | Sequence[str | bytes]",
    ) -> list[int]:
        """Return remaining time to live in seconds for specific hash fields."""
        if self._token_provider is None:
            return self._client.httl(key, *fields)
        return cast("list[int]", self._call_with_retry("httl", key, *fields))

    def hpttl(
        self,
        key: str | bytes,
        *fields: "str | bytes | Sequence[str | bytes]",
    ) -> list[int]:
        """Return remaining time to live in milliseconds for specific hash fields."""
        if self._token_provider is None:
            return self._client.hpttl(key, *fields)
        return cast("list[int]", self._call_with_retry("hpttl", key, *fields))

    def hpersist(
        self,
        key: str | bytes,
        *fields: "str | bytes | Sequence[str | bytes]",
    ) -> list[int]:
        """Remove expiration on specific hash fields."""
        if self._token_provider is None:
            return self._client.hpersist(key, *fields)
        return cast("list[int]", self._call_with_retry("hpersist", key, *fields))

    def spublish(self, shard_channel: str, message: bytes | str) -> int:
        """Publish a message to a sharded pub/sub channel."""
        if self._token_provider is None:
            return int(self._client.execute_command("SPUBLISH", shard_channel, message))
        return int(self._call_with_retry("execute_command", "SPUBLISH", shard_channel, message))

    def drain_messages(self) -> list[PubSubMessage]:
        """Drain received pub/sub messages from the active listener."""
        messages: list[PubSubMessage] = []
        if self._active_listener is not None:
            while True:
                item = self._active_listener.next_message(timeout_ms=50 if not messages else 0)
                if item is None:
                    break
                msg = _decode_pubsub_item(item)
                messages.append(msg)
                if self._broker is not None:
                    self._broker.publish(msg.channel, msg.payload)
        return messages

    def reconnect(self, password: str | None = None) -> None:
        """Reconnect to Valkey with an optional updated password."""
        self._client.close()
        provider = self.config.effective_database_token_provider
        if password is not None or provider is None:
            if password is not None:
                self.config = msgspec.structs.replace(self.config, password=password)
                self._client_token = password
            self._client = self._create_client(self.config)
            self._client.ping()
            return
        for attempt in (0, 1):
            if attempt > 0:
                invalidate_fn = getattr(provider, "invalidate", None)
                if callable(invalidate_fn):
                    invalidate_fn()
            token = str(provider.resolve_sync(force_refresh=(attempt > 0)))
            self._client = self._create_client(self.config, resolved_password=token)
            self._client_token = token
            try:
                self._client.ping()
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    with contextlib.suppress(Exception):
                        self._client.close()
                    continue
                raise
            else:
                return

    def notification_source(
        self,
        config: ValkeyNotifyConfig | None = None,
        *,
        change_feed: Any = None,
    ) -> SyncValkeyNotificationSource:
        """Create a synchronous notification source bound to this driver."""
        return SyncValkeyNotificationSource(self, config=config, change_feed=change_feed)

    @property
    def _slot_map(self) -> dict[int, tuple[str, int]]:
        """Return the cluster hash-slot mapping table."""
        return self._client.slot_map()

    def _dispatch_invalidations(self) -> None:
        """Drain invalidation push events and forward to listeners and broker."""
        invalidations = self._client.drain_invalidations()
        if invalidations:
            if self._broker is not None and hasattr(self._broker, "publish_invalidation"):
                self._broker.publish_invalidation(invalidations)
            for listener in self._invalidation_listeners:
                listener(invalidations)

    @staticmethod
    def _validate_url(url: str) -> None:
        """Validate that the configured URL uses a supported Valkey scheme."""
        _reject_valkey_url(url)

    @classmethod
    def _create_client(
        cls,
        config: ValkeyConfig,
        *,
        resolved_password: str | None = None,
    ) -> "SyncValkeyClient":
        """Create a native SyncValkeyClient from ValkeyConfig."""
        mod = ensure_module("vertebra.db.adapters.valkey._native", package="vertebra-core[valkey]", extra="valkey")
        effective_config = config
        if (provider := config.effective_database_token_provider) is not None:
            token = resolved_password if resolved_password is not None else str(provider.resolve_sync())
            effective_config = config.with_resolved_token(token)
        elif resolved_password is not None:
            effective_config = msgspec.structs.replace(config, password=resolved_password)
        client_config = _build_valkey_client_config(mod, effective_config)
        return cast("SyncValkeyClient", mod.SyncValkeyClient(client_config))

    @classmethod
    def _query_sentinel_master(cls, client: "SyncValkeyClient", name: str) -> Any:
        """Query a Sentinel probe client for the primary address of `name`."""
        return client.execute_command("SENTINEL", "get-master-addr-by-name", name)


class AsyncValkeyDriver(_AsyncRESPDriverBase[ValkeyConfig, "AsyncValkeyClient"]):
    """Asynchronous native Valkey driver powered by vertebra.db.adapters.valkey._native."""

    __slots__ = ()

    dialect: ClassVar[str] = "valkey"
    dialect_tag: ClassVar[int] = VALKEY_DIALECT_TAG
    _config_cls: ClassVar[type[ValkeyConfig]] = ValkeyConfig
    _engine_label: ClassVar[str] = "Valkey"
    _plain_scheme: ClassVar[str] = "valkey"
    _tls_scheme: ClassVar[str] = "valkeys"

    _active_listener: "AsyncValkeyListener | None"
    _client: "AsyncValkeyClient"

    @property
    def cached_keys(self) -> tuple[str, ...]:
        """Return the keys currently tracked in the local RESP3 client-side cache."""
        return tuple(self._client.cached_keys())

    @property
    def closed(self) -> bool:
        """Return True when the underlying client is closed."""
        return self._client.closed

    @staticmethod
    def hash_slot(key: str | bytes) -> int:
        """Compute the CRC16-XMODEM hash slot (0..16383) for a key."""
        return hash_slot(key)

    @staticmethod
    def encode_hello3_handshake(
        *,
        username: str | None = None,
        password: str | None = None,
        client_name: str | None = None,
    ) -> bytes:
        """Encode a RESP3 HELLO 3 handshake wire frame."""
        return ValkeyCore.encode_hello3_handshake(username=username, password=password, client_name=client_name)

    @staticmethod
    def encode_resp_command(*parts: str | bytes | int | float) -> bytes:
        """Encode arbitrary command parts into a RESP3 array of bulk strings."""
        return ValkeyCore.encode_resp_command(*parts)

    def handle_invalidation_push(self, keys: "Sequence[str | bytes] | None") -> int:
        """Process an invalidation push frame."""
        invalidated = self._client.invalidate_keys(keys)
        self._dispatch_invalidations()
        return invalidated

    async def delete(self, key: str) -> bool:
        """Delete key from Valkey, returning True if key was removed."""
        if self._token_provider is None:
            return bool(await self._client.delete(key))
        return bool(await self._call_with_retry("delete", key))

    async def unlink(self, *keys: str) -> int:
        """Asynchronously unlink keys from Valkey in background threads."""
        if self._token_provider is None:
            return await self._client.unlink(*keys)
        return cast("int", await self._call_with_retry("unlink", *keys))

    async def eval_script(
        self,
        script: str,
        keys: "Sequence[str | bytes]" = (),
        args: "Sequence[bytes | str | int | float]" = (),
    ) -> Any:
        """Execute a Lua script via EVALSHA with automatic EVAL fallback."""
        key_seq = [k.encode("utf-8") if isinstance(k, str) else k for k in keys]
        arg_seq = [a if isinstance(a, bytes) else str(a).encode("utf-8") for a in args]
        if self._token_provider is None:
            return await self._client.eval(script, key_seq, arg_seq)
        return await self._call_with_retry("eval", script, key_seq, arg_seq)

    async def execute_command(self, *parts: str | bytes | int) -> Any:
        """Execute a raw Valkey command."""
        if self._token_provider is None:
            res = await self._client.execute_command(*parts)
        else:
            res = await self._call_with_retry("execute_command", *parts)
        self._dispatch_invalidations()
        return res

    def pipeline(self, atomic: bool = False) -> "AsyncValkeyPipeline":
        """Create a new asynchronous command pipeline."""
        return self._client.pipeline(transaction=atomic)

    async def execute_pipeline(self, commands: "Sequence[Sequence[bytes | str | int]]") -> list[Any]:
        """Execute a batch of commands in a single asynchronous pipeline."""
        if self._token_provider is None:
            pipe = self._client.pipeline(transaction=False)
            for cmd in commands:
                pipe.execute_command(*cmd)
            return await pipe.execute()

        async def _op(client: "AsyncValkeyClient") -> list[Any]:
            pipe = client.pipeline(transaction=False)
            for cmd in commands:
                pipe.execute_command(*cmd)
            return await pipe.execute()

        return await self._run_with_client(_op)

    async def hexpire(
        self,
        key: str | bytes,
        ttl_seconds: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set relative expiration in seconds for specific hash fields asynchronously."""
        if self._token_provider is None:
            return await self._client.hexpire(key, ttl_seconds, *fields, condition=condition)
        return cast("list[int]", await self._call_with_retry("hexpire", key, ttl_seconds, *fields, condition=condition))

    async def hpexpire(
        self,
        key: str | bytes,
        ttl_ms: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set relative expiration in milliseconds for specific hash fields asynchronously."""
        if self._token_provider is None:
            return await self._client.hpexpire(key, ttl_ms, *fields, condition=condition)
        return cast("list[int]", await self._call_with_retry("hpexpire", key, ttl_ms, *fields, condition=condition))

    async def hexpireat(
        self,
        key: str | bytes,
        unix_time_seconds: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set absolute expiration at Unix timestamp in seconds for specific hash fields asynchronously."""
        if self._token_provider is None:
            return await self._client.hexpireat(key, unix_time_seconds, *fields, condition=condition)
        return cast(
            "list[int]",
            await self._call_with_retry("hexpireat", key, unix_time_seconds, *fields, condition=condition),
        )

    async def hpexpireat(
        self,
        key: str | bytes,
        unix_time_ms: int,
        *fields: "str | bytes | Sequence[str | bytes]",
        condition: str | None = None,
    ) -> list[int]:
        """Set absolute expiration at Unix timestamp in milliseconds for specific hash fields asynchronously."""
        if self._token_provider is None:
            return await self._client.hpexpireat(key, unix_time_ms, *fields, condition=condition)
        return cast(
            "list[int]", await self._call_with_retry("hpexpireat", key, unix_time_ms, *fields, condition=condition)
        )

    async def httl(
        self,
        key: str | bytes,
        *fields: "str | bytes | Sequence[str | bytes]",
    ) -> list[int]:
        """Return remaining time to live in seconds for specific hash fields asynchronously."""
        if self._token_provider is None:
            return await self._client.httl(key, *fields)
        return cast("list[int]", await self._call_with_retry("httl", key, *fields))

    async def hpttl(
        self,
        key: str | bytes,
        *fields: "str | bytes | Sequence[str | bytes]",
    ) -> list[int]:
        """Return remaining time to live in milliseconds for specific hash fields asynchronously."""
        if self._token_provider is None:
            return await self._client.hpttl(key, *fields)
        return cast("list[int]", await self._call_with_retry("hpttl", key, *fields))

    async def hpersist(
        self,
        key: str | bytes,
        *fields: "str | bytes | Sequence[str | bytes]",
    ) -> list[int]:
        """Remove expiration on specific hash fields asynchronously."""
        if self._token_provider is None:
            return await self._client.hpersist(key, *fields)
        return cast("list[int]", await self._call_with_retry("hpersist", key, *fields))

    async def spublish(self, shard_channel: str, message: bytes | str) -> int:
        """Publish a message to a sharded pub/sub channel."""
        if self._token_provider is None:
            return int(await self._client.execute_command("SPUBLISH", shard_channel, message))
        return int(await self._call_with_retry("execute_command", "SPUBLISH", shard_channel, message))

    def subscribe(self, *channels: str) -> "_AsyncValkeySubscriptionStream":
        """Subscribe to channels asynchronously."""
        return _AsyncValkeySubscriptionStream(self, "SUBSCRIBE", channels)

    def psubscribe(self, *patterns: str) -> "_AsyncValkeySubscriptionStream":
        """Subscribe to channel patterns asynchronously."""
        return _AsyncValkeySubscriptionStream(self, "PSUBSCRIBE", patterns)

    def ssubscribe(self, *shard_channels: str) -> "_AsyncValkeySubscriptionStream":
        """Subscribe to cluster shard channels asynchronously."""
        return _AsyncValkeySubscriptionStream(self, "SSUBSCRIBE", shard_channels)

    async def unsubscribe(self, *channels: str) -> None:
        """Unsubscribe from channels asynchronously."""
        if self._active_listener is not None:
            await self._active_listener.unsubscribe(*channels)

    async def punsubscribe(self, *patterns: str) -> None:
        """Unsubscribe from channel patterns asynchronously."""
        if self._active_listener is not None:
            await self._active_listener.punsubscribe(*patterns)

    async def sunsubscribe(self, *shard_channels: str) -> None:
        """Unsubscribe from cluster shard channels asynchronously."""
        if self._active_listener is not None:
            await self._active_listener.sunsubscribe(*shard_channels)

    def drain_messages(self) -> list[PubSubMessage]:
        """Drain received pub/sub messages from the active listener."""
        messages: list[PubSubMessage] = []
        if self._active_listener is not None:
            raw_items = self._active_listener.drain_messages()
            for item in raw_items:
                msg = _decode_pubsub_item(item)
                messages.append(msg)
                if self._broker is not None:
                    self._broker.publish(msg.channel, msg.payload)
        return messages

    async def reconnect(self, password: str | None = None) -> None:
        """Reconnect to Valkey with an optional updated password."""
        await self._client.close()
        provider = self.config.effective_database_token_provider
        if password is not None or provider is None:
            if password is not None:
                self.config = msgspec.structs.replace(self.config, password=password)
                self._client_token = password
            self._client = self._create_client(self.config)
            await self._client.ping()
            return
        for attempt in (0, 1):
            if attempt > 0:
                invalidate_fn = getattr(provider, "invalidate", None)
                if callable(invalidate_fn):
                    invalidate_fn()
            token = str(await provider.resolve_async(force_refresh=(attempt > 0)))
            self._client = self._create_client(self.config, resolved_password=token)
            self._client_token = token
            try:
                await self._client.ping()
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    with contextlib.suppress(Exception):
                        await self._close_client(self._client)
                    continue
                raise
            else:
                return

    def notification_source(
        self,
        config: ValkeyNotifyConfig | None = None,
        *,
        change_feed: Any = None,
    ) -> AsyncValkeyNotificationSource:
        """Create an asynchronous notification source bound to this driver."""
        return AsyncValkeyNotificationSource(self, config=config, change_feed=change_feed)

    async def close(self) -> None:
        """Close connections and release client resources."""
        if self._active_listener is not None:
            await self._active_listener.close()
            self._active_listener = None
        await self._client.close()

    @property
    def _slot_map(self) -> dict[int, tuple[str, int]]:
        """Return the cluster hash-slot mapping table."""
        return self._client.slot_map()

    def _dispatch_invalidations(self) -> None:
        """Drain invalidation push events and forward to listeners and broker."""
        invalidations = self._client.drain_invalidations()
        if invalidations:
            if self._broker is not None and hasattr(self._broker, "publish_invalidation"):
                self._broker.publish_invalidation(invalidations)
            for listener in self._invalidation_listeners:
                listener(invalidations)

    @staticmethod
    def _validate_url(url: str) -> None:
        """Validate that the configured URL uses a supported Valkey scheme."""
        _reject_valkey_url(url)

    @classmethod
    def _create_client(
        cls,
        config: ValkeyConfig,
        *,
        resolved_password: str | None = None,
    ) -> "AsyncValkeyClient":
        """Create a native AsyncValkeyClient from ValkeyConfig."""
        mod = ensure_module("vertebra.db.adapters.valkey._native", package="vertebra-core[valkey]", extra="valkey")
        effective_config = config
        if config.effective_database_token_provider is not None:
            effective_config = config.with_resolved_token(resolved_password)
        elif resolved_password is not None:
            effective_config = msgspec.structs.replace(config, password=resolved_password)
        client_config = _build_valkey_client_config(mod, effective_config)
        return cast("AsyncValkeyClient", mod.AsyncValkeyClient(client_config))

    @classmethod
    async def _query_sentinel_master(cls, client: "AsyncValkeyClient", name: str) -> Any:
        """Query a Sentinel probe client asynchronously for the primary address of `name`."""
        return await client.execute_command("SENTINEL", "get-master-addr-by-name", name)

    @classmethod
    async def _close_client(cls, client: "AsyncValkeyClient") -> None:
        """Close an asynchronous Valkey client handle."""
        await client.close()


class _AsyncValkeySubscriptionStream:
    """Subscription handle supporting both awaiting and async-iteration over (channel, payload)."""

    __slots__ = ("_channels", "_command", "_driver")

    def __init__(self, driver: AsyncValkeyDriver, command: str, channels: "Sequence[str]") -> None:
        self._driver = driver
        self._command = command
        self._channels = tuple(channels)

    def __await__(self) -> "Generator[Any, None, _AsyncValkeySubscriptionStream]":
        return self._execute_subscribe().__await__()

    def __aiter__(self) -> "AsyncGenerator[tuple[str, bytes], None]":
        return self._stream()

    async def aclose(self) -> None:
        """Close the active pub/sub listener if open."""
        if self._driver._active_listener is not None:
            await self._driver._active_listener.close()
            self._driver._active_listener = None

    async def _execute_subscribe(self) -> "_AsyncValkeySubscriptionStream":
        if self._driver._active_listener is None:
            if self._driver._token_provider is not None:
                await self._driver._ensure_token()
            self._driver._active_listener = self._driver._client.listener()
        if self._channels:
            if self._command == "SUBSCRIBE":
                await self._driver._active_listener.subscribe(*self._channels)
            elif self._command == "PSUBSCRIBE":
                await self._driver._active_listener.psubscribe(*self._channels)
            elif self._command == "SSUBSCRIBE":
                await self._driver._active_listener.ssubscribe(*self._channels)
        return self

    async def _stream(self) -> "AsyncGenerator[tuple[str, bytes], None]":
        await self._execute_subscribe()
        listener = self._driver._active_listener
        if listener is None:
            return
        while not self._driver.closed:
            msg: Any = await listener.next_message()
            if msg is None:
                break
            if isinstance(msg, dict):
                raw_data = msg.get("data")
                if raw_data is None:
                    raw_data = msg.get("message", b"")
                payload = raw_data if isinstance(raw_data, bytes) else str(raw_data).encode("utf-8")
                yield (str(msg.get("channel", "")), payload)
            elif isinstance(msg, (tuple, list)):
                raw_data = msg[1]
                payload = raw_data if isinstance(raw_data, bytes) else str(raw_data).encode("utf-8")
                yield (str(msg[0]), payload)


class SyncValkeyQueueStore(SyncRESPQueueStore):
    """Synchronous Valkey queue store implementing SyncQueueStore over RESP3 Lua scripts."""

    __slots__ = ()

    def __init__(
        self,
        driver: SyncValkeyDriver,
        *,
        notification_source: SyncValkeyNotificationSource | None = None,
        key_prefix: str = "vtb:queue",
    ) -> None:
        """Initialize the Valkey synchronous queue store."""
        super().__init__(driver, notification_source=notification_source, key_prefix=key_prefix)


class AsyncValkeyQueueStore(AsyncRESPQueueStore):
    """Asynchronous Valkey queue store implementing AsyncQueueStore over RESP3 Lua scripts."""

    __slots__ = ()

    def __init__(
        self,
        driver: AsyncValkeyDriver,
        *,
        notification_source: AsyncValkeyNotificationSource | None = None,
        key_prefix: str = "vtb:queue",
    ) -> None:
        """Initialize the Valkey asynchronous queue store."""
        super().__init__(driver, notification_source=notification_source, key_prefix=key_prefix)
