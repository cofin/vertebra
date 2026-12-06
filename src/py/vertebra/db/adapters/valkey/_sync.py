"""Synchronous native Valkey driver powered by vertebra._valkey."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any, ClassVar, cast

import msgspec

from vertebra.db.adapters._resp_driver import _SyncRESPDriverBase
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
    SyncValkeyNotificationSource,
    ValkeyNotifyConfig,
)
from vertebra.db.driver import VALKEY_DIALECT_TAG
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra._valkey import (
        SyncValkeyClient,
        SyncValkeyListener,
        SyncValkeyPipeline,
    )

__all__ = ("SyncValkeyDriver",)


class SyncValkeyDriver(_SyncRESPDriverBase[ValkeyConfig, "SyncValkeyClient"]):
    """Synchronous native Valkey driver powered by vertebra._valkey."""

    __slots__ = (
        "_active_listener",
        "_client",
        "_client_token",
        "_invalidation_listeners",
        "_master_address",
        "_pubsub_queue",
    )

    dialect: ClassVar[str] = "valkey"
    dialect_tag: ClassVar[int] = VALKEY_DIALECT_TAG
    _config_cls: ClassVar[type[ValkeyConfig]] = ValkeyConfig
    _engine_label: ClassVar[str] = "Valkey"
    _plain_scheme: ClassVar[str] = "valkey"
    _tls_scheme: ClassVar[str] = "valkeys"

    _active_listener: SyncValkeyListener | None
    _client: SyncValkeyClient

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

    def handle_invalidation_push(self, keys: Sequence[str | bytes] | None) -> int:
        """Process an invalidation push frame."""
        invalidated = self._client.invalidate_keys(keys)
        self._dispatch_invalidations()
        return invalidated

    def delete(self, key: str) -> bool:
        """Delete key from Valkey, returning True if key was removed."""
        return bool(self._run_with_client(lambda client: client.delete(key)))

    def unlink(self, *keys: str) -> int:
        """Asynchronously unlink keys from Valkey in background threads."""
        return self._run_with_client(lambda client: client.unlink(*keys))

    def eval_script(
        self,
        script: str,
        keys: Sequence[str] = (),
        args: Sequence[bytes | str | int | float] = (),
    ) -> Any:
        """Execute a Lua script via EVALSHA with automatic EVAL fallback."""
        key_seq = [k.encode("utf-8") if isinstance(k, str) else k for k in keys]
        arg_seq = [a if isinstance(a, bytes) else str(a).encode("utf-8") for a in args]
        return self._run_with_client(lambda client: client.eval(script, key_seq, arg_seq))

    def execute_command(self, *parts: str | bytes | int) -> Any:
        """Execute a raw Valkey command."""
        res = self._run_with_client(lambda client: client.execute_command(*parts))
        self._dispatch_invalidations()
        return res

    def pipeline(self, atomic: bool = False) -> SyncValkeyPipeline:
        """Create a new command pipeline."""
        self._ensure_token_sync()
        return self._client.pipeline(transaction=atomic)

    def execute_pipeline(self, commands: Sequence[Sequence[bytes | str | int]]) -> list[Any]:
        """Execute a batch of commands in a single pipeline."""

        def _op(client: SyncValkeyClient) -> list[Any]:
            pipe = client.pipeline(transaction=False)
            for cmd in commands:
                pipe.execute_command(*cmd)
            return pipe.execute()

        return self._run_with_client(_op)

    def hexpire(
        self,
        key: str | bytes,
        ttl_seconds: int,
        *fields: str | bytes | Sequence[str | bytes],
        condition: str | None = None,
    ) -> list[int]:
        """Set relative expiration in seconds for specific hash fields."""
        return self._run_with_client(lambda client: client.hexpire(key, ttl_seconds, *fields, condition=condition))

    def hpexpire(
        self,
        key: str | bytes,
        ttl_ms: int,
        *fields: str | bytes | Sequence[str | bytes],
        condition: str | None = None,
    ) -> list[int]:
        """Set relative expiration in milliseconds for specific hash fields."""
        return self._run_with_client(lambda client: client.hpexpire(key, ttl_ms, *fields, condition=condition))

    def hexpireat(
        self,
        key: str | bytes,
        unix_time_seconds: int,
        *fields: str | bytes | Sequence[str | bytes],
        condition: str | None = None,
    ) -> list[int]:
        """Set absolute expiration at Unix timestamp in seconds for specific hash fields."""
        return self._run_with_client(
            lambda client: client.hexpireat(key, unix_time_seconds, *fields, condition=condition)
        )

    def hpexpireat(
        self,
        key: str | bytes,
        unix_time_ms: int,
        *fields: str | bytes | Sequence[str | bytes],
        condition: str | None = None,
    ) -> list[int]:
        """Set absolute expiration at Unix timestamp in milliseconds for specific hash fields."""
        return self._run_with_client(lambda client: client.hpexpireat(key, unix_time_ms, *fields, condition=condition))

    def httl(
        self,
        key: str | bytes,
        *fields: str | bytes | Sequence[str | bytes],
    ) -> list[int]:
        """Return remaining time to live in seconds for specific hash fields."""
        return self._run_with_client(lambda client: client.httl(key, *fields))

    def hpttl(
        self,
        key: str | bytes,
        *fields: str | bytes | Sequence[str | bytes],
    ) -> list[int]:
        """Return remaining time to live in milliseconds for specific hash fields."""
        return self._run_with_client(lambda client: client.hpttl(key, *fields))

    def hpersist(
        self,
        key: str | bytes,
        *fields: str | bytes | Sequence[str | bytes],
    ) -> list[int]:
        """Remove expiration on specific hash fields."""
        return self._run_with_client(lambda client: client.hpersist(key, *fields))

    def spublish(self, shard_channel: str, message: bytes | str) -> int:
        """Publish a message to a sharded pub/sub channel."""
        return int(self._run_with_client(lambda client: client.execute_command("SPUBLISH", shard_channel, message)))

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
                return
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    with contextlib.suppress(Exception):
                        self._client.close()
                    continue
                raise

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
    ) -> SyncValkeyClient:
        """Create a native SyncValkeyClient from ValkeyConfig."""
        mod = ensure_module("vertebra._valkey", package="vertebra-core[valkey]", extra="valkey")
        effective_config = config
        if (provider := config.effective_database_token_provider) is not None:
            token = resolved_password if resolved_password is not None else str(provider.resolve_sync())
            effective_config = config.with_resolved_token(token)
        elif resolved_password is not None:
            effective_config = msgspec.structs.replace(config, password=resolved_password)
        client_config = _build_valkey_client_config(mod, effective_config)
        return cast("SyncValkeyClient", mod.SyncValkeyClient(client_config))

    @classmethod
    def _query_sentinel_master(cls, client: SyncValkeyClient, name: str) -> Any:
        """Query a Sentinel probe client for the primary address of `name`."""
        return client.execute_command("SENTINEL", "get-master-addr-by-name", name)
