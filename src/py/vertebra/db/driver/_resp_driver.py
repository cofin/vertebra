"""Shared synchronous and asynchronous RESP driver bases for Redis and Valkey."""

from __future__ import annotations

import collections
import contextlib
import logging
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, cast
from urllib.parse import urlparse

import msgspec

from vertebra.db.driver import CommonDriverMixin, OperationalError
from vertebra.db.driver._resp import BaseRESPConfig, PubSubMessage, is_resp_auth_rejection
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

__all__ = (
    "_AsyncRESPDriverBase",
    "_RESPDriverBase",
    "_SyncRESPDriverBase",
    "_build_valkey_client_config",
    "_decode_pubsub_item",
    "_reject_memory_url",
    "_reject_valkey_url",
)

_logger = logging.getLogger(__name__)


class _RESPClientShape(Protocol):
    """Minimal native RESP client surface inspected by `_RESPDriverBase`."""

    def slot_map(self) -> dict[int, tuple[str, int]]:
        """Return the cluster hash-slot to `(host, port)` mapping table."""
        ...


class _SyncRESPListenerShape(Protocol):
    """Minimal synchronous RESP pub/sub listener contract shared by Redis and Valkey."""

    def subscribe(self, channels: list[str], /) -> None:
        """Subscribe to exact pub/sub channels."""
        ...

    def psubscribe(self, patterns: list[str], /) -> None:
        """Subscribe to pub/sub channel patterns."""
        ...

    def ssubscribe(self, shard_channels: list[str], /) -> None:
        """Subscribe to cluster shard pub/sub channels."""
        ...

    def unsubscribe(self, channels: list[str], /) -> None:
        """Unsubscribe from exact pub/sub channels."""
        ...

    def punsubscribe(self, patterns: list[str], /) -> None:
        """Unsubscribe from pub/sub channel patterns."""
        ...

    def sunsubscribe(self, shard_channels: list[str], /) -> None:
        """Unsubscribe from cluster shard pub/sub channels."""
        ...

    def close(self) -> None:
        """Close the listener connection."""
        ...


class _SyncRESPClientShape(_RESPClientShape, Protocol):
    """Minimal synchronous RESP client contract shared by Redis and Valkey."""

    def get(self, key: str) -> bytes | None:
        """Fetch raw value bytes for `key`."""
        ...

    def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        """Store `key` and `value` with optional expiration or conditional flags."""
        ...

    def pttl(self, key: str) -> int:
        """Return remaining time to live in milliseconds."""
        ...

    def flushdb(self) -> Any:
        """Remove all keys from the current database."""
        ...

    def scan(
        self,
        cursor: int = 0,
        *,
        match_pattern: str | None = None,
        count: int | None = None,
    ) -> tuple[int, Sequence[bytes | str]]:
        """Incrementally iterate matching keys."""
        ...

    def publish(self, channel: str, message: bytes | str) -> int:
        """Publish `message` to `channel`."""
        ...

    def listener(self) -> _SyncRESPListenerShape:
        """Create a dedicated synchronous pub/sub listener."""
        ...

    def close(self) -> None:
        """Close the underlying client connections."""
        ...


class _AsyncRESPClientShape(_RESPClientShape, Protocol):
    """Minimal asynchronous RESP client contract shared by Redis and Valkey."""

    def get(self, key: str) -> Awaitable[bytes | None]:
        """Fetch raw value bytes for `key` asynchronously."""
        ...

    def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> Awaitable[bool]:
        """Store `key` and `value` asynchronously with optional expiration or conditional flags."""
        ...

    def pttl(self, key: str) -> Awaitable[int]:
        """Return remaining time to live in milliseconds asynchronously."""
        ...

    def flushdb(self) -> Awaitable[Any]:
        """Remove all keys from the current database asynchronously."""
        ...

    def scan(
        self,
        cursor: int = 0,
        *,
        match_pattern: str | None = None,
        count: int | None = None,
    ) -> Awaitable[tuple[int, Sequence[bytes | str]]]:
        """Incrementally iterate matching keys asynchronously."""
        ...

    def publish(self, channel: str, message: bytes | str) -> Awaitable[int]:
        """Publish `message` to `channel` asynchronously."""
        ...

    def close(self) -> Awaitable[None] | None:
        """Close the underlying client connections."""
        ...


class _RESPDriverBase[ConfigT: BaseRESPConfig, ClientT: _RESPClientShape](CommonDriverMixin[ConfigT]):
    """Shared no-I/O state, broker attachment, and Sentinel helpers for RESP drivers."""

    __slots__ = (
        "_active_listener",
        "_client",
        "_client_token",
        "_invalidation_listeners",
        "_master_address",
        "_pubsub_queue",
    )

    _config_cls: ClassVar[type[Any]]
    _engine_label: ClassVar[str] = "RESP"
    _plain_scheme: ClassVar[str] = "redis"
    _tls_scheme: ClassVar[str] = "rediss"

    _active_listener: Any
    _broker: Any
    _client: ClientT
    _client_token: str | None
    _invalidation_listeners: list[Callable[[Sequence[str]], None]]
    _master_address: tuple[str, int] | None
    _pubsub_queue: collections.deque[PubSubMessage]

    def __init__(
        self,
        config: ConfigT | None = None,
        *,
        broker: Any = None,
    ) -> None:
        """Initialize shared RESP driver state without creating a network client."""
        resolved: ConfigT = config if config is not None else cast("ConfigT", self._config_cls())
        self._validate_url(resolved.url)
        super().__init__(resolved, broker=broker)
        self._invalidation_listeners = []
        self._pubsub_queue = collections.deque()
        self._active_listener = None
        self._client_token = None

    @property
    def slot_map(self) -> dict[int, tuple[str, int]]:
        """Return the cluster hash-slot to (host, port) mapping table."""
        return self._client.slot_map()

    def attach_broker(self, broker: Any) -> None:
        """Attach a broker for push event forwarding."""
        self._broker = broker

    def add_invalidation_listener(self, listener: Callable[[Sequence[str]], None]) -> None:
        """Register an invalidation callback for client-side caching invalidation notifications."""
        self._invalidation_listeners.append(listener)

    @property
    def _config(self) -> ConfigT:
        """Return the active RESP configuration."""
        return self.config

    @staticmethod
    def _validate_url(url: str) -> None:
        """Validate that the configured URL uses a scheme supported by this engine."""

    @staticmethod
    def _is_auth_rejection(exc: BaseException) -> bool:
        """Return True when `exc` represents a RESP authentication rejection."""
        return is_resp_auth_rejection(exc)

    @classmethod
    def _create_client(
        cls,
        config: ConfigT,
        *,
        resolved_password: str | None = None,
    ) -> ClientT:
        """Create a native RESP client from configuration."""
        msg = f"{cls.__name__} must implement _create_client()"
        raise NotImplementedError(msg)

    def _sentinel_scheme(self) -> str:
        """Return the TLS or plaintext URI scheme matching the active config URL."""
        return self._tls_scheme if self.config.url.startswith(("rediss://", "valkeys://")) else self._plain_scheme

    def _build_sentinel_probe_config(self, node: tuple[str, int] | str, scheme: str) -> ConfigT:
        """Build a standalone probe config targeting a single Sentinel seed node."""
        if isinstance(node, (tuple, list)):
            h, p = str(node[0]), int(node[1])
        else:
            host_part, port_part = str(node).rsplit(":", 1)
            h, p = host_part.strip("[]"), int(port_part)
        sentinel_host = f"[{h}]" if ":" in h and not h.startswith("[") else h
        return cast(
            "ConfigT",
            self._config_cls(
                url=f"{scheme}://{sentinel_host}:{p}/0",
                client_name=self.config.client_name,
                protocol=self.config.protocol,
                topology="standalone",
                enable_client_side_caching=False,
                enable_client_tracking=False,
                tls_profile=self.config.tls_profile,
            ),
        )

    def _build_sentinel_master_configs(
        self,
        host: str,
        port: int,
        scheme: str,
        path: str,
        query: str,
    ) -> tuple[ConfigT, ConfigT]:
        """Build the updated driver config and standalone client config for a discovered Sentinel master."""
        master_host = f"[{host}]" if ":" in host and not host.startswith("[") else host
        master_url = f"{scheme}://{master_host}:{port}{path}{query}"
        updated_config = msgspec.structs.replace(
            self.config,
            url=master_url,
            topology="standalone",
        )
        client_config = msgspec.structs.replace(
            updated_config,
            sentinel_master_name=None,
            sentinel_service_name=None,
            sentinel_nodes=(),
        )
        return updated_config, client_config

    @staticmethod
    def _parse_sentinel_master_reply(raw: Any) -> tuple[str, int] | None:
        """Extract `(host, port)` from a `SENTINEL get-master-addr-by-name` reply."""
        if isinstance(raw, (list, tuple)) and len(raw) >= 2:
            m_host = raw[0].decode("utf-8") if isinstance(raw[0], bytes) else str(raw[0])
            m_port = int(raw[1])
            return (m_host, m_port)
        return None


class _SyncRESPDriverBase[ConfigT: BaseRESPConfig, ClientT: _SyncRESPClientShape](
    _RESPDriverBase[ConfigT, ClientT],
):
    """Shared synchronous RESP driver operations for Redis and Valkey."""

    __slots__ = ()

    def __init__(
        self,
        config: ConfigT | None = None,
        *,
        broker: Any = None,
    ) -> None:
        """Initialize synchronous RESP driver and resolve any initial database token."""
        super().__init__(config, broker=broker)
        initial_token: str | None = None
        if (provider := self.config.effective_database_token_provider) is not None:
            initial_token = str(provider.resolve_sync())
        self._client_token = initial_token
        self._client = self._create_client(self.config, resolved_password=initial_token)

    def discover_sentinel_master(self) -> tuple[str, int]:
        """Query Sentinel nodes to locate the active primary."""
        name = self.config.effective_sentinel_master_name
        if not name:
            msg = "Sentinel master discovery requires sentinel_master_name"
            raise ImproperConfigurationError(msg)
        scheme = self._sentinel_scheme()
        parsed = urlparse(self.config.url)
        path = parsed.path or "/0"
        query = f"?{parsed.query}" if parsed.query else ""
        resolved_master: tuple[str, int] | None = None
        last_exc: Exception | None = None
        for node in self.config.sentinel_nodes:
            sentinel_client: ClientT | None = None
            try:
                sentinel_cfg = self._build_sentinel_probe_config(node, scheme)
                sentinel_client = self._create_client(sentinel_cfg)
                raw = self._query_sentinel_master(sentinel_client, name)
                parsed_master = self._parse_sentinel_master_reply(raw)
                if parsed_master is not None:
                    resolved_master = parsed_master
                    break
            except Exception as exc:
                _logger.debug("Sync Sentinel seed node query failed", exc_info=True)
                last_exc = exc
            finally:
                if sentinel_client is not None:
                    sentinel_client.close()
        if resolved_master is None:
            msg = f"Failed to discover Sentinel master '{name}' across seed nodes"
            raise ImproperConfigurationError(msg) from last_exc
        m_host, m_port = resolved_master
        updated_config, client_config = self._build_sentinel_master_configs(m_host, m_port, scheme, path, query)
        resolved_password: str | None = None
        if (provider := client_config.effective_database_token_provider) is not None:
            resolved_password = str(provider.resolve_sync())
        new_client = self._create_client(client_config, resolved_password=resolved_password)
        self._master_address = (m_host, m_port)
        self.config = updated_config
        self._client_token = resolved_password
        self._client.close()
        self._client = new_client
        return m_host, m_port

    def get(self, key: str) -> bytes | None:
        """Fetch the value associated with key."""
        return self._run_with_client(lambda client: client.get(key))

    def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> None:
        """Store key and value with optional expiration or conditional flags."""
        self._run_with_client(lambda client: client.set(key, value, ex=ex, px=px, nx=nx, xx=xx))

    def pttl(self, key: str) -> int:
        """Return the remaining time to live of key in milliseconds."""
        return self._run_with_client(lambda client: client.pttl(key))

    def flushdb(self) -> None:
        """Remove all keys from the current database."""
        self._run_with_client(lambda client: client.flushdb())

    def scan(
        self,
        cursor: int = 0,
        *,
        match: str | None = None,
        count: int = 500,
    ) -> tuple[int, list[str]]:
        """Incrementally iterate over matching keys."""
        next_cursor, raw_keys = self._run_with_client(
            lambda client: client.scan(cursor=cursor, match_pattern=match, count=count)
        )
        str_keys = [k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k) for k in raw_keys]
        return next_cursor, str_keys

    def publish(self, channel: str, message: bytes | str) -> int:
        """Publish a message to channel."""
        return self._run_with_client(lambda client: client.publish(channel, message))

    def subscribe(self, *channels: str) -> None:
        """Subscribe to channels."""
        listener = self._active_listener
        if listener is None:
            self._ensure_token()
            listener = self._client.listener()
            self._active_listener = listener
        listener.subscribe(list(channels))

    def psubscribe(self, *patterns: str) -> None:
        """Subscribe to channel patterns."""
        listener = self._active_listener
        if listener is None:
            self._ensure_token()
            listener = self._client.listener()
            self._active_listener = listener
        listener.psubscribe(list(patterns))

    def ssubscribe(self, *shard_channels: str) -> None:
        """Subscribe to cluster shard channels."""
        listener = self._active_listener
        if listener is None:
            self._ensure_token()
            listener = self._client.listener()
            self._active_listener = listener
        listener.ssubscribe(list(shard_channels))

    def unsubscribe(self, *channels: str) -> None:
        """Unsubscribe from channels."""
        if self._active_listener is not None:
            self._active_listener.unsubscribe(list(channels))

    def punsubscribe(self, *patterns: str) -> None:
        """Unsubscribe from channel patterns."""
        if self._active_listener is not None:
            self._active_listener.punsubscribe(list(patterns))

    def sunsubscribe(self, *shard_channels: str) -> None:
        """Unsubscribe from cluster shard channels."""
        if self._active_listener is not None:
            self._active_listener.sunsubscribe(list(shard_channels))

    def close(self) -> None:
        """Close connections and release client resources."""
        if self._active_listener is not None:
            self._active_listener.close()
            self._active_listener = None
        self._client.close()

    def _apply_token(self, token: str) -> None:
        """Apply a refreshed bearer token via reconnect when supported or by rebuilding the client."""
        reconnect_fn = getattr(self._client, "reconnect", None)
        if self._client_token is not None and callable(reconnect_fn):
            reconnect_fn(password=token)
        else:
            with contextlib.suppress(Exception):
                self._client.close()
            self._client = self._create_client(self.config, resolved_password=token)
        self._client_token = token

    def _ensure_token(self, *, force_refresh: bool = False) -> None:
        """Ensure the active synchronous client holds a current bearer token when configured."""
        provider = self.config.effective_database_token_provider
        if provider is None:
            return
        if force_refresh:
            invalidate_fn = getattr(provider, "invalidate", None)
            if callable(invalidate_fn):
                invalidate_fn()
        token = str(provider.resolve_sync(force_refresh=force_refresh))
        if not force_refresh and token == self._client_token:
            return
        self._apply_token(token)

    def _run_with_client[T](self, op: Callable[[ClientT], T]) -> T:
        """Execute a synchronous client operation with single-retry token refresh on auth rejection."""
        provider = self.config.effective_database_token_provider
        if provider is None:
            return op(self._client)
        for attempt in (0, 1):
            self._ensure_token()
            try:
                return op(self._client)
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    self._ensure_token(force_refresh=True)
                    continue
                raise
        msg = f"{self._engine_label} authentication retry exhausted"
        raise OperationalError(msg)

    @classmethod
    def _query_sentinel_master(cls, client: ClientT, name: str) -> Any:
        """Execute `SENTINEL get-master-addr-by-name` against a probe client."""
        msg = f"{cls.__name__} must implement _query_sentinel_master()"
        raise NotImplementedError(msg)


class _AsyncRESPDriverBase[ConfigT: BaseRESPConfig, ClientT: _AsyncRESPClientShape](
    _RESPDriverBase[ConfigT, ClientT],
):
    """Shared asynchronous RESP driver operations for Redis and Valkey."""

    __slots__ = ()

    def __init__(
        self,
        config: ConfigT | None = None,
        *,
        broker: Any = None,
    ) -> None:
        """Initialize asynchronous RESP driver and construct its native client."""
        super().__init__(config, broker=broker)
        self._client = self._create_client(self.config)

    async def discover_sentinel_master(self) -> tuple[str, int]:
        """Query Sentinel nodes asynchronously to locate the active primary."""
        name = self.config.effective_sentinel_master_name
        if not name:
            msg = "Sentinel master discovery requires sentinel_master_name"
            raise ImproperConfigurationError(msg)
        scheme = self._sentinel_scheme()
        parsed = urlparse(self.config.url)
        path = parsed.path or "/0"
        query = f"?{parsed.query}" if parsed.query else ""
        resolved_master: tuple[str, int] | None = None
        last_exc: Exception | None = None
        for node in self.config.sentinel_nodes:
            sentinel_client: ClientT | None = None
            try:
                sentinel_cfg = self._build_sentinel_probe_config(node, scheme)
                sentinel_client = self._create_client(sentinel_cfg)
                raw = await self._query_sentinel_master(sentinel_client, name)
                parsed_master = self._parse_sentinel_master_reply(raw)
                if parsed_master is not None:
                    resolved_master = parsed_master
                    break
            except Exception as exc:
                _logger.debug("Async Sentinel seed node query failed", exc_info=True)
                last_exc = exc
            finally:
                if sentinel_client is not None:
                    await self._close_client(sentinel_client)
        if resolved_master is None:
            msg = f"Failed to discover Sentinel master '{name}' across seed nodes"
            raise ImproperConfigurationError(msg) from last_exc
        m_host, m_port = resolved_master
        updated_config, client_config = self._build_sentinel_master_configs(m_host, m_port, scheme, path, query)
        resolved_password: str | None = None
        if (provider := client_config.effective_database_token_provider) is not None:
            resolved_password = str(await provider.resolve_async())
        new_client = self._create_client(client_config, resolved_password=resolved_password)
        self._master_address = (m_host, m_port)
        self.config = updated_config
        self._client_token = resolved_password
        await self._close_client(self._client)
        self._client = new_client
        return m_host, m_port

    async def get(self, key: str) -> bytes | None:
        """Fetch the value associated with key."""
        return await self._run_with_client(lambda client: client.get(key))

    async def set(
        self,
        key: str,
        value: bytes | str,
        *,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> None:
        """Store key and value with optional expiration or conditional flags."""
        await self._run_with_client(lambda client: client.set(key, value, ex=ex, px=px, nx=nx, xx=xx))

    async def pttl(self, key: str) -> int:
        """Return the remaining time to live of key in milliseconds."""
        return await self._run_with_client(lambda client: client.pttl(key))

    async def flushdb(self) -> None:
        """Remove all keys from the current database."""
        await self._run_with_client(lambda client: client.flushdb())

    async def scan(
        self,
        cursor: int = 0,
        *,
        match: str | None = None,
        count: int = 500,
    ) -> tuple[int, list[str]]:
        """Incrementally iterate over matching keys."""
        next_cursor, raw_keys = await self._run_with_client(
            lambda client: client.scan(cursor=cursor, match_pattern=match, count=count)
        )
        str_keys = [k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k) for k in raw_keys]
        return next_cursor, str_keys

    async def publish(self, channel: str, message: bytes | str) -> int:
        """Publish a message to channel."""
        return await self._run_with_client(lambda client: client.publish(channel, message))

    async def _apply_token(self, token: str) -> None:
        """Apply a refreshed bearer token via reconnect when supported or by rebuilding the client."""
        reconnect_fn: Callable[..., Awaitable[None]] | None = getattr(self._client, "reconnect", None)
        if self._client_token is not None and callable(reconnect_fn):
            await reconnect_fn(password=token)
        else:
            with contextlib.suppress(Exception):
                await self._close_client(self._client)
            self._client = self._create_client(self.config, resolved_password=token)
        self._client_token = token

    async def _ensure_token(self, *, force_refresh: bool = False) -> None:
        """Ensure the active asynchronous client holds a current bearer token when configured."""
        provider = self.config.effective_database_token_provider
        if provider is None:
            return
        if force_refresh:
            invalidate_fn = getattr(provider, "invalidate", None)
            if callable(invalidate_fn):
                invalidate_fn()
        token = str(await provider.resolve_async(force_refresh=force_refresh))
        if not force_refresh and token == self._client_token:
            return
        await self._apply_token(token)

    async def _run_with_client[T](self, op: Callable[[ClientT], Awaitable[T]]) -> T:
        """Execute an asynchronous client operation with single-retry token refresh on auth rejection."""
        provider = self.config.effective_database_token_provider
        if provider is None:
            return await op(self._client)
        for attempt in (0, 1):
            await self._ensure_token()
            try:
                return await op(self._client)
            except Exception as exc:
                if attempt == 0 and self._is_auth_rejection(exc):
                    await self._ensure_token(force_refresh=True)
                    continue
                raise
        msg = f"{self._engine_label} authentication retry exhausted"
        raise OperationalError(msg)

    @classmethod
    async def _query_sentinel_master(cls, client: ClientT, name: str) -> Any:
        """Execute `SENTINEL get-master-addr-by-name` asynchronously against a probe client."""
        msg = f"{cls.__name__} must implement _query_sentinel_master()"
        raise NotImplementedError(msg)

    @classmethod
    async def _close_client(cls, client: ClientT) -> None:
        """Close an asynchronous native client handle."""
        msg = f"{cls.__name__} must implement _close_client()"
        raise NotImplementedError(msg)


def _reject_memory_url(url: str) -> None:
    """Validate that the given URL is a supported Redis scheme."""
    if url.startswith("memory://"):
        msg = "Redis driver does not support memory:// URLs"
        raise ImproperConfigurationError(msg)
    if url.startswith(("valkey://", "valkeys://")):
        msg = "valkey:// URLs are not supported by the Redis driver; use vertebra.db.adapters.valkey instead."
        raise ImproperConfigurationError(msg)


def _reject_valkey_url(url: str) -> None:
    """Validate that the given URL is a supported Valkey scheme.

    Args:
        url: URL string to inspect.

    Raises:
        ImproperConfigurationError: When the URL begins with an unsupported scheme.
    """
    lower = url.lower()
    if lower.startswith("memory://"):
        msg = "Valkey driver does not support memory:// URLs"
        raise ImproperConfigurationError(msg)
    if lower.startswith(("redis://", "rediss://")):
        msg = "redis:// URLs are not supported by the Valkey driver; use vertebra.db.adapters.redis instead."
        raise ImproperConfigurationError(msg)


def _build_valkey_client_config(mod: Any, config: Any) -> Any:
    """Construct a native ValkeyClientConfig from a ValkeyConfig instance."""
    sentinel_nodes_list = [
        f"{node[0]}:{node[1]}" if isinstance(node, (tuple, list)) else str(node) for node in config.sentinel_nodes
    ]
    cluster_nodes_list = [
        f"{node[0]}:{node[1]}" if isinstance(node, (tuple, list)) else str(node) for node in config.cluster_nodes
    ]
    return mod.ValkeyClientConfig(
        url=config.url,
        username=config.username,
        password=config.password,
        client_name=config.client_name,
        max_redirections=config.max_redirections,
        client_tracking_enabled=(config.enable_client_side_caching or config.enable_client_tracking),
        client_tracking_prefixes=list(config.client_tracking_prefixes),
        client_tracking_capacity=config.effective_cache_capacity,
        client_tracking_ttl_ms=int(config.client_cache_ttl_seconds * 1000) if config.client_cache_ttl_seconds else None,
        enable_gcp_memorystore_iam=config.effective_iam_enabled,
        token_provider=config.token_provider or config.iam_token_provider,
        cluster_enabled=(config.topology == "cluster" or config.cluster_enabled),
        cluster_nodes=cluster_nodes_list or None,
        sentinel_service_name=config.effective_sentinel_master_name,
        sentinel_nodes=sentinel_nodes_list or None,
        pool_max_size=config.max_connections,
        tls_profile=config.tls_profile,
        protocol_resp3=(config.protocol == 3),
        enable_capa_redirect=(config.topology == "cluster" or config.cluster_enabled),
    )


def _decode_pubsub_item(item: dict[str, Any]) -> PubSubMessage:
    """Convert a native listener message dictionary into a PubSubMessage struct."""
    kind = str(item.get("type", "message"))
    ch = str(item.get("channel", ""))
    raw_payload = item.get("data", b"")
    payload = raw_payload if isinstance(raw_payload, bytes) else str(raw_payload).encode("utf-8")
    pat = item.get("pattern")
    pat_str = str(pat) if pat is not None else None
    return PubSubMessage(kind=kind, channel=ch, payload=payload, pattern=pat_str)
