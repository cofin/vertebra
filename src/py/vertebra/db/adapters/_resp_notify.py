"""Shared synchronous and asynchronous RESP notification source bases for Redis and Valkey."""

from __future__ import annotations

import base64
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, Self, cast

from vertebra.db.driver import (
    AsyncNotificationSource,
    InterfaceError,
    NotificationEvent,
    SyncNotificationSource,
)
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Iterator, Sequence
    from types import TracebackType

    from vertebra.db.cdc import ChangeFeed

__all__ = (
    "_AsyncRESPNotificationSource",
    "_RESPNotifyConfig",
    "_SyncRESPNotificationSource",
    "_hydrate_payload",
    "_require_channel_list",
)

type _SubOpName = Literal[
    "subscribe",
    "psubscribe",
    "ssubscribe",
    "unsubscribe",
    "punsubscribe",
    "sunsubscribe",
]


class _SyncRESPListenerProtocol[ItemT](Protocol):
    """Minimal synchronous RESP pub/sub listener contract shared by Redis and Valkey."""

    @property
    def closed(self) -> bool:
        """Whether the listener has been closed."""
        ...

    def subscribe(self, channels: list[str], /) -> None:
        """Subscribe to exact pub/sub channels."""
        ...

    def psubscribe(self, patterns: list[str], /) -> None:
        """Subscribe to glob pub/sub channel patterns."""
        ...

    def ssubscribe(self, shard_channels: list[str], /) -> None:
        """Subscribe to cluster shard pub/sub channels."""
        ...

    def unsubscribe(self, channels: list[str], /) -> None:
        """Unsubscribe from exact pub/sub channels."""
        ...

    def punsubscribe(self, patterns: list[str], /) -> None:
        """Unsubscribe from glob pub/sub channel patterns."""
        ...

    def sunsubscribe(self, shard_channels: list[str], /) -> None:
        """Unsubscribe from cluster shard pub/sub channels."""
        ...

    def next_message(self, timeout_ms: int | None = None) -> ItemT | None:
        """Wait for the next pub/sub frame or return ``None`` on timeout."""
        ...

    def close(self) -> None:
        """Close the listener connection."""
        ...


class _SyncRESPNotifyClientProtocol[ListenerT](Protocol):
    """Minimal synchronous RESP client contract used by notification sources."""

    def publish(self, channel: str, message: bytes | str) -> int:
        """Publish ``message`` to ``channel``."""
        ...

    def listener(self) -> ListenerT:
        """Create a dedicated synchronous pub/sub listener."""
        ...


class _AsyncRESPNotifyClientProtocol[ListenerT](Protocol):
    """Minimal asynchronous RESP client contract used by notification sources."""

    def publish(self, channel: str, message: bytes | str) -> Awaitable[int]:
        """Publish ``message`` to ``channel`` asynchronously."""
        ...

    def listener(self) -> ListenerT:
        """Create a dedicated asynchronous pub/sub listener."""
        ...


class _RESPNotifyConfig(FrozenBaseStruct, frozen=True, gc=False, kw_only=True):
    """Shared RESP Pub/Sub notification configuration for Redis and Valkey."""

    channels: tuple[str, ...] = ()
    """Initial channel names to subscribe to."""

    patterns: tuple[str, ...] = ()
    """Initial pattern strings to subscribe to via PSUBSCRIBE."""

    shard_channels: tuple[str, ...] = ()
    """Initial cluster shard channel names to subscribe to via SSUBSCRIBE."""

    timeout_ms: int = 250
    """Read timeout in milliseconds for polling the underlying listener."""


class _RESPNotificationSourceBase[
    DriverT,
    ConfigT: _RESPNotifyConfig,
    ClientT,
    ListenerT,
]:
    """Shared no-I/O initialization, subscription state, and payload hydration for RESP notification sources."""

    __slots__ = (
        "_change_feed",
        "_client",
        "_closed",
        "_config",
        "_driver",
        "_listener",
        "_subscribed_channels",
        "_subscribed_patterns",
        "_subscribed_shard_channels",
    )

    _config_cls: ClassVar[type[Any]]
    _driver_label: ClassVar[str]

    _change_feed: ChangeFeed | None
    _client: ClientT
    _closed: bool
    _config: ConfigT
    _driver: DriverT | None
    _listener: ListenerT | None
    _subscribed_channels: set[str]
    _subscribed_patterns: set[str]
    _subscribed_shard_channels: set[str]

    def __init__(
        self,
        driver: DriverT | None = None,
        config: ConfigT | None = None,
        *,
        client: ClientT | None = None,
        change_feed: ChangeFeed | None = None,
    ) -> None:
        """Initialize shared RESP notification source state.

        Args:
            driver: Optional native RESP driver instance.
            config: Optional notification configuration struct.
            client: Optional pre-constructed native RESP client.
            change_feed: Optional ChangeFeed for notification hydration.

        Raises:
            MissingDependencyError: When the engine native extension is not installed.
            ImproperConfigurationError: When neither driver nor client is provided.
        """
        self._ensure_native_module()
        self._driver = driver
        self._config = config if config is not None else cast("ConfigT", self._config_cls())
        self._change_feed = change_feed
        self._listener = None
        self._closed = False

        if client is not None:
            self._client = client
        elif driver is not None:
            resolved = getattr(driver, "_client", None)
            if resolved is None:
                msg = f"{self._driver_label} has no active native client"
                raise ImproperConfigurationError(msg)
            self._client = resolved
        else:
            msg = f"Either driver or client must be provided to {type(self).__name__}"
            raise ImproperConfigurationError(msg)

        self._subscribed_channels = set(self._config.channels)
        self._subscribed_patterns = set(self._config.patterns)
        self._subscribed_shard_channels = set(self._config.shard_channels)

    @property
    def change_feed(self) -> ChangeFeed | None:
        """Return the optional ChangeFeed attached to this source."""
        return self._change_feed

    @property
    def subscribed_channels(self) -> list[str]:
        """Return the currently subscribed standard channels."""
        return sorted(self._subscribed_channels)

    @property
    def subscribed_patterns(self) -> list[str]:
        """Return the currently subscribed pattern subscriptions."""
        return sorted(self._subscribed_patterns)

    @property
    def subscribed_shard_channels(self) -> list[str]:
        """Return the currently subscribed shard channels."""
        return sorted(self._subscribed_shard_channels)

    @classmethod
    def _ensure_native_module(cls) -> None:
        """Ensure the engine-specific native RESP extension is importable."""
        msg = f"{cls.__name__} must implement _ensure_native_module()"
        raise NotImplementedError(msg)

    def _ensure_open(self, operation: str) -> None:
        """Raise ``InterfaceError`` when attempting ``operation`` on a closed source."""
        if self._closed:
            msg = f"Cannot {operation} on closed {type(self).__name__}"
            raise InterfaceError(msg)

    def _hydrate_payload(self, raw_payload: bytes) -> bytes:
        """Decode UTF-8 notification text and hydrate ChangeFeed or b64-prefixed binary payloads."""
        return _hydrate_payload(raw_payload, self._change_feed)

    def _build_notification_event(
        self,
        kind: str,
        channel: str,
        raw_payload: bytes,
        pattern: str | None,
    ) -> NotificationEvent:
        """Hydrate raw payload bytes and assemble a ``NotificationEvent`` frame."""
        hydrated = self._hydrate_payload(raw_payload)
        metadata: dict[str, Any] = {
            "kind": kind,
            "pattern": pattern,
            "shard": (kind == "smessage"),
        }
        return NotificationEvent(
            channel=channel,
            payload=hydrated,
            sender_id=None,
            metadata=metadata,
        )


class _SyncRESPNotificationSource[
    DriverT,
    ConfigT: _RESPNotifyConfig,
    ClientT: _SyncRESPNotifyClientProtocol[Any],
    ListenerT: _SyncRESPListenerProtocol[Any],
    ItemT,
](
    _RESPNotificationSourceBase[DriverT, ConfigT, ClientT, ListenerT],
    SyncNotificationSource,
):
    """Shared synchronous RESP notification source operations for Redis and Valkey."""

    __slots__ = ()

    def publish(self, channel: str, payload: bytes | str) -> None:
        """Publish a payload to the target channel."""
        self._ensure_open("publish")
        self._client.publish(channel, payload)

    def subscribe(self, channels: Sequence[str]) -> None:
        """Subscribe to one or more notification channels."""
        _require_channel_list(channels, "channels")
        new_channels = [c for c in channels if c not in self._subscribed_channels]
        self._subscribed_channels.update(channels)
        if self._listener is not None and new_channels:
            self._listener.subscribe(new_channels)

    def psubscribe(self, patterns: Sequence[str]) -> None:
        """Subscribe to one or more channel patterns."""
        _require_channel_list(patterns, "patterns")
        new_patterns = [p for p in patterns if p not in self._subscribed_patterns]
        self._subscribed_patterns.update(patterns)
        if self._listener is not None and new_patterns:
            self._listener.psubscribe(new_patterns)

    def ssubscribe(self, shard_channels: Sequence[str]) -> None:
        """Subscribe to one or more cluster shard channels."""
        _require_channel_list(shard_channels, "shard_channels")
        new_shards = [s for s in shard_channels if s not in self._subscribed_shard_channels]
        self._subscribed_shard_channels.update(shard_channels)
        if self._listener is not None and new_shards:
            self._listener.ssubscribe(new_shards)

    def unsubscribe(self, channels: Sequence[str] = ()) -> None:
        """Unsubscribe from one or more notification channels."""
        _require_channel_list(channels, "channels")
        target_channels = list(channels) if channels else list(self._subscribed_channels)
        for c in target_channels:
            self._subscribed_channels.discard(c)
        if self._listener is not None:
            self._listener.unsubscribe(target_channels)

    def punsubscribe(self, patterns: Sequence[str] = ()) -> None:
        """Unsubscribe from one or more channel patterns."""
        _require_channel_list(patterns, "patterns")
        target_patterns = list(patterns) if patterns else list(self._subscribed_patterns)
        for p in target_patterns:
            self._subscribed_patterns.discard(p)
        if self._listener is not None:
            self._listener.punsubscribe(target_patterns)

    def sunsubscribe(self, shard_channels: Sequence[str] = ()) -> None:
        """Unsubscribe from one or more cluster shard channels."""
        _require_channel_list(shard_channels, "shard_channels")
        target_shards = list(shard_channels) if shard_channels else list(self._subscribed_shard_channels)
        for s in target_shards:
            self._subscribed_shard_channels.discard(s)
        if self._listener is not None:
            self._listener.sunsubscribe(target_shards)

    def listen(self) -> Iterator[NotificationEvent]:
        """Yield incoming NotificationEvent frames across subscribed channels."""
        self._ensure_open("listen")

        listener: ListenerT = self._client.listener()
        self._listener = listener
        try:
            if self._subscribed_channels:
                listener.subscribe(list(self._subscribed_channels))
            if self._subscribed_patterns:
                listener.psubscribe(list(self._subscribed_patterns))
            if self._subscribed_shard_channels:
                listener.ssubscribe(list(self._subscribed_shard_channels))

            while not self._closed and not listener.closed:
                item: ItemT | None = listener.next_message(timeout_ms=self._config.timeout_ms)
                if item is None:
                    continue
                yield self._decode_listener_item(item)
        finally:
            listener.close()
            if self._listener is listener:
                self._listener = None

    def close(self) -> None:
        """Close this notification source and release active listener handles."""
        if self._closed:
            return
        self._closed = True
        if self._listener is not None:
            self._listener.close()
            self._listener = None

    def __enter__(self) -> Self:
        """Enter context manager."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit context manager, closing active subscriptions."""
        self.close()

    def _decode_listener_item(self, item: ItemT) -> NotificationEvent:
        """Decode an engine-specific raw listener frame into a ``NotificationEvent``."""
        msg = f"{type(self).__name__} must implement _decode_listener_item()"
        raise NotImplementedError(msg)


class _AsyncRESPNotificationSource[
    DriverT,
    ConfigT: _RESPNotifyConfig,
    ClientT: _AsyncRESPNotifyClientProtocol[Any],
    ListenerT,
](
    _RESPNotificationSourceBase[DriverT, ConfigT, ClientT, ListenerT],
    AsyncNotificationSource,
):
    """Shared asynchronous RESP notification source operations for Redis and Valkey."""

    __slots__ = ()

    async def publish(self, channel: str, payload: bytes | str) -> None:
        """Publish a payload to the target channel."""
        self._ensure_open("publish")
        await self._client.publish(channel, payload)

    async def subscribe(self, channels: Sequence[str]) -> None:
        """Subscribe to one or more notification channels."""
        _require_channel_list(channels, "channels")
        new_channels = [c for c in channels if c not in self._subscribed_channels]
        self._subscribed_channels.update(channels)
        if self._listener is not None and new_channels:
            await self._dispatch_listener_op(self._listener, "subscribe", new_channels)

    async def psubscribe(self, patterns: Sequence[str]) -> None:
        """Subscribe to one or more channel patterns."""
        _require_channel_list(patterns, "patterns")
        new_patterns = [p for p in patterns if p not in self._subscribed_patterns]
        self._subscribed_patterns.update(patterns)
        if self._listener is not None and new_patterns:
            await self._dispatch_listener_op(self._listener, "psubscribe", new_patterns)

    async def ssubscribe(self, shard_channels: Sequence[str]) -> None:
        """Subscribe to one or more cluster shard channels."""
        _require_channel_list(shard_channels, "shard_channels")
        new_shards = [s for s in shard_channels if s not in self._subscribed_shard_channels]
        self._subscribed_shard_channels.update(shard_channels)
        if self._listener is not None and new_shards:
            await self._dispatch_listener_op(self._listener, "ssubscribe", new_shards)

    async def unsubscribe(self, channels: Sequence[str] = ()) -> None:
        """Unsubscribe from one or more notification channels."""
        _require_channel_list(channels, "channels")
        target_channels = list(channels) if channels else list(self._subscribed_channels)
        for c in target_channels:
            self._subscribed_channels.discard(c)
        if self._listener is not None:
            await self._dispatch_listener_op(self._listener, "unsubscribe", target_channels)

    async def punsubscribe(self, patterns: Sequence[str] = ()) -> None:
        """Unsubscribe from one or more channel patterns."""
        _require_channel_list(patterns, "patterns")
        target_patterns = list(patterns) if patterns else list(self._subscribed_patterns)
        for p in target_patterns:
            self._subscribed_patterns.discard(p)
        if self._listener is not None:
            await self._dispatch_listener_op(self._listener, "punsubscribe", target_patterns)

    async def sunsubscribe(self, shard_channels: Sequence[str] = ()) -> None:
        """Unsubscribe from one or more cluster shard channels."""
        _require_channel_list(shard_channels, "shard_channels")
        target_shards = list(shard_channels) if shard_channels else list(self._subscribed_shard_channels)
        for s in target_shards:
            self._subscribed_shard_channels.discard(s)
        if self._listener is not None:
            await self._dispatch_listener_op(self._listener, "sunsubscribe", target_shards)

    def listen(self) -> AsyncIterator[NotificationEvent]:
        """Yield incoming NotificationEvent frames asynchronously across subscribed channels."""
        msg = f"{type(self).__name__} must implement listen()"
        raise NotImplementedError(msg)

    async def aclose(self) -> None:
        """Close this notification source asynchronously and release active listener handles."""
        msg = f"{type(self).__name__} must implement aclose()"
        raise NotImplementedError(msg)

    async def __aenter__(self) -> Self:
        """Enter asynchronous context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit asynchronous context manager, closing active subscriptions."""
        await self.aclose()

    async def _subscribe_initial(self, listener: ListenerT) -> None:
        """Send initial channel, pattern, and shard channel subscriptions to ``listener``."""
        if self._subscribed_channels:
            await self._dispatch_listener_op(listener, "subscribe", list(self._subscribed_channels))
        if self._subscribed_patterns:
            await self._dispatch_listener_op(listener, "psubscribe", list(self._subscribed_patterns))
        if self._subscribed_shard_channels:
            await self._dispatch_listener_op(listener, "ssubscribe", list(self._subscribed_shard_channels))

    async def _dispatch_listener_op(
        self,
        listener: ListenerT,
        op_name: _SubOpName,
        items: list[str],
    ) -> None:
        """Apply an asynchronous pub/sub subscription mutation to ``listener``."""
        msg = f"{type(self).__name__} must implement _dispatch_listener_op()"
        raise NotImplementedError(msg)


def _require_channel_list(channels: Sequence[str], name: str = "channels") -> None:
    """Reject a bare ``str`` or ``bytes`` passed where a channel sequence is required."""
    if isinstance(channels, (str, bytes)):
        msg = f"{name} must be a sequence of strings, not a single string"
        raise TypeError(msg)


def _hydrate_payload(raw_payload: bytes, change_feed: ChangeFeed | None = None) -> bytes:
    """Decode UTF-8 notification text and hydrate ChangeFeed or b64-prefixed binary payloads."""
    if change_feed is not None:
        try:
            text = raw_payload.decode("utf-8")
            evt = change_feed.hydrate_notification(text)
            if isinstance(evt.payload, dict) and "data_b64" in evt.payload:
                return base64.b64decode(evt.payload["data_b64"])
        except Exception:
            pass
    try:
        text = raw_payload.decode("utf-8")
        if text.startswith("b64:"):
            return base64.b64decode(text[4:])
    except Exception:
        pass
    return bytes(raw_payload)
