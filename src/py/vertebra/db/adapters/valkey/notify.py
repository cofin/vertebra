"""Valkey Pub/Sub notification transport, active subscription streaming, and message builders."""

from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.db.driver.resp_notify import (
    _AsyncRESPNotificationSource,
    _RESPNotifyConfig,
    _SubOpName,
    _SyncRESPNotificationSource,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from vertebra.db.adapters.valkey._native import (
        AsyncValkeyClient,
        AsyncValkeyListener,
        SyncValkeyClient,
        SyncValkeyListener,
    )
    from vertebra.db.adapters.valkey.driver import AsyncValkeyDriver, SyncValkeyDriver
    from vertebra.db.driver import NotificationEvent

__all__ = (
    "AsyncValkeyNotificationSource",
    "SyncValkeyNotificationSource",
    "ValkeyNotifyConfig",
)


class ValkeyNotifyConfig(_RESPNotifyConfig, frozen=True, gc=False, kw_only=True):
    """Valkey Pub/Sub notification configuration."""


class SyncValkeyNotificationSource(
    _SyncRESPNotificationSource[
        "SyncValkeyDriver",
        ValkeyNotifyConfig,
        "SyncValkeyClient",
        "SyncValkeyListener",
        dict[str, Any],
    ],
):
    """Publish Valkey notifications and stream live SyncValkeyListener frames."""

    __slots__ = ()

    _config_cls: ClassVar[type[ValkeyNotifyConfig]] = ValkeyNotifyConfig
    _driver_label: ClassVar[str] = "SyncValkeyDriver"

    _client: "SyncValkeyClient"
    _driver: "SyncValkeyDriver | None"
    _listener: "SyncValkeyListener | None"

    def spublish(self, shard_channel: str, payload: bytes | str) -> None:
        """Publish a payload to the target cluster shard channel."""
        self._ensure_open("spublish")
        self._client.execute_command("SPUBLISH", shard_channel, payload)

    @classmethod
    def _ensure_native_module(cls) -> None:
        """Ensure the native ``vertebra.db.adapters.valkey._native`` extension is importable."""
        ensure_module("vertebra.db.adapters.valkey._native", package="vertebra-core[valkey]", extra="valkey")

    def _decode_listener_item(self, item: dict[str, Any]) -> "NotificationEvent":
        """Decode a Valkey listener message mapping into a ``NotificationEvent``."""
        kind, ch, payload, pattern = _parse_valkey_message(item)
        return self._build_notification_event(kind, ch, payload, pattern)


class AsyncValkeyNotificationSource(
    _AsyncRESPNotificationSource[
        "AsyncValkeyDriver",
        ValkeyNotifyConfig,
        "AsyncValkeyClient",
        "AsyncValkeyListener",
    ],
):
    """Publish Valkey notifications and stream live AsyncValkeyListener frames."""

    __slots__ = ()

    _config_cls: ClassVar[type[ValkeyNotifyConfig]] = ValkeyNotifyConfig
    _driver_label: ClassVar[str] = "AsyncValkeyDriver"

    _client: "AsyncValkeyClient"
    _driver: "AsyncValkeyDriver | None"
    _listener: "AsyncValkeyListener | None"

    async def spublish(self, shard_channel: str, payload: bytes | str) -> None:
        """Publish a payload to the target cluster shard channel."""
        self._ensure_open("spublish")
        await self._client.execute_command("SPUBLISH", shard_channel, payload)

    async def listen(self) -> "AsyncIterator[NotificationEvent]":
        """Yield incoming NotificationEvent frames asynchronously across subscribed channels."""
        self._ensure_open("listen")

        listener = self._client.listener()
        self._listener = listener
        try:
            await self._subscribe_initial(listener)

            while not self._closed and not listener.closed:
                item = await listener.next_message(timeout_ms=self._config.timeout_ms)
                if item is None:
                    continue
                kind, ch, payload, pattern = _parse_valkey_message(item)
                yield self._build_notification_event(kind, ch, payload, pattern)
        finally:
            await listener.close()
            if self._listener is listener:
                self._listener = None

    async def aclose(self) -> None:
        """Close this notification source asynchronously and release active listener handles."""
        if self._closed:
            return
        self._closed = True
        if self._listener is not None:
            await self._listener.close()
            self._listener = None

    @classmethod
    def _ensure_native_module(cls) -> None:
        """Ensure the native ``vertebra.db.adapters.valkey._native`` extension is importable."""
        ensure_module("vertebra.db.adapters.valkey._native", package="vertebra-core[valkey]", extra="valkey")

    async def _dispatch_listener_op(
        self,
        listener: "AsyncValkeyListener",
        op_name: _SubOpName,
        items: list[str],
    ) -> None:
        """Apply an asynchronous pub/sub mutation on ``AsyncValkeyListener``."""
        if op_name == "subscribe":
            await listener.subscribe(items)
        elif op_name == "psubscribe":
            await listener.psubscribe(items)
        elif op_name == "ssubscribe":
            await listener.ssubscribe(items)
        elif op_name == "unsubscribe":
            await listener.unsubscribe(items)
        elif op_name == "punsubscribe":
            await listener.punsubscribe(items)
        elif op_name == "sunsubscribe":
            await listener.sunsubscribe(items)


def _parse_valkey_message(item: dict[str, Any]) -> tuple[str, str, bytes, str | None]:
    """Extract ``(kind, channel, payload, pattern)`` fields from a Valkey listener message mapping."""
    kind = str(item.get("type", "message"))
    ch = str(item.get("channel", ""))
    raw_payload = item.get("data", b"")
    payload = raw_payload if isinstance(raw_payload, bytes) else str(raw_payload).encode("utf-8")
    pattern = item.get("pattern")
    pattern_str = str(pattern) if pattern is not None else None
    return kind, ch, payload, pattern_str
