"""Django Channels ChannelLayer backed by Vertebra pub/sub rings and native drivers."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
import uuid
from typing import TYPE_CHECKING, Any

from vertebra.framework.channels import create_channels_backend
from vertebra.server._channels import ChannelBus
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

_channels_exc_mod = import_optional("channels.exceptions")

if TYPE_CHECKING:
    from vertebra.db.driver import AsyncNotificationSource, SyncNotificationSource


class _FallbackChannelFull(Exception):
    """Raised when a channel queue has reached its configured capacity."""


ChannelFull: type[Exception] = (
    getattr(_channels_exc_mod, "ChannelFull", _FallbackChannelFull)
    if _channels_exc_mod is not None
    else _FallbackChannelFull
)

__all__ = ("ChannelFull", "ChannelLayer")


class _ChannelSlot:
    """Bounded per-channel queue paired with its owning event loop and expiry timestamp."""

    __slots__ = ("last_active", "loop", "queue")

    def __init__(
        self, queue: asyncio.Queue[tuple[float, dict[str, Any]]], loop: asyncio.AbstractEventLoop | None
    ) -> None:
        self.queue = queue
        self.loop = loop
        self.last_active = time.monotonic()


def _running_loop_or_none() -> asyncio.AbstractEventLoop | None:
    """Return the active asyncio event loop for the current thread, or ``None``."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


class ChannelLayer:
    """Drop-in ``CHANNEL_LAYERS`` backend implementing the Django Channels ASGI specification."""

    extensions: tuple[str, ...] = ("groups", "flush")

    __slots__ = (
        "_bus",
        "_channels",
        "_client_prefix",
        "_groups",
        "_lock",
        "_prefix",
        "_subscribed",
        "capacity",
        "expiry",
    )

    def __init__(
        self,
        *,
        expiry: int = 60,
        capacity: int = 100,
        prefix: str = "vtb:asgi:",
        backend: str = "memory",
        notification_source: AsyncNotificationSource | None = None,
        sync_notification_source: SyncNotificationSource | None = None,
        bus: ChannelBus | None = None,
        node_id: str | None = None,
        **kwargs: Any,
    ) -> None:
        self.expiry = expiry
        self.capacity = capacity
        self._prefix = prefix
        self._client_prefix = uuid.uuid4().hex[:12]
        self._lock = threading.Lock()
        self._channels: dict[str, _ChannelSlot] = {}
        self._groups: dict[str, set[str]] = {}
        self._subscribed: set[str] = set()
        if bus is not None:
            self._bus = bus
        else:
            self._bus = create_channels_backend(
                backend=backend,
                notification_source=notification_source,
                sync_notification_source=sync_notification_source,
                node_id=node_id,
                maxsize=capacity,
                **kwargs,
            )
        self._bus.add_listener(self._on_bus_message)

    @property
    def bus(self) -> ChannelBus:
        """Return the backing ChannelBus instance."""
        return self._bus

    def _get_or_create_slot(self, channel: str) -> _ChannelSlot:
        """Return or allocate the bounded queue slot for ``channel`` under lock."""
        current_loop = _running_loop_or_none()
        now = time.monotonic()
        with self._lock:
            slot = self._channels.get(channel)
            if slot is None:
                slot = _ChannelSlot(asyncio.Queue(maxsize=self.capacity), current_loop)
                self._channels[channel] = slot
            else:
                if current_loop is not None and (slot.loop is None or slot.loop.is_closed()):
                    slot.loop = current_loop
                slot.last_active = now
            return slot

    def _prune_expired_locked(self, now: float) -> None:
        """Remove empty channel slots that have been idle longer than ``self.expiry``."""
        if self.expiry <= 0:
            return
        stale = [
            name
            for name, slot in self._channels.items()
            if slot.queue.empty() and (now - slot.last_active) > self.expiry
        ]
        for name in stale:
            self._channels.pop(name, None)

    @staticmethod
    def _put_threadsafe(
        queue: asyncio.Queue[tuple[float, dict[str, Any]]],
        item: tuple[float, dict[str, Any]],
    ) -> None:
        """Enqueue an item on its owning loop thread without dropping earlier messages."""
        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(item)

    def _deliver_to_channel(self, channel: str, message: dict[str, Any]) -> None:
        """Deliver ``message`` to ``channel``, raising ``ChannelFull`` when the queue is full."""
        slot = self._get_or_create_slot(channel)
        now = time.monotonic()
        expires_at = (now + self.expiry) if self.expiry > 0 else float("inf")
        entry = (expires_at, dict(message))
        caller_loop = _running_loop_or_none()
        owner_loop = slot.loop
        if (
            owner_loop is not None
            and not owner_loop.is_closed()
            and owner_loop.is_running()
            and owner_loop is not caller_loop
        ):
            if slot.queue.full():
                msg = f"Channel {channel!r} exceeded capacity {self.capacity}"
                raise ChannelFull(msg)
            owner_loop.call_soon_threadsafe(self._put_threadsafe, slot.queue, entry)
            return
        try:
            slot.queue.put_nowait(entry)
        except asyncio.QueueFull as exc:
            msg = f"Channel {channel!r} exceeded capacity {self.capacity}"
            raise ChannelFull(msg) from exc

    def _on_bus_message(self, channel: str, payload: bytes) -> None:
        """Handle incoming local or cross-node msgpack publication frames."""
        try:
            data = decode_msgpack(payload)
        except Exception:
            return
        if not isinstance(data, dict):
            return

        group_prefix = f"{self._prefix}group:"
        if channel.startswith(group_prefix):
            group_name = channel[len(group_prefix) :]
            with self._lock:
                members = tuple(self._groups.get(group_name, ()))
            if members:
                msg = data.get("message", data)
                for member_ch in members:
                    self._deliver_to_channel(member_ch, msg)
        else:
            msg = data.get("message", data)
            self._deliver_to_channel(channel, msg)

    async def _ensure_subscribed(self, channel: str) -> None:
        """Subscribe ``channel`` on the underlying bus once per active subscription lifecycle."""
        with self._lock:
            if channel in self._subscribed:
                return
            self._subscribed.add(channel)
        try:
            await self._bus.subscribe([channel])
        except BaseException:
            with self._lock:
                self._subscribed.discard(channel)
            raise

    def _check_channel_capacity(self, channel: str) -> None:
        """Raise ``ChannelFull`` when a local channel queue is already at capacity."""
        if self.capacity <= 0:
            return
        with self._lock:
            slot = self._channels.get(channel)
        if slot is not None and slot.queue.full():
            msg = f"Channel {channel!r} exceeded capacity {self.capacity}"
            raise ChannelFull(msg)

    async def send(self, channel: str, message: dict[str, Any]) -> None:
        """Send ``message`` (including binary ``bytes`` values) to ``channel``."""
        self._check_channel_capacity(channel)
        payload = encode_msgpack_bytes({"channel": channel, "message": message})
        await self._bus.publish(payload, [channel])

    def publish_sync(self, channel: str, message: dict[str, Any]) -> None:
        """Synchronously send ``message`` to ``channel`` safely across threads."""
        self._check_channel_capacity(channel)
        payload = encode_msgpack_bytes({"channel": channel, "message": message})
        self._bus.publish_sync(payload, [channel])

    async def receive(self, channel: str) -> dict[str, Any]:
        """Receive the next unexpired message queued on ``channel``."""
        slot = self._get_or_create_slot(channel)
        await self._ensure_subscribed(channel)
        while True:
            expires_at, message = await slot.queue.get()
            now = time.monotonic()
            slot.last_active = now
            if now <= expires_at:
                return message

    async def new_channel(self, prefix: str = "specific") -> str:
        """Allocate a unique single-reader channel name containing the ASGI ``!`` separator."""
        clean_prefix = prefix.strip(".") or "specific"
        if clean_prefix == "specific":
            channel_name = f"specific.{self._client_prefix}!{uuid.uuid4().hex}"
        elif clean_prefix.startswith("specific."):
            channel_name = f"{clean_prefix}!{uuid.uuid4().hex}"
        else:
            channel_name = f"specific.{clean_prefix}!{uuid.uuid4().hex}"
        self._get_or_create_slot(channel_name)
        await self._ensure_subscribed(channel_name)
        return channel_name

    async def group_add(self, group: str, channel: str) -> None:
        """Add ``channel`` to ``group``."""
        group_channel = f"{self._prefix}group:{group}"
        needs_sub = False
        with self._lock:
            members = self._groups.get(group)
            if members is None:
                members = set()
                self._groups[group] = members
                needs_sub = True
            members.add(channel)
        if needs_sub:
            await self._ensure_subscribed(group_channel)

    async def group_discard(self, group: str, channel: str) -> None:
        """Remove ``channel`` from ``group``."""
        group_channel = f"{self._prefix}group:{group}"
        should_unsub = False
        with self._lock:
            members = self._groups.get(group)
            if members is not None:
                members.discard(channel)
                if not members:
                    self._groups.pop(group, None)
                    self._subscribed.discard(group_channel)
                    should_unsub = True
        if should_unsub:
            await self._bus.unsubscribe([group_channel])

    async def group_send(self, group: str, message: dict[str, Any]) -> None:
        """Broadcast ``message`` to every channel in ``group``."""
        group_channel = f"{self._prefix}group:{group}"
        payload = encode_msgpack_bytes({"group": group, "message": message})
        await self._bus.publish(payload, [group_channel])

    async def flush(self) -> None:
        """Clear all channels and group memberships while keeping the backing bus active."""
        with self._lock:
            to_unsub = list(self._subscribed)
            self._channels.clear()
            self._groups.clear()
            self._subscribed.clear()
        if to_unsub:
            await self._bus.unsubscribe(to_unsub)

    async def aclose(self) -> None:
        """Close backing bus and detach active subscribers asynchronously."""
        self._bus.remove_listener(self._on_bus_message)
        await self._bus.aclose()
        with self._lock:
            self._channels.clear()
            self._groups.clear()
            self._subscribed.clear()

    def close(self) -> None:
        """Close backing bus synchronously."""
        self._bus.remove_listener(self._on_bus_message)
        self._bus.close()
        with self._lock:
            self._channels.clear()
            self._groups.clear()
            self._subscribed.clear()
