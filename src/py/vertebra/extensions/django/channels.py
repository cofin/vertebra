"""Django Channels ChannelLayer backed by Vertebra pub/sub rings and native drivers."""

import asyncio
import contextlib
import threading
import time
import uuid
from collections import OrderedDict
from typing import TYPE_CHECKING, Any

from vertebra.framework.realtime.channels import create_channels_backend
from vertebra.server.channels import ChannelBus
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from vertebra.db.driver import AsyncNotificationSource, SyncNotificationSource

__all__ = ("ChannelFull", "ChannelLayer")

_channels_exc_mod = import_optional("channels.exceptions")
_host_channel_full = getattr(_channels_exc_mod, "ChannelFull", None) if _channels_exc_mod is not None else None
ChannelFull: type[Exception] = (
    _host_channel_full
    if isinstance(_host_channel_full, type) and issubclass(_host_channel_full, Exception)
    else type(
        "ChannelFull",
        (Exception,),
        {
            "__module__": __name__,
            "__doc__": "Raised when a channel queue has reached its configured capacity.",
        },
    )
)


class ChannelLayer:
    """Drop-in ``CHANNEL_LAYERS`` backend implementing the Django Channels ASGI specification."""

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

    extensions: tuple[str, ...] = ("groups", "flush")

    def __init__(
        self,
        *,
        expiry: int = 60,
        capacity: int = 100,
        prefix: str = "vtb:asgi:",
        backend: str = "memory",
        notification_source: "AsyncNotificationSource | None" = None,
        sync_notification_source: "SyncNotificationSource | None" = None,
        bus: ChannelBus | None = None,
        node_id: str | None = None,
        **kwargs: Any,
    ) -> None:
        self.expiry = expiry
        self.capacity = capacity
        self._prefix = prefix
        self._client_prefix = uuid.uuid4().hex[:12]
        self._lock = threading.Lock()
        self._channels: OrderedDict[str, _ChannelSlot] = OrderedDict()
        self._groups: dict[str, set[str]] = {}
        self._subscribed: set[str] = set()
        self._bus = (
            bus
            if bus is not None
            else create_channels_backend(
                backend=backend,
                notification_source=notification_source,
                sync_notification_source=sync_notification_source,
                node_id=node_id,
                maxsize=capacity,
                **kwargs,
            )
        )
        self._bus.add_listener(self._on_bus_message)

    @property
    def bus(self) -> ChannelBus:
        """Backing ``ChannelBus`` instance."""
        return self._bus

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
        current_loop = _running_loop_or_none()
        with self._lock:
            slot = self._get_or_create_slot_locked(channel, current_loop, time.monotonic())
            slot.waiters += 1
        try:
            await self._ensure_subscribed(channel)
            while True:
                expires_at, message = await slot.queue.get()
                if time.monotonic() <= expires_at:
                    return message
        finally:
            with self._lock:
                slot.waiters = max(0, slot.waiters - 1)
                self._touch_slot_locked(channel, slot, time.monotonic())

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
        with self._lock:
            members = self._groups.get(group)
            needs_sub = members is None
            if members is None:
                members = set()
                self._groups[group] = members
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
        to_unsub = self._clear_state()
        if to_unsub:
            await self._bus.unsubscribe(to_unsub)

    async def aclose(self) -> None:
        """Close backing bus and detach active subscribers asynchronously."""
        self._bus.remove_listener(self._on_bus_message)
        await self._bus.aclose()
        self._clear_state()

    def close(self) -> None:
        """Close backing bus synchronously."""
        self._bus.remove_listener(self._on_bus_message)
        self._bus.close()
        self._clear_state()

    def _clear_state(self) -> list[str]:
        """Clear channel slots, group memberships, and subscription tracking under lock."""
        with self._lock:
            to_unsub = list(self._subscribed)
            self._channels.clear()
            self._groups.clear()
            self._subscribed.clear()
            return to_unsub

    def _touch_slot_locked(self, channel: str, slot: "_ChannelSlot", now: float) -> None:
        """Refresh ``slot.last_active`` and maintain ``OrderedDict`` recency order under ``self._lock``."""
        slot.last_active = now
        if self._channels.get(channel) is slot:
            self._channels.move_to_end(channel)

    def _prune_expired_slots_locked(self, now: float, *, exclude: str | None = None) -> None:
        """Evict idle expired channel slots from the front of ``self._channels`` while holding ``self._lock``."""
        if self.expiry <= 0 or not self._channels:
            return
        cutoff = now - self.expiry
        channels = self._channels
        while channels:
            it = iter(channels)
            ch = next(it)
            if ch == exclude:
                ch_next = next(it, None)
                if ch_next is None:
                    break
                ch = ch_next
            slot = channels[ch]
            if slot.last_active >= cutoff:
                break
            if slot.waiters > 0 or slot.pending > 0:
                slot.last_active = now
                channels.move_to_end(ch)
                continue
            del channels[ch]

    def _get_or_create_slot_locked(
        self,
        channel: str,
        current_loop: asyncio.AbstractEventLoop | None,
        now: float,
    ) -> "_ChannelSlot":
        """Return or allocate the bounded queue slot for ``channel`` while holding ``self._lock``."""
        slot = self._channels.get(channel)
        if slot is None:
            slot = _ChannelSlot(asyncio.Queue(maxsize=self.capacity), current_loop, now)
            self._channels[channel] = slot
        else:
            if current_loop is not None and (slot.loop is None or slot.loop.is_closed()):
                slot.loop = current_loop
            slot.last_active = now
            self._channels.move_to_end(channel)
        self._prune_expired_slots_locked(now)
        return slot

    def _get_or_create_slot(self, channel: str) -> "_ChannelSlot":
        """Return or allocate the bounded queue slot for ``channel`` under lock."""
        current_loop = _running_loop_or_none()
        with self._lock:
            return self._get_or_create_slot_locked(channel, current_loop, time.monotonic())

    def _put_threadsafe(
        self,
        channel: str,
        slot: "_ChannelSlot",
        item: tuple[float, dict[str, Any]],
    ) -> None:
        """Commit a capacity-reserved cross-loop enqueue on its owning event loop."""
        with self._lock:
            slot.pending = max(0, slot.pending - 1)
            self._touch_slot_locked(channel, slot, time.monotonic())
            with contextlib.suppress(asyncio.QueueFull):
                slot.queue.put_nowait(item)

    def _deliver_to_channel(self, channel: str, message: dict[str, Any]) -> None:
        """Atomically enforce capacity and deliver ``message`` to ``channel``."""
        caller_loop = _running_loop_or_none()
        copied_message = dict(message)
        owner_loop: asyncio.AbstractEventLoop | None = None
        with self._lock:
            now = time.monotonic()
            expires_at = (now + self.expiry) if self.expiry > 0 else float("inf")
            entry = (expires_at, copied_message)
            slot = self._get_or_create_slot_locked(channel, caller_loop, now)
            if self.capacity > 0 and (slot.queue.qsize() + slot.pending) >= self.capacity:
                msg = f"Channel {channel!r} exceeded capacity {self.capacity}"
                raise ChannelFull(msg)
            candidate_loop = slot.loop
            if (
                candidate_loop is not None
                and not candidate_loop.is_closed()
                and candidate_loop.is_running()
                and candidate_loop is not caller_loop
            ):
                slot.pending += 1
                owner_loop = candidate_loop
            else:
                try:
                    slot.queue.put_nowait(entry)
                except asyncio.QueueFull as exc:
                    msg = f"Channel {channel!r} exceeded capacity {self.capacity}"
                    raise ChannelFull(msg) from exc
                return
        try:
            owner_loop.call_soon_threadsafe(self._put_threadsafe, channel, slot, entry)
        except RuntimeError:
            with self._lock:
                slot.pending = max(0, slot.pending - 1)
                self._touch_slot_locked(channel, slot, time.monotonic())
                try:
                    slot.queue.put_nowait(entry)
                except asyncio.QueueFull as exc:
                    msg = f"Channel {channel!r} exceeded capacity {self.capacity}"
                    raise ChannelFull(msg) from exc

    def _on_bus_message(self, channel: str, payload: bytes) -> None:
        """Handle incoming local or cross-node msgpack publication frames."""
        try:
            data = decode_msgpack(payload)
        except (ValueError, TypeError):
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
        """Fast-fail with ``ChannelFull`` when a local channel queue plus in-flight puts reached capacity."""
        if self.capacity <= 0:
            return
        with self._lock:
            self._prune_expired_slots_locked(time.monotonic(), exclude=channel)
            slot = self._channels.get(channel)
            if slot is not None and (slot.queue.qsize() + slot.pending) >= self.capacity:
                msg = f"Channel {channel!r} exceeded capacity {self.capacity}"
                raise ChannelFull(msg)


class _ChannelSlot:
    """Bounded per-channel queue paired with its owning loop, pending/waiter counts, and activity timestamp."""

    __slots__ = ("last_active", "loop", "pending", "queue", "waiters")

    def __init__(
        self,
        queue: asyncio.Queue[tuple[float, dict[str, Any]]],
        loop: asyncio.AbstractEventLoop | None,
        last_active: float | None = None,
    ) -> None:
        self.queue = queue
        self.loop = loop
        self.pending = 0
        self.waiters = 0
        self.last_active = time.monotonic() if last_active is None else last_active


def _running_loop_or_none() -> asyncio.AbstractEventLoop | None:
    """Return the active asyncio event loop for the current thread, or ``None``."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None
