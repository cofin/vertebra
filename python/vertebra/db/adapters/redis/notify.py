"""Redis Pub/Sub notification transport, active subscription streaming, and message builders."""

import asyncio
import collections
import contextlib
import os
from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.db.driver import InterfaceError, NotificationEvent, ProgrammingError
from vertebra.db.driver.resp_notify import (
    AsyncRESPNotificationSource,
    RESPNotifyConfig,
    SubOpName,
    SyncRESPNotificationSource,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from vertebra.db.adapters.redis._native import (
        AsyncRedisClient,
        AsyncRedisListener,
        SyncRedisClient,
        SyncRedisListener,
    )
    from vertebra.db.adapters.redis.driver import AsyncRedisDriver, SyncRedisDriver
    from vertebra.db.cdc import ChangeFeed

__all__ = (
    "AsyncRedisNotificationSource",
    "RedisNotifyConfig",
    "SyncRedisNotificationSource",
)


class RedisNotifyConfig(RESPNotifyConfig, frozen=True, gc=False, kw_only=True):
    """Redis Pub/Sub notification configuration."""


class SyncRedisNotificationSource(
    SyncRESPNotificationSource[
        "SyncRedisDriver",
        RedisNotifyConfig,
        "SyncRedisClient",
        "SyncRedisListener",
        tuple[str, str, bytes, str | None],
    ],
):
    """Publish Redis notifications and stream live SyncRedisListener frames."""

    __slots__ = ()

    _config_cls: ClassVar[type[RedisNotifyConfig]] = RedisNotifyConfig
    _driver_label: ClassVar[str] = "SyncRedisDriver"

    _client: "SyncRedisClient"
    _driver: "SyncRedisDriver | None"
    _listener: "SyncRedisListener | None"

    def spublish(self, shard_channel: str, payload: bytes | str) -> None:
        """Publish a payload to the target cluster shard channel."""
        self._ensure_open("spublish")
        self._client.spublish(shard_channel, payload)

    @classmethod
    def _ensure_native_module(cls) -> None:
        """Ensure the native ``vertebra.db.adapters.redis._native`` extension is importable."""
        ensure_module("vertebra.db.adapters.redis._native", package="vertebra-core[redis]", extra="redis")

    def _decode_listener_item(self, item: tuple[str, str, bytes, str | None]) -> NotificationEvent:
        """Decode a Redis listener tuple frame into a ``NotificationEvent``."""
        kind, ch, payload, pattern = item
        return self._build_notification_event(kind, ch, payload, pattern)


class AsyncRedisNotificationSource(
    AsyncRESPNotificationSource[
        "AsyncRedisDriver",
        RedisNotifyConfig,
        "AsyncRedisClient",
        "AsyncRedisListener",
    ],
):
    """Publish Redis notifications and stream live AsyncRedisListener frames without blocking the event loop."""

    __slots__ = (
        "_loop",
        "_low_water",
        "_max_queue_size",
        "_message_event",
        "_message_queue",
        "_notifier_fd",
        "_pending_ops",
        "_reader_paused",
        "_reader_registered",
    )

    _config_cls: ClassVar[type[RedisNotifyConfig]] = RedisNotifyConfig
    _driver_label: ClassVar[str] = "AsyncRedisDriver"

    _client: "AsyncRedisClient"
    _driver: "AsyncRedisDriver | None"
    _listener: "AsyncRedisListener | None"

    def __init__(
        self,
        driver: "AsyncRedisDriver | None" = None,
        config: RedisNotifyConfig | None = None,
        *,
        client: "AsyncRedisClient | None" = None,
        change_feed: "ChangeFeed | None" = None,
        max_queue_size: int = 10_000,
    ) -> None:
        """Initialize an asynchronous Redis notification source.

        Args:
            driver: Optional AsyncRedisDriver instance.
            config: Optional RedisNotifyConfig instance.
            client: Optional pre-constructed AsyncRedisClient.
            change_feed: Optional ChangeFeed for notification hydration.
            max_queue_size: High-water buffer bound that pauses notifier fd reads until drained below half.

        Raises:
            MissingDependencyError: When vertebra-core[redis] is not installed.
            ImproperConfigurationError: When neither driver nor client is provided.
            ValueError: When max_queue_size is less than 1.
        """
        if max_queue_size < 1:
            msg = f"max_queue_size must be >= 1 (got {max_queue_size})"
            raise ValueError(msg)
        super().__init__(driver, config, client=client, change_feed=change_feed)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._notifier_fd: int = -1
        self._reader_registered: bool = False
        self._reader_paused: bool = False
        self._max_queue_size: int = max_queue_size
        self._low_water: int = max(1, max_queue_size // 2)
        self._pending_ops: dict[int, asyncio.Future[None]] = {}
        self._message_queue: collections.deque[tuple[str, str, bytes, str | None]] = collections.deque()
        self._message_event: asyncio.Event | None = None

    async def spublish(self, shard_channel: str, payload: bytes | str) -> None:
        """Publish a payload to the target cluster shard channel."""
        self._ensure_open("spublish")
        await self._client.spublish(shard_channel, payload)

    async def listen(self) -> "AsyncIterator[NotificationEvent]":
        """Yield incoming NotificationEvent frames asynchronously across subscribed channels."""
        self._ensure_open("listen")

        listener = self._client.listener()
        self._listener = listener
        reader_attached = self._attach_reader(listener)
        try:
            await self._subscribe_initial(listener)

            if reader_attached:
                poll_timeout_s = max(0.005, self._config.timeout_ms / 1000.0)
                while not self._is_stopped(listener):
                    self._drain_listener_queues()
                    while self._message_queue:
                        kind, ch, payload, pattern = self._message_queue.popleft()
                        if self._reader_paused and len(self._message_queue) < self._low_water:
                            self._resume_reader()
                        yield self._build_notification_event(kind, ch, payload, pattern)
                    if self._reader_paused and len(self._message_queue) < self._low_water:
                        self._resume_reader()
                    if self._is_stopped(listener):
                        break
                    if self._message_event is None:
                        msg = "Notification listener message event is not initialized"
                        raise RuntimeError(msg)
                    self._message_event.clear()
                    self._drain_listener_queues()
                    if self._message_queue or self._is_stopped(listener):
                        continue
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._message_event.wait(), timeout=poll_timeout_s)
            else:
                while not self._closed and not listener.closed:
                    item = await asyncio.to_thread(listener.next_message, self._config.timeout_ms)
                    if item is None:
                        continue
                    kind, ch, payload, pattern = item
                    yield self._build_notification_event(kind, ch, payload, pattern)
        finally:
            self._detach_reader()
            listener.close()
            if self._listener is listener:
                self._listener = None

    async def aclose(self) -> None:
        """Close this notification source asynchronously and release active listener handles."""
        if self._closed:
            return
        self._closed = True
        self._detach_reader()
        if self._listener is not None:
            self._listener.close()
            self._listener = None

    @classmethod
    def _ensure_native_module(cls) -> None:
        """Ensure the native ``vertebra.db.adapters.redis._native`` extension is importable."""
        ensure_module("vertebra.db.adapters.redis._native", package="vertebra-core[redis]", extra="redis")

    async def _dispatch_listener_op(
        self,
        listener: "AsyncRedisListener",
        op_name: SubOpName,
        items: list[str],
    ) -> None:
        """Submit a Redis pub/sub mutation through notifier_fd completions or thread fallback."""
        await self._run_listener_op(listener, f"submit_{op_name}", op_name, items)

    def _is_stopped(self, listener: "AsyncRedisListener") -> bool:
        """Return whether the notification source or underlying listener has closed."""
        return self._closed or listener.closed

    def _attach_reader(self, listener: "AsyncRedisListener") -> bool:
        """Register event-loop fd wakeup reader when listener exposes notifier_fd."""
        notifier_fn: Callable[[], object] | None = getattr(listener, "notifier_fd", None)
        drain_comp_fn: Callable[[], Any] | None = getattr(listener, "drain_completions", None)
        drain_msg_fn: Callable[[], Any] | None = getattr(listener, "drain_messages", None)
        if not (callable(notifier_fn) and callable(drain_comp_fn) and callable(drain_msg_fn)):
            return False
        fd = notifier_fn()
        if not isinstance(fd, int) or fd < 0:
            return False
        loop = asyncio.get_running_loop()
        try:
            loop.add_reader(fd, self._on_notifier_readable)
        except (NotImplementedError, OSError, RuntimeError, ValueError):
            return False
        self._loop = loop
        self._notifier_fd = fd
        self._reader_registered = True
        self._reader_paused = False
        self._message_event = asyncio.Event()
        self._drain_listener_queues()
        return True

    def _pause_reader(self) -> None:
        """Pause event-loop fd reads when buffered messages reach the high-water mark."""
        if self._reader_paused or not self._reader_registered or self._loop is None or self._notifier_fd < 0:
            return
        with contextlib.suppress(OSError, RuntimeError, ValueError):
            self._loop.remove_reader(self._notifier_fd)
        self._reader_paused = True

    def _resume_reader(self) -> None:
        """Re-arm event-loop fd reads once buffered messages drain below the low-water mark."""
        if not self._reader_paused or not self._reader_registered or self._loop is None or self._notifier_fd < 0:
            return
        try:
            self._loop.add_reader(self._notifier_fd, self._on_notifier_readable)
        except (NotImplementedError, OSError, RuntimeError, ValueError):
            return
        self._reader_paused = False

    def _detach_reader(self) -> None:
        """Remove registered notifier_fd reader and settle pending completion futures."""
        if self._reader_registered and not self._reader_paused and self._loop is not None and self._notifier_fd >= 0:
            with contextlib.suppress(OSError, RuntimeError, ValueError):
                self._loop.remove_reader(self._notifier_fd)
        self._reader_registered = False
        self._reader_paused = False
        self._notifier_fd = -1
        self._loop = None
        for fut in list(self._pending_ops.values()):
            if not fut.done():
                fut.set_exception(InterfaceError("AsyncRedisListener closed"))
        self._pending_ops.clear()
        if self._message_event is not None:
            self._message_event.set()

    def _on_notifier_readable(self) -> None:
        """Clear kernel eventfd/pipe wakeup bytes and drain completions and messages."""
        if self._notifier_fd >= 0:
            with contextlib.suppress(BlockingIOError, InterruptedError, OSError):
                os.read(self._notifier_fd, 64)
        self._drain_listener_queues()

    def _drain_listener_queues(self) -> None:
        """Drain non-blocking subscription completions and pub/sub messages from listener."""
        listener = self._listener
        if listener is None:
            return
        for op_id, ok, err_msg in listener.drain_completions():
            fut = self._pending_ops.pop(op_id, None)
            if fut is not None and not fut.done():
                if ok:
                    fut.set_result(None)
                else:
                    fut.set_exception(ProgrammingError(err_msg or "Redis pub/sub command failed"))
        if len(self._message_queue) < self._max_queue_size:
            messages = listener.drain_messages()
            if messages:
                self._message_queue.extend(messages)
                if len(self._message_queue) >= self._max_queue_size:
                    self._pause_reader()
                if self._message_event is not None:
                    self._message_event.set()
        else:
            self._pause_reader()
        if listener.closed and self._message_event is not None:
            self._message_event.set()

    async def _run_listener_op(
        self,
        listener: "AsyncRedisListener",
        submit_name: str,
        sync_name: str,
        items: list[str],
    ) -> None:
        """Submit a pub/sub control command via notifier_fd completions or thread fallback."""
        submit_fn: Callable[[list[str]], int] | None = getattr(listener, submit_name, None)
        if self._reader_registered and callable(submit_fn):
            loop = asyncio.get_running_loop()
            fut: asyncio.Future[None] = loop.create_future()
            op_id = int(submit_fn(items))
            self._pending_ops[op_id] = fut
            self._drain_listener_queues()
            try:
                await fut
            except asyncio.CancelledError:
                self._pending_ops.pop(op_id, None)
                cancel_fn: Callable[[int], Any] | None = getattr(listener, "cancel_operation", None)
                if callable(cancel_fn):
                    cancel_fn(op_id)
                raise
            return
        sync_fn: Callable[[list[str]], Any] = getattr(listener, sync_name)
        await asyncio.to_thread(sync_fn, items)
