"""Unit tests for engine-neutral ChannelBus fan-out, replay, notification, and change-source pumps."""

import asyncio
import base64
import contextlib
import threading
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import pytest

import vertebra.framework.realtime.channels as channels_mod
from tests._support.sql import ConformingAsyncChangeSource, ConformingNotificationSource
from tests.async_helpers import wait_all_tasks_blocked
from vertebra.db import (
    CDCConfig,
    ChangeEvent,
    ChangeFeed,
)
from vertebra.db.adapters.postgres.notify import AsyncPostgresNotificationSource
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    SpannerConfig,
)
from vertebra.db.adapters.spanner.change_stream import AsyncSpannerChangeStreamSource
from vertebra.db.driver.capabilities import (
    NotificationEvent,
)
from vertebra.di import Provider
from vertebra.framework.app import Vertebra
from vertebra.framework.realtime.channels import ChannelBus, ChannelsBackend, ChannelsPlugin
from vertebra.server.channels import ChannelBus as ServerChannelBus
from vertebra.utils.serializers import (
    decode_json,
    encode_json_bytes,
)


def test_channel_bus_clean_break_imports() -> None:
    """Framework and server expose one channel bus."""
    assert ServerChannelBus is ChannelBus


async def test_channel_bus_fanout_history_and_lifecycle() -> None:
    """Subscriptions fan out bytes, bound replay, detach topics, and stop on shutdown."""
    bus = ChannelBus(history=2)
    assert bus.backend is bus
    await bus.subscribe(iter(["orders"]))
    await bus.on_startup()
    streams = [bus.stream_events(), bus.stream_events()]
    pending = [asyncio.create_task(anext(stream)) for stream in streams]
    await asyncio.sleep(0)
    await bus.publish("first", ["orders"])
    assert await asyncio.gather(*pending) == [("orders", b"first")] * 2
    await bus.unsubscribe(iter(["orders"]))
    await bus.publish(b"ignored", ["orders"])
    await bus.subscribe(["orders", "other"])
    pending = [asyncio.create_task(anext(stream)) for stream in streams]
    await asyncio.sleep(0)
    await bus.publish(b"last", ["orders"])
    assert await asyncio.gather(*pending) == [("orders", b"last")] * 2
    assert await bus.get_history("orders") == [b"ignored", b"last"]
    assert await bus.get_history("orders", limit=1) == [b"last"]
    assert await bus.get_history("missing") == []
    assert bus.channels == ("orders", "other")
    pending = [asyncio.create_task(anext(stream)) for stream in streams]
    await asyncio.sleep(0)
    await bus.on_shutdown()
    results = await asyncio.gather(*pending, return_exceptions=True)
    assert all(isinstance(result, StopAsyncIteration) for result in results)
    await bus.on_startup()
    await bus.subscribe(["orders"])
    stream = bus.stream_events()
    next_event = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)
    await bus.publish(b"restart", ["orders"])
    assert await next_event == ("orders", b"restart")
    await stream.aclose()
    await bus.on_shutdown()


async def test_channel_bus_notification_without_feed_keeps_local_fanout() -> None:
    """Absent feeds do not suppress local publications and protocols receive subscriptions."""
    source = ConformingNotificationSource()
    bus = ChannelBus(notification_source=source, history=4)
    await bus.on_startup()
    await bus.subscribe(iter(["orders"]))
    assert bus.notification_source is source
    stream = bus.stream_events()
    next_event = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)
    await bus.publish(b"local", ["orders"])
    assert await asyncio.wait_for(next_event, 1) == ("orders", b"local")
    assert await bus.get_history("orders") == [b"local"]
    assert [event.payload async for event in source.listen()] == [b"local"]
    await bus.unsubscribe(iter(["orders"]))
    await source.publish("orders", b"unsubscribed")
    assert [event.payload async for event in source.listen()] == [b"local"]
    await stream.aclose()
    await bus.on_shutdown()


async def test_channel_bus_shared_feed_publish_and_notification_hydration() -> None:
    """Shared PostgreSQL feeds deliver local bytes once and hydrate remote spill envelopes."""

    class Driver:
        def __init__(self) -> None:
            self.parameters: Any = None

        async def _publish_notification(self, channel: str, payload: str) -> None:
            self.parameters = (channel, payload)

    driver = Driver()
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16))
    source = AsyncPostgresNotificationSource(cast("Any", driver), change_feed=feed)
    bus = ChannelBus(notification_source=source, change_feed=feed, history=4)
    payload = b"\x00\xff" * 5000
    await bus.on_startup()
    await bus.subscribe(["orders"])
    await bus.publish(payload, ["orders"])
    assert await bus.get_history("orders") == [payload]
    assert bus.change_feed is feed
    remote = ConformingNotificationSource()
    await remote.subscribe(["orders"])
    await remote.publish("orders", driver.parameters[1])
    await bus.pump_notifications(remote)
    assert await bus.get_history("orders") == [payload, payload]
    remote = ConformingNotificationSource()
    await remote.subscribe(["orders"])
    await remote.publish("orders", b"b64:" + base64.b64encode(b"\xffbinary"))
    await bus.pump_notifications(remote)
    assert await bus.get_history("orders", 1) == [b"\xffbinary"]
    await bus.on_shutdown()


async def test_channel_bus_change_feed_and_async_source() -> None:
    """Feed listeners and async source pumps preserve serialized CDC and PUBLISH bytes."""
    feed = ChangeFeed(CDCConfig(channel="orders"))
    source = ConformingAsyncChangeSource()
    bus = ChannelBus(change_source=source, change_feed=feed, history=5)
    assert bus.change_source is source
    await bus.on_startup()
    await bus.pump_change_source(channel="override")
    assert decode_json((await bus.get_history("override"))[0])["operation"] == "UPDATE"
    await bus.publish(b"feed-local", ["orders"])
    assert await bus.get_history("orders") == [b"feed-local"]
    feed.publish_event("PUBLISH", {"channel": "orders", "data_b64": base64.b64encode(b"feed").decode()})
    assert await bus.get_history("orders") == [b"feed-local", b"feed"]
    await bus.on_shutdown()


class _SpannerChangeStreamCursor:
    """Async cursor double that records one change-stream read on its owning client double."""

    description: tuple[tuple[Any, ...], ...] | None
    rowcount: int
    lastrowid: Any | None
    arraysize: int

    def __init__(
        self,
        calls: list[tuple[str, str | None]],
        param_encoder: Callable[[Any], str | None] | None,
    ) -> None:
        self._calls = calls
        self._param_encoder = param_encoder
        self.description = None
        self.rowcount = -1
        self.lastrowid = None
        self.arraysize = 1
        self._rows: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, params: Any = ()) -> "_SpannerChangeStreamCursor":
        """Record the change-stream query and buffer one synthetic change-record row."""
        encoded = self._param_encoder(params) if self._param_encoder is not None else None
        self._calls.append((sql, encoded))
        self.description = (("data_change_record", None, None, None, None, None, None),)
        self._rows = [
            (
                [
                    {
                        "table_name": "orders",
                        "mod_type": "INSERT",
                        "mods": [{"keys": {"id": 1}}],
                    }
                ],
            )
        ]
        self.rowcount = 1
        return self

    async def executemany(self, sql: str, seq_of_params: Any) -> "_SpannerChangeStreamCursor":
        """Clear buffered rows and record the parameter batch size."""
        _ = sql
        self._rows = []
        self.description = None
        self.rowcount = len(seq_of_params)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or `None` when exhausted."""
        if not self._rows:
            return None
        return self._rows.pop(0)

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Pop and return up to `size` buffered rows."""
        limit = self.arraysize if size is None else size
        batch = self._rows[:limit]
        del self._rows[:limit]
        return batch

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and clear all remaining buffered rows."""
        rows = list(self._rows)
        self._rows.clear()
        return rows

    async def close(self) -> None:
        """Release any remaining buffered rows."""
        self._rows.clear()


@pytest.mark.parametrize("channel", [None, "orders", "override"])
@pytest.mark.parametrize("shared_feed", [False, True], ids=["independent-feed", "shared-feed"])
async def test_channel_bus_spanner_source_delivers_once_per_output_channel(
    channel: str | None, shared_feed: bool
) -> None:
    """Real Spanner CDC preserves feed observation and routes each output once."""

    class Client:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str | None]] = []

        def close(self) -> None:
            pass

        def cursor(
            self,
            *,
            staleness_mode: str = "strong",
            staleness_value: int = 0,
            request_tag: str | None = None,
            transaction_tag: str | None = None,
            param_encoder: Callable[[Any], str | None] | None = None,
            lazy_begin: bool = False,
        ) -> _SpannerChangeStreamCursor:
            """Create an async change-stream cursor bound to this client double."""
            _ = (staleness_mode, staleness_value, request_tag, transaction_tag, lazy_begin)
            return _SpannerChangeStreamCursor(self.calls, param_encoder)

    client = Client()
    driver = AsyncSpannerDriver(SpannerConfig(), client=cast("Any", client))
    feed = ChangeFeed(CDCConfig(channel="orders"))
    source = AsyncSpannerChangeStreamSource(
        driver, "orders_stream", change_feed=feed, start_timestamp="2026-11-02T00:00:00Z"
    )
    bus = ChannelBus(change_source=source, change_feed=feed if shared_feed else None, history=5)
    try:
        await bus.pump_change_source(channel=channel)
        assert len(client.calls) == 1
        assert "READ_orders_stream" in client.calls[0][0]
        raw_params = client.calls[0][1]
        assert raw_params is not None
        assert decode_json(raw_params)["start_ts"] == "2026-11-02T00:00:00Z"
        event = feed.replay_since(0)[0]
        output = encode_json_bytes(event)
        expected_original = shared_feed or channel in (None, "orders")
        assert await bus.get_history("orders") == ([output] if expected_original else [])
        assert await bus.get_history("override") == ([output] if channel == "override" else [])
    finally:
        await driver.close()


async def test_channel_bus_change_source_without_feeds_keeps_local_delivery() -> None:
    """A source without a feed still forwards events when the bus also has no feed."""
    bus = ChannelBus(change_source=ConformingAsyncChangeSource(), history=5)
    await bus.pump_change_source()
    history = await bus.get_history("orders")
    assert len(history) == 1
    assert decode_json(history[0])["operation"] == "UPDATE"


async def test_channel_bus_pumps_decode_binary_and_preserve_raw_payloads() -> None:
    """Notification and CDC pumps decode wrappers without treating plain JSON as a feed."""
    source = ConformingNotificationSource()
    bus = ChannelBus(notification_source=source, history=8)
    await bus.subscribe(["orders"])
    await source.publish("orders", b"b64:" + base64.b64encode(b"\x00\xff"))
    await source.publish("orders", b"raw")
    await bus.pump_notifications()
    assert await bus.get_history("orders") == [b"\x00\xff", b"raw"]
    feed_bus = ChannelBus(change_feed=ChangeFeed(), history=8)
    remote = ConformingNotificationSource()
    await remote.subscribe(["orders"])
    await remote.publish("orders", b'{"id":1}')
    await remote.publish("orders", b"{raw")
    await feed_bus.pump_notifications(remote)
    assert await feed_bus.get_history("orders") == [b'{"id":1}', b"{raw"]

    class PublishSource:
        async def stream(self) -> AsyncIterator[ChangeEvent]:
            yield ChangeEvent(
                event_id=1,
                channel="cdc",
                operation="PUBLISH",
                payload={"channel": "orders", "data_b64": base64.b64encode(b"\xffcdc").decode()},
            )

    await bus.pump_change_source(PublishSource())
    assert await bus.get_history("orders", 1) == [b"\xffcdc"]


async def test_channel_bus_pumps_propagate_failure_and_cancellation() -> None:
    """Explicit pumps expose transport failures and release cancelled source generators."""

    class FailingSource(ConformingNotificationSource):
        async def listen(self) -> AsyncIterator[NotificationEvent]:
            empty_events: tuple[NotificationEvent, ...] = ()
            for event in empty_events:
                yield event
            raise RuntimeError("notification reader failed")

    class BlockingSource:
        def __init__(self) -> None:
            self.started = asyncio.Event()
            self.closed = asyncio.Event()

        async def stream(self) -> AsyncIterator[ChangeEvent]:
            try:
                self.started.set()
                await asyncio.Event().wait()
                yield ChangeEvent(event_id=1, channel="orders", operation="INSERT", payload={})
            finally:
                self.closed.set()

    bus = ChannelBus()
    with pytest.raises(RuntimeError, match="notification reader failed"):
        await bus.pump_notifications(FailingSource())
    source = BlockingSource()
    pending = asyncio.create_task(bus.pump_change_source(source))
    await asyncio.wait_for(source.started.wait(), 1)
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert source.closed.is_set()
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=1, max_memory_spills=1))
    wire, _ = feed.publish_event("PUBLISH", {"channel": "orders", "data_b64": "YQ=="})
    feed.publish_event("PUBLISH", {"channel": "orders", "data_b64": "Yg=="})
    remote = ConformingNotificationSource()
    await remote.subscribe(["orders"])
    await remote.publish("orders", wire)
    with pytest.raises(KeyError, match="Evicted or unknown"):
        await ChannelBus(change_feed=feed).pump_notifications(remote)
    await bus.pump_notifications()
    await bus.pump_change_source()


@pytest.mark.parametrize(
    ("state_key", "dependency_key"),
    [
        ("channels", "channels"),
        ("event_bus", "event_bus"),
    ],
)
async def test_channels_plugin_setup_and_shutdown(state_key: str, dependency_key: str) -> None:
    """Verify ChannelsPlugin wires ChannelsBackend into state, DI, plugin registry, and shutdown hooks."""
    plugin = ChannelsPlugin(
        backend="memory",
        history=10,
        state_key=state_key,
        dependency_key=dependency_key,
    )
    app = Vertebra(plugins=[plugin])

    assert plugin in app.plugins.init
    assert app.plugins.get(ChannelsPlugin) is plugin
    assert isinstance(app.state[state_key], ChannelsBackend)
    assert app.state[state_key] is plugin.backend
    assert dependency_key in app.dependencies
    assert app.dependencies[dependency_key].scope == "app"
    assert app.dependency_context is not None
    assert await app.dependency_context.solve(dependency_key) is plugin.backend

    await plugin.backend.on_startup()
    await plugin.backend.publish(b"hello", ["orders"])
    assert await plugin.backend.get_history("orders") == [b"hello"]

    await app.shutdown()
    assert plugin.backend._running is False


async def test_channels_plugin_preserves_existing_dependency() -> None:
    """Verify ChannelsPlugin preserves an existing user-defined channels dependency via setdefault."""
    custom_bus = ChannelBus(history=2)
    plugin = ChannelsPlugin(backend="memory", history=5)
    app = Vertebra(
        dependencies={"channels": Provider.value(custom_bus, key="channels", scope="app")},
        plugins=[plugin],
    )

    assert app.dependency_context is not None
    assert await app.dependency_context.solve("channels") is custom_bus
    assert app.state["channels"] is plugin.backend
    await app.shutdown()


async def test_channels_plugin_registers_typed_backend_and_bus() -> None:
    """ChannelsPlugin exposes its backend and bus by type."""
    app = Vertebra(plugins=[ChannelsPlugin(backend="memory", history=4)])
    assert app.dependency_context is not None
    assert isinstance(app.dependency_context.solve_sync(ChannelsBackend), ChannelsBackend)
    assert isinstance(app.dependency_context.solve_sync(ChannelBus), ChannelBus)
    await app.shutdown()


def test_create_channels_backend_postgres_and_oracle_wiring(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_channels_backend passes dsn=url to PostgreSQLConfig and OracleConfig with canonical driver names."""
    recorded: list[tuple[str, Any, Any]] = []

    class _FakePgConfig:
        def __init__(self, *, dsn: str = "", **kwargs: Any) -> None:
            self.dsn = dsn
            self.kwargs = kwargs

    class _FakeOraConfig:
        def __init__(self, *, dsn: str = "", **kwargs: Any) -> None:
            self.dsn = dsn
            self.kwargs = kwargs

    class _FakePgMod:
        PostgreSQLConfig = _FakePgConfig
        AsyncPostgreSQLDriver = staticmethod(lambda cfg: ("pg_async_drv", cfg))
        SyncPostgreSQLDriver = staticmethod(lambda cfg: ("pg_sync_drv", cfg))
        AsyncPostgresNotificationSource = staticmethod(lambda drv: ("pg_async_src", drv))
        SyncPostgresNotificationSource = staticmethod(lambda drv: ("pg_sync_src", drv))

    class _FakeOraMod:
        OracleConfig = _FakeOraConfig
        AsyncOracleDriver = staticmethod(lambda cfg: ("ora_async_drv", cfg))
        SyncOracleDriver = staticmethod(lambda cfg: ("ora_sync_drv", cfg))
        AsyncOracleNotificationSource = staticmethod(lambda drv: ("ora_async_src", drv))
        SyncOracleNotificationSource = staticmethod(lambda drv: ("ora_sync_src", drv))

    def _fake_import_optional(name: str) -> Any:
        if name == "vertebra.db.adapters.postgres":
            return _FakePgMod
        if name == "vertebra.db.adapters.oracle":
            return _FakeOraMod
        return None

    monkeypatch.setattr(channels_mod, "import_optional", _fake_import_optional)

    pg_bus = channels_mod.create_channels_backend("postgresql", url="postgresql://localhost:5432/vtb")
    pg_async_src: Any = pg_bus.notification_source
    pg_sync_src: Any = pg_bus.sync_notification_source
    recorded.append(("pg", pg_async_src, pg_sync_src))
    assert pg_async_src[0] == "pg_async_src"
    assert pg_async_src[1][0] == "pg_async_drv"
    assert pg_async_src[1][1].dsn == "postgresql://localhost:5432/vtb"
    assert pg_sync_src[1][0] == "pg_sync_drv"

    ora_bus = channels_mod.create_channels_backend("oracle", url="oracle://localhost:1521/FREEPDB1")
    ora_async_src: Any = ora_bus.notification_source
    ora_sync_src: Any = ora_bus.sync_notification_source
    recorded.append(("ora", ora_async_src, ora_sync_src))
    assert ora_async_src[0] == "ora_async_src"
    assert ora_async_src[1][0] == "ora_async_drv"
    assert ora_async_src[1][1].dsn == "oracle://localhost:1521/FREEPDB1"
    assert ora_sync_src[1][0] == "ora_sync_drv"
    assert len(recorded) == 2


async def test_channel_bus_on_shutdown_evicts_full_subscriber_queue_without_crashing() -> None:
    """Shutdown evicts a stale item from a full maxsize=1 queue and terminates the subscriber cleanly."""
    bus = ChannelBus(maxsize=1)
    await bus.on_startup()
    await bus.subscribe(["orders"])
    stream = bus.stream_events()
    first_task = asyncio.create_task(anext(stream))
    await wait_all_tasks_blocked()
    await bus.publish(b"first", ["orders"])
    assert await first_task == ("orders", b"first")

    await bus.publish(b"stale-buffered", ["orders"])
    await bus.on_shutdown()

    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(anext(stream), timeout=1.0)


async def test_channel_bus_publish_sync_from_worker_thread_delivers_to_async_subscriber() -> None:
    """publish_sync invoked from a non-loop thread marshals delivery safely onto the subscriber's loop."""
    bus = ChannelBus(maxsize=4)
    await bus.on_startup()
    await bus.subscribe(["orders"])
    stream = bus.stream_events()
    consumer = asyncio.create_task(anext(stream))
    await wait_all_tasks_blocked()

    def _publisher() -> None:
        bus.publish_sync(b"from-thread", ["orders"])

    worker = threading.Thread(target=_publisher)
    worker.start()
    worker.join(timeout=2.0)
    assert not worker.is_alive()

    received = await asyncio.wait_for(consumer, timeout=2.0)
    assert received == ("orders", b"from-thread")
    await stream.aclose()
    await bus.on_shutdown()


async def test_channel_bus_cross_thread_close_subscriber_and_publish_are_safe() -> None:
    """Closing a subscriber queue from another thread unregisters it and terminates the stream cleanly."""
    bus = ChannelBus(maxsize=8)
    await bus.on_startup()
    stream: Any = None
    consumer: asyncio.Task[Any] | None = None
    try:
        await bus.subscribe(["orders"])
        stream = bus.stream_events()
        consumer = asyncio.create_task(anext(stream))
        await asyncio.wait_for(wait_all_tasks_blocked(), timeout=5.0)

        assert len(bus._queues) == 1
        queue = next(iter(bus._queues))
        barrier = threading.Barrier(2, timeout=5.0)

        def _closer() -> None:
            barrier.wait(timeout=5.0)
            bus.close_subscriber(queue)

        def _publisher() -> None:
            barrier.wait(timeout=5.0)
            for idx in range(20):
                bus.publish_sync(f"msg-{idx}".encode(), ["orders"])

        with ThreadPoolExecutor(max_workers=2) as pool:
            fut_close = pool.submit(_closer)
            fut_pub = pool.submit(_publisher)
            fut_close.result(timeout=5.0)
            fut_pub.result(timeout=5.0)
        assert queue not in bus._queues

        with contextlib.suppress(StopAsyncIteration):
            item = await asyncio.wait_for(consumer, timeout=5.0)
            while item is not None:
                item = await asyncio.wait_for(anext(stream), timeout=5.0)
    finally:
        if consumer is not None and not consumer.done():
            consumer.cancel()
            with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
                await asyncio.wait_for(consumer, timeout=5.0)
        try:
            if stream is not None:
                await asyncio.wait_for(stream.aclose(), timeout=5.0)
        finally:
            await asyncio.wait_for(bus.on_shutdown(), timeout=5.0)


async def test_channels_plugin_starts_and_stops_notification_and_change_pumps() -> None:
    """ChannelsPlugin registers startup and shutdown hooks that run and cancel configured pump tasks."""
    notif_queue: asyncio.Queue[NotificationEvent] = asyncio.Queue()
    change_queue: asyncio.Queue[ChangeEvent] = asyncio.Queue()

    class _LiveNotificationSource:
        async def subscribe(self, channel: str) -> None:
            _ = channel

        async def unsubscribe(self, channel: str) -> None:
            _ = channel

        async def publish(self, channel: str, payload: bytes) -> None:
            await notif_queue.put(NotificationEvent(channel=channel, payload=payload))

        async def listen(self) -> AsyncIterator[NotificationEvent]:
            while True:
                yield await notif_queue.get()

    class _LiveChangeSource:
        async def stream(self) -> AsyncIterator[ChangeEvent]:
            while True:
                yield await change_queue.get()

    notif_source = _LiveNotificationSource()
    change_source = _LiveChangeSource()
    bus = ChannelBus(
        notification_source=cast("Any", notif_source),
        change_source=cast("Any", change_source),
        history=4,
    )
    plugin = ChannelsPlugin(bus, channels=["orders"])
    app = Vertebra(plugins=[plugin])

    await app.startup()
    try:
        assert len(bus._pump_tasks) == 2
        stream = bus.stream_events()
        next_item = asyncio.create_task(anext(stream))
        await asyncio.sleep(0)
        await notif_source.publish("orders", b"from-notif")
        assert await asyncio.wait_for(next_item, timeout=2.0) == ("orders", b"from-notif")
        await stream.aclose()
    finally:
        await app.shutdown()
    assert bus._pump_tasks == []


async def test_channel_bus_native_pubsub_offload_forwards_published_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ChannelBus(native_pubsub=True) forwards local publications to native pubsub_publish."""
    import vertebra.server.channels as server_channels_mod

    forwarded: list[tuple[str, bytes]] = []
    monkeypatch.setattr(
        server_channels_mod,
        "_NATIVE_PUBSUB_PUBLISH",
        lambda topic, data, _key=None: forwarded.append((topic, bytes(data))),
    )

    bus = ChannelBus(native_pubsub=True, pubsub_topic_prefix="live:")
    await bus.on_startup()
    await bus.subscribe(["orders"])
    await bus.publish(b"payload", ["orders"])
    await bus.on_shutdown()

    assert forwarded == [("live:orders", b"payload")]
