"""Unit tests for Vertebra SQLSpec ChangeFeed event backends and pumps."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import AsyncIterator, Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest
from sqlspec.extensions.events import AsyncEventBackendProtocol, SyncEventBackendProtocol

from tests.unit.db._doubles import settle
from tests.unit.extensions.sqlspec._doubles import (
    enter_context,
)
from vertebra.db.cdc import CDCConfig, ChangeFeed
from vertebra.db.driver.capabilities import (
    NotificationEvent,
)
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncEventsBackend,
    OracleSyncConfig,
    OracleSyncEventsBackend,
)
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresAsyncConfig,
    PostgresAsyncEventsBackend,
)
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteAsyncConfig, SQLiteEventQueueStore, SQLiteSyncConfig
from vertebra.extensions.sqlspec.events import ChangeFeedAsyncEventsBackend, ChangeFeedSyncEventsBackend
from vertebra.storage import SyncObjectStore
from vertebra.typing import (
    ImproperConfigurationError,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path


class _LoopbackSyncNotify:
    """In-memory SyncNotificationSource double for ChangeFeed event backend testing."""

    def __init__(self, initial_frames: list[tuple[str, bytes]] | None = None) -> None:

        self.published: list[tuple[str, bytes]] = []
        self.subscribed: list[str] = []
        self._frames = [NotificationEvent(channel=ch, payload=data) for ch, data in (initial_frames or [])]

    def publish(self, channel: str, payload: bytes | str) -> None:

        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.published.append((channel, raw))
        self._frames.append(NotificationEvent(channel=channel, payload=raw))

    def subscribe(self, channels: Sequence[str]) -> None:
        self.subscribed.extend(channels)

    def unsubscribe(self, channels: Sequence[str]) -> None:
        for ch in channels:
            if ch in self.subscribed:
                self.subscribed.remove(ch)

    def listen(self) -> Any:
        while self._frames:
            yield self._frames.pop(0)


class _LoopbackAsyncNotify:
    """In-memory AsyncNotificationSource double for ChangeFeed event backend testing."""

    def __init__(self, initial_frames: list[tuple[str, bytes]] | None = None) -> None:

        self.published: list[tuple[str, bytes]] = []
        self.subscribed: list[str] = []
        self._frames = [NotificationEvent(channel=ch, payload=data) for ch, data in (initial_frames or [])]

    async def publish(self, channel: str, payload: bytes | str) -> None:

        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.published.append((channel, raw))
        self._frames.append(NotificationEvent(channel=channel, payload=raw))

    async def subscribe(self, channels: Sequence[str]) -> None:
        self.subscribed.extend(channels)

    async def unsubscribe(self, channels: Sequence[str]) -> None:
        for ch in channels:
            if ch in self.subscribed:
                self.subscribed.remove(ch)

    async def listen(self) -> Any:
        while self._frames:
            yield self._frames.pop(0)


@pytest.mark.parametrize(
    ("backend_cls", "protocol_cls", "expected_sync", "expected_async"),
    [
        (ChangeFeedSyncEventsBackend, SyncEventBackendProtocol, True, False),
        (ChangeFeedAsyncEventsBackend, AsyncEventBackendProtocol, False, True),
    ],
)
def test_changefeed_event_backends_protocol(
    backend_cls: type[Any],
    protocol_cls: type[Any],
    expected_sync: bool,
    expected_async: bool,
) -> None:
    """ChangeFeed event backends satisfy SQLSpec 0.72.0 event protocols."""
    backend = backend_cls()
    assert isinstance(backend, protocol_cls)
    assert backend.backend_name == "changefeed"
    assert backend.supports_sync is expected_sync
    assert backend.supports_async is expected_async


@pytest.mark.parametrize(
    ("backend_cls", "ceiling"),
    [
        (ChangeFeedSyncEventsBackend, 0),
        (ChangeFeedSyncEventsBackend, -16),
        (ChangeFeedAsyncEventsBackend, 0),
        (ChangeFeedAsyncEventsBackend, -16),
    ],
)
def test_changefeed_event_backend_rejects_invalid_notify_ceiling(backend_cls: type[Any], ceiling: int) -> None:
    """Non-positive notify_ceiling_bytes fails fast with ValueError."""
    with pytest.raises(ValueError, match="notify_ceiling_bytes must be positive"):
        backend_cls(notify_ceiling_bytes=ceiling)


def test_changefeed_event_backend_rejects_mismatched_queue_store_mode(tmp_path: Path) -> None:
    """Passing an async store to sync backend or sync store to async backend fails fast."""
    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
    from vertebra.extensions.sqlspec.adapters.sqlite.events import SQLiteEventQueueStore

    sync_store = SQLiteEventQueueStore(SQLiteSyncConfig(connection_config={"database": str(tmp_path / "sync.db")}))
    async_store = SQLiteEventQueueStore(SQLiteAsyncConfig(connection_config={"database": str(tmp_path / "async.db")}))

    with pytest.raises(ImproperConfigurationError, match="ChangeFeedSyncEventsBackend requires a synchronous"):
        ChangeFeedSyncEventsBackend(queue_store=async_store)
    with pytest.raises(ImproperConfigurationError, match="ChangeFeedAsyncEventsBackend requires an asynchronous"):
        ChangeFeedAsyncEventsBackend(queue_store=sync_store)


@pytest.mark.anyio
async def test_changefeed_spilled_wakeup_without_queue_store_raises() -> None:
    """Receiving a spilled wakeup envelope without a configured queue store raises ImproperConfigurationError."""

    wakeup_frame = b'{"event_id": "spilled-1", "channel": "orders", "wakeup": true, "spilled_to_queue": true}'
    sync_backend = ChangeFeedSyncEventsBackend(
        notify_source=cast("Any", _LoopbackSyncNotify([("orders", wakeup_frame)])),
    )
    try:
        with pytest.raises(ImproperConfigurationError, match="BaseEventQueueStore"):
            sync_backend.dequeue("orders", 0.0)
    finally:
        sync_backend.shutdown()

    async_backend = ChangeFeedAsyncEventsBackend(
        notify_source=cast("Any", _LoopbackAsyncNotify([("orders", wakeup_frame)])),
    )
    try:
        with pytest.raises(ImproperConfigurationError, match="BaseEventQueueStore"):
            await async_backend.dequeue("orders", 0.0)
    finally:
        await async_backend.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_changefeed_schema_reconciliation_and_publish_many_order(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Sync and async backends reconcile queue schema via BaseEventQueueStore hooks and preserve batch order."""
    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
    from vertebra.extensions.sqlspec.adapters.sqlite.events import SQLiteEventQueueStore

    class _SpySQLiteEventQueueStore(SQLiteEventQueueStore):
        def __init__(self, config: Any) -> None:
            super().__init__(config)
            self.reconcile_calls: list[str] = []

        def prepare_schema_sync(self, driver: Any) -> None:
            self.reconcile_calls.append("prepare_schema_sync")
            super().prepare_schema_sync(driver)

        async def prepare_schema_async(self, driver: Any) -> None:
            self.reconcile_calls.append("prepare_schema_async")
            await super().prepare_schema_async(driver)

        def get_schema_targets(self) -> Any:
            self.reconcile_calls.append("get_schema_targets")
            return super().get_schema_targets()

        def reconcile_companion_objects_sync(self, driver: Any) -> None:
            self.reconcile_calls.append("reconcile_companion_objects_sync")
            super().reconcile_companion_objects_sync(driver)

        async def reconcile_companion_objects_async(self, driver: Any) -> None:
            self.reconcile_calls.append("reconcile_companion_objects_async")
            await super().reconcile_companion_objects_async(driver)

        def reconcile_native_backend_sync(
            self,
            driver: Any,
            backend_name: str,
            targets: tuple[str, ...],
            *,
            create_schema: bool,
        ) -> None:
            self.reconcile_calls.append(f"reconcile_native_backend_sync:{backend_name}:{create_schema}")
            super().reconcile_native_backend_sync(driver, backend_name, targets, create_schema=create_schema)

        async def reconcile_native_backend_async(
            self,
            driver: Any,
            backend_name: str,
            targets: tuple[str, ...],
            *,
            create_schema: bool,
        ) -> None:
            self.reconcile_calls.append(f"reconcile_native_backend_async:{backend_name}:{create_schema}")
            await super().reconcile_native_backend_async(driver, backend_name, targets, create_schema=create_schema)

    config_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SQLiteSyncConfig,
        "async": SQLiteAsyncConfig,
    }
    notify_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": _LoopbackSyncNotify,
        "async": _LoopbackAsyncNotify,
    }
    backend_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": ChangeFeedSyncEventsBackend,
        "async": ChangeFeedAsyncEventsBackend,
    }
    table_name = f"vtb_cdc_{mode}_queue"
    db_path = tmp_path / f"{mode}_batch.db"
    cfg = config_cls[mode](
        connection_config={"database": str(db_path)},
        extension_config={"events": {"queue_table": table_name}},
    )
    queue_store = _SpySQLiteEventQueueStore(cfg)
    notify = notify_cls[mode]()
    backend = backend_cls[mode](
        queue_store=queue_store,
        notify_source=cast("Any", notify),
        checkpoint_key=f"{mode}-batch",
    )
    try:
        blob_char = "x" if mode == "sync" else "y"
        events: list[tuple[str, dict[str, Any], dict[str, Any] | None]] = [
            ("ch_a", {"seq": 0}, {"kind": "inline"}),
            ("ch_b", {"blob": blob_char * 9200}, {"kind": "spilled"}),
            ("ch_a", {"seq": 2}, {"kind": "inline"}),
        ]
        ids = await settle(mode, backend.publish_many(events))
        assert len(ids) == 3
        assert len(set(ids)) == 3
        assert queue_store.reconcile_calls == [
            f"prepare_schema_{mode}",
            "get_schema_targets",
            f"reconcile_companion_objects_{mode}",
            f"reconcile_native_backend_{mode}:changefeed:True",
        ]
        assert [ch for ch, _ in notify.published] == ["ch_a", "ch_b", "ch_a"]
        assert len(notify.published[0][1]) <= 7999
        assert b"spilled_to_queue" in notify.published[1][1]
        assert len(notify.published[2][1]) <= 7999

        async with enter_context(mode, cfg.provide_session()) as drv:
            indexes = await settle(mode, drv.data_dictionary.get_indexes(drv, table=table_name))
        assert any(row.get("index_name") == f"idx_{table_name}_channel_status" for row in indexes)

        msg0 = await settle(mode, backend.dequeue("ch_a", 0.0))
        msg2 = await settle(mode, backend.dequeue("ch_a", 0.0))
        msg1 = await settle(mode, backend.dequeue("ch_b", 0.0))
        assert msg0 is not None and msg0.event_id == ids[0] and msg0.payload == {"seq": 0}
        assert msg2 is not None and msg2.event_id == ids[2] and msg2.payload == {"seq": 2}
        assert msg1 is not None and msg1.event_id == ids[1] and msg1.payload == {"blob": blob_char * 9200}
        assert msg1.metadata == {"kind": "spilled"}
        await settle(mode, backend.ack(msg0.event_id))
        await settle(mode, backend.ack(msg1.event_id))
        await settle(mode, backend.ack(msg2.event_id))
        assert await settle(mode, backend.load_checkpoint("ch_a")) == ids[2]
        assert await settle(mode, backend.load_checkpoint("ch_b")) == ids[1]
    finally:
        await settle(mode, backend.shutdown())


@pytest.mark.anyio
async def test_changefeed_table_queue_publish_many_preserves_order(tmp_path: Path) -> None:
    """Table-queue-only publish_many batches through native TableEventQueue in input order."""
    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
    from vertebra.extensions.sqlspec.adapters.sqlite.events import SQLiteEventQueueStore

    sync_cfg = SQLiteSyncConfig(connection_config={"database": str(tmp_path / "tbl_sync.db")})
    sync_backend = ChangeFeedSyncEventsBackend(queue_store=SQLiteEventQueueStore(sync_cfg))
    try:
        sync_ids = sync_backend.publish_many([("jobs", {"i": 1}, None), ("jobs", {"i": 2}, None)])
        assert len(sync_ids) == 2
        m1 = sync_backend.dequeue("jobs", 0.0)
        m2 = sync_backend.dequeue("jobs", 0.0)
        assert m1 is not None and m1.event_id == sync_ids[0] and m1.payload == {"i": 1}
        assert m2 is not None and m2.event_id == sync_ids[1] and m2.payload == {"i": 2}
    finally:
        sync_backend.shutdown()

    async_cfg = SQLiteAsyncConfig(connection_config={"database": str(tmp_path / "tbl_async.db")})
    async_backend = ChangeFeedAsyncEventsBackend(queue_store=SQLiteEventQueueStore(async_cfg))
    try:
        async_ids = await async_backend.publish_many([("jobs", {"i": 10}, None), ("jobs", {"i": 20}, None)])
        assert len(async_ids) == 2
        am1 = await async_backend.dequeue("jobs", 0.0)
        am2 = await async_backend.dequeue("jobs", 0.0)
        assert am1 is not None and am1.event_id == async_ids[0] and am1.payload == {"i": 10}
        assert am2 is not None and am2.event_id == async_ids[1] and am2.payload == {"i": 20}
    finally:
        await async_backend.shutdown()


@pytest.mark.anyio
async def test_sqlspec_events_async_pump_survives_timeout_sync_poll_interval_and_oracle_skip_locked() -> None:
    """Async event backends keep source.listen() alive across poll timeouts, honor sync poll_interval, and use SKIP LOCKED in Oracle."""

    class _FakeNotifyFrame:
        def __init__(self, channel: str, payload: str) -> None:
            self.channel = channel
            self.payload = payload

    class _PumpedAsyncNotifySource:
        def __init__(self) -> None:
            self.queue: asyncio.Queue[_FakeNotifyFrame] = asyncio.Queue()
            self.listen_calls = 0
            self.closed_by_cancel = False
            self.subscribed: list[str] = []

        async def subscribe(self, channels: list[str]) -> None:
            self.subscribed.extend(channels)

        async def unsubscribe(self, _channels: list[str]) -> None:
            return None

        async def publish(self, channel: str, payload: str | bytes) -> None:
            text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
            await self.queue.put(_FakeNotifyFrame(channel, text))

        async def close(self) -> None:
            return None

        async def listen(self) -> AsyncIterator[_FakeNotifyFrame]:
            self.listen_calls += 1
            try:
                while True:
                    item = await self.queue.get()
                    yield item
            except asyncio.CancelledError:
                self.closed_by_cancel = True
                raise

    pg_source = _PumpedAsyncNotifySource()
    pg_cfg = PostgresAsyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
    pg_events = PostgresAsyncEventsBackend(pg_cfg, source=cast("Any", pg_source))
    try:
        assert await pg_events.dequeue("orders", poll_interval=0.01) is None
        assert await pg_events.dequeue("orders", poll_interval=0.01) is None
        assert pg_source.listen_calls == 1
        assert pg_source.closed_by_cancel is False

        ev_id = await pg_events.publish("orders", {"order_id": 101})
        msg = await pg_events.dequeue("orders", poll_interval=0.2)
        assert msg is not None
        assert msg.event_id == ev_id
        assert msg.payload == {"order_id": 101}
    finally:
        await pg_events.shutdown()

    ora_source = _PumpedAsyncNotifySource()
    ora_cfg = OracleAsyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    ora_events = OracleAsyncEventsBackend(ora_cfg, source=cast("Any", ora_source))
    try:
        assert await ora_events.dequeue("alerts", poll_interval=0.01) is None
        assert ora_source.listen_calls == 1
        assert ora_source.closed_by_cancel is False
        ora_ev_id = await ora_events.publish("alerts", {"severity": "high"})
        ora_msg = await ora_events.dequeue("alerts", poll_interval=0.2)
        assert ora_msg is not None
        assert ora_msg.event_id == ora_ev_id
        assert ora_msg.payload == {"severity": "high"}
    finally:
        await ora_events.shutdown()

    cf_source = _PumpedAsyncNotifySource()
    cf_async = ChangeFeedAsyncEventsBackend(
        ChangeFeed(CDCConfig(channel="cdc_async")),
        notify_source=cast("Any", cf_source),
    )
    try:
        assert await cf_async.dequeue("stream_a", poll_interval=0.01) is None
        assert cf_source.listen_calls == 1
        assert cf_source.closed_by_cancel is False
        await cf_async.publish("stream_b", {"target": "b"})
        await cf_async.publish("stream_a", {"target": "a"})
        msg_a = await cf_async.dequeue("stream_a", poll_interval=0.2)
        msg_b = await cf_async.dequeue("stream_b", poll_interval=0.2)
        assert msg_a is not None and msg_a.payload == {"target": "a"}
        assert msg_b is not None and msg_b.payload == {"target": "b"}
    finally:
        await cf_async.shutdown()

    cf_sync = ChangeFeedSyncEventsBackend(ChangeFeed(CDCConfig(channel="cdc_sync")))
    try:
        t0 = time.monotonic()
        assert cf_sync.dequeue("jobs", poll_interval=0.03) is None
        assert (time.monotonic() - t0) >= 0.02

        waiting = threading.Event()
        orig_wait = cf_sync._cond.wait

        def _signaling_wait(timeout: float | None = None) -> bool:
            waiting.set()
            return orig_wait(timeout=timeout)

        cast("Any", cf_sync._cond).wait = _signaling_wait

        def _delayed_pub() -> None:
            assert waiting.wait(timeout=5.0)
            cf_sync.publish("jobs", {"job_id": 7})

        pub_thread = threading.Thread(target=_delayed_pub)
        pub_thread.start()
        try:
            woken = cf_sync.dequeue("jobs", poll_interval=0.5)
        finally:
            cast("Any", cf_sync._cond).wait = orig_wait
        pub_thread.join()
        assert woken is not None and woken.payload == {"job_id": 7}
    finally:
        cf_sync.shutdown()

    executed_oracle_sql: list[str] = []

    class _OracleTableFallbackSyncCfg:
        extension_config: dict[str, Any] = {}

        def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
            class _Ctx:
                def __enter__(self) -> Any:
                    class _Drv:
                        def select_one_or_none(self, query: str, _params: Any = None) -> Any:
                            executed_oracle_sql.append(query)
                            return {
                                "event_id": "ev-ora-1",
                                "channel": "billing",
                                "payload_json": '{"ok": true}',
                                "metadata_json": None,
                                "attempts": 0,
                                "available_at": datetime.now(UTC),
                                "created_at": datetime.now(UTC),
                            }

                        def execute(self, query: str, _params: Any = None) -> int:
                            executed_oracle_sql.append(query)
                            return 1

                        def commit(self) -> None:
                            return None

                        def rollback(self) -> None:
                            return None

                    return _Drv()

                def __exit__(self, *_exc: Any) -> None:
                    return None

            return _Ctx()

    ora_table_sync = OracleSyncEventsBackend(cast("OracleSyncConfig", _OracleTableFallbackSyncCfg()))
    claimed = ora_table_sync.dequeue("billing", poll_interval=0.01)
    assert claimed is not None and claimed.event_id == "ev-ora-1"
    assert any("FOR UPDATE SKIP LOCKED" in q for q in executed_oracle_sql)
    assert any("AND status = 'pending'" in q for q in executed_oracle_sql)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_changefeed_event_backend_lifecycle(mode: Literal["sync", "async"]) -> None:
    """SQLSpec sync and async ChangeFeed backends hydrate stored spills, redeliver nacks, and clear queued work on shutdown."""
    backend_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": ChangeFeedSyncEventsBackend,
        "async": ChangeFeedAsyncEventsBackend,
    }
    store = SyncObjectStore("memory://")
    backend = backend_cls[mode](config=CDCConfig(spill_threshold_bytes=16), store=store)
    assert await settle(mode, backend.dequeue("orders", 0)) is None
    first_id = await settle(mode, backend.publish("orders", {"blob": "x" * 100}))
    assert store.get("cdc/spill/1.json")
    second_ids = await settle(mode, backend.publish_many([("orders", {"id": 2}, None), ("other", {"id": 3}, None)]))
    assert second_ids == ["2", "3"]
    first = await settle(mode, backend.dequeue("orders", 0))
    assert first is not None
    assert (first.event_id, first.channel, first.payload) == (first_id, "orders", {"blob": "x" * 100})
    await settle(mode, backend.nack(first_id))
    redelivered = await settle(mode, backend.dequeue("orders", 0))
    assert redelivered is not None
    assert (redelivered.event_id, redelivered.payload) == (first_id, first.payload)
    await settle(mode, backend.ack(first_id))
    await settle(mode, backend.nack(first_id))
    second = await settle(mode, backend.dequeue("orders", 0))
    assert second is not None
    assert (second.event_id, second.payload) == ("2", {"id": 2})
    assert await settle(mode, backend.dequeue("orders", 0)) is None
    await settle(mode, backend.shutdown())
    await settle(mode, backend.nack("2"))
    assert await settle(mode, backend.dequeue("orders", 0)) is None
    assert await settle(mode, backend.dequeue("other", 0)) is None


class _InMemorySyncNotifySource:
    """In-memory SyncNotificationSource recording emitted notify frame sizes."""

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes]] = []
        self.subscribed: list[str] = []
        self._frames: list[NotificationEvent] = []

    def publish(self, channel: str, payload: bytes | str) -> None:
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.published.append((channel, raw))
        self._frames.append(NotificationEvent(channel=channel, payload=raw))

    def subscribe(self, channels: Sequence[str]) -> None:
        self.subscribed.extend(channels)

    def unsubscribe(self, channels: Sequence[str]) -> None:
        for ch in channels:
            if ch in self.subscribed:
                self.subscribed.remove(ch)

    def listen(self) -> Iterator[NotificationEvent]:
        while self._frames:
            yield self._frames.pop(0)


class _InMemoryAsyncNotifySource:
    """In-memory AsyncNotificationSource recording emitted notify frame sizes."""

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes]] = []
        self.subscribed: list[str] = []
        self._frames: list[NotificationEvent] = []

    async def publish(self, channel: str, payload: bytes | str) -> None:
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.published.append((channel, raw))
        self._frames.append(NotificationEvent(channel=channel, payload=raw))

    async def subscribe(self, channels: Sequence[str]) -> None:
        self.subscribed.extend(channels)

    async def unsubscribe(self, channels: Sequence[str]) -> None:
        for ch in channels:
            if ch in self.subscribed:
                self.subscribed.remove(ch)

    async def listen(self) -> AsyncIterator[NotificationEvent]:
        while self._frames:
            yield self._frames.pop(0)


def test_changefeed_sync_checkpoint_restart_and_notify_spill(tmp_path: Path) -> None:
    """Sync ChangeFeed backend persists checkpoints across restarts and spills >8000B notify frames."""
    db_path = tmp_path / "sync_changefeed.db"
    cfg = SQLiteSyncConfig(connection_config={"database": str(db_path)})
    queue_store = SQLiteEventQueueStore(cfg)
    notify = _InMemorySyncNotifySource()

    backend = ChangeFeedSyncEventsBackend(
        queue_store=queue_store,
        notify_source=notify,
        checkpoint_key="worker-orders",
    )
    small_id = backend.publish("orders", {"id": 1}, {"source": "cdc"})
    assert len(notify.published[0][1]) <= 7999
    large_blob = "v" * 9200
    large_id = backend.publish("orders", {"blob": large_blob}, {"oversized": True})
    assert len(notify.published[1][1]) < 300

    first_msg = backend.dequeue("orders", 0.0)
    assert first_msg is not None
    assert first_msg.event_id == small_id
    assert first_msg.payload == {"id": 1}
    backend.ack(first_msg.event_id)

    second_msg = backend.dequeue("orders", 0.0)
    assert second_msg is not None
    assert second_msg.event_id == large_id
    assert second_msg.payload == {"blob": large_blob}
    assert second_msg.metadata == {"oversized": True}
    backend.ack(second_msg.event_id)
    backend.save_checkpoint("orders", "lsn:0/ABCDEF")
    backend.shutdown()

    restarted_cfg = SQLiteSyncConfig(connection_config={"database": str(db_path)})
    restarted_backend = ChangeFeedSyncEventsBackend(
        queue_store=SQLiteEventQueueStore(restarted_cfg),
        notify_source=_InMemorySyncNotifySource(),
        checkpoint_key="worker-orders",
    )
    assert restarted_backend.load_checkpoint("orders") == "lsn:0/ABCDEF"


@pytest.mark.anyio
async def test_changefeed_async_checkpoint_restart_and_notify_spill(tmp_path: Path) -> None:
    """Async ChangeFeed backend persists checkpoints across restarts and spills >8000B notify frames."""
    db_path = tmp_path / "async_changefeed.db"
    cfg = SQLiteAsyncConfig(connection_config={"database": str(db_path)})
    queue_store = SQLiteEventQueueStore(cfg)
    notify = _InMemoryAsyncNotifySource()

    backend = ChangeFeedAsyncEventsBackend(
        queue_store=queue_store,
        notify_source=notify,
        checkpoint_key="worker-orders-async",
    )
    small_id = await backend.publish("orders", {"id": 1}, {"source": "cdc"})
    assert len(notify.published[0][1]) <= 7999
    large_blob = "a" * 9200
    large_id = await backend.publish("orders", {"blob": large_blob}, {"oversized": True})
    assert len(notify.published[1][1]) < 300

    first_msg = await backend.dequeue("orders", 0.0)
    assert first_msg is not None
    assert first_msg.event_id == small_id
    assert first_msg.payload == {"id": 1}
    await backend.ack(first_msg.event_id)

    second_msg = await backend.dequeue("orders", 0.0)
    assert second_msg is not None
    assert second_msg.event_id == large_id
    assert second_msg.payload == {"blob": large_blob}
    assert second_msg.metadata == {"oversized": True}
    await backend.ack(second_msg.event_id)
    assert await backend.load_checkpoint("orders") == large_id
    await backend.shutdown()

    restarted_cfg = SQLiteAsyncConfig(connection_config={"database": str(db_path)})
    restarted_backend = ChangeFeedAsyncEventsBackend(
        queue_store=SQLiteEventQueueStore(restarted_cfg),
        notify_source=_InMemoryAsyncNotifySource(),
        checkpoint_key="worker-orders-async",
    )
    assert await restarted_backend.load_checkpoint("orders") == large_id
