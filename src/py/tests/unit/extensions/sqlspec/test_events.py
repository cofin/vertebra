"""Unit tests for Vertebra SQLSpec ChangeFeed event backends and pumps."""

import asyncio
import threading
import time
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast
from unittest.mock import Mock

import pytest
from sqlspec.data_dictionary import VersionInfo
from sqlspec.exceptions import EventChannelError, MigrationError
from sqlspec.extensions.events import (
    MAX_NOTIFY_BYTES,
    AsyncEventBackendProtocol,
    SyncEventBackendProtocol,
    decode_notify_payload,
    encode_notify_payload,
)

from tests._support import enter_context, settle
from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.oracle.notify import AsyncOracleNotificationSource
from vertebra.db.adapters.postgres.notify import AsyncPostgresNotificationSource
from vertebra.db.cdc import CDCConfig, ChangeFeed
from vertebra.db.driver import AsyncDatabaseDriver
from vertebra.db.driver.capabilities import NotificationEvent
from vertebra.extensions.sqlspec import events as events_module
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncEventsBackend,
    OracleSyncConfig,
    OracleSyncEventsBackend,
)
from vertebra.extensions.sqlspec.adapters.oracle import events as oracle_events
from vertebra.extensions.sqlspec.adapters.oracle.core import OracleVersionCache
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresAsyncConfig,
    PostgresAsyncEventsBackend,
)
from vertebra.extensions.sqlspec.adapters.postgres import events as pg_events_mod
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteAsyncConfig, SQLiteEventQueueStore, SQLiteSyncConfig
from vertebra.extensions.sqlspec.events import ChangeFeedAsyncEventsBackend, ChangeFeedSyncEventsBackend
from vertebra.server.channels import ChannelBus
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json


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

    def listen(self) -> Iterator[NotificationEvent]:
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

    async def listen(self) -> AsyncIterator[NotificationEvent]:
        while self._frames:
            yield self._frames.pop(0)


def _notify_backend(
    mode: Literal["sync", "async"],
    queue_store: SQLiteEventQueueStore | None = None,
    *,
    ceiling: int = MAX_NOTIFY_BYTES,
) -> tuple[ChangeFeedSyncEventsBackend | ChangeFeedAsyncEventsBackend, _LoopbackSyncNotify | _LoopbackAsyncNotify]:
    if mode == "sync":
        sync_source = _LoopbackSyncNotify()
        return ChangeFeedSyncEventsBackend(
            notify_source=sync_source,
            queue_store=queue_store,
            notify_ceiling_bytes=ceiling,
            checkpoint_key="worker-orders",
        ), sync_source
    async_source = _LoopbackAsyncNotify()
    return ChangeFeedAsyncEventsBackend(
        notify_source=async_source,
        queue_store=queue_store,
        notify_ceiling_bytes=ceiling,
        checkpoint_key="worker-orders",
    ), async_source


@pytest.fixture
def notify_codecs(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock]:
    """Count real codec calls and reject any separate re-encoding to measure the envelope."""
    encoder = Mock(wraps=encode_notify_payload)
    decoder = Mock(wraps=decode_json)
    monkeypatch.setattr(events_module, "encode_notify_payload", encoder)
    monkeypatch.setattr(events_module, "decode_json", decoder)
    for name in ("measure_notify_payload", "fits_notify_payload"):
        monkeypatch.setattr(events_module, name, Mock(side_effect=AssertionError(name)), raising=False)
    return encoder, decoder


def test_changefeed_event_backends_protocol(mode: Literal["sync", "async"]) -> None:
    """ChangeFeed event backends satisfy SQLSpec event protocols."""
    backend_cls = ChangeFeedSyncEventsBackend if mode == "sync" else ChangeFeedAsyncEventsBackend
    protocol_cls = SyncEventBackendProtocol if mode == "sync" else AsyncEventBackendProtocol
    backend = backend_cls()
    assert isinstance(backend, protocol_cls)
    assert backend.backend_name == "changefeed"
    assert backend.supports_sync is (mode == "sync")
    assert backend.supports_async is (mode == "async")


@pytest.mark.parametrize("ceiling", [0, -16])
def test_changefeed_event_backend_rejects_invalid_notify_ceiling(
    mode: Literal["sync", "async"],
    ceiling: int,
) -> None:
    """Non-positive notify_ceiling_bytes fails fast with ValueError."""
    backend_cls = ChangeFeedSyncEventsBackend if mode == "sync" else ChangeFeedAsyncEventsBackend
    with pytest.raises(ValueError, match="notify_ceiling_bytes must be positive"):
        backend_cls(notify_ceiling_bytes=ceiling)


def test_changefeed_event_backend_rejects_mismatched_queue_store_mode(tmp_path: Path) -> None:
    """Passing an async store to sync backend or sync store to async backend fails fast."""
    sync_store = SQLiteEventQueueStore(SQLiteSyncConfig(connection_config={"database": str(tmp_path / "sync.db")}))
    async_store = SQLiteEventQueueStore(SQLiteAsyncConfig(connection_config={"database": str(tmp_path / "async.db")}))

    with pytest.raises(ImproperConfigurationError, match="ChangeFeedSyncEventsBackend requires a synchronous"):
        ChangeFeedSyncEventsBackend(queue_store=async_store)
    with pytest.raises(ImproperConfigurationError, match="ChangeFeedAsyncEventsBackend requires an asynchronous"):
        ChangeFeedAsyncEventsBackend(queue_store=sync_store)


async def test_changefeed_spilled_wakeup_without_queue_store_raises(mode: Literal["sync", "async"]) -> None:
    """Receiving a spilled wakeup envelope without a configured queue store raises ImproperConfigurationError."""
    wakeup_frame = b'{"event_id": "spilled-1", "channel": "orders", "wakeup": true, "spilled_to_queue": true}'
    backend: ChangeFeedSyncEventsBackend | ChangeFeedAsyncEventsBackend
    if mode == "sync":
        backend = ChangeFeedSyncEventsBackend(notify_source=_LoopbackSyncNotify([("orders", wakeup_frame)]))
    else:
        backend = ChangeFeedAsyncEventsBackend(notify_source=_LoopbackAsyncNotify([("orders", wakeup_frame)]))
    try:
        with pytest.raises(ImproperConfigurationError, match="BaseEventQueueStore"):
            await settle(mode, backend.dequeue("orders", 0.0))
    finally:
        await settle(mode, backend.shutdown())


async def test_changefeed_schema_reconciliation_and_publish_many_order(
    mode: Literal["sync", "async"],
    tmp_path: Path,
    notify_codecs: tuple[Mock, Mock],
) -> None:
    """Sync and async backends reconcile queue schema via BaseEventQueueStore hooks and preserve batch order."""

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

    config_cls = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    table_name = f"vtb_cdc_{mode}_queue"
    db_path = tmp_path / f"{mode}_batch.db"
    cfg = config_cls(
        connection_config={"database": str(db_path)},
        extension_config={"events": {"queue_table": table_name}},
    )
    queue_store = _SpySQLiteEventQueueStore(cfg)
    backend, notify = _notify_backend(mode, queue_store)
    try:
        blob_char = "x" if mode == "sync" else "y"
        events: list[tuple[str, dict[str, Any], dict[str, Any] | None]] = [
            ("ch_a", {"seq": 0}, {"kind": "inline"}),
            ("ch_b", {"blob": blob_char * 9200}, {"kind": "spilled"}),
            ("ch_a", {"seq": 2}, {"kind": "inline"}),
        ]
        ids = await settle(mode, backend.publish_many(events))
        encoder, decoder = notify_codecs
        assert encoder.call_count == 3
        assert len(ids) == 3
        assert len(set(ids)) == 3
        assert queue_store.reconcile_calls == [
            f"prepare_schema_{mode}",
            "get_schema_targets",
            f"reconcile_companion_objects_{mode}",
            f"reconcile_native_backend_{mode}:changefeed:True",
        ]
        assert [ch for ch, _ in notify.published] == ["ch_a", "ch_b", "ch_a"]
        assert len(notify.published[0][1]) <= MAX_NOTIFY_BYTES
        assert b"spilled_to_queue" in notify.published[1][1]
        assert len(notify.published[2][1]) <= MAX_NOTIFY_BYTES

        async with enter_context(mode, cfg.provide_session()) as drv:
            indexes = await settle(mode, cast("Any", drv).data_dictionary.get_indexes(drv, table=table_name))
        assert any(row.get("index_name") == f"idx_{table_name}_channel_status" for row in indexes)

        msg0 = await settle(mode, backend.dequeue("ch_a", 0.0))
        msg2 = await settle(mode, backend.dequeue("ch_a", 0.0))
        msg1 = await settle(mode, backend.dequeue("ch_b", 0.0))
        assert decoder.call_count == 3
        assert msg0 is not None and msg0.event_id == ids[0] and msg0.payload == {"seq": 0}
        assert msg0 == decode_notify_payload("ch_a", notify.published[0][1].decode())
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


async def test_changefeed_table_queue_publish_many_preserves_order(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Table-queue-only publish_many batches through native TableEventQueue in input order."""
    config_cls = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    backend_cls = ChangeFeedSyncEventsBackend if mode == "sync" else ChangeFeedAsyncEventsBackend
    cfg = config_cls(connection_config={"database": str(tmp_path / f"tbl_{mode}.db")})
    backend = backend_cls(queue_store=SQLiteEventQueueStore(cfg))
    values = (1, 2) if mode == "sync" else (10, 20)
    try:
        ids = await settle(
            mode, backend.publish_many([("jobs", {"i": values[0]}, None), ("jobs", {"i": values[1]}, None)])
        )
        assert len(ids) == 2
        m1 = await settle(mode, backend.dequeue("jobs", 0.0))
        m2 = await settle(mode, backend.dequeue("jobs", 0.0))
        assert m1 is not None and m1.event_id == ids[0] and m1.payload == {"i": values[0]}
        assert m2 is not None and m2.event_id == ids[1] and m2.payload == {"i": values[1]}
    finally:
        await settle(mode, backend.shutdown())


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


@pytest.mark.parametrize(
    ("ceiling", "blob"), [(MAX_NOTIFY_BYTES, "x" * 9200), (512, "雪" * 200)], ids=["transport", "local"]
)
async def test_changefeed_checkpoint_restart_and_notify_spill(
    mode: Literal["sync", "async"],
    ceiling: int,
    blob: str,
    tmp_path: Path,
    notify_codecs: tuple[Mock, Mock],
) -> None:
    """Measure the UTF-8 envelope once and recover spilled messages and checkpoints from SQLite."""
    config = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    database = str(tmp_path / "changefeed.db")
    store = SQLiteEventQueueStore(config(connection_config={"database": database}))
    backend, notify = _notify_backend(mode, store, ceiling=ceiling)
    encoder, decoder = notify_codecs
    try:
        small_id = await settle(mode, backend.publish("orders", {"id": 1}, {"source": "cdc"}))
        assert encoder.call_count == 1
        large_id = await settle(mode, backend.publish("orders", {"blob": blob}, {"oversized": True}))
        assert encoder.call_count == 2
        inline, wakeup = (frame for _, frame in notify.published)
        assert len(inline) <= ceiling and len(wakeup) <= ceiling
        expected = decode_notify_payload("orders", inline.decode())
        assert (expected.event_id, expected.payload, expected.metadata) == (small_id, {"id": 1}, {"source": "cdc"})
        assert decode_json(wakeup) == {
            "channel": "orders",
            "event_id": large_id,
            "spilled_to_queue": True,
            "wakeup": True,
        }
        first = await settle(mode, backend.dequeue("orders", 1.0))
        assert first == expected
        decoder.assert_called_once_with(inline)
        await settle(mode, backend.ack(small_id))
        second = await settle(mode, backend.dequeue("orders", 1.0))
        assert decoder.call_count == 2
        decoder.assert_called_with(wakeup)
        assert second is not None and second.event_id == large_id
        assert second.payload == {"blob": blob} and second.metadata == {"oversized": True}
        await settle(mode, backend.ack(large_id))
        assert await settle(mode, backend.load_checkpoint("orders")) == large_id
        await settle(mode, backend.save_checkpoint("orders", "lsn:0/ABCDEF"))
    finally:
        await settle(mode, backend.shutdown())

    restarted, _ = _notify_backend(mode, SQLiteEventQueueStore(config(connection_config={"database": database})))
    try:
        assert await settle(mode, restarted.load_checkpoint("orders")) == "lsn:0/ABCDEF"
    finally:
        await settle(mode, restarted.shutdown())


@pytest.mark.parametrize(("ceiling", "size"), [(MAX_NOTIFY_BYTES, 9200), (300, 250)])
async def test_notify_spill_requires_queue(mode: Literal["sync", "async"], ceiling: int, size: int) -> None:
    """A failed spill leaves no notification or partial batch behind."""
    backend, notify = _notify_backend(mode, ceiling=ceiling)
    try:
        with pytest.raises(ImproperConfigurationError, match="BaseEventQueueStore"):
            await settle(mode, backend.publish("orders", {"blob": "x" * size}))
        with pytest.raises(ImproperConfigurationError, match="BaseEventQueueStore"):
            await settle(mode, backend.publish_many([("orders", {}, None), ("orders", {"blob": "x" * size}, None)]))
        assert notify.published == []
    finally:
        await settle(mode, backend.shutdown())


def test_notify_ceiling_includes_exact_utf8_size() -> None:
    payload = {"city": "München"}
    size = len(encode_notify_payload("id", payload, None).encode())
    assert events_module._try_encode_notify_payload("id", payload, None, size) is not None
    assert events_module._try_encode_notify_payload("id", payload, None, size - 1) is None


@pytest.mark.parametrize("raw", [b'{"event_id":null}', b'{"event_id":""}', b'{"event_id":1}', b"bad JSON"])
def test_malformed_notify_raises_event_channel_error(raw: bytes) -> None:
    with pytest.raises(EventChannelError, match="Malformed event notification payload"):
        events_module._parse_notify_envelope("orders", raw)


def test_notify_envelope_matches_sqlspec_scalar_coercions() -> None:
    raw = b'{"event_id":"x","payload":42,"metadata":[1],"published_at":"2026-01-02T03:04:05"}'
    assert events_module._parse_notify_envelope("orders", memoryview(raw)) == (
        None,
        decode_notify_payload("orders", raw.decode()),
    )
    spilled, message = events_module._parse_notify_envelope("orders", bytearray(b"[1]"))
    assert spilled is None
    assert message is not None and message.event_id and message.payload == {"value": [1]}
    assert message.metadata is None


async def test_postgres_event_queue_store_ddl_and_reconcile(mode: Literal["sync", "async"]) -> None:
    """Exercise PostgresEventQueueStore DDL, storage params, schema targets, and companion reconcile."""
    is_async = mode == "async"
    driver = _FakeEventDriver(is_async=is_async, indexes=[])
    cfg = _FakeEventConfig(
        driver,
        is_async=is_async,
        extension_config={
            "events": {
                "queue_table": "app_schema.events_queue",
                "fillfactor": 75,
                "autovacuum_vacuum_scale_factor": 0.04,
            }
        },
    )
    store = pg_events_mod.PostgresEventQueueStore(cast("Any", cfg))

    create_stmts = store.create_statements()
    assert len(create_stmts) == 2
    assert "CREATE TABLE IF NOT EXISTS" in create_stmts[0]
    assert "fillfactor" in create_stmts[0]
    assert "WHERE status = 'pending'" in create_stmts[1]
    assert len(store.drop_statements()) == 2
    assert len(store.downgrade_drops()) == 2
    assert len(store.get_schema_targets()) == 1
    assert store._column_types() == ("JSONB", "JSONB", "TIMESTAMPTZ")
    assert store._string_type(32) == "VARCHAR(32)"
    assert store._index_existence_target() == ("app_schema", "events_queue")
    assert store._wrap_create_statement("CREATE INDEX x", "index") == "CREATE INDEX x"

    reconcile_fn = store.reconcile_companion_objects_async if is_async else store.reconcile_companion_objects_sync
    await settle(mode, reconcile_fn(driver))
    assert len(driver.scripts) == 1

    driver_existing = _FakeEventDriver(
        is_async=is_async,
        indexes=[{"table_name": "events_queue", "index_name": store._index_name(), "schema_name": "app_schema"}],
    )
    await settle(mode, reconcile_fn(driver_existing))
    assert driver_existing.scripts == []


async def test_postgres_events_backend_inline_spill_ack_nack_and_errors(mode: Literal["sync", "async"]) -> None:
    """Exercise Postgres sync/async events backends across inline notify, spill hydration, ack/nack, and errors."""
    is_async = mode == "async"
    now = datetime.now(UTC)
    inline_ev = SimpleNamespace(
        channel="orders",
        payload=encode_notify_payload("ev-inline", {"ok": True}, {"src": "unit"}),
        sender_id="1",
    )
    spill_ev = SimpleNamespace(
        channel="orders",
        payload=pg_events_mod._encode_spill_wakeup("ev-spill"),
        sender_id="1",
    )
    driver = _FakeEventDriver(
        is_async=is_async,
        one_row={
            "event_id": "ev-spill",
            "channel": "orders",
            "payload_json": '{"big": true}',
            "metadata_json": '{"trace": 1}',
            "attempts": 0,
            "available_at": now,
            "created_at": now,
        },
    )
    cfg = _FakeEventConfig(driver, is_async=is_async)
    source: Any = (
        _FakeAsyncNotificationSource([inline_ev, spill_ev])
        if is_async
        else _FakeSyncNotificationSource([inline_ev, spill_ev])
    )
    backend: Any = (
        pg_events_mod.PostgresAsyncEventsBackend(cast("Any", cfg), source=source)
        if is_async
        else pg_events_mod.PostgresSyncEventsBackend(cast("Any", cfg), source=source)
    )

    ids = await settle(mode, backend.publish_many([("orders", {"k": 1}, None)]))
    assert len(ids) == 1
    assert len(source.published) == 1

    oversized_id = await settle(mode, backend.publish("orders", {"blob": "x" * (MAX_NOTIFY_BYTES + 256)}, {"m": 1}))
    assert oversized_id
    assert any("INSERT INTO" in sql for sql, _ in driver.executed)

    msg_inline = await settle(mode, backend.dequeue("orders", 0.05))
    assert msg_inline is not None
    assert msg_inline.event_id == "ev-inline"

    await settle(mode, backend.nack("unknown-id"))
    await settle(mode, backend.nack("ev-inline"))
    redelivered = await settle(mode, backend.dequeue("orders", 0.05))
    assert redelivered is not None
    assert redelivered.attempts == 2
    await settle(mode, backend.ack("ev-inline"))

    msg_spill = await settle(mode, backend.dequeue("orders", 0.05))
    assert msg_spill is not None
    assert msg_spill.event_id == "ev-spill"
    assert msg_spill.payload == {"big": True}
    await settle(mode, backend.ack("ev-spill"))
    assert any("SET status = 'acked'" in sql for sql, _ in driver.executed)

    driver.execute_error = RuntimeError('relation "sqlspec_event_queue" does not exist')
    await settle(mode, backend.ack("ev-missing-table"))

    driver.execute_error = RuntimeError("connection lost")
    with pytest.raises(RuntimeError, match="connection lost"):
        await settle(mode, backend.ack("ev-err"))

    await settle(mode, backend.shutdown())
    assert await settle(mode, backend.dequeue("orders", 0.0)) is None
    with pytest.raises(RuntimeError, match="shut down"):
        await settle(mode, backend.publish("orders", {"a": 1}, None))

    err_source: Any = (
        _FakeAsyncNotificationSource(listen_error=RuntimeError("pg listen failed"))
        if is_async
        else _FakeSyncNotificationSource(listen_error=RuntimeError("pg listen failed"))
    )
    err_backend: Any = (
        pg_events_mod.PostgresAsyncEventsBackend(
            cast("Any", _FakeEventConfig(_FakeEventDriver(is_async=is_async), is_async=is_async)), source=err_source
        )
        if is_async
        else pg_events_mod.PostgresSyncEventsBackend(
            cast("Any", _FakeEventConfig(_FakeEventDriver(is_async=is_async), is_async=is_async)), source=err_source
        )
    )
    with pytest.raises(RuntimeError, match="pg listen failed"):
        await settle(mode, err_backend.dequeue("orders", 0.05))
    await settle(mode, err_backend.shutdown())


def test_postgres_event_helpers_edge_cases() -> None:
    """Exercise Postgres spill marker, row conversion, and notify payload decode helpers."""
    assert pg_events_mod._decode_spill_marker({"__vtb_spilled__": True, "event_id": "abc"}) == "abc"
    assert (
        pg_events_mod._decode_spill_marker(bytearray(pg_events_mod._encode_spill_wakeup("xyz").encode("utf-8")))
        == "xyz"
    )
    assert pg_events_mod._decode_spill_marker("not-json") is None
    assert pg_events_mod._decode_spill_marker(123) is None

    now = datetime.now(UTC)
    row_msg = pg_events_mod._row_to_event_message(("id1", "", "42", None, 2, now, now), "fallback_ch")
    assert row_msg.channel == "fallback_ch"
    assert row_msg.payload == {"value": 42}
    assert row_msg.attempts == 3

    dict_msg = pg_events_mod._decode_pg_notify_event("ch", {"event_id": "e1", "payload": [1, 2], "metadata": "bad"})
    assert dict_msg.payload == {"value": [1, 2]}
    assert dict_msg.metadata is None


async def test_oracle_event_queue_store_and_native_reconcile(mode: Literal["sync", "async"]) -> None:
    """Exercise OracleEventQueueStore DDL, version cache, target validation, and AQ/TxEventQ reconcile."""
    is_async = mode == "async"
    ver23 = SimpleNamespace(major=23)
    cache = _MemoryVersionCache()
    driver = _FakeEventDriver(is_async=is_async, version=ver23, indexes=[])
    cfg = _FakeEventConfig(
        driver,
        is_async=is_async,
        extension_config={"events": {"queue_table": "app.ora_events", "backend": "aq"}},
        version_cache=cache,
    )
    store = oracle_events.OracleEventQueueStore(cast("Any", cfg))

    prep_fn = store.prepare_schema_async if is_async else store.prepare_schema_sync
    await settle(mode, prep_fn(driver))
    assert cache.resolved is True
    assert store._column_types()[0] == "JSON"
    assert store._string_type(64) == "VARCHAR2(64)"
    assert store._index_existence_target() == ("app", "ora_events")
    assert len(store.create_statements()) == 2
    assert len(store.drop_statements()) == 2
    assert len(store.downgrade_drops()) == 2
    assert len(store.get_schema_targets()) == 1

    reconcile_comp = store.reconcile_companion_objects_async if is_async else store.reconcile_companion_objects_sync
    await settle(mode, reconcile_comp(driver))
    assert len(driver.scripts) == 1

    assert store.native_backend_targets("table_queue") == ()
    assert store.native_backend_targets("aq") == ("SQLSPEC_EVENTS_QUEUE",)

    old_cfg = _FakeEventConfig(
        driver, is_async=is_async, version_cache=_MemoryVersionCache(SimpleNamespace(major=19), resolved=True)
    )
    with pytest.raises(MigrationError, match="Oracle 21c or newer"):
        oracle_events.OracleEventQueueStore._oracle_native_backend_targets(old_cfg, {}, "aq")

    expanded = oracle_events.OracleEventQueueStore._oracle_native_backend_targets(
        cfg, {"aq_queue": "EV_{channel}", "aq_channels": ["orders", "orders", "billing"]}, "txeventq"
    )
    assert expanded == ("EV_ORDERS", "EV_BILLING")

    reconcile_native = store.reconcile_native_backend_async if is_async else store.reconcile_native_backend_sync
    await settle(mode, reconcile_native(driver, "aq", (), create_schema=True))

    running_drv = _FakeEventDriver(
        is_async=is_async, select_rows=[{"name": "Q1", "enqueue_enabled": "YES", "dequeue_enabled": "YES"}]
    )
    await settle(mode, reconcile_native(running_drv, "aq", ("Q1",), create_schema=False))

    stopped_drv = _FakeEventDriver(is_async=is_async, select_rows=[("Q1", "NO", "NO")])
    with pytest.raises(MigrationError, match="is stopped"):
        await settle(mode, reconcile_native(stopped_drv, "aq", ("Q1",), create_schema=False))
    await settle(mode, reconcile_native(stopped_drv, "aq", ("Q1",), create_schema=True))
    assert any("START_QUEUE" in sql for sql, _ in stopped_drv.executed)

    missing_drv = _FakeEventDriver(is_async=is_async, select_rows=[])
    with pytest.raises(MigrationError, match="does not exist"):
        await settle(mode, reconcile_native(missing_drv, "aq", ("Q1",), create_schema=False))

    await settle(mode, reconcile_native(missing_drv, "aq", ("Q1",), create_schema=True))
    assert any("CREATE_QUEUE_TABLE" in sql for sql, _ in missing_drv.executed)
    assert any("CREATE_QUEUE(" in sql for sql, _ in missing_drv.executed)

    tx_drv = _FakeEventDriver(is_async=is_async, select_rows=[])
    await settle(mode, reconcile_native(tx_drv, "txeventq", ("Q2",), create_schema=True))
    assert any("CREATE_TRANSACTIONAL_EVENT_QUEUE" in sql for sql, _ in tx_drv.executed)

    priv_drv = _FakeEventDriver(
        is_async=is_async, select_rows=[], execute_error=RuntimeError("ORA-01031: insufficient privileges")
    )
    with pytest.raises(MigrationError, match="AQ_ADMINISTRATOR_ROLE"):
        await settle(mode, reconcile_native(priv_drv, "txeventq", ("Q2",), create_schema=True))


@pytest.mark.parametrize(
    "bad_settings",
    [
        {"aq_queue": 123},
        {"aq_channels": "orders"},
        {"aq_queue": "Q_{channel}"},
        {"aq_queue": "FIXED_Q", "aq_channels": ["orders"]},
        {"aq_queue": "Q_{channel}", "aq_channels": [42]},
        {"aq_queue": "Q_{channel}", "aq_channels": ["bad channel!"]},
        {"aq_queue": "SCHEMA.QUEUE"},
    ],
)
def test_oracle_event_queue_store_rejects_invalid_native_backend_targets(
    mode: Literal["sync", "async"],
    bad_settings: dict[str, Any],
) -> None:
    """OracleEventQueueStore rejects malformed AQ queue and channel configuration values."""
    is_async = mode == "async"
    cfg = _FakeEventConfig(
        _FakeEventDriver(is_async=is_async),
        is_async=is_async,
        extension_config={"events": {"queue_table": "app.ora_events", "backend": "aq"}},
        version_cache=_MemoryVersionCache(SimpleNamespace(major=23), resolved=True),
    )
    with pytest.raises(MigrationError):
        oracle_events.OracleEventQueueStore._oracle_native_backend_targets(cfg, bad_settings, "aq")


async def test_oracle_events_backend_source_and_table_paths(mode: Literal["sync", "async"]) -> None:
    """Exercise Oracle sync/async events backends across AQ source and durable table paths."""
    is_async = mode == "async"
    now = datetime.now(UTC)
    ev = SimpleNamespace(
        channel="orders",
        payload=oracle_events._encode_aq_frame("ev-1", {"ok": 1}, {"m": "v"}),
        sender_id="1",
    )
    tx_session = _FakeTxSession(is_async=is_async)
    source: Any = _FakeAsyncNotificationSource([ev]) if is_async else _FakeSyncNotificationSource([ev])
    cfg = _FakeEventConfig(_FakeEventDriver(is_async=is_async), is_async=is_async)
    backend: Any = (
        oracle_events.OracleAsyncEventsBackend(cast("Any", cfg), source=source, aq_session=tx_session)
        if is_async
        else oracle_events.OracleSyncEventsBackend(cast("Any", cfg), source=source, aq_session=tx_session)
    )

    pub_ids = await settle(mode, backend.publish_many([("orders", {"x": 1}, None)]))
    assert len(pub_ids) == 1
    msg = await settle(mode, backend.dequeue("orders", 0.05))
    assert msg is not None
    assert msg.event_id == "ev-1"
    await settle(mode, backend.ack("ev-1"))
    assert tx_session.commits == 1

    ev2 = SimpleNamespace(channel="orders", payload={"event_id": "ev-2", "payload": {"n": 2}}, sender_id="1")
    source2: Any = (
        _FakeAsyncNotificationSource([ev2], use_publish_aq=True)
        if is_async
        else _FakeSyncNotificationSource([ev2], use_publish_aq=True)
    )
    backend2: Any = (
        oracle_events.OracleAsyncEventsBackend(cast("Any", cfg), source=source2)
        if is_async
        else oracle_events.OracleSyncEventsBackend(cast("Any", cfg), source=source2)
    )
    msg2 = await settle(mode, backend2.dequeue("orders", 0.05))
    assert msg2 is not None
    await settle(mode, backend2.nack("ev-2"))
    assert len(source2.published) == 1
    await settle(mode, backend2.shutdown())
    await settle(mode, backend.shutdown())

    table_drv = _FakeEventDriver(
        is_async=is_async,
        one_row={
            "event_id": "row-1",
            "channel": "jobs",
            "payload_json": '{"job": 7}',
            "metadata_json": None,
            "attempts": 1,
            "available_at": now,
            "created_at": now,
        },
    )
    table_cfg = _FakeEventConfig(
        table_drv,
        is_async=is_async,
        extension_config={"events": {"retry_backoff_seconds": 2.5}},
    )
    table_backend: Any = (
        oracle_events.OracleAsyncEventsBackend(cast("Any", table_cfg))
        if is_async
        else oracle_events.OracleSyncEventsBackend(cast("Any", table_cfg))
    )
    await settle(mode, table_backend.publish("jobs", {"job": 7}, None))
    claimed = await settle(mode, table_backend.dequeue("jobs", 0.0))
    assert claimed is not None
    assert claimed.event_id == "row-1"
    await settle(mode, table_backend.nack("row-1"))
    assert any("NUMTODSINTERVAL" in sql for sql, _ in table_drv.executed)

    table_drv.one_row = None
    assert await settle(mode, table_backend.dequeue("jobs", 0.0)) is None
    assert table_drv.rollbacks >= 1

    table_drv.execute_error = RuntimeError("ORA-00942: table or view does not exist")
    await settle(mode, table_backend.ack("row-1"))
    await settle(mode, table_backend.shutdown())

    assert oracle_events._parse_aq_attempts(True) == 1
    assert oracle_events._parse_aq_attempts(3) == 3
    decoded_scalar = oracle_events._decode_aq_event("ch", b"123")
    assert decoded_scalar.payload == {"value": 123}


class _FakeEventDataDictionary:
    """Sync/async data dictionary stub returning indexes and database version."""

    def __init__(self, indexes: list[dict[str, Any]], version: Any, *, is_async: bool) -> None:
        self._indexes = indexes
        self._version = version
        self._is_async = is_async

    def get_indexes(self, _driver: Any, *, table: str, schema: str | None = None) -> Any:
        del table, schema
        if self._is_async:
            return self._get_indexes_async()
        return list(self._indexes)

    def get_version(self, _driver: Any) -> Any:
        if self._is_async:
            return self._get_version_async()
        return self._version

    async def _get_indexes_async(self) -> list[dict[str, Any]]:
        return list(self._indexes)

    async def _get_version_async(self) -> Any:
        return self._version


class _FakeEventDriver:
    """Sync/async recording SQLSpec driver double for event store and backend tests."""

    def __init__(
        self,
        *,
        is_async: bool,
        select_rows: list[Any] | None = None,
        one_row: Any = None,
        execute_result: Any = None,
        execute_error: Exception | None = None,
        indexes: list[dict[str, Any]] | None = None,
        version: Any = None,
    ) -> None:
        self._is_async = is_async
        self.select_rows = list(select_rows or [])
        self.one_row = one_row
        self.execute_result = execute_result if execute_result is not None else SimpleNamespace(rows_affected=1)
        self.execute_error = execute_error
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.scripts: list[str] = []
        self.commits = 0
        self.rollbacks = 0
        self.data_dictionary = _FakeEventDataDictionary(list(indexes or []), version, is_async=is_async)

    def execute(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._execute_async(sql, *params)
        return self._execute_sync(sql, *params)

    def execute_script(self, sql: str) -> Any:
        if self._is_async:
            return self._execute_script_async(sql)
        self.scripts.append(sql)
        return None

    def select(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._select_async(sql, *params)
        self.executed.append((sql, params))
        return list(self.select_rows)

    def select_one_or_none(self, sql: str, *params: Any) -> Any:
        if self._is_async:
            return self._select_one_async(sql, *params)
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.one_row

    def commit(self) -> Any:
        if self._is_async:
            return self._commit_async()
        self.commits += 1
        return None

    def rollback(self) -> Any:
        if self._is_async:
            return self._rollback_async()
        self.rollbacks += 1
        return None

    def _execute_sync(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.execute_result

    async def _execute_async(self, sql: str, *params: Any) -> Any:
        return self._execute_sync(sql, *params)

    async def _execute_script_async(self, sql: str) -> None:
        self.scripts.append(sql)

    async def _select_async(self, sql: str, *params: Any) -> list[Any]:
        self.executed.append((sql, params))
        return list(self.select_rows)

    async def _select_one_async(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        if self.execute_error is not None:
            raise self.execute_error
        return self.one_row

    async def _commit_async(self) -> None:
        self.commits += 1

    async def _rollback_async(self) -> None:
        self.rollbacks += 1


class _FakeEventConfig:
    """Sync/async SQLSpec config double providing sessions and extension config."""

    def __init__(
        self,
        driver: _FakeEventDriver,
        *,
        is_async: bool,
        extension_config: dict[str, Any] | None = None,
        version_cache: Any = None,
    ) -> None:
        self.driver = driver
        self.is_async = is_async
        self.extension_config = extension_config or {}
        self._oracle_version_cache = version_cache

    def provide_session(self, **_kwargs: Any) -> Any:
        if self.is_async:
            return self._async_session()
        return self._sync_session()

    @contextmanager
    def _sync_session(self) -> Iterator[_FakeEventDriver]:
        yield self.driver

    @asynccontextmanager
    async def _async_session(self) -> AsyncIterator[_FakeEventDriver]:
        yield self.driver


class _FakeSyncNotificationSource:
    """In-memory synchronous notification source double."""

    def __init__(
        self,
        events: list[Any] | None = None,
        *,
        listen_error: Exception | None = None,
        use_publish_aq: bool = False,
    ) -> None:
        self.subscribed: list[str] = []
        self.published: list[tuple[str, str]] = []
        self._events = list(events or [])
        self._listen_error = listen_error
        self.closed = False
        if not use_publish_aq:
            self.publish = self._publish_impl
        else:
            self.publish_aq = self._publish_impl

    def subscribe(self, channels: list[str]) -> None:
        self.subscribed.extend(channels)

    def listen(self) -> Iterator[Any]:
        if self._listen_error is not None:
            raise self._listen_error
        yield from self._events

    def close(self) -> None:
        self.closed = True

    def _publish_impl(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


class _FakeAsyncNotificationSource:
    """In-memory asynchronous notification source double."""

    def __init__(
        self,
        events: list[Any] | None = None,
        *,
        listen_error: Exception | None = None,
        use_publish_aq: bool = False,
    ) -> None:
        self.subscribed: list[str] = []
        self.published: list[tuple[str, str]] = []
        self._events = list(events or [])
        self._listen_error = listen_error
        self.closed = False
        if not use_publish_aq:
            self.publish = self._publish_impl
        else:
            self.publish_aq = self._publish_impl

    async def subscribe(self, channels: list[str]) -> None:
        self.subscribed.extend(channels)

    async def listen(self) -> AsyncIterator[Any]:
        if self._listen_error is not None:
            raise self._listen_error
        for ev in self._events:
            yield ev

    async def aclose(self) -> None:
        self.closed = True

    async def _publish_impl(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


class _FakeTxSession:
    """Transaction handle recording commit and rollback calls."""

    def __init__(self, *, is_async: bool) -> None:
        self._is_async = is_async
        self.commits = 0
        self.rollbacks = 0

    def commit(self) -> Any:
        if self._is_async:
            return self._commit_async()
        self.commits += 1
        return None

    def rollback(self) -> Any:
        if self._is_async:
            return self._rollback_async()
        self.rollbacks += 1
        return None

    async def _commit_async(self) -> None:
        self.commits += 1

    async def _rollback_async(self) -> None:
        self.rollbacks += 1


class _MemoryVersionCache:
    """Simple mutable Oracle version cache for queue store tests."""

    def __init__(self, version: Any = None, *, resolved: bool = False, compatible_major: int | None = None) -> None:
        self.version = version
        self.resolved = resolved
        self.compatible_major = compatible_major

    def set(self, version: Any) -> None:
        self.version = version
        self.resolved = True


@pytest.mark.parametrize("orphan_mode", ["emit", "error"])
def test_sync_notify_pump_orphan_after_join_timeout_does_not_corrupt_restarted_pump(
    orphan_mode: Literal["emit", "error"],
) -> None:
    """An orphaned pump thread surviving shutdown join timeout cannot enqueue or overwrite restarted state."""

    class _PumpHost(events_module._SyncNotifyPumpMixin):
        def __init__(self) -> None:
            self._init_sync_pump()

    first_started = threading.Event()
    release_first = threading.Event()
    second_started = threading.Event()
    release_second = threading.Event()

    class _OrphanSource:
        def listen(self) -> Iterator[Any]:
            first_started.set()
            assert release_first.wait(timeout=5.0)
            if orphan_mode == "error":
                raise RuntimeError("stale orphan failure")
            yield SimpleNamespace(channel="orders", payload="stale")

    class _FreshSource:
        def listen(self) -> Iterator[Any]:
            second_started.set()
            assert release_second.wait(timeout=5.0)
            yield SimpleNamespace(channel="orders", payload="fresh")

    host = _PumpHost()
    try:
        assert host._pop_or_wait_sync_pump(_OrphanSource(), "orders", 0.0) is None
        assert first_started.wait(timeout=5.0)
        orphan_thread = host._pump_thread
        assert orphan_thread is not None

        host._join_and_clear_sync_pump()
        assert orphan_thread.is_alive()
        assert cast("object", host._pump_thread) is None

        assert host._pop_or_wait_sync_pump(_FreshSource(), "orders", 0.0) is None
        assert second_started.wait(timeout=5.0)
        fresh_thread = host._pump_thread
        assert fresh_thread is not None and fresh_thread is not orphan_thread

        release_first.set()
        orphan_thread.join(timeout=5.0)
        assert not orphan_thread.is_alive()

        with host._cond:
            assert list(host._raw_queues["orders"]) == []
            assert host._pump_done is False
            assert host._pump_error is None
            assert host._pump_thread is fresh_thread

        release_second.set()
        item = host._pop_or_wait_sync_pump(_FreshSource(), "orders", 2.0)
        assert item is not None
        assert item.payload == "fresh"
    finally:
        release_first.set()
        release_second.set()
        host._join_and_clear_sync_pump()


async def test_notify_pump_mixins_do_not_restart_when_closed() -> None:
    """Sync and async notify pump mixins refuse to spawn a new pump after _closed is set."""

    class _SyncHost(events_module._SyncNotifyPumpMixin):
        def __init__(self) -> None:
            self._init_sync_pump()
            self._closed = True

    class _AsyncHost(events_module._AsyncNotifyPumpMixin):
        def __init__(self) -> None:
            self._init_async_pump()
            self._closed = True

    class _ForbiddenSource:
        def listen(self) -> Any:
            raise AssertionError("listen must not run on closed pump")

    sync_host = _SyncHost()
    assert sync_host._pop_or_wait_sync_pump(_ForbiddenSource(), "orders", 0.0) is None
    assert sync_host._pump_thread is None

    async_host = _AsyncHost()
    assert await async_host._pop_or_wait_async_pump(_ForbiddenSource(), "orders", 0.0) is None
    assert async_host._pump_task is None


async def test_channel_bus_aclose_awaits_async_notification_source_aclose() -> None:
    """ChannelBus.aclose invokes aclose() on async notification sources that do not define close()."""
    closed = False

    class _AsyncOnlyNotifySource:
        async def aclose(self) -> None:
            nonlocal closed
            closed = True

    bus = ChannelBus(notification_source=cast("Any", _AsyncOnlyNotifySource()))
    await bus.aclose()
    assert closed is True


async def test_adapter_pool_destroy_hooks_and_oracle_version_cache_snapshot(mode: Literal["sync", "async"]) -> None:
    """Sync and async adapter configs run registered pool destroy hooks before closing the pool."""
    events_log: list[str] = []

    class _FakeConn:
        def close(self) -> Any:
            events_log.append("pool_close")
            if mode == "async":

                async def _done() -> None:
                    return None

                return _done()
            return None

    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    cfg = cfg_cls(database=":memory:", share_pool=False)
    cfg.connection_instance = _FakeConn()
    if mode == "async":

        async def _hook() -> None:
            events_log.append("hook")

        cfg.register_pool_destroy_hook(_hook)
    else:
        cfg.register_pool_destroy_hook(lambda: events_log.append("hook"))

    await settle(mode, cfg.close_pool())
    assert events_log == ["hook", "pool_close"]

    cache = OracleVersionCache()
    assert cache.snapshot() == (False, None, None, False)
    cache.set(VersionInfo(23, 0, 0), compatible_major=23, is_autonomous=True)
    resolved, version, compat, autonomous = cache.snapshot()
    assert (resolved, getattr(version, "major", None), compat, autonomous) == (True, 23, 23, True)


async def test_oracle_and_postgres_notify_close_races_and_reopen() -> None:
    """Oracle notify closes listeners opened during close; Postgres notify reopens a closed listener."""
    oracle_listener_closed = False

    class _OracleListener:
        is_closed = False

        async def close(self) -> None:
            nonlocal oracle_listener_closed
            oracle_listener_closed = True

    class _FakeAsyncOracleDriver:
        def __init__(self, source_holder: list[AsyncOracleNotificationSource]) -> None:
            self._holder = source_holder
            self.client = self

        async def open_listener(self, **_kwargs: Any) -> _OracleListener:
            await self._holder[0].aclose()
            return _OracleListener()

    holder: list[AsyncOracleNotificationSource] = []

    class _TypedOracleDriver(_FakeAsyncOracleDriver, AsyncDatabaseDriver[Any]):
        pass

    oracle_src = AsyncOracleNotificationSource(cast("Any", _TypedOracleDriver(holder)))
    holder.append(oracle_src)
    with pytest.raises(InterfaceError, match="closed while opening"):
        await oracle_src._get_or_open_listener("Q_TEST", None)
    assert oracle_listener_closed is True

    reopened: list[tuple[str, ...]] = []

    class _FakePgListener:
        def __init__(self, *, closed: bool) -> None:
            self.closed = closed
            self.subscribed: list[tuple[str, ...]] = []

        async def subscribe(self, channels: Sequence[str]) -> None:
            if self.closed:
                raise AssertionError("subscribe must not be called on a closed listener")
            self.subscribed.append(tuple(channels))

        async def aclose(self) -> None:
            self.closed = True

    class _FakePgDriver:
        config = SimpleNamespace(derive_direct_config=lambda: SimpleNamespace(pooler_mode="direct", pgbouncer=False))

        async def _open_notification_listener(self, channels: Sequence[str], **_kwargs: Any) -> _FakePgListener:
            reopened.append(tuple(channels))
            return _FakePgListener(closed=False)

    pg_src = AsyncPostgresNotificationSource(cast("Any", _FakePgDriver()))
    pg_src._listener = cast("Any", _FakePgListener(closed=True))
    pg_src._listening = True
    pg_src._ready_event.set()
    await pg_src.subscribe(["orders"])
    assert reopened == [("orders",)]
    assert pg_src._listener is not None and not pg_src._listener.closed


async def test_changefeed_async_dequeue_concurrent_waiters_and_spilled_guard() -> None:
    """Concurrent ChangeFeedAsyncEventsBackend waiters do not lose wakeups and spilled batches require a queue."""
    backend = ChangeFeedAsyncEventsBackend()
    try:
        waiter_a = asyncio.create_task(backend.dequeue("orders", poll_interval=1.0))
        waiter_b = asyncio.create_task(backend.dequeue("orders", poll_interval=1.0))
        await asyncio.sleep(0)
        await backend.publish("orders", {"seq": 1})
        await asyncio.sleep(0)
        await backend.publish("orders", {"seq": 2})
        msg_a, msg_b = await asyncio.gather(waiter_a, waiter_b)
        assert msg_a is not None
        assert msg_b is not None
        assert sorted([msg_a.payload["seq"], msg_b.payload["seq"]]) == [1, 2]
    finally:
        await backend.shutdown()

    sync_spilled = ChangeFeedSyncEventsBackend(notify_source=_LoopbackSyncNotify(), notify_ceiling_bytes=16)
    async_spilled = ChangeFeedAsyncEventsBackend(notify_source=_LoopbackAsyncNotify(), notify_ceiling_bytes=16)
    oversized = [("orders", {"data": "x" * 128}, None)]
    with pytest.raises(ImproperConfigurationError, match="BaseEventQueueStore"):
        sync_spilled.publish_many(oversized)
    with pytest.raises(ImproperConfigurationError, match="BaseEventQueueStore"):
        await async_spilled.publish_many(oversized)
    sync_spilled.shutdown()
    await async_spilled.shutdown()
