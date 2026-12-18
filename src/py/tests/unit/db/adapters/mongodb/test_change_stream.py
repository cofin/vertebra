"""Unit tests for SyncMongoDBChangeStreamSource and AsyncMongoDBChangeStreamSource."""

from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from typing import Any

import anyio
import pytest

from vertebra._vertebra import InterfaceError, OperationalError, SerializationFailure
from vertebra.db.adapters import mongodb as mongodb_pkg
from vertebra.db.adapters.mongodb import (
    AsyncMongoDBChangeStreamSource,
    AsyncMongoDBDriver,
    MemoryMongoDBCheckpointStore,
    MongoDBChangeConfig,
    MongoDBCheckpoint,
    MongoDBCheckpointStore,
    MongoDBConfig,
    SyncMongoDBChangeStreamSource,
    SyncMongoDBDriver,
)
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError


class _FakeSyncCursor:
    """Fake synchronous MongoDB cursor yielding batches or raising scripted errors."""

    def __init__(
        self,
        items: Sequence[Mapping[str, Any] | Exception],
        *,
        use_fetch_batch: bool = False,
    ) -> None:
        self._items = list(items)
        self._index = 0
        self._use_fetch_batch = use_fetch_batch
        self.closed = False
        self.fetch_batch_limits: list[int | None] = []

    def fetch_batch(self, max_docs: int | None = None) -> list[dict[str, Any]]:
        self.fetch_batch_limits.append(max_docs)
        limit = max_docs if max_docs is not None and max_docs > 0 else len(self._items)
        batch: list[dict[str, Any]] = []
        while self._index < len(self._items) and len(batch) < limit:
            item = self._items[self._index]
            self._index += 1
            if isinstance(item, Exception):
                raise item
            batch.append(dict(item))
        return batch

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return self

    def __next__(self) -> dict[str, Any]:
        if self._use_fetch_batch:
            batch = self.fetch_batch(1)
            if not batch:
                raise StopIteration
            return batch[0]
        if self._index >= len(self._items):
            raise StopIteration
        item = self._items[self._index]
        self._index += 1
        if isinstance(item, Exception):
            raise item
        return dict(item)

    def close(self) -> None:
        self.closed = True


class _FakeAsyncCursor:
    """Fake asynchronous MongoDB cursor yielding batches or raising scripted errors."""

    def __init__(
        self,
        items: Sequence[Mapping[str, Any] | Exception],
        *,
        use_fetch_batch: bool = False,
    ) -> None:
        self._items = list(items)
        self._index = 0
        self._use_fetch_batch = use_fetch_batch
        self.closed = False
        self.fetch_batch_limits: list[int | None] = []

    async def fetch_batch(self, max_docs: int | None = None) -> list[dict[str, Any]]:
        self.fetch_batch_limits.append(max_docs)
        limit = max_docs if max_docs is not None and max_docs > 0 else len(self._items)
        batch: list[dict[str, Any]] = []
        while self._index < len(self._items) and len(batch) < limit:
            item = self._items[self._index]
            self._index += 1
            if isinstance(item, Exception):
                raise item
            batch.append(dict(item))
        return batch

    def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        return self

    async def __anext__(self) -> dict[str, Any]:
        if self._use_fetch_batch:
            batch = await self.fetch_batch(1)
            if not batch:
                raise StopAsyncIteration
            return batch[0]
        if self._index >= len(self._items):
            raise StopAsyncIteration
        item = self._items[self._index]
        self._index += 1
        if isinstance(item, Exception):
            raise item
        return dict(item)

    async def aclose(self) -> None:
        self.closed = True


class _FakeSyncAggregateDriver:
    """Fake synchronous driver recording aggregate calls and returning scripted cursors."""

    def __init__(
        self,
        outcomes: Sequence[Any],
        *,
        database: str | None = "appdb",
    ) -> None:
        self.config = MongoDBConfig(database=database)
        self._outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []
        self.cursors: list[Any] = []

    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> Any:
        self.calls.append(
            {
                "collection": collection,
                "pipeline": [dict(stage) for stage in pipeline],
                "database": database,
                "max_time_ms": max_time_ms,
                "batch_size": batch_size,
            }
        )
        if not self._outcomes:
            return _FakeSyncCursor([])
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        self.cursors.append(outcome)
        return outcome


class _FakeAsyncAggregateDriver:
    """Fake asynchronous driver recording aggregate calls and returning scripted cursors."""

    def __init__(
        self,
        outcomes: Sequence[Any],
        *,
        database: str | None = "appdb",
    ) -> None:
        self.config = MongoDBConfig(database=database)
        self._outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []
        self.cursors: list[Any] = []

    async def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> Any:
        self.calls.append(
            {
                "collection": collection,
                "pipeline": [dict(stage) for stage in pipeline],
                "database": database,
                "max_time_ms": max_time_ms,
                "batch_size": batch_size,
            }
        )
        if not self._outcomes:
            return _FakeAsyncCursor([])
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        self.cursors.append(outcome)
        return outcome


def _make_change_doc(
    token: str,
    operation: str,
    *,
    db: str = "appdb",
    coll: str = "orders",
    doc_id: str = "ord-1",
    full_document: dict[str, Any] | None = None,
    before_document: dict[str, Any] | None = None,
) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "_id": {"_data": token},
        "operationType": operation,
        "ns": {"db": db, "coll": coll},
        "documentKey": {"_id": doc_id},
    }
    if full_document is not None:
        doc["fullDocument"] = full_document
    if before_document is not None:
        doc["fullDocumentBeforeChange"] = before_document
    return doc


@pytest.mark.parametrize(
    "export_name",
    [
        "AsyncMongoDBChangeStreamSource",
        "MemoryMongoDBCheckpointStore",
        "MongoDBChangeConfig",
        "MongoDBCheckpoint",
        "MongoDBCheckpointStore",
        "SyncMongoDBChangeStreamSource",
    ],
)
def test_mongodb_change_stream_lazy_exports(export_name: str) -> None:
    """All MongoDB change stream types are lazily exported from vertebra.db.adapters.mongodb."""
    assert export_name in mongodb_pkg.__all__
    assert getattr(mongodb_pkg, export_name) is not None


def test_change_stream_sources_satisfy_capability_protocols() -> None:
    """Sync and async change stream sources satisfy SyncChangeSource and AsyncChangeSource."""
    sync_driver = SyncMongoDBDriver(MongoDBConfig(database="appdb"))
    async_driver = AsyncMongoDBDriver(MongoDBConfig(database="appdb"))
    sync_source = sync_driver.open_change_stream(MongoDBChangeConfig(collection="orders"))
    async_source = async_driver.open_change_stream(MongoDBChangeConfig(collection="orders"))

    assert isinstance(sync_source, SyncChangeSource)
    assert isinstance(async_source, AsyncChangeSource)
    assert isinstance(sync_source.checkpoint_store, MongoDBCheckpointStore)

    sync_driver.close()
    with pytest.raises(InterfaceError, match="closed"):
        sync_driver.open_change_stream()


@pytest.mark.parametrize(
    ("kwargs", "pattern"),
    [
        ({"collection": ""}, "collection"),
        ({"collection": "   "}, "collection"),
        ({"database": ""}, "database"),
        ({"max_await_time_ms": -1}, "max_await_time_ms"),
        ({"max_await_time_ms": True}, "max_await_time_ms"),
        ({"batch_size": 0}, "batch_size"),
        ({"batch_size": False}, "batch_size"),
        ({"max_reconnect_attempts": -1}, "max_reconnect_attempts"),
        ({"max_reconnect_attempts": True}, "max_reconnect_attempts"),
        ({"resume_after": {}}, "resume_after"),
        ({"start_after": {}}, "start_after"),
        (
            {"resume_after": {"_data": "tok-1"}, "start_after": {"_data": "tok-2"}},
            "mutually exclusive",
        ),
        ({"full_document": "invalid"}, "full_document"),
        ({"full_document_before_change": "invalid"}, "full_document_before_change"),
    ],
)
def test_mongodb_change_config_validation_rejects_invalid_values(
    kwargs: dict[str, Any],
    pattern: str,
) -> None:
    """MongoDBChangeConfig rejects invalid bounds, empty identifiers, and conflicting resume tokens."""
    with pytest.raises(ImproperConfigurationError, match=pattern):
        MongoDBChangeConfig(**kwargs)


def test_memory_checkpoint_store_optimistic_cas() -> None:
    """MemoryMongoDBCheckpointStore enforces expected-version CAS and monotonic progression."""
    store = MemoryMongoDBCheckpointStore()
    assert store.load("mongodb:appdb:orders") is None

    with pytest.raises(SerializationFailure, match="version == 1"):
        store.save(
            MongoDBCheckpoint(
                stream_key="mongodb:appdb:orders",
                resume_token={"_data": "t1"},
                next_event_id=2,
                version=2,
            ),
            expected=None,
        )

    cp1 = store.save(
        MongoDBCheckpoint(
            stream_key="mongodb:appdb:orders",
            resume_token={"_data": "t1"},
            next_event_id=2,
        ),
        expected=None,
    )
    assert cp1.version == 1

    with pytest.raises(SerializationFailure, match="already exists"):
        store.save(cp1, expected=None)

    cp2 = store.save(
        cp1.advance(resume_token={"_data": "t2"}, next_event_id=3),
        expected=cp1,
    )
    assert cp2.version == 2
    assert store.load("mongodb:appdb:orders") == cp2

    with pytest.raises(SerializationFailure, match="Stale"):
        store.save(
            cp1.advance(resume_token={"_data": "stale"}, next_event_id=4),
            expected=cp1,
        )

    with pytest.raises(SerializationFailure, match="next_event_id"):
        store.save(
            MongoDBCheckpoint(
                stream_key="mongodb:appdb:orders",
                resume_token={"_data": "t3"},
                next_event_id=2,
                version=3,
            ),
            expected=cp2,
        )


def test_build_pipeline_prepends_change_stream_and_prefers_checkpoint() -> None:
    """build_pipeline prepends $changeStream options and clears startAfter once checkpointed."""
    store = MemoryMongoDBCheckpointStore()
    config = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        pipeline=({"$match": {"operationType": "insert"}},),
        full_document="updateLookup",
        full_document_before_change="whenAvailable",
        start_after={"_data": "initial-start"},
    )
    driver = _FakeSyncAggregateDriver([])
    src = SyncMongoDBChangeStreamSource(driver, config, store)

    initial = src.build_pipeline()
    assert initial == [
        {
            "$changeStream": {
                "fullDocument": "updateLookup",
                "fullDocumentBeforeChange": "whenAvailable",
                "startAfter": {"_data": "initial-start"},
            }
        },
        {"$match": {"operationType": "insert"}},
    ]

    src.acknowledge(resume_token={"_data": "persisted-tok"}, next_event_id=4)
    resumed = src.build_pipeline()
    assert resumed == [
        {
            "$changeStream": {
                "fullDocument": "updateLookup",
                "fullDocumentBeforeChange": "whenAvailable",
                "resumeAfter": {"_data": "persisted-tok"},
            }
        },
        {"$match": {"operationType": "insert"}},
    ]
    assert "startAfter" not in resumed[0]["$changeStream"]


@pytest.mark.parametrize("use_fetch_batch", [False, True])
def test_sync_change_stream_consumes_documents_and_persists_checkpoint(use_fetch_batch: bool) -> None:
    """SyncMongoDBChangeStreamSource streams events, tracks checkpoints, and replays history."""
    docs = [
        _make_change_doc("tok-1", "insert", full_document={"_id": "ord-1", "total": 10}),
        _make_change_doc(
            "tok-2",
            "update",
            full_document={"_id": "ord-1", "total": 20},
            before_document={"_id": "ord-1", "total": 10},
        ),
    ]
    driver = _FakeSyncAggregateDriver([_FakeSyncCursor(docs, use_fetch_batch=use_fetch_batch)])
    store = MemoryMongoDBCheckpointStore()
    config = MongoDBChangeConfig(collection="orders", database="appdb", batch_size=2)
    src = SyncMongoDBChangeStreamSource(driver, config, store)

    events = list(src.stream())
    assert [evt.operation for evt in events] == ["insert", "update"]
    assert [evt.event_id for evt in events] == [1, 2]
    assert events[0].payload["resume_token"] == {"_data": "tok-1"}
    assert events[1].payload["full_document_before_change"] == {"_id": "ord-1", "total": 10}
    assert events[1].payload["ns"] == {"db": "appdb", "coll": "orders"}
    assert events[1].payload["document_key"] == {"_id": "ord-1"}
    assert src.replay_since(1) == [events[1]]

    saved = store.load(src.stream_key)
    assert saved is not None
    assert saved.resume_token == {"_data": "tok-2"}
    assert saved.next_event_id == 3

    restarted = SyncMongoDBChangeStreamSource(_FakeSyncAggregateDriver([]), config, store)
    assert restarted.build_pipeline()[0]["$changeStream"]["resumeAfter"] == {"_data": "tok-2"}


@pytest.mark.anyio
@pytest.mark.parametrize("use_fetch_batch", [False, True])
async def test_async_change_stream_consumes_documents_and_acks(use_fetch_batch: bool) -> None:
    """AsyncMongoDBChangeStreamSource polls batches, streams asynchronously, and closes cleanly."""
    doc1 = _make_change_doc("atok-1", "insert", full_document={"_id": "ord-1", "status": "new"})
    doc2 = _make_change_doc("atok-2", "delete")
    cursor = _FakeAsyncCursor([doc1, doc2], use_fetch_batch=use_fetch_batch)
    driver = _FakeAsyncAggregateDriver([cursor])
    store = MemoryMongoDBCheckpointStore()
    config = MongoDBChangeConfig(collection="orders", database="appdb", batch_size=1)
    src = AsyncMongoDBChangeStreamSource(driver, config, store)

    polled = await src.poll_once()
    assert len(polled) == 1
    assert polled[0].operation == "insert"

    remaining = [evt async for evt in src.stream()]
    assert len(remaining) == 1
    assert remaining[0].operation == "delete"
    assert remaining[0].event_id == 2

    cp = await src.acknowledge(remaining[0])
    assert cp.resume_token == {"_data": "atok-2"}
    assert cp.next_event_id == 3

    await src.aclose()
    assert src.closed is True
    with pytest.raises(OperationalError, match="closed"):
        await src.poll_once()


def test_sync_change_stream_reconnects_with_latest_resume_token() -> None:
    """Transient OperationalError and ConnectionError reconnect with resumeAfter and clear startAfter."""
    doc1 = _make_change_doc("tok-1", "insert", full_document={"_id": "1"})
    doc2 = _make_change_doc("tok-2", "update", full_document={"_id": "1", "v": 2})
    driver = _FakeSyncAggregateDriver(
        [
            OperationalError("temporary outage"),
            _FakeSyncCursor([doc1, ConnectionError("socket reset")]),
            _FakeSyncCursor([doc2]),
        ]
    )
    store = MemoryMongoDBCheckpointStore()
    config = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        start_after={"_data": "boot-token"},
        reconnect=True,
        max_reconnect_attempts=3,
    )
    src = SyncMongoDBChangeStreamSource(driver, config, store)
    events = list(src.stream())

    assert [evt.payload["resume_token"] for evt in events] == [{"_data": "tok-1"}, {"_data": "tok-2"}]
    assert len(driver.calls) == 3
    assert driver.calls[0]["pipeline"][0]["$changeStream"]["startAfter"] == {"_data": "boot-token"}
    assert driver.calls[1]["pipeline"][0]["$changeStream"]["startAfter"] == {"_data": "boot-token"}
    assert driver.calls[2]["pipeline"][0]["$changeStream"]["resumeAfter"] == {"_data": "tok-1"}
    assert "startAfter" not in driver.calls[2]["pipeline"][0]["$changeStream"]


@pytest.mark.anyio
async def test_async_change_stream_reconnects_and_enforces_max_attempts() -> None:
    """AsyncMongoDBChangeStreamSource reconnects on transient errors and stops at max_reconnect_attempts."""
    doc1 = _make_change_doc("atok-1", "insert", full_document={"_id": "1"})
    doc2 = _make_change_doc("atok-2", "replace", full_document={"_id": "1", "v": 2})
    driver = _FakeAsyncAggregateDriver(
        [
            _FakeAsyncCursor([doc1, OperationalError("cursor lost")]),
            _FakeAsyncCursor([doc2]),
        ]
    )
    config = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        start_after={"_data": "boot"},
        reconnect=True,
        max_reconnect_attempts=2,
    )
    src = AsyncMongoDBChangeStreamSource(driver, config)
    events = [evt async for evt in src.stream()]
    assert len(events) == 2
    assert driver.calls[1]["pipeline"][0]["$changeStream"]["resumeAfter"] == {"_data": "atok-1"}
    assert "startAfter" not in driver.calls[1]["pipeline"][0]["$changeStream"]

    failing_driver = _FakeAsyncAggregateDriver(
        [
            ConnectionError("drop 1"),
            OperationalError("drop 2"),
        ]
    )
    bounded_src = AsyncMongoDBChangeStreamSource(
        failing_driver,
        MongoDBChangeConfig(collection="orders", reconnect=True, max_reconnect_attempts=1),
    )
    with pytest.raises(OperationalError, match="drop 2"):
        _ = [evt async for evt in bounded_src.stream()]
    assert len(failing_driver.calls) == 2


def test_change_stream_spills_oversized_payload_to_object_store() -> None:
    """Oversized change events spill payloads via ChangeFeed into SyncObjectStore."""
    obj_store = SyncObjectStore("memory://")
    large_text = "x" * 1024
    doc = _make_change_doc("tok-big", "insert", full_document={"_id": "big-1", "blob": large_text})
    driver = _FakeSyncAggregateDriver([_FakeSyncCursor([doc])])
    config = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        cdc_config=CDCConfig(channel="mongo_cdc", spill_threshold_bytes=128, spill_prefix="cdc/mongo"),
    )
    src = SyncMongoDBChangeStreamSource(driver, config, store=obj_store)
    events = list(src.stream())

    assert len(events) == 1
    assert isinstance(events[0], ChangeEvent)
    assert events[0].spilled is True
    assert events[0].channel == "mongo_cdc"
    stored_bytes = obj_store.get("cdc/mongo/1.json")
    assert b"big-1" in stored_bytes


def test_change_stream_custom_feed_and_no_reconnect() -> None:
    """Custom ChangeFeed receives events and reconnect=False propagates transient errors immediately."""
    feed = ChangeFeed(CDCConfig(channel="custom_mongo"))
    driver = _FakeSyncAggregateDriver([_FakeSyncCursor([ConnectionError("broken")])])
    src = SyncMongoDBChangeStreamSource(
        driver,
        MongoDBChangeConfig(collection="orders", reconnect=False),
        feed=feed,
    )
    with pytest.raises(ConnectionError, match="broken"):
        src.poll_once()
    assert len(driver.calls) == 1
    assert src.feed is feed


class _FetchBatchOnlySyncCursor:
    """Single-protocol sync cursor exposing only fetch_batch() with native EOF semantics (closed stays False)."""

    def __init__(self, items: Sequence[Mapping[str, Any]]) -> None:
        self._items = [dict(item) for item in items]
        self.closed = False
        self.limits: list[int | None] = []

    def fetch_batch(self, max_docs: int | None = None) -> list[dict[str, Any]]:
        self.limits.append(max_docs)
        if not self._items:
            return []
        limit = max_docs if max_docs is not None and max_docs > 0 else len(self._items)
        batch = self._items[:limit]
        self._items = self._items[limit:]
        return batch


class _FetchOneOnlyAsyncCursor:
    """Single-protocol async cursor exposing only fetch_one() with native EOF semantics."""

    def __init__(self, items: Sequence[Mapping[str, Any]]) -> None:
        self._items = [dict(item) for item in items]
        self.closed = False

    async def fetch_one(self) -> dict[str, Any] | None:
        if not self._items:
            return None
        return self._items.pop(0)


class _TaskAwaitable:
    """Non-coroutine awaitable mimicking PyO3 TaskAwaitable."""

    def __init__(self, value: Any) -> None:
        self._value = value

    def __await__(self) -> Iterator[Any]:
        async def _resolve() -> Any:
            return self._value

        return _resolve().__await__()


class _CountingAwaitableCheckpointStore:
    """Checkpoint store returning non-coroutine awaitables and counting load/save calls."""

    def __init__(self, initial: MongoDBCheckpoint | None = None) -> None:
        self._stored = initial
        self.load_calls = 0
        self.save_calls = 0

    def load(self, stream_key: str) -> Any:
        _ = stream_key
        self.load_calls += 1
        return _TaskAwaitable(self._stored)

    def save(
        self,
        checkpoint: MongoDBCheckpoint,
        *,
        expected: MongoDBCheckpoint | None = None,
    ) -> Any:
        _ = expected
        self.save_calls += 1
        self._stored = checkpoint
        return _TaskAwaitable(checkpoint)


@pytest.mark.anyio
async def test_mongodb_poll_once_non_blocking_fetch_and_native_eof_reopen() -> None:
    """poll_once fetches at most 1 doc via fetch_batch(1) and closes/reopens on native EOF (closed=False)."""
    doc1 = _make_change_doc("tok-1", "insert")
    doc2 = _make_change_doc("tok-2", "update")
    cursor1 = _FetchBatchOnlySyncCursor([doc1])
    cursor2 = _FetchBatchOnlySyncCursor([doc2])
    driver = _FakeSyncAggregateDriver([cursor1, cursor2])
    src = SyncMongoDBChangeStreamSource(driver, MongoDBChangeConfig(collection="orders", batch_size=50))

    assert len(src.poll_once()) == 1
    assert cursor1.limits == [1]
    assert src.poll_once() == []
    assert cursor1.limits == [1, 1]
    assert len(src.poll_once()) == 1
    assert len(driver.calls) == 2
    assert driver.calls[1]["pipeline"][0]["$changeStream"]["resumeAfter"] == {"_data": "tok-1"}

    acursor1 = _FetchOneOnlyAsyncCursor([doc1])
    acursor2 = _FetchOneOnlyAsyncCursor([doc2])
    adriver = _FakeAsyncAggregateDriver([acursor1, acursor2])
    asrc = AsyncMongoDBChangeStreamSource(adriver, MongoDBChangeConfig(collection="orders", batch_size=50))
    assert len(await asrc.poll_once()) == 1
    assert await asrc.poll_once() == []
    assert len(await asrc.poll_once()) == 1
    assert len(adriver.calls) == 2


@pytest.mark.anyio
async def test_mongodb_acknowledge_earlier_event_does_not_regress_resume_token() -> None:
    """Acknowledging a superseded ChangeEvent or event_id is a no-op and never rewinds resume_token."""
    doc1 = _make_change_doc("tok-1", "insert")
    doc2 = _make_change_doc("tok-2", "update")

    sync_src = SyncMongoDBChangeStreamSource(
        _FakeSyncAggregateDriver([_FakeSyncCursor([doc1, doc2])]),
        MongoDBChangeConfig(collection="orders", database="appdb"),
    )
    events = list(sync_src.stream())
    assert len(events) == 2
    assert sync_src.checkpoint is not None
    assert sync_src.checkpoint.resume_token == {"_data": "tok-2"}

    acked_event = sync_src.acknowledge(events[0])
    acked_id = sync_src.acknowledge(events[0].event_id)
    assert acked_event.resume_token == {"_data": "tok-2"}
    assert acked_id.resume_token == {"_data": "tok-2"}
    assert acked_event.version == sync_src.checkpoint.version

    async_src = AsyncMongoDBChangeStreamSource(
        _FakeAsyncAggregateDriver([_FakeAsyncCursor([doc1, doc2])]),
        MongoDBChangeConfig(collection="orders", database="appdb"),
    )
    aevents = [evt async for evt in async_src.stream()]
    assert len(aevents) == 2
    assert async_src.checkpoint is not None
    a_acked = await async_src.acknowledge(aevents[0])
    assert a_acked.resume_token == {"_data": "tok-2"}
    assert a_acked.version == async_src.checkpoint.version


def test_mongodb_poll_once_spill_error_outside_reconnect_loop() -> None:
    """Publishing or checkpoint errors during poll_once must not trigger cursor reconnect or duplicate publish."""

    class _FailingCheckpointStore:
        def load(self, stream_key: str) -> MongoDBCheckpoint | None:
            _ = stream_key
            return None

        def save(
            self,
            checkpoint: MongoDBCheckpoint,
            *,
            expected: MongoDBCheckpoint | None = None,
        ) -> MongoDBCheckpoint:
            _ = (checkpoint, expected)
            msg = "transient checkpoint write failure"
            raise OperationalError(msg)

    doc1 = _make_change_doc("tok-1", "insert")
    driver = _FakeSyncAggregateDriver([_FakeSyncCursor([doc1]), _FakeSyncCursor([doc1])])
    src = SyncMongoDBChangeStreamSource(
        driver,
        MongoDBChangeConfig(collection="orders", reconnect=True, max_reconnect_attempts=3),
        checkpoint_store=_FailingCheckpointStore(),
    )
    with pytest.raises(OperationalError, match="transient checkpoint write failure"):
        src.poll_once()
    assert len(driver.calls) == 1
    assert len(src.replay_since(0)) == 1


@pytest.mark.anyio
async def test_mongodb_async_source_supports_non_coroutine_awaitable_store_and_loads_once() -> None:
    """AsyncMongoDBChangeStreamSource defers checkpoint load out of __init__ and caches _initialized."""
    store = _CountingAwaitableCheckpointStore()
    driver = _FakeAsyncAggregateDriver([_FakeAsyncCursor([]), _FakeAsyncCursor([])])
    src = AsyncMongoDBChangeStreamSource(driver, MongoDBChangeConfig(collection="orders"), checkpoint_store=store)
    assert store.load_calls == 0

    assert await src.poll_once() == []
    assert await src.poll_once() == []
    assert store.load_calls == 1

    with pytest.raises(ValueError, match="resume_token"):
        MongoDBCheckpoint(stream_key="mongodb:appdb:orders", resume_token={}, next_event_id=1)
    with pytest.raises(ValueError, match="next_event_id"):
        MongoDBCheckpoint(stream_key="mongodb:appdb:orders", resume_token={"_data": "t1"}, next_event_id=True)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_stream_crash_before_yield_ack_preserves_checkpoint(mode: str) -> None:
    """Consumer exception while handling a streamed event must not save its resume token."""
    doc1 = _make_change_doc("tok-1", "insert", full_document={"_id": "1"})
    doc2 = _make_change_doc("tok-2", "update", full_document={"_id": "2"})
    store = MemoryMongoDBCheckpointStore()
    cfg = MongoDBChangeConfig(
        collection="orders", database="appdb", reconnect_backoff_seconds=0.0, max_reconnect_backoff_seconds=0.0
    )

    if mode == "sync":
        src = SyncMongoDBChangeStreamSource(
            _FakeSyncAggregateDriver([_FakeSyncCursor([doc1, doc2])]),
            cfg,
            checkpoint_store=store,
        )
        seen: list[str] = []
        with pytest.raises(RuntimeError, match="consumer boom"):
            for evt in src.stream():
                seen.append(evt.operation)
                if len(seen) == 2:
                    raise RuntimeError("consumer boom")
        saved = store.load(src.stream_key)
        assert saved is not None
        assert saved.resume_token == {"_data": "tok-1"}
        resumed = SyncMongoDBChangeStreamSource(
            _FakeSyncAggregateDriver([_FakeSyncCursor([doc2])]),
            cfg,
            checkpoint_store=store,
        )
        assert resumed.build_pipeline()[0]["$changeStream"]["resumeAfter"] == {"_data": "tok-1"}
    else:
        asrc = AsyncMongoDBChangeStreamSource(
            _FakeAsyncAggregateDriver([_FakeAsyncCursor([doc1, doc2])]),
            cfg,
            checkpoint_store=store,
        )
        seen = []
        with pytest.raises(RuntimeError, match="consumer boom"):
            async for evt in asrc.stream():
                seen.append(evt.operation)
                if len(seen) == 2:
                    raise RuntimeError("consumer boom")
        saved = store.load(asrc.stream_key)
        assert saved is not None
        assert saved.resume_token == {"_data": "tok-1"}
        aresumed_driver = _FakeAsyncAggregateDriver([_FakeAsyncCursor([doc2])])
        aresumed = AsyncMongoDBChangeStreamSource(
            aresumed_driver,
            cfg,
            checkpoint_store=store,
        )
        replayed = await aresumed.poll_once()
        assert len(replayed) == 1
        assert aresumed_driver.calls[0]["pipeline"][0]["$changeStream"]["resumeAfter"] == {"_data": "tok-1"}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_invalidate_event_resumes_with_start_after(mode: str) -> None:
    """Invalidate events switch the next reconnect pipeline from resumeAfter to startAfter."""
    inv_doc = {"_id": {"_data": "inv-tok"}, "operationType": "invalidate"}
    next_doc = _make_change_doc("after-tok", "insert", full_document={"_id": "3"})
    cfg = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        reconnect=True,
        max_reconnect_attempts=2,
        reconnect_backoff_seconds=0.0,
        max_reconnect_backoff_seconds=0.0,
    )
    if mode == "sync":
        driver = _FakeSyncAggregateDriver(
            [
                _FakeSyncCursor([inv_doc, OperationalError("cursor invalidated")]),
                _FakeSyncCursor([next_doc]),
            ]
        )
        src = SyncMongoDBChangeStreamSource(driver, cfg)
        events = list(src.stream())
        calls = driver.calls
    else:
        adriver = _FakeAsyncAggregateDriver(
            [
                _FakeAsyncCursor([inv_doc, OperationalError("cursor invalidated")]),
                _FakeAsyncCursor([next_doc]),
            ]
        )
        asrc = AsyncMongoDBChangeStreamSource(adriver, cfg)
        events = [evt async for evt in asrc.stream()]
        calls = adriver.calls

    assert [e.operation for e in events] == ["invalidate", "insert"]
    cs_opt = calls[1]["pipeline"][0]["$changeStream"]
    assert cs_opt["startAfter"] == {"_data": "inv-tok"}
    assert "resumeAfter" not in cs_opt


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_reconnect_exponential_backoff_bounded_and_resets(
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Transient reconnects sleep with bounded exponential backoff and reset after a successful event."""
    delays: list[float] = []
    cfg = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        reconnect=True,
        max_reconnect_attempts=4,
        reconnect_backoff_seconds=0.1,
        max_reconnect_backoff_seconds=0.25,
    )
    doc1 = _make_change_doc("tok-1", "insert")
    doc2 = _make_change_doc("tok-2", "update")
    if mode == "sync":
        monkeypatch.setattr("vertebra.db.adapters.mongodb.change_stream.time.sleep", lambda d: delays.append(d))
        driver = _FakeSyncAggregateDriver(
            [
                OperationalError("e1"),
                OperationalError("e2"),
                OperationalError("e3"),
                _FakeSyncCursor([doc1, OperationalError("e4")]),
                _FakeSyncCursor([doc2]),
            ]
        )
        src = SyncMongoDBChangeStreamSource(driver, cfg)
        events = list(src.stream())
    else:

        async def _fake_sleep(d: float) -> None:
            delays.append(d)

        monkeypatch.setattr(anyio, "sleep", _fake_sleep)
        adriver = _FakeAsyncAggregateDriver(
            [
                OperationalError("e1"),
                OperationalError("e2"),
                OperationalError("e3"),
                _FakeAsyncCursor([doc1, OperationalError("e4")]),
                _FakeAsyncCursor([doc2]),
            ]
        )
        asrc = AsyncMongoDBChangeStreamSource(adriver, cfg)
        events = [evt async for evt in asrc.stream()]

    assert len(events) == 2
    assert delays == [0.1, 0.2, 0.25, 0.1]
