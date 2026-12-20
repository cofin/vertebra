"""Contract tests verifying protocol conformance and behavior of tests._support.sql doubles."""

import asyncio

import pytest

from tests._support import assert_conforms_protocol
from tests._support.sql import (
    ClosableFakeSpannerClient,
    ConformingAsyncChangeSource,
    ConformingNotificationSource,
    CountingAsyncCursor,
    CountingAwaitable,
    CountingClient,
    CountingSyncCursor,
    DelegatingAsyncCursor,
    DelegatingSyncCursor,
    ExecuteOnlyAsyncConn,
    ExecuteOnlySyncConn,
    FailingAsyncConfig,
    FailingAsyncSession,
    FailingRollbackAsyncConn,
    FailingRollbackSyncConn,
    FailingSyncConfig,
    FailingSyncSession,
    FakeAsyncDataDictionaryDriver,
    FakeAsyncPool,
    FakeAsyncSpannerClient,
    FakeCursorWithRowId,
    FakeDataDictionaryDriver,
    FakeReader,
    FakeSpannerClient,
    FakeSyncPool,
    FakeWriter,
    InMemoryBigQueryEngine,
    LazyAsyncStreamDriver,
    LazySyncStreamDriver,
    LifecycleAsyncPoolConfig,
    LifecycleSyncPoolConfig,
    MockBigQueryRestServer,
    NativeBindConnection,
    NoPoolAsyncTestConfig,
    NoTransactionSyncConfig,
    RecordingAsyncConfig,
    RecordingAsyncConn,
    RecordingAsyncCursor,
    RecordingAsyncNativeDriver,
    RecordingSession,
    RecordingSyncConfig,
    RecordingSyncConn,
    RecordingSyncCursor,
    RecordingSyncNativeDriver,
    ResettableAsyncNative,
    ResettableSyncNative,
    RollbackOnlyAsyncConn,
    RollbackOnlySyncConn,
    SavepointAsyncConn,
    SavepointSyncConn,
    ScriptedAsyncConfig,
    ScriptedAsyncDriver,
    ScriptedResult,
    ScriptedSyncConfig,
    ScriptedSyncDriver,
    SimulatedAsyncCoreDriver,
    SimulatedSyncCoreDriver,
    StoreFakeSpannerClient,
    ToggleRollbackAsyncDriver,
    ToggleRollbackSyncDriver,
    TrackingStream,
    TxRecordingAsyncNative,
    TxRecordingSyncNative,
    is_row_returning_sql,
    make_async_items_config,
    make_sync_items_config,
)
from tests._support.sql_adapters import (
    BigQueryToolClient,
    StubSyncOracleClient,
    TdsWireBuilder,
    mysql_ok_packet,
    mysql_packet,
)
from vertebra.db import NotFoundError
from vertebra.db.driver import AsyncDatabaseDriver, SyncDatabaseDriver
from vertebra.db.driver.capabilities import AsyncChangeSource, AsyncNotificationSource


def test_sync_and_async_driver_doubles_conform_to_driver_protocols() -> None:
    """Verify recording driver and connection doubles satisfy public driver protocols."""
    sync_driver = RecordingSyncNativeDriver(rows=[{"id": 1}], columns=["id"])
    sync_conn = RecordingSyncConn(rows=[{"id": 1}], columns=["id"])
    async_driver = RecordingAsyncNativeDriver(rows=[{"id": 1}], columns=["id"])
    async_conn = RecordingAsyncConn(rows=[{"id": 1}], columns=["id"])

    assert_conforms_protocol(sync_driver, SyncDatabaseDriver)
    assert_conforms_protocol(sync_conn, SyncDatabaseDriver)
    assert_conforms_protocol(async_driver, AsyncDatabaseDriver)
    assert_conforms_protocol(async_conn, AsyncDatabaseDriver)

    assert isinstance(sync_driver, SyncDatabaseDriver)
    assert isinstance(sync_conn, SyncDatabaseDriver)
    assert isinstance(async_driver, AsyncDatabaseDriver)
    assert isinstance(async_conn, AsyncDatabaseDriver)


async def test_notification_and_change_source_doubles_conform_to_capability_protocols() -> None:
    """Verify notification and CDC doubles satisfy runtime capability protocols and emit events."""
    notify = ConformingNotificationSource()
    change = ConformingAsyncChangeSource()

    assert_conforms_protocol(notify, AsyncNotificationSource)
    assert_conforms_protocol(change, AsyncChangeSource)

    async with notify:
        await notify.subscribe(["orders"])
        assert notify.subscribed_channels == ["orders"]
        await notify.publish("orders", "created")
        await notify.publish("ignored", "skipped")
        events = [event async for event in notify.listen()]
        assert len(events) == 1
        assert events[0].channel == "orders"
        assert events[0].payload == b"created"
        await notify.unsubscribe(["orders"])
        assert notify.subscribed_channels == []

    changes = [event async for event in change.stream()]
    assert len(changes) == 1
    assert changes[0].channel == "orders"
    assert changes[0].operation == "UPDATE"


def test_is_row_returning_sql_classifies_queries_and_dml() -> None:
    """Verify shared row-returning predicate handles SQL queries, RETURNING, THEN RETURN, and OUTPUT."""
    assert is_row_returning_sql("  SELECT 1")
    assert is_row_returning_sql("WITH cte AS (SELECT 1) SELECT * FROM cte")
    assert is_row_returning_sql("INSERT INTO items VALUES (1) RETURNING id")
    assert is_row_returning_sql("INSERT INTO items VALUES (1) THEN RETURN id")
    assert is_row_returning_sql("INSERT INTO items OUTPUT inserted.id VALUES (1)")
    assert is_row_returning_sql("GRAPH g MATCH (n) RETURN n")
    assert not is_row_returning_sql("INSERT INTO items VALUES (1)")
    assert not is_row_returning_sql("UPDATE items SET name = 'a'")


async def test_recording_and_delegating_cursors_sync_and_async() -> None:
    """Verify recording and delegating cursors execute, fetch, drain, and close consistently."""
    sync_drv = RecordingSyncNativeDriver(rows=[{"id": 1, "name": "a"}, {"id": 2, "name": "b"}], columns=["id", "name"])
    sync_cur = RecordingSyncCursor(sync_drv)
    sync_cur.execute("SELECT id, name FROM items")
    assert sync_cur.fetchone() == (1, "a")
    assert sync_cur.fetchmany(2) == [(2, "b")]
    assert sync_cur.fetchall() == []
    sync_cur.executemany("INSERT INTO items VALUES (?)", [(3,), (4,)])
    assert sync_cur.rowcount == 2
    sync_cur.close()
    assert sync_cur.closed is True

    async_drv = RecordingAsyncNativeDriver(rows=[{"id": 10}], columns=["id"])
    async_cur = RecordingAsyncCursor(async_drv, group_call_args=True, record_kwargs={"tag": "t"})
    await async_cur.execute("SELECT id FROM items", (10,))
    assert await async_cur.fetchall() == [(10,)]
    assert async_drv.calls[0] == ("execute", ("SELECT id FROM items", (10,)), {"tag": "t"})
    await async_cur.close()
    assert async_cur.closed is True

    sync_conn = RecordingSyncConn(rows=[{"id": 7}], columns=["id"], scalar=42)
    del_sync = DelegatingSyncCursor(sync_conn)
    del_sync.execute("SELECT 42")
    assert del_sync.fetchall() == [(42,)]
    del_sync.execute("DELETE FROM items")
    assert del_sync.rowcount == 1
    assert sync_conn.execute_script("SELECT 1; SELECT 2;") == 1
    assert sync_conn.scripts == ["SELECT 1; SELECT 2;"]
    assert sync_conn.select_one("SELECT id FROM items") == {"id": 7}

    async_conn = RecordingAsyncConn(rows=[{"id": 8}], columns=["id"])
    del_async = DelegatingAsyncCursor(async_conn)
    await del_async.execute("SELECT id FROM items")
    assert await del_async.fetchone() == (8,)
    await del_async.executemany("INSERT INTO items VALUES (?)", [(1,), (2,)])
    assert del_async.rowcount == 2
    assert await async_conn.select("SELECT id FROM items") == [{"id": 8}]

    inferred_sync = RecordingSyncConn(rows=[{"id": 1, "label": "alpha"}])
    assert inferred_sync.execute_with_description("SELECT id, label FROM items") == (
        [(1, "alpha")],
        ("id", "label"),
    )
    inferred_async = RecordingAsyncConn(rows=[{"id": 2, "label": "beta"}])
    assert await inferred_async.execute_with_description("SELECT id, label FROM items") == (
        [(2, "beta")],
        ("id", "label"),
    )


async def test_counting_cursors_pools_streams_and_native_bind_connection() -> None:
    """Verify counting cursors, pools, streams, awaitable/client proxies, and NativeBindConnection."""
    counts: dict[str, int] = {}
    sync_cur = CountingSyncCursor(
        counter=counts,
        rows=[(1, "alpha"), (2, "beta")],
        description=(("id", None, None, None, None, None, None), ("name", None, None, None, None, None, None)),
    )
    sync_cur.execute("SELECT id, name FROM t")
    assert sync_cur.fetchone() == (1, "alpha")
    assert sync_cur.fetchmany(5) == [(2, "beta")]
    sync_cur.close()
    assert counts["execute"] == 1
    assert counts["close"] == 1

    err_cur = CountingSyncCursor(error=RuntimeError("boom"))
    with pytest.raises(RuntimeError, match="boom"):
        err_cur.execute("SELECT 1")

    async_counts: dict[str, int] = {}
    async_cur = CountingAsyncCursor(CountingSyncCursor(rows=[(9,)], description=(("v",),)), async_counts)
    await async_cur.execute("SELECT 9")
    assert await async_cur.fetchall() == [(9,)]
    await async_cur.close()
    assert async_counts["execute"] == 1
    assert async_counts["close"] == 1

    assert FakeCursorWithRowId(55).lastrowid == 55

    sync_pool = FakeSyncPool("sync-conn")
    with sync_pool.get_connection() as conn:
        assert conn == "sync-conn"
    assert sync_pool.events == ["sync_acquire", "sync_release"]

    async_pool = FakeAsyncPool("async-conn")
    async with async_pool.get_connection() as conn:
        assert conn == "async-conn"
    assert async_pool.events == ["async_acquire", "async_release"]

    bind_conn = NativeBindConnection()
    cur = bind_conn.cursor(lazy_begin=True)
    cur.execute("INSERT INTO stack_items VALUES (%s)", [11])
    assert bind_conn.in_transaction is True
    bind_conn.savepoint("sp1")
    cur.execute("INSERT INTO stack_items VALUES ($1)", [22])
    bind_conn.rollback_to_savepoint("sp1")
    bind_conn.release_savepoint("sp1")
    bind_conn.commit()
    assert bind_conn.fetch_all("SELECT id FROM stack_items") == [{"id": 11}]
    bind_conn.close()
    assert bind_conn.closed is True

    stream = TrackingStream()
    stream._close_for_session_exit(error=True)
    assert stream.closed is True
    assert stream.closed_errors == [True]

    counter = [0]
    events: list[str] = []

    async def _value() -> int:
        return 123

    wrapped = CountingAwaitable(
        _value(),
        counter,
        on_start=lambda: events.append("start"),
        on_end=lambda: events.append("end"),
    )
    assert await wrapped == 123
    assert counter == [1]
    assert events == ["start", "end"]

    proxy = CountingClient(FakeWriter())
    proxy.write(b"abc")
    proxy.close()
    assert proxy.calls == ["write", "close"]

    reader = FakeReader(fail=True)
    with pytest.raises(asyncio.IncompleteReadError):
        await reader.readexactly(4)


async def test_shared_sqlspec_base_doubles_happy_and_error_paths() -> None:
    """Verify configurable SQLSpec base doubles cover tx, rollback, savepoint, scripted, and lifecycle paths."""
    tx_sync = TxRecordingSyncNative()
    tx_sync.begin()
    tx_sync.commit()
    tx_sync.begin()
    tx_sync.rollback()
    assert (tx_sync.commits, tx_sync.rollbacks) == (1, 1)

    tx_async = TxRecordingAsyncNative()
    await tx_async.begin()
    await tx_async.commit()
    await tx_async.begin()
    await tx_async.rollback()
    assert (tx_async.commits, tx_async.rollbacks) == (1, 1)

    res_sync = ResettableSyncNative()
    res_sync.reset_session()
    assert res_sync.reset_calls == 1

    res_async = ResettableAsyncNative()
    await res_async.reset_session()
    assert res_async.reset_calls == 1

    assert RollbackOnlySyncConn()._client is not None
    assert RollbackOnlyAsyncConn()._client is not None

    exec_sync = ExecuteOnlySyncConn()
    exec_sync.execute("ROLLBACK")
    assert exec_sync.executed == ["ROLLBACK"]

    exec_async = ExecuteOnlyAsyncConn()
    await exec_async.execute("ROLLBACK")
    assert exec_async.executed == ["ROLLBACK"]

    fail_rb_sync = FailingRollbackSyncConn()
    with pytest.raises(RuntimeError, match="sync rollback failure"):
        fail_rb_sync.rollback()

    fail_rb_async = FailingRollbackAsyncConn()
    with pytest.raises(RuntimeError, match="async rollback failure"):
        await fail_rb_async.rollback()

    sp_sync = SavepointSyncConn()
    sp_sync.savepoint("s1")
    sp_sync.rollback_to_savepoint("s1")
    sp_sync.release_savepoint("s1")
    assert sp_sync.savepoints == [("savepoint", "s1"), ("rollback", "s1"), ("release", "s1")]

    sp_async = SavepointAsyncConn()
    await sp_async.savepoint("s2")
    await sp_async.release_savepoint("s2")
    assert sp_async.savepoints == [("savepoint", "s2"), ("release", "s2")]

    scripted_sync = ScriptedSyncDriver(one_results=[{"k": 1}], many_results=[[{"k": 2}]], execute_results=[3])
    s_cfg = ScriptedSyncConfig(scripted_sync, bind_key="s")
    with s_cfg.provide_session() as drv:
        res = drv.execute("UPDATE t SET x = 1")
        assert isinstance(res, ScriptedResult)
        assert res.rows_affected == 3
        assert drv.select_one_or_none("SELECT 1") == {"k": 1}
        assert drv.select("SELECT 2") == [{"k": 2}]

    failing_scripted = ScriptedAsyncDriver(fail_with=ValueError("injected"))
    a_cfg = ScriptedAsyncConfig(failing_scripted, bind_key="a")
    async with a_cfg.provide_session() as adrv:
        with pytest.raises(ValueError, match="injected"):
            await adrv.execute("DELETE FROM t")

    rec_sync_cfg = RecordingSyncConfig(bind_key="rec")
    with rec_sync_cfg.provide_session() as sess:
        assert isinstance(sess, RecordingSession)
        sess.commit()
    assert rec_sync_cfg.events == ["primary:commit", "primary:exit:None"]

    rec_async_cfg = RecordingAsyncConfig(routing_commit_exc=RuntimeError("route fail"))
    async with rec_async_cfg.provide_routing_session() as rsess:
        with pytest.raises(RuntimeError, match="route fail"):
            rsess.commit()
    assert rec_async_cfg.events == ["routing:commit", "routing:exit:None"]

    fs = FailingSyncSession(RuntimeError("c"), RuntimeError("r"))
    fsc = FailingSyncConfig(fs)
    with fsc.provide_session() as s:
        with pytest.raises(RuntimeError, match="c"):
            s.commit()
        with pytest.raises(RuntimeError, match="r"):
            s.rollback()
    assert fsc.exited is True

    fa = FailingAsyncSession(RuntimeError("ac"), RuntimeError("ar"))
    fac = FailingAsyncConfig(fa)
    async with fac.provide_session() as s:
        with pytest.raises(RuntimeError, match="ac"):
            await s.commit()
        with pytest.raises(RuntimeError, match="ar"):
            await s.rollback()
    assert fac.exited is True

    lifecycle_events: list[str] = []
    lsc = LifecycleSyncPoolConfig("p1", lifecycle_events)
    assert lsc._create_pool() is lsc.pool_handle
    lsc._close_pool()
    lac = LifecycleAsyncPoolConfig("p2", lifecycle_events, fail_create=RuntimeError("no pool"))
    with pytest.raises(RuntimeError, match="no pool"):
        await lac._create_pool()
    assert lifecycle_events == ["create:p1", "close:p1", "create:p2"]

    assert NoTransactionSyncConfig().supports_transactions is False
    assert NoPoolAsyncTestConfig().supports_transactions is False

    dd_sync = FakeDataDictionaryDriver({"tables": [{"name": "users"}], "boom": ValueError("dd fail")})
    assert dd_sync.select_value_or_none("SELECT version()") == "15.4.0"
    assert dd_sync.select("SELECT * FROM tables") == [{"name": "users"}]
    with pytest.raises(ValueError, match="dd fail"):
        dd_sync.select("SELECT * FROM boom")

    dd_async = FakeAsyncDataDictionaryDriver({"cols": [{"name": "id"}]})
    assert await dd_async.select("SELECT * FROM cols") == [{"name": "id"}]

    sync_items = make_sync_items_config(seed_rows=[(1, "one")])
    with sync_items.provide_session() as sess:
        toggle_sync = ToggleRollbackSyncDriver(sess.connection, fail_rollback=True)
        with pytest.raises(RuntimeError, match="sync rollback failed"):
            toggle_sync.rollback()
        lazy_sync = LazySyncStreamDriver(sess.connection)
        it = lazy_sync.select_stream("SELECT * FROM items")
        assert next(it) == {"id": 1, "name": "s-1"}
        it.close()
        assert lazy_sync.closed_count == 1

    async_items = await make_async_items_config(seed_rows=[(1, "one")])
    async with async_items.provide_session() as asess:
        toggle_async = ToggleRollbackAsyncDriver(asess.connection, fail_rollback=True)
        with pytest.raises(RuntimeError, match="async rollback failed"):
            await toggle_async.rollback()
        lazy_async = LazyAsyncStreamDriver(asess.connection)
        ait = lazy_async.select_stream("SELECT * FROM items")
        assert await ait.__anext__() == {"id": 1, "name": "as-1"}
        await ait.aclose()
        assert lazy_async.closed_count == 1


async def test_in_memory_bigquery_and_vendor_adapter_exports() -> None:
    """Verify InMemoryBigQueryEngine, Simulated*CoreDriver, StoreFakeSpannerClient, and vendor simulators."""
    engine = InMemoryBigQueryEngine()
    sync_bq = SimulatedSyncCoreDriver(engine)
    assert sync_bq.execute("CREATE TABLE t (id INT64)") == 0
    assert len(engine.ddl_statements) == 1
    assert sync_bq.execute("MERGE vertebra_kv_store", {"session_id": "s1", "data": b"v"}) == 1
    assert sync_bq.select_one("SELECT * FROM vertebra_kv_store", {"session_id": "s1"})["session_id"] == "s1"
    with pytest.raises(NotFoundError):
        sync_bq.select_one("SELECT * FROM vertebra_kv_store", {"session_id": "missing"})

    async_bq = SimulatedAsyncCoreDriver(engine)
    cur = async_bq.cursor()
    await cur.execute("SELECT * FROM metrics")
    rows = await cur.fetchall()
    assert len(rows) == 2
    await cur.close()

    spanner_store = StoreFakeSpannerClient()
    spanner_store.update_ddl(["CREATE TABLE items (id INT64, name STRING(MAX)) PRIMARY KEY (id)"])
    spanner_store.execute_dml("INSERT INTO items (id, name) VALUES (@id, @name)", '{"id": 1, "name": "ok"}')
    res = spanner_store.query("SELECT id, name FROM items")
    assert res["rows"] == [[1, "ok"]]
    spanner_store.close()

    assert isinstance(FakeSpannerClient(), FakeSpannerClient)
    assert isinstance(ClosableFakeSpannerClient(), FakeSpannerClient)
    assert isinstance(FakeAsyncSpannerClient(), FakeAsyncSpannerClient)
    assert callable(MockBigQueryRestServer)
    assert BigQueryToolClient().dry_run("SELECT 1")["total_bytes_processed"] == 256
    assert TdsWireBuilder.done_token(0, 0, 0)[0] == 0xFD
    assert mysql_packet(1, mysql_ok_packet())[3] == 1
    assert StubSyncOracleClient().closed is False
