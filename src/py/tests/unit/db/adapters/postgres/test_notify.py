"""Unit tests for PostgreSQL native LISTEN/NOTIFY, event hooks, and notification sources."""

import asyncio
import contextlib
import gc
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock
from urllib.parse import urlparse

import pytest

from tests.unit.db.adapters.postgres._doubles.notification_harness import (
    _as_coro,
    _DrainerController,
    _make_direct_client,
    _pg_client_kwargs,
    _pg_error,
    _pg_frame,
    _pg_notification,
    _running_oauth_server,
    _running_pg_server,
    _ScriptedNotificationServer,
    _ServerSession,
    _wait_threading_event,
)
from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresPool,
    FakeDirectClientFactory,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra._postgres import (
    AsyncPostgresClient,
    AsyncPostgresListener,
    AsyncPostgresPool,
    SyncPostgresClient,
    SyncPostgresListener,
    SyncPostgresPool,
)
from vertebra.db import CDCConfig, ChangeFeed, ConnectionFailure, DatabaseError, InterfaceError, OperationalError
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.change_stream import MemoryPostgresCheckpointStore, PostgresChangeConfig
from vertebra.db.adapters.postgres.config import PoolerMode, PostgreSQLConfig
from vertebra.db.adapters.postgres.events import (
    AsyncPostgresNotificationDriver,
    PostgresReplicationDriver,
    SyncPostgresNotificationDriver,
)
from vertebra.db.adapters.postgres.notify import (
    AsyncPostgresNotificationSource,
    PostgresNotifyConfig,
    SyncPostgresNotificationSource,
)
from vertebra.db.adapters.postgres.types import PostgresReplicationRecord
from vertebra.db.driver import (
    AsyncNotificationSource,
    DataError,
    NotificationEvent,
    NotSupportedError,
    SyncNotificationSource,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json


def test_pooled_mode_without_direct_dsn_rejects_event_streams() -> None:
    """LISTEN/NOTIFY and logical replication require ``direct_dsn`` when primary uses transaction pooling."""
    pooled_cfg = PostgreSQLConfig(
        dsn="postgresql://pooler.internal:6432/appdb",
        pooler_mode="transaction",
    )
    drv = AsyncPostgreSQLDriver(pooled_cfg, pool=FakeAsyncPostgresPool())
    with pytest.raises(ImproperConfigurationError):
        drv.listen_notifications()
    with pytest.raises(ImproperConfigurationError):
        drv.open_replication(PostgresChangeConfig(slot="vtb_slot", publication="vtb_pub"))


@pytest.mark.anyio
async def test_async_notifications_dial_direct_and_close_on_driver_shutdown() -> None:
    """Notification source dials a dedicated direct connection and cleans up on driver close."""
    cluster = FakePostgresCluster()
    pool = FakeAsyncPostgresPool(cluster, max_size=2)
    direct_factory = FakeDirectClientFactory(cluster)
    cfg = PostgreSQLConfig(
        dsn="postgresql://pooler.internal:6432/appdb",
        direct_dsn="postgresql://primary.internal:5432/appdb",
        pooler_mode="transaction",
    )
    drv = AsyncPostgreSQLDriver(cfg, pool=pool, client_factory=direct_factory)
    assert isinstance(drv, PostgresReplicationDriver)

    source = drv.listen_notifications()
    await source.subscribe(["orders"])
    stream = source.listen()

    async def _next_event() -> NotificationEvent:
        return await anext(stream)

    recv_task = asyncio.create_task(_next_event())
    while not cluster.listeners:
        await asyncio.sleep(0)
    await source.publish("orders", "created-1")
    received = await recv_task
    assert received.channel == "orders"
    assert received.payload == b"created-1"
    assert pool.acquire_calls == 1
    assert len(direct_factory.opened_clients) == 1
    assert direct_factory.dialed_kwargs[0]["host"] == "primary.internal"
    assert len(drv._events) == 1

    await drv.close()
    assert len(drv._events) == 0
    assert direct_factory.opened_clients[0].closed is True
    assert pool.closed is True


@pytest.mark.anyio
async def test_async_replication_stream_checkpoints_and_closes_on_driver_shutdown() -> None:
    """Replication source fetches identity, streams WAL frames, saves CAS checkpoints, and closes on teardown."""
    cluster = FakePostgresCluster()
    cluster.set_replication_identity("cdc_slot", "cdc_pub", fingerprint="fp-v1")
    cluster.enqueue_replication_records(
        PostgresReplicationRecord(kind="begin", payload={"xid": 42}),
        PostgresReplicationRecord(kind="insert", payload={"table": "orders", "row": {"id": 1}}),
        PostgresReplicationRecord(kind="commit", payload={"xid": 42}, commit_end_lsn=1024),
    )
    pool = FakeAsyncPostgresPool(cluster, max_size=2)
    direct_factory = FakeDirectClientFactory(cluster)
    cfg = PostgreSQLConfig(
        dsn="postgresql://pooler.internal:6432/appdb",
        direct_dsn="postgresql://primary.internal:5432/appdb",
        pooler_mode="transaction",
    )
    drv = AsyncPostgreSQLDriver(cfg, pool=pool, client_factory=direct_factory)
    store = MemoryPostgresCheckpointStore()
    change_cfg = PostgresChangeConfig(slot="cdc_slot", publication="cdc_pub", reconnect=False)

    cdc = drv.open_replication(change_cfg, store)
    events = [evt async for evt in cdc]
    assert [evt.operation for evt in events] == ["begin", "insert", "commit"]
    assert events[1].payload["table"] == "orders"
    await cdc.acknowledge(events[-1].payload["commit_end_lsn"])
    assert cdc.checkpoint is not None
    assert cdc.checkpoint.commit_end_lsn == 1024
    assert pool.acquire_calls == 0
    assert len(direct_factory.opened_clients) == 2
    assert direct_factory.opened_clients[0].closed is True

    await drv.close()
    assert direct_factory.opened_clients[1].closed is True
    assert len(drv._events) == 0


@pytest.mark.anyio
async def test_sync_driver_supports_event_hooks_and_deterministic_close() -> None:
    """``SyncPostgreSQLDriver`` exposes dedicated async event hooks and closes tracked sessions cleanly."""
    cluster = FakePostgresCluster()
    pool = FakeSyncPostgresPool(cluster, max_size=2)
    direct_factory = FakeDirectClientFactory(cluster)
    drv = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool, client_factory=direct_factory)

    listener = await drv._open_notification_listener(["alerts"])
    await drv._publish_notification("alerts", "ping")
    frame = await listener.next()
    assert frame is not None
    assert frame[1] == "alerts"
    assert frame[2] == b"ping"
    assert len(drv._events) == 1

    await drv._events.close_all()
    assert listener.closed is True
    assert direct_factory.opened_clients[0].closed is True
    drv.close()
    assert pool.closed is True


async def _exercise_active_listener(
    client: SyncPostgresClient | AsyncPostgresClient,
    srv: _ScriptedNotificationServer,
    *,
    startup_gate: tuple[threading.Event, threading.Event] | None,
    entered_audit_listen: threading.Event,
    hold_audit_ready: threading.Event,
) -> None:
    """Drive open_listener, delivery, subscribe/unsubscribe gating, duplicate next(), and aclose()."""
    ticks = 0
    ticking = True

    async def _ticker() -> None:
        nonlocal ticks
        while ticking:
            ticks += 1
            await asyncio.sleep(0)

    ticker_task = asyncio.create_task(_ticker())
    try:
        open_coro = client.open_listener(["orders", "orders"])
        if startup_gate is not None:
            entered_evt, release_evt = startup_gate
            open_task = asyncio.create_task(_as_coro(open_coro))
            assert await _wait_threading_event(entered_evt, timeout=3.0)
            while ticks < 2:
                await asyncio.sleep(0)
            release_evt.set()
            listener = await open_task
        else:
            listener = await open_coro
        async with listener:
            ticking = False
            await ticker_task
            if startup_gate is not None:
                assert ticks >= 2
            assert isinstance(listener, AsyncPostgresListener)
            assert "AsyncPostgresListener" in repr(listener)
            closed_open = listener.closed
            assert closed_open is False

            lsess = srv.session(-1)
            assert lsess.queries == ['LISTEN "orders"']

            lsess.push_notification(7101, "orders", b"order-created")
            assert await listener.next() == (7101, "orders", b"order-created", False)

            sub_task = asyncio.create_task(_as_coro(listener.subscribe(["audit", "audit"])))
            assert await _wait_threading_event(entered_audit_listen, timeout=3.0)
            await asyncio.sleep(0)
            assert not sub_task.done()
            hold_audit_ready.set()
            assert await sub_task is None

            lsess.push_notification(7103, "audit", b"audit-recorded")
            assert await listener.next() == (7102, "orders", b"during-listen", False)
            assert await listener.next() == (7103, "audit", b"audit-recorded", False)

            await listener.subscribe(["Order$Items"])
            assert lsess.queries[-1] == 'LISTEN "Order$Items"'

            bad_listener: Any = listener
            with pytest.raises(DataError):
                await listener.subscribe([""])
            with pytest.raises(DataError):
                await listener.subscribe(['odd"chan'])
            with pytest.raises(TypeError):
                await bad_listener.subscribe("orders")
            with pytest.raises(DataError):
                await listener.unsubscribe(["bad;drop"])
            with pytest.raises(TypeError):
                await bad_listener.unsubscribe(123)
            closed_after_errors = listener.closed
            assert closed_after_errors is False

            await listener.unsubscribe(["orders", "Order$Items", "never_seen"])
            assert 'UNLISTEN "orders"' in lsess.queries
            assert 'UNLISTEN "Order$Items"' in lsess.queries

            primary_started = asyncio.Event()
            primary_wait = asyncio.create_task(_as_coro(listener.next(), primary_started))
            await asyncio.wait_for(primary_started.wait(), timeout=2.0)
            with pytest.raises(InterfaceError):
                await listener.next()
            assert not primary_wait.done()

            lsess.push_notification(7104, "audit", b"still-waiting")
            assert await primary_wait == (7104, "audit", b"still-waiting", False)

            closing_started = asyncio.Event()
            closing_wait = asyncio.create_task(_as_coro(listener.next(), closing_started))
            await asyncio.wait_for(closing_started.wait(), timeout=2.0)
            await listener.aclose()
            assert listener.closed is True
            assert await closing_wait is None

        assert listener.closed is True
    finally:
        ticking = False
        if startup_gate is not None:
            startup_gate[1].set()
        if not ticker_task.done():
            await ticker_task


@pytest.mark.parametrize("client_kind", ("sync", "async"))
@pytest.mark.parametrize("pooler_mode", ("transaction", "statement", "auto"))
def test_native_listener_pooler_mode_rejected_before_dial(
    client_kind: str,
    pooler_mode: str,
) -> None:
    """Reject non-direct/session pooler modes with InterfaceError and zero standalone socket accepts."""
    with _running_pg_server() as srv:
        if client_kind == "sync":
            pool = SyncPostgresPool(**_pg_client_kwargs(srv.port), pooler_mode=pooler_mode, min_size=1, max_size=1)
            client = pool.acquire()
            try:
                assert srv.accept_count == 1

                async def _attempt_sync() -> None:
                    with pytest.raises(InterfaceError, match=pooler_mode):
                        await client.open_listener(["orders"])

                asyncio.run(_attempt_sync())
                assert srv.accept_count == 1
            finally:
                client.close()
                pool.close()
        else:

            async def _attempt_async() -> None:
                apool = AsyncPostgresPool(
                    **_pg_client_kwargs(srv.port), pooler_mode=pooler_mode, min_size=1, max_size=1
                )
                aclient = await apool.acquire()
                try:
                    assert srv.accept_count == 1
                    with pytest.raises(InterfaceError, match=pooler_mode):
                        await aclient.open_listener(["orders"])
                    assert srv.accept_count == 1
                finally:
                    await aclient.close()
                    await apool.close()

            asyncio.run(_attempt_async())


@pytest.mark.parametrize("client_kind", ("sync", "async"))
@pytest.mark.parametrize(
    ("channels", "queue_capacity", "reconnect", "expected_exc"),
    (
        (["orders"], True, False, TypeError),
        (["orders"], False, False, TypeError),
        (["orders"], "16", False, TypeError),
        (["orders"], 0, False, InterfaceError),
        (["orders"], -4, False, InterfaceError),
        (["orders"], 2**80, False, InterfaceError),
        (["orders"], 16, 1, TypeError),
        ("orders", 16, False, TypeError),
        (b"orders", 16, False, TypeError),
        ({"orders": 1}, 16, False, TypeError),
        ([123], 16, False, TypeError),
        ([""], 16, False, DataError),
        (["a" * 64], 16, False, DataError),
        (["\u00e9" * 32], 16, False, DataError),
        (["orders", "bad;drop"], 16, False, DataError),
    ),
)
def test_native_listener_rejects_invalid_arguments_before_dial(
    client_kind: str,
    channels: Any,
    queue_capacity: Any,
    reconnect: Any,
    expected_exc: type[BaseException],
) -> None:
    """Validate queue_capacity, reconnect, and channel identifiers synchronously before dialing."""
    with _running_pg_server() as srv:
        client: Any = _make_direct_client(client_kind, srv.port)

        async def _run() -> None:
            with pytest.raises(expected_exc):
                await client.open_listener(
                    channels,
                    queue_capacity=queue_capacity,
                    reconnect=reconnect,
                )

        asyncio.run(_run())
        assert srv.accept_count == 0


@pytest.mark.parametrize("client_kind", ("sync", "async"))
def test_native_listener_requires_running_loop_closed_client_check_and_standalone_lifetime(
    client_kind: str,
) -> None:
    """Verify no-loop RuntimeError, closed-client InterfaceError, and standalone listener lifetime."""
    with _running_pg_server() as srv:
        no_loop_client = _make_direct_client(client_kind, srv.port)
        with pytest.raises(RuntimeError):
            no_loop_client.open_listener(["orders"])
        assert srv.accept_count == 0

        if client_kind == "sync":
            raw_sync = SyncPostgresClient(**_pg_client_kwargs(srv.port))
            raw_sync.close()

            async def _closed_sync() -> None:
                with pytest.raises(InterfaceError):
                    await raw_sync.open_listener(["orders"])

            asyncio.run(_closed_sync())
            assert srv.accept_count == 0

            pool = SyncPostgresPool(**_pg_client_kwargs(srv.port), min_size=0, max_size=1)
            leased = pool.acquire()

            async def _standalone_sync() -> None:
                listener = await leased.open_listener(["orders"])
                assert isinstance(listener, AsyncPostgresListener)
                assert srv.accept_count == 2
                res = await asyncio.to_thread(leased.query, "SELECT 1")
                assert res.rows == ((1,),)
                await asyncio.to_thread(leased.close)
                await asyncio.to_thread(pool.close)
                assert listener.closed is False
                srv.session(-1).push_notification(6101, "orders", b"independent-sync")
                assert await listener.next() == (6101, "orders", b"independent-sync", False)
                await listener.aclose()
                assert listener.closed is True

            asyncio.run(_standalone_sync())
            assert srv.wait_for_live_connections(0, timeout=2.0)

        else:

            async def _closed_and_standalone_async() -> None:
                raw_async = AsyncPostgresClient(**_pg_client_kwargs(srv.port))
                await raw_async.close()
                with pytest.raises(InterfaceError):
                    await raw_async.open_listener(["orders"])
                assert srv.accept_count == 0

                apool = AsyncPostgresPool(**_pg_client_kwargs(srv.port), min_size=0, max_size=1)
                aleased = await apool.acquire()
                listener = await aleased.open_listener(["orders"])
                assert isinstance(listener, AsyncPostgresListener)
                assert srv.accept_count == 2
                qres = await aleased.query("SELECT 1")
                assert qres.rows == ((1,),)
                await aleased.close()
                await apool.close()
                assert listener.closed is False
                srv.session(-1).push_notification(6102, "orders", b"independent-async")
                assert await listener.next() == (6102, "orders", b"independent-async", False)
                await listener.aclose()
                assert listener.closed is True

            asyncio.run(_closed_and_standalone_async())
            assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize("client_kind", ("sync", "async"))
@pytest.mark.parametrize("pooler_mode", ("direct", "session"))
def test_native_listener_delivery_subscribe_unsubscribe_duplicate_next_and_context(
    client_kind: str,
    pooler_mode: str,
) -> None:
    """Verify push delivery, ReadyForQuery subscribe/unsubscribe gating, quoted names, and single-waiter next()."""
    use_gate = client_kind == "sync" and pooler_mode == "direct"
    startup_gate = (threading.Event(), threading.Event()) if use_gate else None
    hold_audit_ready = threading.Event()
    entered_audit_listen = threading.Event()
    pool_released = threading.Event()

    def _on_query(sess: _ServerSession, sql: str) -> bool:
        if sql == 'LISTEN "audit"':
            sess.send_raw(_pg_notification(7102, "orders", b"during-listen"))
            entered_audit_listen.set()
            assert hold_audit_ready.wait(timeout=3.0)
            sess.send_raw(_pg_frame(b"C", b"LISTEN\x00") + _pg_frame(b"Z", b"I"))
            return True
        return False

    def _startup_hook(idx: int, _conn: socket.socket) -> bytes | None:
        if use_gate and idx == 1 and startup_gate is not None:
            startup_gate[1].set()
        return None

    with _running_pg_server(
        startup_gate=startup_gate,
        startup_hook=_startup_hook,
        query_hook=_on_query,
    ) as srv:
        if client_kind == "sync":
            pool = SyncPostgresPool(**_pg_client_kwargs(srv.port), pooler_mode=pooler_mode, min_size=1, max_size=1)
            sync_client = pool.acquire()
            if startup_gate is not None:
                startup_gate[0].clear()
                startup_gate[1].clear()
            _ = pool_released
            try:
                asyncio.run(
                    _exercise_active_listener(
                        sync_client,
                        srv,
                        startup_gate=startup_gate,
                        entered_audit_listen=entered_audit_listen,
                        hold_audit_ready=hold_audit_ready,
                    )
                )
            finally:
                sync_client.close()
                pool.close()
        else:

            async def _run_async() -> None:
                apool = AsyncPostgresPool(
                    **_pg_client_kwargs(srv.port), pooler_mode=pooler_mode, min_size=1, max_size=1
                )
                aclient = await apool.acquire()
                try:
                    await _exercise_active_listener(
                        aclient,
                        srv,
                        startup_gate=None,
                        entered_audit_listen=entered_audit_listen,
                        hold_audit_ready=hold_audit_ready,
                    )
                finally:
                    await aclient.close()
                    await apool.close()

            asyncio.run(_run_async())

        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    "cancel_mode",
    ("drainer_drop_first", "task_cancel_while_paused", "resume_after_next_created"),
)
def test_native_listener_cancelled_next_retains_frame_order_and_gap(cancel_mode: str) -> None:
    """Verify Tokio-wait and paused-drainer cancelled next() preserve exact f1, f2 order and reconnected_gap."""
    with _running_pg_server() as srv:
        loop = asyncio.new_event_loop()
        drainer_ctl = _DrainerController(loop)
        try:

            async def _run() -> None:
                client = AsyncPostgresClient(**_pg_client_kwargs(srv.port))
                listener = await client.open_listener(["orders"], reconnect=True)
                try:
                    idle_started = asyncio.Event()
                    idle_task = asyncio.create_task(_as_coro(listener.next(), idle_started))
                    await asyncio.wait_for(idle_started.wait(), timeout=2.0)
                    idle_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await idle_task

                    unawaited: Awaitable[tuple[int, str, bytes, bool] | None] | None = listener.next()
                    assert unawaited is not None
                    unawaited = None
                    gc.collect()

                    srv.session(0).push_notification(8100, "orders", b"after-idle-cancel")
                    assert await listener.next() == (8100, "orders", b"after-idle-cancel", False)

                    srv.session(0).close_from_peer()
                    assert await srv.wait_for_accept_count_async(2, timeout=3.0)
                    reconnected_sess = srv.session(1)
                    assert await reconnected_sess.wait_for_query_count_async(1, timeout=3.0)
                    assert reconnected_sess.queries == ['LISTEN "orders"']

                    drainer_ctl.pause()
                    first_started = asyncio.Event()
                    first_next = asyncio.create_task(_as_coro(listener.next(), first_started))
                    await asyncio.wait_for(first_started.wait(), timeout=2.0)

                    reconnected_sess.send_raw(
                        _pg_notification(8101, "orders", b"gap-f1") + _pg_notification(8102, "orders", b"steady-f2")
                    )
                    assert await drainer_ctl.wait_until_signaled(timeout=2.0)

                    first_next.cancel()
                    if cancel_mode == "drainer_drop_first":
                        drainer_ctl.drain_once()
                        drainer_ctl.resume()
                        with pytest.raises(asyncio.CancelledError):
                            await first_next
                        assert listener.closed is False
                        f1 = await listener.next()
                        f2 = await listener.next()
                    elif cancel_mode == "task_cancel_while_paused":
                        with pytest.raises(asyncio.CancelledError):
                            await first_next
                        drainer_ctl.resume()
                        await asyncio.sleep(0)
                        assert listener.closed is False
                        f1 = await listener.next()
                        f2 = await listener.next()
                    else:
                        with pytest.raises(asyncio.CancelledError):
                            await first_next
                        second_started = asyncio.Event()
                        second_next = asyncio.create_task(_as_coro(listener.next(), second_started))
                        await asyncio.wait_for(second_started.wait(), timeout=2.0)
                        drainer_ctl.resume()
                        f1 = await second_next
                        f2 = await listener.next()

                    assert listener.closed is False
                    assert f1 == (8101, "orders", b"gap-f1", True)
                    assert f2 == (8102, "orders", b"steady-f2", False)
                finally:
                    drainer_ctl.resume()
                    await listener.aclose()
                    await client.close()

            loop.run_until_complete(_run())
        finally:
            loop.close()

        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_native_listener_closed_state() -> None:
    """Verify read-only closed snapshot across active, reconnect backoff, EOF, overflow, 28P01, and aclose()."""

    async def _run_active_backoff_and_aclose() -> None:
        allow_reconnect = threading.Event()
        entered_second_startup = threading.Event()

        def _startup_gate(idx: int, _conn: socket.socket) -> bytes | None:
            if idx == 2:
                entered_second_startup.set()
                allow_reconnect.wait(timeout=3.0)
            return None

        with _running_pg_server(startup_hook=_startup_gate) as srv:
            client = SyncPostgresClient(**_pg_client_kwargs(srv.port))
            listener = await client.open_listener(["orders"], reconnect=True)
            listener_any: Any = listener
            with pytest.raises(AttributeError):
                listener_any.closed = False
            with pytest.raises(AttributeError):
                listener_any.extra_attr = 1

            baseline_queries = list(srv.session(0).queries)
            closed_first = listener.closed
            assert closed_first is False
            closed_second = listener.closed
            assert closed_second is False
            assert srv.session(0).queries == baseline_queries

            srv.session(0).close_from_peer()
            assert await _wait_threading_event(entered_second_startup, timeout=3.0)
            closed_reconnecting = listener.closed
            assert closed_reconnecting is False
            allow_reconnect.set()

            reconnected = srv.session(1)
            assert await reconnected.wait_for_query_count_async(1, timeout=3.0)
            reconnected.push_notification(9101, "orders", b"recovered")
            assert await listener.next() == (9101, "orders", b"recovered", True)
            closed_recovered = listener.closed
            assert closed_recovered is False

            close_task = asyncio.create_task(_as_coro(listener.aclose()))
            close_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await close_task

            assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)
            deadline = time.monotonic() + 2.0
            while not listener.closed and time.monotonic() < deadline:
                await asyncio.sleep(0)
            assert listener.closed is True

            await listener.aclose()
            assert listener.closed is True
            await listener.aclose()
            assert listener.closed is True
            assert await listener.next() is None
            client.close()

    async def _run_clean_eof() -> None:
        with _running_pg_server() as srv:
            client = AsyncPostgresClient(**_pg_client_kwargs(srv.port))
            listener = await client.open_listener(["orders"], reconnect=False)
            closed_before_eof = listener.closed
            assert closed_before_eof is False
            srv.session(0).close_from_peer()
            with pytest.raises(ConnectionFailure):
                await listener.next()
            assert listener.closed is True
            assert srv.accept_count == 1
            await listener.aclose()
            assert listener.closed is True
            await client.close()

    async def _run_overflow_with_reconnect_true() -> None:
        with _running_pg_server() as srv:
            client = AsyncPostgresClient(**_pg_client_kwargs(srv.port))
            listener = await client.open_listener(
                ["orders"],
                queue_capacity=2,
                reconnect=True,
            )
            closed_before_overflow = listener.closed
            assert closed_before_overflow is False
            srv.session(0).send_raw(
                _pg_notification(9201, "orders", b"one")
                + _pg_notification(9202, "orders", b"two")
                + _pg_notification(9203, "orders", b"three")
            )
            assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)
            deadline = time.monotonic() + 2.0
            while not listener.closed and time.monotonic() < deadline:
                await asyncio.sleep(0)
            assert listener.closed is True
            with pytest.raises(OperationalError, match="overflow"):
                await listener.next()
            await asyncio.sleep(0)
            assert srv.accept_count == 1
            await listener.aclose()
            assert listener.closed is True
            await client.close()

    async def _run_auth_28p01_terminal() -> None:
        def _reject_second_auth(idx: int, _conn: socket.socket) -> bytes | None:
            if idx >= 2:
                return _pg_error("FATAL", "28P01", "password authentication failed")
            return None

        with _running_pg_server(startup_hook=_reject_second_auth) as srv:
            client = AsyncPostgresClient(**_pg_client_kwargs(srv.port))
            listener = await client.open_listener(["orders"], reconnect=True)
            closed_before_auth_fail = listener.closed
            assert closed_before_auth_fail is False
            srv.session(0).close_from_peer()
            with pytest.raises(DatabaseError) as exc_info:
                await listener.next()
            err_any: Any = exc_info.value
            assert err_any.sqlstate == "28P01"
            assert listener.closed is True
            assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)
            await asyncio.sleep(0)
            assert srv.accept_count == 2
            await listener.aclose()
            assert listener.closed is True
            await client.close()

    asyncio.run(_run_active_backoff_and_aclose())
    asyncio.run(_run_clean_eof())
    asyncio.run(_run_overflow_with_reconnect_true())
    asyncio.run(_run_auth_28p01_terminal())


def test_native_listener_reconnect_token_refresh_mid_subscribe_and_cancel_cleanup() -> None:
    """Verify OAuth2 token refresh across idle/mid-subscribe drops and zero leaked sockets on cancellation."""
    drop_audit_once = {"done": False}

    def _query_hook(sess: _ServerSession, sql: str) -> bool:
        if sql == 'LISTEN "audit"' and not drop_audit_once["done"]:
            drop_audit_once["done"] = True
            sess.close_from_peer()
            return True
        return False

    with (
        _running_oauth_server(expires_in=1, refresh_window_s=0.2) as oauth,
        _running_pg_server(require_cleartext_password=True, query_hook=_query_hook) as srv,
    ):

        async def _run_token_refresh_and_mid_subscribe() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="iam-user@example.com",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
                enable_iam_auth=True,
                iam_auth_options={
                    "client_id": "vtb-test-client",
                    "client_secret": "vtb-test-secret",
                    "refresh_token": "vtb-refresh-token",
                    "token_uri": f"http://127.0.0.1:{oauth.port}/token",
                    "refresh_skew_ms": "850",
                    "proxy_policy": "direct",
                },
            )
            listener = await client.open_listener(["orders", "stale"], reconnect=True)
            try:
                assert srv.session(0).password == "iam-token-v1"
                assert srv.session(0).queries == ['LISTEN "orders"', 'LISTEN "stale"']

                await listener.unsubscribe(["stale"])
                assert srv.session(0).queries[-1] == 'UNLISTEN "stale"'

                await oauth.wait_until_current_token_expired()
                srv.session(0).close_from_peer()
                assert await srv.wait_for_accept_count_async(2, timeout=3.0)
                sess2 = srv.session(1)
                assert await sess2.wait_for_query_count_async(1, timeout=3.0)
                assert sess2.password == "iam-token-v2"
                assert sess2.queries == ['LISTEN "orders"']

                sess2.send_raw(
                    _pg_notification(9501, "orders", b"after-idle-drop")
                    + _pg_notification(9502, "orders", b"steady-after-idle")
                )
                assert await listener.next() == (9501, "orders", b"after-idle-drop", True)
                assert await listener.next() == (9502, "orders", b"steady-after-idle", False)

                await oauth.wait_until_current_token_expired()
                await listener.subscribe(["audit"])
                assert listener.closed is False
                assert srv.accept_count == 3
                sess3 = srv.session(2)
                assert sess3.password == "iam-token-v3"
                assert sess3.queries == ['LISTEN "orders"', 'LISTEN "audit"']

                sess3.push_notification(9503, "audit", b"after-mid-sub-drop")
                assert await listener.next() == (9503, "audit", b"after-mid-sub-drop", True)
            finally:
                await listener.aclose()
                await client.close()

        asyncio.run(_run_token_refresh_and_mid_subscribe())
        assert oauth.issue_count == 3
        assert srv.wait_for_live_connections(0, timeout=2.0)

    with _running_pg_server() as cancel_srv:
        loop = asyncio.new_event_loop()
        drainer_ctl = _DrainerController(loop)
        try:

            async def _run_cancelled_open_and_backoff() -> None:
                client = SyncPostgresClient(**_pg_client_kwargs(cancel_srv.port))
                warm = await client.open_listener([])
                await warm.aclose()
                assert cancel_srv.wait_for_live_connections(0, timeout=2.0)

                drainer_ctl.pause()
                open_task = asyncio.create_task(_as_coro(client.open_listener(["orders"])))
                assert await cancel_srv.wait_for_accept_count_async(2, timeout=3.0)
                assert await drainer_ctl.wait_until_signaled(timeout=2.0)

                open_task.cancel()
                drainer_ctl.resume()
                with pytest.raises(asyncio.CancelledError):
                    await open_task
                assert cancel_srv.wait_for_live_connections(0, timeout=2.0)

                backoff_listener = await client.open_listener(["orders"], reconnect=True)
                cancel_srv.stop_accepting_and_drop_all()
                assert await asyncio.to_thread(cancel_srv.wait_for_live_connections, 0, timeout=2.0)
                await asyncio.sleep(0)
                closed_before_cancel = backoff_listener.closed
                assert closed_before_cancel is False

                backoff_started = asyncio.Event()
                backoff_wait = asyncio.create_task(_as_coro(backoff_listener.next(), backoff_started))
                await asyncio.wait_for(backoff_started.wait(), timeout=2.0)
                backoff_wait.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await backoff_wait
                closed_after_cancel = backoff_listener.closed
                assert closed_after_cancel is False

                started = time.monotonic()
                await backoff_listener.aclose()
                elapsed = time.monotonic() - started
                assert elapsed < 0.25
                assert backoff_listener.closed is True
                client.close()

            loop.run_until_complete(_run_cancelled_open_and_backoff())
        finally:
            loop.close()

        assert cancel_srv.wait_for_live_connections(0, timeout=2.0)


def _expected_evt(
    channel: str, payload: bytes, sender_id: str | int, *, reconnected: bool = False
) -> NotificationEvent:
    """Build an expected PostgreSQL NotificationEvent for at_most_once delivery assertions."""
    return NotificationEvent(
        channel=channel,
        payload=payload,
        sender_id=str(sender_id),
        metadata={"reconnected": reconnected, "delivery": "at_most_once"},
    )


class NativeNotificationDriverPort:
    """Typed notification driver port backed by real SyncPostgresPool and AsyncPostgresClient sessions."""

    __slots__ = ("_config", "_listener_clients", "_publish_calls", "_query_pool")

    def __init__(self, config: PostgreSQLConfig) -> None:
        """Initialize a native SyncPostgresPool for pg_notify and standalone listener dial parameters."""
        self._config = config
        parsed = urlparse(config.dsn)
        mode = "transaction" if config.pgbouncer else config.pooler_mode
        kwargs = _pg_client_kwargs(
            parsed.port or 5432,
            host=parsed.hostname or "127.0.0.1",
            database=parsed.path.lstrip("/") or "appdb",
        )
        self._query_pool = SyncPostgresPool(**kwargs, pooler_mode=mode, min_size=0, max_size=config.max_size)
        self._listener_clients: list[AsyncPostgresClient] = []
        self._publish_calls = 0

    @property
    def config(self) -> PostgreSQLConfig:
        """Return the active PostgreSQLConfig inspected by AsyncPostgresNotificationSource."""
        return self._config

    @property
    def publish_calls(self) -> int:
        """Return the total count of _publish_notification executions."""
        return self._publish_calls

    def select_one(self) -> int:
        """Execute SELECT 1 on the max_size-bounded query pool to verify non-starvation."""
        leased = self._query_pool.acquire()
        try:
            val = leased.query("SELECT 1", timeout=5.0).rows[0][0]
            assert isinstance(val, int)
            return val
        finally:
            leased.close()

    async def aclose(self) -> None:
        """Close all standalone listener clients and drain the synchronous query pool."""
        clients = list(self._listener_clients)
        self._listener_clients.clear()
        for client in clients:
            await client.close()
        await asyncio.to_thread(self._query_pool.close)

    async def _open_notification_listener(
        self,
        channels: Sequence[str],
        *,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> AsyncPostgresListener:
        """Derive direct connection coordinates and open a standalone AsyncPostgresListener."""
        parsed = urlparse(self._config.derive_direct_config().dsn)
        client = AsyncPostgresClient(
            **_pg_client_kwargs(
                parsed.port or 5432,
                host=parsed.hostname or "127.0.0.1",
                database=parsed.path.lstrip("/") or "appdb",
            )
        )
        self._listener_clients.append(client)
        return await client.open_listener(channels, queue_capacity=queue_capacity, reconnect=reconnect)

    async def _publish_notification(self, channel: str, payload: str) -> None:
        """Offload parameterized SELECT pg_notify($1, $2) execution onto SyncPostgresPool."""
        self._publish_calls += 1
        await asyncio.to_thread(self._publish_sync, channel, payload)

    def _publish_sync(self, channel: str, payload: str) -> None:
        """Acquire a transient SyncPostgresClient lease and emit parameterized pg_notify."""
        leased = self._query_pool.acquire()
        try:
            leased.query("SELECT pg_notify($1, $2)", (channel, payload), timeout=10.0)
        finally:
            leased.close()


class NativeSyncNotificationDriverPort:
    """Typed sync notification driver port backed by real SyncPostgresPool and SyncPostgresClient sessions."""

    __slots__ = ("_config", "_control_client", "_open_calls", "_publish_calls", "_query_pool")

    def __init__(self, config: PostgreSQLConfig) -> None:
        """Initialize a native SyncPostgresPool for pg_notify and standalone sync listener dials."""
        self._config = config
        parsed = urlparse(config.dsn)
        mode = "transaction" if config.pgbouncer else config.pooler_mode
        kwargs = _pg_client_kwargs(
            parsed.port or 5432,
            host=parsed.hostname or "127.0.0.1",
            database=parsed.path.lstrip("/") or "appdb",
        )
        self._query_pool = SyncPostgresPool(**kwargs, pooler_mode=mode, min_size=0, max_size=config.max_size)
        self._control_client: SyncPostgresClient | None = None
        self._open_calls = 0
        self._publish_calls = 0

    @property
    def config(self) -> PostgreSQLConfig:
        """Return the active PostgreSQLConfig inspected by SyncPostgresNotificationSource."""
        return self._config

    @property
    def open_calls(self) -> int:
        """Return the total count of _open_sync_notification_listener executions."""
        return self._open_calls

    @property
    def publish_calls(self) -> int:
        """Return the total count of _publish_notification_sync executions."""
        return self._publish_calls

    def connect_control(self) -> None:
        """Open a single direct SyncPostgresClient used to spawn standalone sync listeners."""
        if self._control_client is None:
            parsed = urlparse(self._config.derive_direct_config().dsn)
            client = SyncPostgresClient(
                **_pg_client_kwargs(
                    parsed.port or 5432,
                    host=parsed.hostname or "127.0.0.1",
                    database=parsed.path.lstrip("/") or "appdb",
                )
            )
            client.connect()
            self._control_client = client

    def close(self) -> None:
        """Close the control sync client and drain the synchronous query pool."""
        if self._control_client is not None:
            self._control_client.close()
            self._control_client = None
        self._query_pool.close()

    def _open_sync_notification_listener(
        self,
        channels: Sequence[str],
        *,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> SyncPostgresListener:
        """Derive direct connection coordinates and open a standalone SyncPostgresListener."""
        self._open_calls += 1
        self.connect_control()
        assert self._control_client is not None
        return self._control_client.open_sync_listener(
            channels,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def _publish_notification_sync(self, channel: str, payload: str) -> None:
        """Acquire a transient SyncPostgresClient lease and emit parameterized pg_notify."""
        self._publish_calls += 1
        leased = self._query_pool.acquire()
        try:
            leased.query("SELECT pg_notify($1, $2)", (channel, payload), timeout=10.0)
        finally:
            leased.close()


def test_notification_source_end_to_end_publish_subscribe_reuse_and_reconnect() -> None:
    """Verify protocol-typed publish, dynamic subscribe/unsubscribe, max_size=1 non-starvation, reuse, and reconnect."""
    with _running_pg_server() as srv:

        async def _run() -> None:
            drainer_ctl = _DrainerController(asyncio.get_running_loop())
            cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            try:
                async with AsyncPostgresNotificationSource(
                    port,
                    PostgresNotifyConfig(channel="default_events"),
                    reconnect=True,
                ) as source:
                    assert isinstance(source, AsyncNotificationSource)
                    assert source.subscribed_channels == []
                    assert source.change_feed is None

                    received: list[NotificationEvent] = []
                    stream_opened = asyncio.Event()
                    got_event = asyncio.Event()
                    stop_after = 3

                    async def _consume_three() -> None:
                        stream = source.listen()
                        stream_opened.set()
                        async for evt in stream:
                            received.append(evt)
                            got_event.set()
                            if len(received) >= stop_after:
                                break

                    consumer = asyncio.create_task(_consume_three())
                    await stream_opened.wait()
                    assert await srv.wait_for_accept_count_async(1, timeout=3.0)
                    listener_sess = srv.session(0)
                    assert listener_sess.queries == []

                    assert await asyncio.to_thread(concrete_port.select_one) == 1
                    publisher_pid = srv.session(1).pid

                    await source.publish("default_events", "unsubscribed-default")
                    await source.publish("orders", "unsubscribed-orders")

                    await source.subscribe(["orders", "orders", "audit"])
                    assert source.subscribed_channels == ["orders", "audit"]
                    assert await listener_sess.wait_for_query_count_async(2, timeout=3.0)
                    assert listener_sess.queries == ['LISTEN "orders"', 'LISTEN "audit"']

                    got_event.clear()
                    await source.publish("orders", "hello-utf8")
                    await asyncio.wait_for(got_event.wait(), timeout=3.0)
                    assert received[-1] == _expected_evt("orders", b"hello-utf8", publisher_pid)

                    got_event.clear()
                    await source.publish("audit", b"\x00\xff\xfe\x80")
                    await asyncio.wait_for(got_event.wait(), timeout=3.0)
                    assert received[-1] == _expected_evt("audit", b"\x00\xff\xfe\x80", publisher_pid)

                    await source.unsubscribe(["orders", "never_seen"])
                    assert source.subscribed_channels == ["audit"]
                    assert await listener_sess.wait_for_query_count_async(3, timeout=3.0)
                    assert listener_sess.queries[-1] == 'UNLISTEN "orders"'

                    await source.publish("orders", "dropped-after-unlisten")
                    await source.publish("audit", "audit-after-unlisten")
                    await asyncio.wait_for(consumer, timeout=3.0)
                    assert len(received) == 3
                    assert received[-1] == _expected_evt("audit", b"audit-after-unlisten", publisher_pid)
                    assert concrete_port.publish_calls == 6
                    assert srv.wait_for_live_connections(1, timeout=2.0)

                    reuse_events: list[NotificationEvent] = []
                    reconnect_ready = asyncio.Event()

                    async def _consume_reused_with_reconnect() -> None:
                        reconnect_ready.set()
                        async for evt in source.listen():
                            reuse_events.append(evt)
                            if len(reuse_events) >= 2:
                                raise RuntimeError("consumer-body-abort")

                    reuse_task = asyncio.create_task(_consume_reused_with_reconnect())
                    await reconnect_ready.wait()
                    assert await srv.wait_for_accept_count_async(3, timeout=3.0)
                    second_listener = srv.session(2)
                    assert await second_listener.wait_for_query_count_async(1, timeout=3.0)
                    assert second_listener.queries == ['LISTEN "audit"']

                    second_listener.close_from_peer()
                    assert await srv.wait_for_accept_count_async(4, timeout=3.0)
                    third_listener = srv.session(3)
                    assert await third_listener.wait_for_query_count_async(1, timeout=3.0)
                    assert third_listener.queries == ['LISTEN "audit"']

                    await source.publish("audit", "gap-recovered")
                    await source.publish("audit", "post-gap-steady")
                    with pytest.raises(RuntimeError, match="consumer-body-abort"):
                        await asyncio.wait_for(reuse_task, timeout=3.0)
                    assert reuse_events == [
                        NotificationEvent(
                            channel="audit",
                            payload=b"gap-recovered",
                            sender_id=str(publisher_pid),
                            metadata={"reconnected": True, "delivery": "at_most_once"},
                        ),
                        NotificationEvent(
                            channel="audit",
                            payload=b"post-gap-steady",
                            sender_id=str(publisher_pid),
                            metadata={"reconnected": False, "delivery": "at_most_once"},
                        ),
                    ]
                    assert srv.wait_for_live_connections(1, timeout=2.0)

                    async def _consume_until_cancelled() -> None:
                        async for _ in source.listen():
                            pass

                    await source.aclose()
                    drainer_ctl.pause()
                    cancel_task = asyncio.create_task(_consume_until_cancelled())
                    try:
                        assert await srv.wait_for_accept_count_async(5, timeout=3.0)
                        assert await drainer_ctl.wait_until_signaled(timeout=2.0)
                        cancel_task.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await cancel_task
                    finally:
                        drainer_ctl.resume()
                    assert await asyncio.to_thread(srv.wait_for_live_connections, 1, timeout=2.0)

                    drained_on_aclose: list[NotificationEvent] = []
                    got_before_aclose = asyncio.Event()

                    async def _consume_until_source_aclose() -> None:
                        async for evt in source.listen():
                            drained_on_aclose.append(evt)
                            got_before_aclose.set()

                    aclose_waiter = asyncio.create_task(_consume_until_source_aclose())
                    assert await srv.wait_for_accept_count_async(6, timeout=3.0)
                    final_listener = srv.session(5)
                    assert await final_listener.wait_for_query_count_async(1, timeout=3.0)
                    await source.publish("audit", "before-aclose")
                    await asyncio.wait_for(got_before_aclose.wait(), timeout=2.0)
                    assert len(drained_on_aclose) == 1
                    await source.aclose()
                    await source.aclose()
                    await asyncio.wait_for(aclose_waiter, timeout=3.0)
                    assert srv.wait_for_live_connections(1, timeout=2.0)
            finally:
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_notification_source_change_feed_spill_hydration_and_missing_spill_error() -> None:
    """Verify inline and spilled ChangeFeed hydration plus direct propagation of evicted spill KeyError."""
    with _running_pg_server() as srv:

        async def _run() -> None:
            cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            feed = ChangeFeed(
                CDCConfig(
                    channel="cdc_bus",
                    spill_threshold_bytes=48,
                    max_memory_spills=1,
                )
            )
            try:
                async with AsyncPostgresNotificationSource(port, change_feed=feed) as source:
                    assert source.change_feed is feed
                    await source.subscribe(["orders"])

                    hydrated: list[NotificationEvent] = []
                    ready = asyncio.Event()

                    async def _read_two() -> None:
                        ready.set()
                        async for evt in source.listen():
                            hydrated.append(evt)
                            if len(hydrated) >= 2:
                                break

                    reader = asyncio.create_task(_read_two())
                    await ready.wait()
                    assert await srv.wait_for_accept_count_async(1, timeout=3.0)
                    assert await srv.session(0).wait_for_query_count_async(1, timeout=3.0)

                    await source.publish("orders", b"small")
                    spilled_blob = b"\x00\xfe" + b"payload-" * 32
                    await source.publish("orders", spilled_blob)
                    await asyncio.wait_for(reader, timeout=3.0)

                    publisher_pid = str(srv.session(1).pid)
                    assert hydrated == [
                        _expected_evt("orders", b"small", publisher_pid),
                        _expected_evt("orders", spilled_blob, publisher_pid),
                    ]
                    assert feed.replay_since(0)[-1].spilled is True
                    assert srv.wait_for_live_connections(1, timeout=2.0)

                    evict_stream = source.listen()
                    next_task = asyncio.create_task(_as_coro(anext(evict_stream)))
                    assert await srv.wait_for_accept_count_async(3, timeout=3.0)
                    evict_listener = srv.session(2)
                    assert await evict_listener.wait_for_query_count_async(1, timeout=3.0)

                    stale_envelope, stale_evt = feed.publish_event(
                        "PUBLISH",
                        {"channel": "orders", "data_b64": "c3RhbGU=" + ("A" * 80)},
                    )
                    assert stale_evt.spilled is True
                    _, newer_evt = feed.publish_event(
                        "PUBLISH",
                        {"channel": "orders", "data_b64": "bmV3ZXI=" + ("B" * 80)},
                    )
                    assert newer_evt.spilled is True

                    evict_listener.push_notification(7777, "orders", stale_envelope.encode("utf-8"))
                    with pytest.raises(KeyError, match=str(stale_evt.event_id)):
                        await asyncio.wait_for(next_task, timeout=3.0)
                    assert srv.wait_for_live_connections(1, timeout=2.0)

                    recovery_task = asyncio.create_task(_as_coro(anext(source.listen())))
                    assert await srv.wait_for_accept_count_async(4, timeout=3.0)
                    assert await srv.session(3).wait_for_query_count_async(1, timeout=3.0)
                    await source.publish("orders", "recovered-after-evict")
                    recovered_evt = await asyncio.wait_for(recovery_task, timeout=3.0)
                    assert recovered_evt.payload == b"recovered-after-evict"
            finally:
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    ("pooler_mode", "pgbouncer", "use_direct_dsn", "expect_ok"),
    (
        ("direct", False, False, True),
        ("session", False, False, True),
        ("transaction", False, False, False),
        ("statement", False, False, False),
        ("auto", False, False, False),
        ("direct", True, False, False),
        ("transaction", False, True, True),
        ("statement", True, True, True),
    ),
)
def test_notification_source_pooler_mode_and_direct_dsn_validation(
    pooler_mode: PoolerMode,
    pgbouncer: bool,
    use_direct_dsn: bool,
    expect_ok: bool,
) -> None:
    """Reject multiplexed pooler configs lacking direct_dsn before dialing while allowing derived direct_dsn."""
    with _running_pg_server() as srv:

        async def _run() -> None:
            direct_uri = f"postgresql://postgres@127.0.0.1:{srv.port}/appdb"
            cfg = PostgreSQLConfig(
                dsn=direct_uri,
                direct_dsn=direct_uri if use_direct_dsn else None,
                pooler_mode=pooler_mode,
                pgbouncer=pgbouncer,
                max_size=1,
            )
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            try:
                async with AsyncPostgresNotificationSource(port) as source:
                    if not expect_ok:
                        with pytest.raises(ImproperConfigurationError, match="LISTEN/NOTIFY"):
                            await source.subscribe(["orders"])
                        assert source.subscribed_channels == []
                        assert srv.accept_count == 0
                        with pytest.raises(ImproperConfigurationError, match="LISTEN/NOTIFY"):
                            await anext(source.listen())
                        assert srv.accept_count == 0
                        return

                    await source.subscribe(["orders"])
                    assert srv.accept_count == 1
                    assert srv.session(0).queries == ['LISTEN "orders"']

                    waiter_started = asyncio.Event()
                    waiter = asyncio.create_task(_as_coro(anext(source.listen()), waiter_started))
                    await asyncio.wait_for(waiter_started.wait(), timeout=2.0)
                    await asyncio.sleep(0)
                    assert srv.accept_count == 1
                    await source.publish("orders", "pooled-ok")
                    evt = await asyncio.wait_for(waiter, timeout=3.0)
                    assert evt.channel == "orders"
                    assert evt.payload == b"pooled-ok"
            finally:
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    "bad_channel",
    (
        "",
        "bad;drop",
        "bad.dot",
        "has space",
        "a" * 64,
        "\u00e9" * 32,
    ),
)
def test_notification_source_channel_bounds_are_atomic_without_io(bad_channel: str) -> None:
    """Reject malformed and >63-UTF-8-byte channels across config, publish, subscribe, and unsubscribe with zero I/O."""
    with pytest.raises(ValueError, match="channel"):
        PostgresNotifyConfig(channel=bad_channel)
    with pytest.raises(ValueError, match="channel"):
        AsyncPostgresNotificationSource.build_notify_sql(bad_channel, "payload")

    max_channel = "a" * 63
    assert len(max_channel.encode("utf-8")) == 63
    assert PostgresNotifyConfig(channel=max_channel).channel == max_channel

    with _running_pg_server() as srv:

        async def _run() -> None:
            cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            try:
                async with AsyncPostgresNotificationSource(port) as source:
                    assert source.subscribed_channels == []

                    with pytest.raises(ValueError, match="channel"):
                        await source.publish(bad_channel, "payload")
                    assert concrete_port.publish_calls == 0
                    assert srv.accept_count == 0

                    with pytest.raises(ValueError, match="channel"):
                        await source.subscribe(["orders", bad_channel])
                    assert source.subscribed_channels == []
                    assert srv.accept_count == 0

                    await source.subscribe(["existing", max_channel])
                    assert source.subscribed_channels == ["existing", max_channel]
                    assert srv.accept_count == 1
                    listener_sess = srv.session(0)
                    assert listener_sess.queries == ['LISTEN "existing"', f'LISTEN "{max_channel}"']
                    baseline_queries = list(listener_sess.queries)

                    waiter_started = asyncio.Event()
                    waiter = asyncio.create_task(_as_coro(anext(source.listen()), waiter_started))
                    await asyncio.wait_for(waiter_started.wait(), timeout=2.0)
                    await asyncio.sleep(0)
                    assert srv.accept_count == 1

                    with pytest.raises(ValueError, match="channel"):
                        await source.subscribe(["orders", bad_channel])
                    assert source.subscribed_channels == ["existing", max_channel]
                    assert listener_sess.queries == baseline_queries

                    with pytest.raises(ValueError, match="channel"):
                        await source.unsubscribe(["existing", bad_channel])
                    assert source.subscribed_channels == ["existing", max_channel]
                    assert listener_sess.queries == baseline_queries

                    await source.publish(max_channel, "boundary-63")
                    evt = await asyncio.wait_for(waiter, timeout=3.0)
                    assert evt.channel == max_channel
                    assert evt.payload == b"boundary-63"
            finally:
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    ("queue_capacity", "reconnect", "expected_exc"),
    (
        (True, False, TypeError),
        (False, False, TypeError),
        ("16", False, TypeError),
        (0, False, ValueError),
        (-5, False, ValueError),
        (16, 1, TypeError),
        (16, "yes", TypeError),
    ),
)
def test_notification_source_rejects_invalid_constructor_options(
    queue_capacity: Any,
    reconnect: Any,
    expected_exc: type[BaseException],
) -> None:
    """Validate non-bool positive queue_capacity and bool reconnect in AsyncPostgresNotificationSource.__init__."""
    with _running_pg_server() as srv:
        cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb")
        concrete_port = NativeNotificationDriverPort(cfg)
        port: AsyncPostgresNotificationDriver = concrete_port
        try:
            with pytest.raises(expected_exc, match="queue_capacity|reconnect"):
                AsyncPostgresNotificationSource(
                    port,
                    queue_capacity=queue_capacity,
                    reconnect=reconnect,
                )
            assert srv.accept_count == 0
        finally:
            asyncio.run(concrete_port.aclose())


def test_notification_source_concurrent_listen_guard_and_lazy_extension_imports() -> None:
    """Reject concurrent source.listen() with InterfaceError and keep events/notify free of eager _postgres imports."""
    src_py = str(Path(__file__).resolve().parents[3])
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                "import vertebra.db.adapters.postgres.events; "
                "import vertebra.db.adapters.postgres.notify; "
                "assert 'vertebra._postgres' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
        env={"PYTHONPATH": os.environ.get("PYTHONPATH", src_py), "PATH": os.environ.get("PATH", "")},
    )
    assert probe.returncode == 0, probe.stderr

    with _running_pg_server() as srv:

        async def _run() -> None:
            cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            try:
                async with AsyncPostgresNotificationSource(port, queue_capacity=16) as source:
                    bad_source: Any = source
                    with pytest.raises(TypeError):
                        await bad_source.subscribe("orders")
                    with pytest.raises(TypeError):
                        await bad_source.unsubscribe(b"orders")

                    await source.subscribe(["orders"])
                    assert srv.accept_count == 1
                    assert srv.session(0).queries == ['LISTEN "orders"']
                    active_stream = source.listen()
                    first_started = asyncio.Event()
                    first_waiter = asyncio.create_task(_as_coro(anext(active_stream), first_started))
                    await asyncio.wait_for(first_started.wait(), timeout=2.0)
                    await asyncio.sleep(0)

                    with pytest.raises(InterfaceError, match="already active"):
                        await anext(source.listen())
                    assert srv.accept_count == 1
                    assert not first_waiter.done()

                    await source.publish("orders", "primary-stream-intact")
                    evt = await asyncio.wait_for(first_waiter, timeout=3.0)
                    assert evt.payload == b"primary-stream-intact"

                    with pytest.raises(InterfaceError, match="already active"):
                        await anext(source.listen())
            finally:
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_notification_source_startup_reconciliation_and_concurrent_subscriptions() -> None:
    """Converge subscribe/unsubscribe mutations, channel reorderings, and source.aclose() across startup and LISTEN."""
    gate_lock = threading.Lock()
    gated_startup_idx = 0
    entered_startup = threading.Event()
    release_startup = threading.Event()
    entered_listen_b = threading.Event()
    release_listen_b = threading.Event()
    entered_listen_c = threading.Event()
    release_listen_c = threading.Event()
    entered_listen_aclose = threading.Event()
    release_listen_aclose = threading.Event()

    def _startup_hook(idx: int, _conn: socket.socket) -> bytes | None:
        with gate_lock:
            should_gate = idx == gated_startup_idx
        if should_gate:
            entered_startup.set()
            release_startup.wait(timeout=3.0)
        return None

    def _query_hook(_sess: _ServerSession, sql: str) -> bool:
        if sql == 'LISTEN "b"' and not entered_listen_b.is_set():
            entered_listen_b.set()
            release_listen_b.wait(timeout=3.0)
        elif sql == 'LISTEN "c"' and not entered_listen_c.is_set():
            entered_listen_c.set()
            release_listen_c.wait(timeout=3.0)
        elif sql == 'LISTEN "closing_ch"' and not entered_listen_aclose.is_set():
            entered_listen_aclose.set()
            release_listen_aclose.wait(timeout=3.0)
        return False

    with _running_pg_server(startup_hook=_startup_hook, query_hook=_query_hook) as srv:

        async def _run() -> None:
            nonlocal gated_startup_idx
            cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            try:
                async with AsyncPostgresNotificationSource(port, queue_capacity=16) as source:
                    await source.subscribe(["a"])
                    await source.aclose()
                    entered_startup.clear()
                    release_startup.clear()
                    with gate_lock:
                        gated_startup_idx = srv.accept_count + 1
                    stream = source.listen()
                    first_waiter = asyncio.create_task(_as_coro(anext(stream)))
                    try:
                        assert await _wait_threading_event(entered_startup, timeout=3.0)
                        sub_b = asyncio.create_task(source.subscribe(["b"]))
                        await asyncio.sleep(0)
                        assert not sub_b.done()
                        await source.unsubscribe(["a"])
                        assert source.subscribed_channels == ["b"]

                        release_startup.set()
                        assert await _wait_threading_event(entered_listen_b, timeout=3.0)

                        resub_a = asyncio.create_task(source.subscribe(["a"]))
                        await asyncio.sleep(0)

                        with pytest.raises(ValueError, match="channel"):
                            await source.subscribe(["bad;drop"])

                        release_listen_b.set()
                        await asyncio.wait_for(asyncio.gather(sub_b, resub_a), timeout=3.0)

                        listener_sess = srv.session(gated_startup_idx - 1)
                        assert await listener_sess.wait_for_query_count_async(4, timeout=3.0)
                        assert listener_sess.queries == [
                            'LISTEN "a"',
                            'LISTEN "b"',
                            'UNLISTEN "a"',
                            'LISTEN "a"',
                        ]
                        assert source.subscribed_channels == ["b", "a"]
                        assert listener_sess.is_subscribed_to("a") is True
                        assert listener_sess.is_subscribed_to("b") is True

                        await source.publish("a", "resubscribed-a")
                        evt_a = await asyncio.wait_for(first_waiter, timeout=3.0)
                        assert evt_a.channel == "a"
                        assert evt_a.payload == b"resubscribed-a"

                        await source.publish("b", "subscribed-b")
                        evt_b = await asyncio.wait_for(_as_coro(anext(stream)), timeout=3.0)
                        assert evt_b.channel == "b"
                        assert evt_b.payload == b"subscribed-b"

                        sub_c = asyncio.create_task(source.subscribe(["c"]))
                        assert await _wait_threading_event(entered_listen_c, timeout=3.0)
                        unsub_c = asyncio.create_task(source.unsubscribe(["c"]))
                        await asyncio.sleep(0)
                        release_listen_c.set()
                        await asyncio.wait_for(asyncio.gather(sub_c, unsub_c), timeout=3.0)

                        assert listener_sess.queries[-2:] == ['LISTEN "c"', 'UNLISTEN "c"']
                        assert "c" not in source.subscribed_channels
                        assert listener_sess.is_subscribed_to("c") is False
                    finally:
                        release_startup.set()
                        release_listen_b.set()
                        release_listen_c.set()
                        if not first_waiter.done():
                            first_waiter.cancel()
                            with contextlib.suppress(BaseException):
                                await first_waiter

                async with AsyncPostgresNotificationSource(port, queue_capacity=16) as reorder_source:
                    await reorder_source.subscribe(["x", "y"])
                    await reorder_source.aclose()
                    entered_startup.clear()
                    release_startup.clear()
                    with gate_lock:
                        gated_startup_idx = srv.accept_count + 1
                    reorder_stream = reorder_source.listen()
                    reorder_waiter = asyncio.create_task(_as_coro(anext(reorder_stream)))
                    try:
                        assert await _wait_threading_event(entered_startup, timeout=3.0)
                        await reorder_source.unsubscribe(["x"])
                        sub_zx = asyncio.create_task(reorder_source.subscribe(["z", "x"]))
                        await asyncio.sleep(0)
                        assert not sub_zx.done()
                        assert reorder_source.subscribed_channels == ["y", "z", "x"]
                        release_startup.set()
                        await asyncio.wait_for(sub_zx, timeout=3.0)

                        reorder_sess = srv.session(gated_startup_idx - 1)
                        assert await reorder_sess.wait_for_query_count_async(3, timeout=3.0)
                        assert reorder_sess.queries == ['LISTEN "x"', 'LISTEN "y"', 'LISTEN "z"']
                        await reorder_source.publish("x", "reordered-x")
                        evt_x = await asyncio.wait_for(reorder_waiter, timeout=1.0)
                        assert evt_x.channel == "x"
                        assert evt_x.payload == b"reordered-x"

                        await reorder_source.publish("z", "added-z")
                        evt_z = await asyncio.wait_for(_as_coro(anext(reorder_stream)), timeout=1.0)
                        assert evt_z.channel == "z"
                        assert evt_z.payload == b"added-z"
                    finally:
                        release_startup.set()
                        if not reorder_waiter.done():
                            reorder_waiter.cancel()
                            with contextlib.suppress(BaseException):
                                await reorder_waiter

                async with AsyncPostgresNotificationSource(port, queue_capacity=16) as same_set_source:
                    await same_set_source.subscribe(["m", "n"])
                    await same_set_source.aclose()
                    entered_startup.clear()
                    release_startup.clear()
                    with gate_lock:
                        gated_startup_idx = srv.accept_count + 1
                    same_set_stream = same_set_source.listen()
                    same_set_waiter = asyncio.create_task(_as_coro(anext(same_set_stream)))
                    try:
                        assert await _wait_threading_event(entered_startup, timeout=3.0)
                        await same_set_source.unsubscribe(["m"])
                        sub_m = asyncio.create_task(same_set_source.subscribe(["m"]))
                        await asyncio.sleep(0)
                        assert not sub_m.done()
                        assert same_set_source.subscribed_channels == ["n", "m"]
                        release_startup.set()
                        await asyncio.wait_for(sub_m, timeout=3.0)

                        same_set_sess = srv.session(gated_startup_idx - 1)
                        assert await same_set_sess.wait_for_query_count_async(2, timeout=3.0)
                        await same_set_source.publish("m", "same-set-m")
                        evt_m = await asyncio.wait_for(same_set_waiter, timeout=1.0)
                        assert evt_m.channel == "m"
                        assert evt_m.payload == b"same-set-m"
                        assert same_set_sess.queries == ['LISTEN "m"', 'LISTEN "n"']
                    finally:
                        release_startup.set()
                        if not same_set_waiter.done():
                            same_set_waiter.cancel()
                            with contextlib.suppress(BaseException):
                                await same_set_waiter

                closing_source = AsyncPostgresNotificationSource(port, queue_capacity=16)
                await closing_source.subscribe(["m"])
                await closing_source.aclose()
                entered_startup.clear()
                release_startup.clear()
                with gate_lock:
                    gated_startup_idx = srv.accept_count + 1
                sentinel = object()
                closing_stream = closing_source.listen()
                closing_waiter = asyncio.create_task(_as_coro(anext(closing_stream, sentinel)))
                try:
                    assert await _wait_threading_event(entered_startup, timeout=3.0)
                    sub_closing = asyncio.create_task(closing_source.subscribe(["closing_ch"]))
                    await asyncio.sleep(0)
                    assert not sub_closing.done()
                    release_startup.set()
                    assert await _wait_threading_event(entered_listen_aclose, timeout=3.0)

                    await asyncio.wait_for(closing_source.aclose(), timeout=1.0)
                    await asyncio.wait_for(sub_closing, timeout=1.0)
                    assert await asyncio.wait_for(closing_waiter, timeout=1.0) is sentinel
                finally:
                    release_startup.set()
                    release_listen_aclose.set()
                    await closing_source.aclose()
                    if not closing_waiter.done():
                        closing_waiter.cancel()
                        with contextlib.suppress(BaseException):
                            await closing_waiter
            finally:
                release_startup.set()
                release_listen_b.set()
                release_listen_c.set()
                release_listen_aclose.set()
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize("transactional", [True, False])
@pytest.mark.parametrize("payload", ['{"id":1}', b'{"id":1}'])
def test_postgres_notify_sql_builders(payload: str | bytes, transactional: bool) -> None:
    """PostgreSQL SQL builders retain payloads as bound values."""
    assert AsyncPostgresNotificationSource.build_emit_message_sql("orders", payload, transactional=transactional) == (
        "SELECT pg_logical_emit_message($1, $2, $3)",
        (transactional, "orders", b'{"id":1}'),
    )
    assert AsyncPostgresNotificationSource.build_notify_sql("orders", "'quoted'") == (
        "SELECT pg_notify($1, $2)",
        ("orders", "'quoted'"),
    )


@pytest.mark.parametrize("field", ["channel", "spill_table", "replication_slot_name", "publication_name"])
@pytest.mark.parametrize("invalid", ["bad; DROP TABLE orders", "bad.name", "", "has space"])
def test_postgres_notify_config_rejects_invalid_identifiers(field: str, invalid: str) -> None:
    """PostgreSQL configuration accepts single SQL identifiers only."""
    kwargs: dict[str, Any] = {field: invalid}
    with pytest.raises(ValueError, match=field):
        PostgresNotifyConfig(**kwargs)


@pytest.mark.parametrize("driver_type", [SyncPostgreSQLDriver, AsyncPostgreSQLDriver])
@pytest.mark.parametrize("payload,expected", [("hello", "hello"), (b"\x00\xff", "b64:AP8=")])
@pytest.mark.parametrize("with_feed", [False, True])
@pytest.mark.anyio
async def test_postgres_notify_publish(
    driver_type: type[SyncPostgreSQLDriver] | type[AsyncPostgreSQLDriver],
    payload: str | bytes,
    expected: str,
    with_feed: bool,
) -> None:
    """Both driver variants publish raw payloads or hydratable canonical CDC envelopes."""
    loop_thread_id = threading.get_ident()
    executed_threads: list[int] = []

    def _record_sync_thread(*_args: Any, **_kwargs: Any) -> int:
        executed_threads.append(threading.get_ident())
        return 1

    driver = MagicMock(spec=driver_type)
    driver._publish_notification.side_effect = driver_type._publish_notification.__get__(driver, driver_type)
    if driver_type is SyncPostgreSQLDriver:
        driver.execute.side_effect = _record_sync_thread
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16)) if with_feed else None
    source = AsyncPostgresNotificationSource(driver, change_feed=feed)
    assert isinstance(source, AsyncNotificationSource)
    assert source.change_feed is feed
    assert source.subscribed_channels == []
    await source.publish("orders", payload)
    driver._publish_notification.assert_awaited_once()
    sql, parameters = driver.execute.call_args.args
    assert sql == "SELECT pg_notify($1, $2)"
    assert parameters[0] == "orders"
    if feed is None:
        assert parameters[1] == expected
    else:
        event = feed.hydrate_notification(parameters[1])
        assert event.operation == "PUBLISH"
        assert event.payload == {"channel": "orders", "data_b64": "aGVsbG8=" if payload == "hello" else "AP8="}
        assert decode_json(parameters[1])["spilled"] is True
        assert feed.replay_since(0) == [event]
    if driver_type is AsyncPostgreSQLDriver:
        driver.execute.assert_awaited_once()
    else:
        assert len(executed_threads) == 1
        assert executed_threads[0] != loop_thread_id


@pytest.mark.parametrize("action", ["publish", "subscribe", "unsubscribe"])
@pytest.mark.parametrize("channel", ["bad;sql", "bad.name", "", "a" * 64, "\u00e9" * 32])
@pytest.mark.anyio
async def test_postgres_notify_rejects_invalid_channels(action: str, channel: str) -> None:
    """Every notification entry point rejects invalid or >63-UTF-8-byte channels before driver I/O."""
    driver = MagicMock(spec=SyncPostgreSQLDriver)
    source = AsyncPostgresNotificationSource(driver)
    with pytest.raises(ValueError, match="channel"):
        if action == "publish":
            await source.publish(channel, "data")
        else:
            await getattr(source, action)([channel])
    driver._publish_notification.assert_not_called()
    driver.execute.assert_not_called()


@pytest.mark.parametrize("with_stream_support", [False, True])
@pytest.mark.anyio
async def test_postgres_notify_listen_native_and_unsupported_stream(with_stream_support: bool) -> None:
    """Drivers without _open_notification_listener raise NotSupportedError; native drivers stream frames."""
    if not with_stream_support:

        class _NoListenerDriver:
            async def _publish_notification(self, channel: str, payload: str) -> None:
                _ = (channel, payload)

        no_listener: Any = _NoListenerDriver()
        source = AsyncPostgresNotificationSource(no_listener)
        with pytest.raises(NotSupportedError, match="Live PostgreSQL LISTEN streaming requires"):
            await anext(source.listen())
        return

    cluster = FakePostgresCluster()
    driver = SyncPostgreSQLDriver(
        pool=FakeSyncPostgresPool(cluster),
        client_factory=FakeDirectClientFactory(cluster),
    )
    source = AsyncPostgresNotificationSource(driver)
    await source.subscribe(["orders"])
    stream = source.listen()

    async def _next_event() -> Any:
        return await anext(stream)

    next_task = asyncio.create_task(_next_event())
    while not cluster.listeners:
        await asyncio.sleep(0)
    cluster.publish_notification("orders", "hello-native", pid=42)
    event = await next_task
    assert event.channel == "orders"
    assert event.payload == b"hello-native"
    await source.aclose()
    driver.close()


@pytest.mark.anyio
async def test_postgres_sync_notify_binds_with_native_dollar_pool() -> None:
    """NOTIFY publication keeps quotes and percent signs cleanly bound with $1/$2 placeholders."""
    cluster = FakePostgresCluster()
    driver = SyncPostgreSQLDriver(
        pool=FakeSyncPostgresPool(cluster),
        client_factory=FakeDirectClientFactory(cluster),
    )
    try:
        await AsyncPostgresNotificationSource(driver).publish("orders", "quote ' and % payload")
        assert [(sql, params) for sql, params, _ in cluster.recorded_queries] == [
            ("SELECT pg_notify($1, $2)", ("orders", "quote ' and % payload"))
        ]
    finally:
        driver.close()


def test_async_notification_source_subscribe_establishes_eager_listen_and_reuses_listener() -> None:
    """Async subscribe establishes LISTEN before returning, reuses it in listen(), and closes cleanly on aclose."""
    gate_lock = threading.Lock()
    gated_idx = 0
    entered_startup = threading.Event()
    release_startup = threading.Event()

    def _startup_hook(idx: int, _conn: socket.socket) -> bytes | None:
        with gate_lock:
            should_gate = idx == gated_idx
        if should_gate:
            entered_startup.set()
            release_startup.wait(timeout=3.0)
        return None

    with _running_pg_server(startup_hook=_startup_hook) as srv:

        async def _run() -> None:
            nonlocal gated_idx
            cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            try:
                async with AsyncPostgresNotificationSource(port, queue_capacity=16) as source:
                    assert srv.accept_count == 0
                    await source.subscribe(["orders"])
                    assert srv.accept_count == 1
                    sess = srv.session(0)
                    assert sess.queries == ['LISTEN "orders"']
                    assert sess.is_subscribed_to("orders") is True

                    sess.push_notification(4242, "orders", b"before-listen")
                    stream: Any = source.listen()
                    evt = await asyncio.wait_for(anext(stream), timeout=3.0)
                    assert evt == _expected_evt("orders", b"before-listen", 4242)
                    assert srv.accept_count == 1

                    await stream.aclose()
                    assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)

                    redial_waiter = asyncio.create_task(_as_coro(anext(source.listen())))
                    assert await srv.wait_for_accept_count_async(2, timeout=3.0)
                    redial_sess = srv.session(1)
                    assert await redial_sess.wait_for_query_count_async(1, timeout=3.0)
                    assert redial_sess.queries == ['LISTEN "orders"']
                    redial_sess.push_notification(4243, "orders", b"after-redial")
                    redial_evt = await asyncio.wait_for(redial_waiter, timeout=3.0)
                    assert redial_evt == _expected_evt("orders", b"after-redial", 4243)

                assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)

                unused_source = AsyncPostgresNotificationSource(port, queue_capacity=16)
                await unused_source.subscribe(["idle_channel"])
                assert srv.accept_count == 3
                assert srv.session(2).queries == ['LISTEN "idle_channel"']
                await unused_source.aclose()
                assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)

                fenced_source = AsyncPostgresNotificationSource(port, queue_capacity=16)
                entered_startup.clear()
                release_startup.clear()
                with gate_lock:
                    gated_idx = srv.accept_count + 1
                sub_task = asyncio.create_task(fenced_source.subscribe(["fenced"]))
                try:
                    assert await _wait_threading_event(entered_startup, timeout=3.0)
                    await fenced_source.aclose()
                    release_startup.set()
                    await asyncio.wait_for(sub_task, timeout=3.0)
                    assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)
                finally:
                    release_startup.set()
                    await fenced_source.aclose()
            finally:
                release_startup.set()
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_sync_notification_source_subscribe_establishes_eager_listen_and_reuses_listener() -> None:
    """Sync subscribe establishes LISTEN before returning, reuses it in listen(), and closes cleanly on close."""
    gate_lock = threading.Lock()
    gated_idx = 0
    entered_startup = threading.Event()
    release_startup = threading.Event()

    def _startup_hook(idx: int, _conn: socket.socket) -> bytes | None:
        with gate_lock:
            should_gate = idx == gated_idx
        if should_gate:
            entered_startup.set()
            release_startup.wait(timeout=3.0)
        return None

    with _running_pg_server(startup_hook=_startup_hook) as srv:
        pooled_cfg = PostgreSQLConfig(
            dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb",
            pooler_mode="transaction",
            max_size=1,
        )
        pooled_port = NativeSyncNotificationDriverPort(pooled_cfg)
        try:
            with SyncPostgresNotificationSource(pooled_port) as pooled_source:
                assert isinstance(pooled_source, SyncNotificationSource)
                with pytest.raises(ImproperConfigurationError, match="LISTEN/NOTIFY"):
                    pooled_source.subscribe(["orders"])
                assert pooled_source.subscribed_channels == []
                assert srv.accept_count == 0
        finally:
            pooled_port.close()

        cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
        concrete_port = NativeSyncNotificationDriverPort(cfg)
        port: SyncPostgresNotificationDriver = concrete_port
        try:
            concrete_port.connect_control()
            baseline_accepts = srv.accept_count
            assert baseline_accepts == 1

            with SyncPostgresNotificationSource(port, queue_capacity=16) as source:
                assert concrete_port.open_calls == 0
                source.subscribe(["orders"])
                assert concrete_port.open_calls == 1
                assert srv.accept_count == baseline_accepts + 1
                sess = srv.session(-1)
                assert sess.queries == ['LISTEN "orders"']
                assert sess.is_subscribed_to("orders") is True

                sess.push_notification(5151, "orders", b"sync-before-listen")
                stream: Any = source.listen()
                evt = next(stream)
                assert evt == _expected_evt("orders", b"sync-before-listen", 5151)
                assert concrete_port.open_calls == 1
                assert srv.accept_count == baseline_accepts + 1

                stream.close()
                assert srv.wait_for_live_connections(1, timeout=2.0)

                with ThreadPoolExecutor(max_workers=1) as pool:
                    redial_future = pool.submit(next, source.listen())
                    deadline = time.monotonic() + 3.0
                    while srv.accept_count < baseline_accepts + 2 and time.monotonic() < deadline:
                        time.sleep(0.01)
                    assert concrete_port.open_calls == 2
                    assert srv.accept_count == baseline_accepts + 2
                    redial_sess = srv.session(-1)
                    while len(redial_sess.queries) < 1 and time.monotonic() < deadline:
                        time.sleep(0.01)
                    assert redial_sess.queries == ['LISTEN "orders"']
                    redial_sess.push_notification(5152, "orders", b"sync-after-redial")
                    assert redial_future.result(timeout=3.0) == _expected_evt("orders", b"sync-after-redial", 5152)

            assert srv.wait_for_live_connections(1, timeout=2.0)

            unused_source = SyncPostgresNotificationSource(port, queue_capacity=16)
            unused_source.subscribe(["sync_idle"])
            assert concrete_port.open_calls == 3
            assert srv.accept_count == baseline_accepts + 3
            assert srv.session(-1).queries == ['LISTEN "sync_idle"']
            unused_source.close()
            assert srv.wait_for_live_connections(1, timeout=2.0)

            fenced_source = SyncPostgresNotificationSource(port, queue_capacity=16)
            entered_startup.clear()
            release_startup.clear()
            with gate_lock:
                gated_idx = srv.accept_count + 1
            with ThreadPoolExecutor(max_workers=1) as pool:
                sub_future = pool.submit(fenced_source.subscribe, ["sync_fenced"])
                try:
                    assert entered_startup.wait(timeout=3.0)
                    fenced_source.close()
                    release_startup.set()
                    sub_future.result(timeout=3.0)
                    assert srv.wait_for_live_connections(1, timeout=2.0)
                finally:
                    release_startup.set()
                    fenced_source.close()
        finally:
            release_startup.set()
            concrete_port.close()

        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize("phase", ("initial_startup", "redial", "startup_failure"))
def test_async_notification_source_subscribe_waits_for_listen_readiness(phase: str) -> None:
    """Async subscribe waits for LISTEN completion across startup and redial, and propagates startup failures."""
    gate_lock = threading.Lock()
    gated_idx = 0
    fail_idx = -1
    entered_startup = threading.Event()
    release_startup = threading.Event()
    entered_listen = threading.Event()
    release_listen = threading.Event()

    def _startup_hook(idx: int, _conn: socket.socket) -> bytes | None:
        with gate_lock:
            should_gate = idx == gated_idx
            should_fail = idx == fail_idx
        if should_gate:
            entered_startup.set()
            release_startup.wait(timeout=3.0)
        if should_fail:
            return _pg_frame(b"E", b"SERROR\x00C28P01\x00Mauth failed\x00\x00")
        return None

    def _query_hook(_sess: _ServerSession, sql: str) -> bool:
        if sql in ('LISTEN "orders"', 'LISTEN "redial_ch"') and not entered_listen.is_set():
            entered_listen.set()
            release_listen.wait(timeout=3.0)
        return False

    with _running_pg_server(startup_hook=_startup_hook, query_hook=_query_hook) as srv:

        async def _run() -> None:
            nonlocal gated_idx, fail_idx
            cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
            concrete_port = NativeNotificationDriverPort(cfg)
            port: AsyncPostgresNotificationDriver = concrete_port
            try:
                async with AsyncPostgresNotificationSource(port, queue_capacity=16) as source:
                    if phase == "initial_startup":
                        with gate_lock:
                            gated_idx = 1
                        stream = source.listen()
                        waiter = asyncio.create_task(_as_coro(anext(stream)))
                        try:
                            assert await _wait_threading_event(entered_startup, timeout=3.0)
                            sub_task = asyncio.create_task(source.subscribe(["orders"]))
                            await asyncio.sleep(0.05)
                            assert not sub_task.done()

                            release_startup.set()
                            assert await _wait_threading_event(entered_listen, timeout=3.0)
                            await asyncio.sleep(0.02)
                            assert not sub_task.done()

                            release_listen.set()
                            await asyncio.wait_for(sub_task, timeout=3.0)
                            await source.publish("orders", "immediate-after-sub")
                            evt = await asyncio.wait_for(waiter, timeout=3.0)
                            assert evt == _expected_evt("orders", b"immediate-after-sub", evt.sender_id)
                        finally:
                            release_startup.set()
                            release_listen.set()
                            if not waiter.done():
                                waiter.cancel()
                                with contextlib.suppress(BaseException):
                                    await waiter
                    elif phase == "redial":
                        release_listen.set()
                        await source.subscribe(["orders"])
                        await source.aclose()
                        assert await asyncio.to_thread(srv.wait_for_live_connections, 0, timeout=2.0)

                        entered_startup.clear()
                        release_startup.clear()
                        entered_listen.clear()
                        release_listen.clear()
                        with gate_lock:
                            gated_idx = srv.accept_count + 1
                        stream2 = source.listen()
                        waiter2 = asyncio.create_task(_as_coro(anext(stream2)))
                        try:
                            assert await _wait_threading_event(entered_startup, timeout=3.0)
                            sub_task = asyncio.create_task(source.subscribe(["redial_ch"]))
                            await asyncio.sleep(0.05)
                            assert not sub_task.done()

                            release_startup.set()
                            assert await _wait_threading_event(entered_listen, timeout=3.0)
                            await asyncio.sleep(0.02)
                            assert not sub_task.done()

                            release_listen.set()
                            await asyncio.wait_for(sub_task, timeout=3.0)
                            await source.publish("redial_ch", "after-redial-sub")
                            evt = await asyncio.wait_for(waiter2, timeout=3.0)
                            assert evt == _expected_evt("redial_ch", b"after-redial-sub", evt.sender_id)
                        finally:
                            release_startup.set()
                            release_listen.set()
                            if not waiter2.done():
                                waiter2.cancel()
                                with contextlib.suppress(BaseException):
                                    await waiter2
                    else:
                        with gate_lock:
                            gated_idx = 1
                            fail_idx = 1
                        stream = source.listen()
                        waiter = asyncio.create_task(_as_coro(anext(stream)))
                        assert await _wait_threading_event(entered_startup, timeout=3.0)
                        sub_task = asyncio.create_task(source.subscribe(["fail_ch"]))
                        await asyncio.sleep(0.05)
                        assert not sub_task.done()
                        release_startup.set()
                        with pytest.raises((InterfaceError, DatabaseError)):
                            await asyncio.wait_for(waiter, timeout=3.0)
                        with pytest.raises((InterfaceError, DatabaseError)):
                            await asyncio.wait_for(sub_task, timeout=3.0)
            finally:
                release_startup.set()
                release_listen.set()
                await concrete_port.aclose()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize("phase", ("initial_startup", "redial", "startup_failure"))
def test_sync_notification_source_subscribe_waits_for_listen_readiness(phase: str) -> None:
    """Sync subscribe waits for LISTEN completion across startup and redial, and propagates startup failures."""
    gate_lock = threading.Lock()
    gated_idx = 0
    fail_idx = -1
    entered_startup = threading.Event()
    release_startup = threading.Event()
    entered_listen = threading.Event()
    release_listen = threading.Event()

    def _startup_hook(idx: int, _conn: socket.socket) -> bytes | None:
        with gate_lock:
            should_gate = idx == gated_idx
            should_fail = idx == fail_idx
        if should_gate:
            entered_startup.set()
            release_startup.wait(timeout=3.0)
        if should_fail:
            return _pg_frame(b"E", b"SERROR\x00C28P01\x00Mauth failed\x00\x00")
        return None

    def _query_hook(_sess: _ServerSession, sql: str) -> bool:
        if sql in ('LISTEN "orders"', 'LISTEN "redial_ch"') and not entered_listen.is_set():
            entered_listen.set()
            release_listen.wait(timeout=3.0)
        return False

    with _running_pg_server(startup_hook=_startup_hook, query_hook=_query_hook) as srv:
        cfg = PostgreSQLConfig(dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb", max_size=1)
        concrete_port = NativeSyncNotificationDriverPort(cfg)
        concrete_port.connect_control()
        port: SyncPostgresNotificationDriver = concrete_port
        try:
            with (
                SyncPostgresNotificationSource(port, queue_capacity=16) as source,
                ThreadPoolExecutor(max_workers=2) as pool,
            ):
                if phase == "initial_startup":
                    with gate_lock:
                        gated_idx = srv.accept_count + 1
                    listen_future = pool.submit(next, source.listen())
                    assert entered_startup.wait(timeout=3.0)
                    sub_future = pool.submit(source.subscribe, ["orders"])
                    time.sleep(0.05)
                    assert not sub_future.done()

                    release_startup.set()
                    assert entered_listen.wait(timeout=3.0)
                    time.sleep(0.02)
                    assert not sub_future.done()

                    release_listen.set()
                    sub_future.result(timeout=3.0)
                    source.publish("orders", "sync-immediate-after-sub")
                    evt = listen_future.result(timeout=3.0)
                    assert evt.sender_id is not None
                    assert evt == _expected_evt("orders", b"sync-immediate-after-sub", evt.sender_id)
                elif phase == "redial":
                    release_listen.set()
                    source.subscribe(["orders"])
                    source.close()
                    assert srv.wait_for_live_connections(1, timeout=2.0)

                    entered_startup.clear()
                    release_startup.clear()
                    entered_listen.clear()
                    release_listen.clear()
                    with gate_lock:
                        gated_idx = srv.accept_count + 1
                    listen_future2 = pool.submit(next, source.listen())
                    assert entered_startup.wait(timeout=3.0)
                    sub_future = pool.submit(source.subscribe, ["redial_ch"])
                    time.sleep(0.05)
                    assert not sub_future.done()

                    release_startup.set()
                    assert entered_listen.wait(timeout=3.0)
                    time.sleep(0.02)
                    assert not sub_future.done()

                    release_listen.set()
                    sub_future.result(timeout=3.0)
                    source.publish("redial_ch", "sync-after-redial-sub")
                    evt = listen_future2.result(timeout=3.0)
                    assert evt.sender_id is not None
                    assert evt == _expected_evt("redial_ch", b"sync-after-redial-sub", evt.sender_id)
                else:
                    with gate_lock:
                        gated_idx = srv.accept_count + 1
                        fail_idx = gated_idx
                    listen_future = pool.submit(next, source.listen())
                    assert entered_startup.wait(timeout=3.0)
                    sub_future = pool.submit(source.subscribe, ["fail_ch"])
                    time.sleep(0.05)
                    assert not sub_future.done()
                    release_startup.set()
                    with pytest.raises((InterfaceError, DatabaseError)):
                        listen_future.result(timeout=3.0)
                    with pytest.raises((InterfaceError, DatabaseError)):
                        sub_future.result(timeout=3.0)
        finally:
            release_startup.set()
            release_listen.set()
            concrete_port.close()

        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_notification_source_skips_redundant_subscribe_after_startup_reconciliation(
    is_async: bool,
) -> None:
    """Verify subscribe() after waiting on startup reconciliation skips duplicate listener.subscribe calls."""
    if not is_async:
        entered_open = threading.Event()
        release_open = threading.Event()
        subscribe_calls: list[tuple[str, ...]] = []

        class _FakeSyncListener:
            def __init__(self) -> None:
                self.closed = False

            def subscribe(self, channels: Sequence[str]) -> None:
                subscribe_calls.append(tuple(channels))

            def unsubscribe(self, channels: Sequence[str]) -> None:
                _ = channels

            def next(self, timeout: float | None = None) -> Any:
                _ = timeout
                return None

            def close(self) -> None:
                self.closed = True

        class _FakeSyncDriver:
            def __init__(self) -> None:
                self.config = PostgreSQLConfig(dsn="postgresql://postgres@127.0.0.1:1/appdb")

            def _open_sync_notification_listener(
                self,
                channels: Sequence[str],
                *,
                queue_capacity: int = 1024,
                reconnect: bool = False,
            ) -> _FakeSyncListener:
                _ = channels, queue_capacity, reconnect
                entered_open.set()
                assert release_open.wait(timeout=3.0)
                return _FakeSyncListener()

            def _publish_notification_sync(self, channel: str, payload: str) -> None:
                _ = channel, payload

        source = SyncPostgresNotificationSource(cast("Any", _FakeSyncDriver()), queue_capacity=16)
        with ThreadPoolExecutor(max_workers=2) as pool:
            listen_fut = pool.submit(lambda: list(source.listen()))
            assert entered_open.wait(timeout=3.0)
            sub_fut = pool.submit(source.subscribe, ["orders"])
            time.sleep(0.05)
            assert not sub_fut.done()
            release_open.set()
            sub_fut.result(timeout=3.0)
            source.close()
            listen_fut.result(timeout=3.0)

        assert subscribe_calls == [("orders",)]
        return

    entered_open_async = asyncio.Event()
    release_open_async = asyncio.Event()
    async_subscribe_calls: list[tuple[str, ...]] = []

    class _FakeAsyncListener:
        def __init__(self) -> None:
            self.closed = False

        async def subscribe(self, channels: Sequence[str]) -> None:
            async_subscribe_calls.append(tuple(channels))

        async def unsubscribe(self, channels: Sequence[str]) -> None:
            _ = channels

        async def next(self, timeout: float | None = None) -> Any:
            _ = timeout
            await asyncio.sleep(0.01)
            return None

        async def aclose(self) -> None:
            self.closed = True

    class _FakeAsyncDriver:
        def __init__(self) -> None:
            self.config = PostgreSQLConfig(dsn="postgresql://postgres@127.0.0.1:1/appdb")

        async def _open_notification_listener(
            self,
            channels: Sequence[str],
            *,
            queue_capacity: int = 1024,
            reconnect: bool = False,
        ) -> _FakeAsyncListener:
            _ = channels, queue_capacity, reconnect
            entered_open_async.set()
            await release_open_async.wait()
            return _FakeAsyncListener()

        async def _publish_notification(self, channel: str, payload: str) -> None:
            _ = channel, payload

    async_source = AsyncPostgresNotificationSource(cast("Any", _FakeAsyncDriver()), queue_capacity=16)

    async def _consume() -> None:
        async for _ in async_source.listen():
            break

    listen_task = asyncio.create_task(_consume())
    await asyncio.wait_for(entered_open_async.wait(), timeout=3.0)
    sub_task = asyncio.create_task(async_source.subscribe(["orders"]))
    await asyncio.sleep(0)
    assert not sub_task.done()
    release_open_async.set()
    await asyncio.wait_for(sub_task, timeout=3.0)
    await async_source.aclose()
    await asyncio.wait_for(listen_task, timeout=3.0)

    assert async_subscribe_calls == [("orders",)]
