"""Unit tests for native Google Cloud Spanner sync and async cursors."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Literal, cast

import pytest

from tests.unit.db._doubles import settle
from tests.unit.db.adapters.spanner._doubles import in_process_spanner_wire_server as _in_process_spanner_wire_server
from vertebra._spanner import (
    AsyncSpannerClient,
    AsyncSpannerCursor,
    SyncSpannerClient,
    SyncSpannerCursor,
)
from vertebra._vertebra import (
    InterfaceError,
    LeaseBroker,
    ProgrammingError,
    SpannerError,
)
from vertebra.db import NotSupportedError
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    SpannerConfig,
    SpannerCore,
    StalenessBound,
    SyncSpannerDriver,
    SyncSpannerTransaction,
)


def test_sync_cursor_select_stale_dml_ddl_and_fetch_controls() -> None:
    """Verify SyncSpannerCursor SELECT, staleness, DML, DML THEN RETURN, DDL, and fetch controls."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        client = SyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            with client.cursor() as cur:
                assert isinstance(cur, SyncSpannerCursor)
                initial_desc = cur.description
                assert initial_desc is None
                assert cur.rowcount == -1
                assert cur.lastrowid is None
                assert cur.arraysize == 1

                returned = cur.execute("SELECT 1 AS a, 'x' AS b")
                assert returned is cur
                assert cur.fetchall() == [(1, "x")]
                select_desc = cast("Any", cur.description)
                assert select_desc is not None
                assert [col[0] for col in select_desc] == ["a", "b"]
                assert all(len(col) == 7 for col in select_desc)
                assert cur.rowcount == 1
                assert cur.lastrowid is None

                cur.execute("SELECT n FROM t WHERE MULTI_ROWS")
                cur.arraysize = 2
                assert cur.fetchmany(0) == []
                assert cur.fetchmany() == [(1,), (2,)]
                assert cur.fetchone() == (3,)
                assert cur.fetchall() == [(4,), (5,)]
                assert cur.fetchone() is None

                with pytest.raises(ProgrammingError):
                    cur.arraysize = 0
                with pytest.raises(ProgrammingError):
                    cur.fetchmany(-1)

                cur.execute("SELECT a FROM t WHERE EMPTY_ROWS")
                empty_desc = cur.description
                assert empty_desc is not None
                assert cur.fetchall() == []

                cur.execute("UPDATE t SET v = 1 WHERE true")
                assert cur.rowcount == 2
                assert cur.description is None
                assert cur.fetchone() is None
                assert cur.fetchall() == []

                cur.execute("INSERT INTO t (id) VALUES (1) THEN RETURN id")
                dml_desc = cast("Any", cur.description)
                assert dml_desc is not None
                assert [col[0] for col in dml_desc] == ["id"]
                assert cur.fetchall() == [(1,)]
                assert cur.rowcount == 1

                cur.execute("CREATE TABLE t (id INT64) PRIMARY KEY (id)")
                assert cur.description is None
                assert cur.rowcount == -1
                assert handler.ddl_requests == [["CREATE TABLE t (id INT64) PRIMARY KEY (id)"]]

            with pytest.raises(InterfaceError):
                cur.execute("SELECT 1")
            cur.close()

            stale_cur = client.cursor(staleness_mode="max_staleness", staleness_value=5000)
            stale_cur.execute("SELECT 1 AS a, 'x' AS b")
            stale_req = handler.sql_requests[-1]
            assert stale_req.transaction.single_use.read_only.max_staleness.seconds == 5
            stale_cur.close()
        finally:
            client.close()


def test_sync_cursor_parameters_executemany_tx_ddl_lazy_begin_and_errors() -> None:
    """Verify SyncSpannerCursor parameter encoding, executemany, tx DDL, lazy_begin, and SpannerError."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        client = SyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            with pytest.raises(NotSupportedError):
                client.cursor(lazy_begin=True)
            assert handler.rpc_count == 0

            cur_no_enc = client.cursor()
            encoded_json = SpannerCore.encode_parameters_json({"a": 42})
            assert encoded_json is not None
            cur_no_enc.execute("SELECT @a AS a, 'x' AS b", encoded_json)
            assert cur_no_enc.fetchall() == [(42, "x")]

            with pytest.raises(InterfaceError, match="Spanner cursor needs encoded parameters or a param_encoder"):
                cur_no_enc.execute("SELECT @a AS a, 'x' AS b", {"a": 7})
            assert cur_no_enc.description is None
            assert cur_no_enc.rowcount == -1

            calls: list[Any] = []

            def _encode(value: Any) -> str | None:
                calls.append(value)
                return SpannerCore.encode_parameters_json(value)

            cur_enc = client.cursor(param_encoder=_encode)
            cur_enc.execute("SELECT @a AS a, 'x' AS b", {"a": 99})
            assert len(calls) == 1
            assert cur_enc.fetchall() == [(99, "x")]

            def _boom(value: Any) -> str | None:
                _ = value
                msg = "encoder boom"
                raise ValueError(msg)

            cur_boom = client.cursor(param_encoder=_boom)
            cur_boom.execute("SELECT 1 AS a, 'x' AS b")
            with pytest.raises(ValueError, match="encoder boom"):
                cur_boom.execute("SELECT @a AS a, 'x' AS b", {"a": 1})
            assert cur_boom.description is None
            assert cur_boom.rowcount == -1

            cur_enc.executemany(
                "INSERT INTO t (id) VALUES (@a)",
                [{"a": 1}, {"a": 2}, {"a": 3}],
            )
            assert cur_enc.rowcount == 3
            assert cur_enc.description is None
            assert len(handler.batch_dml_requests) == 1
            assert len(handler.batch_dml_requests[0].statements) == 3

            with pytest.raises(NotSupportedError):
                cur_enc.executemany("SELECT @a", [{"a": 1}])
            with pytest.raises(NotSupportedError):
                cur_enc.executemany("CREATE TABLE t (id INT64) PRIMARY KEY (id)", [()])

            with pytest.raises(SpannerError) as dup_exc:
                cur_enc.execute("INSERT INTO t (id) VALUES (1) -- DUPLICATE")
            assert dup_exc.value.code == 6
            assert cur_enc.description is None
            assert cur_enc.rowcount == -1

            tx = client.begin_read_write_transaction()
            tx_cur = tx.cursor(request_tag="tx-tag", param_encoder=_encode)
            tx_cur.execute("SELECT @a AS a, 'x' AS b", {"a": 5})
            assert tx_cur.fetchall() == [(5, "x")]
            tx_cur.execute("UPDATE t SET v = 1 WHERE true")
            assert tx_cur.rowcount == 2
            update_desc = tx_cur.description
            assert update_desc is None
            tx_cur.execute("INSERT INTO t (id) VALUES (1) THEN RETURN id")
            assert tx_cur.description is not None
            assert tx_cur.fetchall() == [(1,)]
            with pytest.raises(
                NotSupportedError,
                match="DDL statements cannot be executed inside a Spanner ReadWrite transaction",
            ):
                tx_cur.execute("CREATE TABLE t2 (id INT64) PRIMARY KEY (id)")
            tx_cur.close()
            tx.rollback()
        finally:
            client.close()


@pytest.mark.anyio
async def test_async_cursor_select_stale_dml_ddl_and_fetch_controls() -> None:
    """Verify AsyncSpannerCursor SELECT, staleness, DML, DML THEN RETURN, DDL, and fetch controls."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        client = AsyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur = client.cursor()
            assert isinstance(cur, AsyncSpannerCursor)
            assert cur.description is None
            assert cur.rowcount == -1
            assert cur.lastrowid is None
            assert cur.arraysize == 1

            returned = await cur.execute("SELECT 1 AS a, 'x' AS b")
            assert returned is cur
            assert await cur.fetchall() == [(1, "x")]
            select_desc = cast("Any", cur.description)
            assert select_desc is not None
            assert [col[0] for col in select_desc] == ["a", "b"]
            assert cur.rowcount == 1
            assert cur.lastrowid is None

            await cur.execute("SELECT n FROM t WHERE MULTI_ROWS")
            cur.arraysize = 2
            assert await cur.fetchmany(0) == []
            assert await cur.fetchmany() == [(1,), (2,)]
            assert await cur.fetchone() == (3,)
            assert await cur.fetchall() == [(4,), (5,)]
            assert await cur.fetchone() is None

            with pytest.raises(ProgrammingError):
                cur.arraysize = 0
            with pytest.raises(ProgrammingError):
                await cur.fetchmany(-1)

            await cur.execute("UPDATE t SET v = 1 WHERE true")
            assert cur.rowcount == 2
            assert cur.description is None

            await cur.execute("INSERT INTO t (id) VALUES (1) THEN RETURN id")
            dml_desc = cast("Any", cur.description)
            assert dml_desc is not None
            assert [col[0] for col in dml_desc] == ["id"]
            assert await cur.fetchall() == [(1,)]
            assert cur.rowcount == 1

            await cur.execute("CREATE TABLE t (id INT64) PRIMARY KEY (id)")
            assert cur.description is None
            assert cur.rowcount == -1
            assert handler.ddl_requests == [["CREATE TABLE t (id INT64) PRIMARY KEY (id)"]]

            await cur.close()
            await cur.close()
            with pytest.raises(InterfaceError):
                await cur.execute("SELECT 1")

            stale_cur = client.cursor(staleness_mode="max_staleness", staleness_value=5000)
            await stale_cur.execute("SELECT 1 AS a, 'x' AS b")
            stale_req = handler.sql_requests[-1]
            assert stale_req.transaction.single_use.read_only.max_staleness.seconds == 5
            await stale_cur.close()
        finally:
            client.close()


@pytest.mark.anyio
async def test_async_cursor_fetch_returns_completed_awaitable() -> None:
    """Verify AsyncSpannerCursor.fetchall returns a completed awaitable without yielding."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, _handler):
        client = AsyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur = client.cursor()
            await cur.execute("SELECT 1 AS a, 'x' AS b")
            expected = await cur.fetchall()
            assert expected

            await cur.execute("SELECT 1 AS a, 'x' AS b")
            step = cur.fetchall().__await__()
            with pytest.raises(StopIteration) as exc_info:
                next(step)
            assert exc_info.value.value == expected
            await cur.close()
        finally:
            client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["fetchone", "fetchmany", "close"])
async def test_async_cursor_ready_methods_complete_without_loop(method: str) -> None:
    """Verify fetchone, fetchmany, and close return completed awaitables."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, _handler):
        client = AsyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur = client.cursor()
            await cur.execute("SELECT 1 AS a, 'x' AS b")
            expected_values: dict[str, Any] = {
                "fetchone": (1, "x"),
                "fetchmany": [(1, "x")],
                "close": None,
            }
            step = getattr(cur, method)().__await__()
            with pytest.raises(StopIteration) as exc_info:
                next(step)
            assert exc_info.value.value == expected_values[method]
            if method != "close":
                await cur.close()
        finally:
            client.close()


@pytest.mark.anyio
async def test_async_cursor_state_errors_raise_at_call() -> None:
    """Verify AsyncSpannerCursor fetch state errors raise immediately at the call."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, _handler):
        client = AsyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur = client.cursor()
            with pytest.raises(ProgrammingError):
                cur.fetchmany(-1)

            await cur.close()
            with pytest.raises(InterfaceError):
                cur.fetchone()
            with pytest.raises(InterfaceError):
                cur.fetchmany()
            with pytest.raises(InterfaceError):
                cur.fetchall()
        finally:
            client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("params", [(), [], {}])
async def test_async_cursor_empty_container_matches_no_parameters(
    params: tuple[Any, ...] | list[Any] | dict[str, Any],
) -> None:
    """Verify empty exact parameter containers bypass param_encoder and match no parameters."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, _handler):
        client = AsyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur = client.cursor()
            await cur.execute("SELECT 1 AS a, 'x' AS b")
            expected = await cur.fetchall()

            await cur.execute("SELECT 1 AS a, 'x' AS b", params)
            assert await cur.fetchall() == expected
            await cur.close()
        finally:
            client.close()


@pytest.mark.anyio
async def test_async_cursor_parameters_executemany_tx_ddl_concurrency_and_errors() -> None:
    """Verify AsyncSpannerCursor encoding, executemany, tx DDL, lazy_begin, concurrency, and SpannerError."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        client = AsyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            with pytest.raises(NotSupportedError):
                client.cursor(lazy_begin=True)
            assert handler.rpc_count == 0

            cur_no_enc = client.cursor()
            encoded_json = SpannerCore.encode_parameters_json({"a": 42})
            assert encoded_json is not None
            await cur_no_enc.execute("SELECT @a AS a, 'x' AS b", encoded_json)
            assert await cur_no_enc.fetchall() == [(42, "x")]

            with pytest.raises(InterfaceError, match="Spanner cursor needs encoded parameters or a param_encoder"):
                await cur_no_enc.execute("SELECT @a AS a, 'x' AS b", {"a": 7})
            assert cur_no_enc.description is None
            assert cur_no_enc.rowcount == -1

            calls: list[Any] = []

            def _encode(value: Any) -> str | None:
                calls.append(value)
                return SpannerCore.encode_parameters_json(value)

            cur_enc = client.cursor(param_encoder=_encode)
            await cur_enc.execute("SELECT @a AS a, 'x' AS b", {"a": 77})
            assert len(calls) == 1
            assert await cur_enc.fetchall() == [(77, "x")]

            await cur_enc.executemany(
                "INSERT INTO t (id) VALUES (@a)",
                [{"a": 1}, {"a": 2}, {"a": 3}],
            )
            assert cur_enc.rowcount == 3
            assert cur_enc.description is None
            assert len(handler.batch_dml_requests) == 1
            assert len(handler.batch_dml_requests[0].statements) == 3

            with pytest.raises(NotSupportedError):
                await cur_enc.executemany("SELECT @a", [{"a": 1}])

            with pytest.raises(SpannerError) as dup_exc:
                await cur_enc.execute("INSERT INTO t (id) VALUES (1) -- DUPLICATE")
            assert dup_exc.value.code == 6
            assert cur_enc.description is None
            assert cur_enc.rowcount == -1

            handler.delay_event = threading.Event()
            handler.entered_delay = threading.Event()

            async def _run_slow() -> AsyncSpannerCursor:
                return await cur_enc.execute("SELECT 1 AS a, 'x' AS b -- SLOW_WAIT")

            in_flight = asyncio.create_task(_run_slow())
            try:
                await asyncio.to_thread(handler.entered_delay.wait, 5.0)
                with pytest.raises(InterfaceError, match="cursor is already executing"):
                    cur_enc.execute("SELECT 1 AS a, 'x' AS b")
            finally:
                handler.delay_event.set()
            await in_flight
            handler.delay_event = None
            handler.entered_delay = None

            tx = await client.begin_read_write_transaction()
            tx_cur = tx.cursor(request_tag="tx-tag", param_encoder=_encode)
            await tx_cur.execute("SELECT @a AS a, 'x' AS b", {"a": 5})
            assert await tx_cur.fetchall() == [(5, "x")]
            await tx_cur.execute("UPDATE t SET v = 1 WHERE true")
            assert tx_cur.rowcount == 2
            await tx_cur.execute("INSERT INTO t (id) VALUES (1) THEN RETURN id")
            assert tx_cur.description is not None
            assert await tx_cur.fetchall() == [(1,)]
            with pytest.raises(
                NotSupportedError,
                match="DDL statements cannot be executed inside a Spanner ReadWrite transaction",
            ):
                await tx_cur.execute("CREATE TABLE t2 (id INT64) PRIMARY KEY (id)")
            await tx_cur.close()
            await tx.rollback()
        finally:
            client.close()


class _RecordingStatementCache:
    """Test double that records any shared-memory statement cache access."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def lookup(self, *args: Any) -> Any:
        self.calls.append(("lookup", args))
        return None

    def insert(self, *args: Any) -> Any:
        self.calls.append(("insert", args))
        return None


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_driver_on_native_cursor_matrix(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async Spanner drivers query, DML, DDL, tx, staleness, params, error class, and zero SHM cache access."""

    @asynccontextmanager
    async def _sync_cm(cm: Any) -> AsyncIterator[Any]:
        with cm as value:
            yield value

    driver_cls: Any = {"sync": SyncSpannerDriver, "async": AsyncSpannerDriver}[mode]
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        broker = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
        recording_cache = _RecordingStatementCache()
        cfg = SpannerConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        driver = driver_cls(cfg, broker=broker, statement_cache=recording_cache)
        try:
            assert await settle(mode, driver.select("SELECT 1 AS a, 'x' AS b")) == [{"a": 1, "b": "x"}]
            rows, cols = await settle(mode, driver.execute_with_description("SELECT 1 AS a, 'x' AS b"))
            assert rows == [(1, "x")]
            assert cols == ("a", "b")
            assert await settle(mode, driver.select_one("SELECT 1 AS a, 'x' AS b")) == {"a": 1, "b": "x"}
            assert await settle(mode, driver.select_one_or_none("SELECT 1 AS a, 'x' AS b")) == {"a": 1, "b": "x"}
            assert await settle(mode, driver.select_value("SELECT 1 AS a, 'x' AS b")) == 1

            assert await settle(mode, driver.execute("UPDATE t SET v = 1 WHERE true")) == 2
            assert await settle(mode, driver.execute("CREATE TABLE t (id INT64) PRIMARY KEY (id)")) == 0
            assert handler.ddl_requests == [["CREATE TABLE t (id INT64) PRIMARY KEY (id)"]]

            with pytest.raises(NotSupportedError):
                driver.cursor(lazy_begin=True)

            tx_cm = driver.transaction() if mode == "async" else _sync_cm(driver.transaction())
            async with tx_cm:
                assert await settle(mode, driver.select("SELECT 1 AS a, 'x' AS b")) == [{"a": 1, "b": "x"}]
                assert handler.sql_requests[-1].transaction.id == b"tx-wire-1"
                with pytest.raises(NotSupportedError):
                    await settle(mode, driver.execute("CREATE TABLE t2 (id INT64) PRIMARY KEY (id)"))
                with pytest.raises(NotSupportedError):
                    driver.cursor(lazy_begin=True)

            def _sync_tx_body(tx: SyncSpannerTransaction) -> tuple[int, list[Any], Any, Any]:
                dml_count = tx.execute("UPDATE t SET v = 1 WHERE true")
                queried = tx.query("SELECT @a AS a, 'x' AS b", {"a": 9})
                one = tx.query_one("SELECT @a AS a, 'x' AS b", {"a": 11})
                scalar = tx.select_value("SELECT @a AS a, 'x' AS b", {"a": 13})
                return dml_count, queried, one, scalar

            async def _async_tx_body(tx: Any) -> tuple[int, list[Any], Any, Any]:
                dml_count = await tx.execute("UPDATE t SET v = 1 WHERE true")
                queried = await tx.query("SELECT @a AS a, 'x' AS b", {"a": 9})
                one = await tx.query_one("SELECT @a AS a, 'x' AS b", {"a": 11})
                scalar = await tx.select_value("SELECT @a AS a, 'x' AS b", {"a": 13})
                return dml_count, queried, one, scalar

            tx_body: Any = _sync_tx_body if mode == "sync" else _async_tx_body
            tx_res = await settle(mode, driver.run_in_transaction(tx_body))
            assert tx_res == (2, [{"a": 9, "b": "x"}], {"a": 11, "b": "x"}, 13)

            assert await settle(
                mode,
                driver.select(
                    "SELECT 1 AS a, 'x' AS b",
                    staleness=StalenessBound.max_staleness(5000),
                ),
            ) == [{"a": 1, "b": "x"}]
            assert handler.sql_requests[-1].transaction.single_use.read_only.max_staleness.seconds == 5

            assert await settle(mode, driver.select("SELECT @a AS a, 'x' AS b", {"a": 5})) == [{"a": 5, "b": "x"}]

            for idx in range(10):
                assert await settle(mode, driver.select("SELECT @a AS a, 'x' AS b", {"a": idx})) == [
                    {"a": idx, "b": "x"}
                ]

            with pytest.raises(SpannerError) as dup_exc:
                await settle(mode, driver.execute("INSERT INTO t (id) VALUES (1) -- DUPLICATE"))
            assert dup_exc.value.code == 6

            assert recording_cache.calls == []
            broker_stats = broker.stats()
            assert broker_stats.total_acquired == 0
            assert broker_stats.active_leases == 0
            sc = broker.statement_cache()
            assert sc is not None
            cache_stats = sc.stats()
            assert cache_stats.inserts == 0
            assert cache_stats.hits == 0
        finally:
            await settle(mode, driver.close())
