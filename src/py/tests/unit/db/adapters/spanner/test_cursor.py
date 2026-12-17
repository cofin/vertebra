"""Unit tests for native Google Cloud Spanner sync and async cursors."""

import asyncio
import contextlib
import threading
from collections.abc import AsyncIterator, Iterator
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
                client.cursor(staleness_mode="max_staleness", staleness_value=5000, lazy_begin=True)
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
                client.cursor(staleness_mode="max_staleness", staleness_value=5000, lazy_begin=True)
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
                driver.cursor(staleness=StalenessBound.max_staleness(5000), lazy_begin=True)

            tx_cm = driver.transaction() if mode == "async" else _sync_cm(driver.transaction())
            async with tx_cm:
                assert await settle(mode, driver.select("SELECT 1 AS a, 'x' AS b")) == [{"a": 1, "b": "x"}]
                assert handler.sql_requests[-1].transaction.id == b"tx-wire-1"
                with pytest.raises(NotSupportedError):
                    await settle(mode, driver.execute("CREATE TABLE t2 (id INT64) PRIMARY KEY (id)"))
                reused_cursor = driver.cursor(lazy_begin=True)
                try:
                    await settle(mode, reused_cursor.execute("SELECT 1 AS a, 'x' AS b"))
                    assert await settle(mode, reused_cursor.fetchall()) == [(1, "x")]
                    assert handler.sql_requests[-1].transaction.id == b"tx-wire-1"
                finally:
                    await settle(mode, reused_cursor.close())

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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "expected_kind", "has_returning"),
    [
        ("WITH cte AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM cte", "dml", False),
        (
            "@{OPTIMIZER_VERSION=1} /* c */ WITH cte AS (SELECT 1 AS id) UPDATE t SET v = 1 FROM cte WHERE true",
            "dml",
            False,
        ),
        (
            "WITH RECURSIVE c(id) AS (SELECT 1), \"insert\" AS (SELECT ')' AS s) DELETE FROM t WHERE id IN (SELECT id FROM c)",
            "dml",
            False,
        ),
        (
            "WITH cte AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM cte THEN RETURN id",
            "dml",
            True,
        ),
        ("WITH cte AS (SELECT 1 AS a) SELECT a, 'x' AS b FROM cte", "query", False),
        (
            "WITH cte AS (INSERT INTO t (id) VALUES (1) RETURNING id) SELECT * FROM cte",
            "query",
            False,
        ),
    ],
)
async def test_cursor_with_cte_statement_classification(
    mode: Literal["sync", "async"],
    sql: str,
    expected_kind: Literal["dml", "query"],
    has_returning: bool,
) -> None:
    """Verify WITH CTE DML and query statements route through the expected Spanner RPC path."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        client_cls: Any = {"sync": SyncSpannerClient, "async": AsyncSpannerClient}[mode]
        client = client_cls(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur = client.cursor(param_encoder=SpannerCore.encode_parameters_json)
            commits_before = len(handler.commit_requests)

            if expected_kind == "dml":
                if has_returning:
                    await settle(mode, cur.execute(sql))
                    last_req = handler.sql_requests[-1]
                    assert last_req.transaction.id == b"tx-wire-1"
                    assert len(handler.commit_requests) == commits_before + 1
                    dml_desc = cast("Any", cur.description)
                    assert dml_desc is not None
                    assert [col[0] for col in dml_desc] == ["id"]
                    assert await settle(mode, cur.fetchall()) == [(1,)]
                else:
                    with pytest.raises(SpannerError, match="No stats returned"):
                        await settle(mode, cur.execute(sql))
                    last_req = handler.sql_requests[-1]
                    assert last_req.transaction._pb.WhichOneof("selector") == "begin"
                    assert last_req.transaction.begin._pb.WhichOneof("mode") == "read_write"
                    assert cur.description is None
                batch_before = len(handler.batch_dml_requests)
                await settle(mode, cur.executemany(sql, [{"a": 1}, {"a": 2}]))
                assert cur.rowcount == 2
                assert len(handler.batch_dml_requests) == batch_before + 1
            else:
                await settle(mode, cur.execute(sql))
                last_req = handler.sql_requests[-1]
                assert last_req.transaction._pb.WhichOneof("selector") == "single_use"
                assert len(handler.commit_requests) == commits_before
                assert cur.description is not None
                assert await settle(mode, cur.fetchall()) == [(1, "x")]
                with pytest.raises(NotSupportedError):
                    await settle(mode, cur.executemany(sql, [{"a": 1}]))

            await settle(mode, cur.close())
        finally:
            client.close()


@contextlib.contextmanager
def _lazy_spanner_wire_server() -> Iterator[tuple[str, str, Any, dict[str, list[Any]]]]:
    """Wrap the in-process Spanner wire server to track Begin/Rollback and emit streaming inline tx metadata."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        tracked: dict[str, list[Any]] = {
            "begin_requests": [],
            "rollback_requests": [],
        }
        orig_begin = handler._begin_transaction
        orig_rollback = handler._rollback
        orig_streaming = handler._execute_streaming_sql

        def _wrapped_begin(request_bytes: bytes, context: Any) -> bytes:
            req = handler._spanner_pb.BeginTransactionRequest.deserialize(request_bytes)
            with handler.lock:
                tracked["begin_requests"].append(req)
            return bytes(orig_begin(request_bytes, context))

        def _wrapped_rollback(request_bytes: bytes, context: Any) -> bytes:
            req = handler._spanner_pb.RollbackRequest.deserialize(request_bytes)
            with handler.lock:
                tracked["rollback_requests"].append(req)
            return bytes(orig_rollback(request_bytes, context))

        def _wrapped_streaming(request_bytes: bytes, context: Any) -> Any:
            pb = handler._spanner_pb
            req = pb.ExecuteSqlRequest.deserialize(request_bytes)
            selector = req.transaction._pb.WhichOneof("selector")
            if selector != "begin":
                yield from orig_streaming(request_bytes, context)
                return
            meta, values, row_count_exact = handler._handle_sql_common(req, context)
            if meta is None:
                meta = pb.ResultSetMetadata(transaction=pb.Transaction(id=b"tx-stream-1"))
            else:
                meta.transaction = pb.Transaction(id=b"tx-stream-1")
            stats = pb.ResultSetStats(row_count_exact=row_count_exact) if row_count_exact is not None else None
            chunk = pb.PartialResultSet(metadata=meta, stats=stats)
            chunk._pb.values.extend(values)
            yield bytes(pb.PartialResultSet.serialize(chunk))

        handler._begin_transaction = _wrapped_begin
        handler._rollback = _wrapped_rollback
        handler._execute_streaming_sql = _wrapped_streaming
        yield endpoint, admin_endpoint, handler, tracked


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("first_stmt", ["dml", "select", "executemany"])
async def test_client_cursor_lazy_begin_matrix(
    mode: Literal["sync", "async"],
    first_stmt: Literal["dml", "select", "executemany"],
) -> None:
    """Verify Sync/AsyncSpannerClient.cursor(lazy_begin=True) defers begin to the first statement and reuses tx id."""
    with _lazy_spanner_wire_server() as (endpoint, admin_endpoint, handler, tracked):
        client_cls: Any = {"sync": SyncSpannerClient, "async": AsyncSpannerClient}[mode]
        client = client_cls(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur = client.cursor(
                transaction_tag="cur-lazy-tag",
                param_encoder=SpannerCore.encode_parameters_json,
                lazy_begin=True,
            )
            assert handler.rpc_count == 0
            assert tracked["begin_requests"] == []

            expected_tx_id: bytes
            if first_stmt == "dml":
                await settle(mode, cur.execute("UPDATE t SET v = 1 WHERE true"))
                assert cur.rowcount == 2
                first_req = handler.sql_requests[-1]
                assert first_req.transaction._pb.WhichOneof("selector") == "begin"
                assert first_req.transaction.begin._pb.WhichOneof("mode") == "read_write"
                assert first_req.request_options.transaction_tag == "cur-lazy-tag"
                expected_tx_id = b"tx-inline-1"
            elif first_stmt == "select":
                await settle(mode, cur.execute("SELECT 1 AS a, 'x' AS b"))
                assert await settle(mode, cur.fetchall()) == [(1, "x")]
                first_req = handler.sql_requests[-1]
                assert first_req.transaction._pb.WhichOneof("selector") == "begin"
                assert first_req.transaction.begin._pb.WhichOneof("mode") == "read_write"
                assert first_req.request_options.transaction_tag == "cur-lazy-tag"
                expected_tx_id = b"tx-stream-1"
            else:
                await settle(mode, cur.executemany("INSERT INTO t (id) VALUES (@a)", [{"a": 1}, {"a": 2}]))
                assert cur.rowcount == 2
                batch_req = handler.batch_dml_requests[-1]
                assert batch_req.transaction._pb.WhichOneof("selector") == "begin"
                assert batch_req.transaction.begin._pb.WhichOneof("mode") == "read_write"
                assert batch_req.request_options.transaction_tag == "cur-lazy-tag"
                expected_tx_id = b"tx-batch-1"

            await settle(mode, cur.execute("SELECT @a AS a, 'x' AS b", {"a": 9}))
            assert await settle(mode, cur.fetchall()) == [(9, "x")]
            follow_req = handler.sql_requests[-1]
            assert follow_req.transaction._pb.WhichOneof("selector") == "id"
            assert follow_req.transaction.id == expected_tx_id
            assert tracked["begin_requests"] == []

            with pytest.raises(NotSupportedError):
                await settle(mode, cur.execute("CREATE TABLE t2 (id INT64) PRIMARY KEY (id)"))

            await settle(mode, cur.close())
        finally:
            client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_read_write_transaction_lazy_begin_and_zero_rpc_noop(
    mode: Literal["sync", "async"],
) -> None:
    """Verify lazy_begin on ReadWriteTransaction defers begin, reuses id, and makes empty commit/rollback zero-RPC."""
    with _lazy_spanner_wire_server() as (endpoint, admin_endpoint, handler, tracked):
        client_cls: Any = {"sync": SyncSpannerClient, "async": AsyncSpannerClient}[mode]
        client = client_cls(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            tx = await settle(
                mode,
                client.begin_read_write_transaction(
                    transaction_tag="tx-lazy-tag",
                    lazy_begin=True,
                ),
            )
            assert handler.rpc_count == 0
            assert tx.transaction_id == b""

            tx_cur = tx.cursor(request_tag="tx-req-1", param_encoder=SpannerCore.encode_parameters_json)
            await settle(mode, tx_cur.execute("UPDATE t SET v = 1 WHERE true"))
            assert tx.transaction_id == b"tx-inline-1"
            assert handler.sql_requests[-1].transaction._pb.WhichOneof("selector") == "begin"

            await settle(mode, tx_cur.execute("SELECT @a AS a, 'x' AS b", {"a": 11}))
            assert await settle(mode, tx_cur.fetchall()) == [(11, "x")]
            assert handler.sql_requests[-1].transaction.id == b"tx-inline-1"

            commit_res = await settle(mode, tx.commit())
            assert commit_res["commit_timestamp_micros"] == 1_700_000_000_000_000
            assert handler.commit_requests[-1].transaction_id == b"tx-inline-1"
            await settle(mode, tx_cur.close())

            if mode == "async":
                sync_lazy_tx = client.lazy_read_write_transaction(transaction_tag="sync-ctor")
                assert sync_lazy_tx.transaction_id == b""
                sync_lazy_cur = sync_lazy_tx.cursor()
                await sync_lazy_cur.execute("SELECT 1 AS a, 'x' AS b")
                assert sync_lazy_tx.transaction_id == b"tx-stream-1"
                await sync_lazy_tx.rollback()
                assert tracked["rollback_requests"][-1].transaction_id == b"tx-stream-1"
                await sync_lazy_cur.close()

            rpc_before_noop = handler.rpc_count
            commits_before_noop = len(handler.commit_requests)
            rollbacks_before_noop = len(tracked["rollback_requests"])

            noop_commit_tx = await settle(mode, client.begin_read_write_transaction(lazy_begin=True))
            noop_res = await settle(mode, noop_commit_tx.commit())
            assert noop_res["commit_timestamp_micros"] is None
            assert noop_res["mutation_count"] == 0

            noop_rb_tx = await settle(mode, client.begin_read_write_transaction(lazy_begin=True))
            await settle(mode, noop_rb_tx.rollback())

            assert handler.rpc_count == rpc_before_noop
            assert len(handler.commit_requests) == commits_before_noop
            assert len(tracked["rollback_requests"]) == rollbacks_before_noop
            assert tracked["begin_requests"] == []
        finally:
            client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_client_cursor_lazy_begin_commit_rollback_and_close_cleanup(
    mode: Literal["sync", "async"],
) -> None:
    """Standalone lazy_begin cursors expose commit/rollback, reject non-owned cursors, and roll back on close."""
    with _lazy_spanner_wire_server() as (endpoint, admin_endpoint, handler, tracked):
        client_cls: Any = {"sync": SyncSpannerClient, "async": AsyncSpannerClient}[mode]
        client = client_cls(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            autocommit_cur = client.cursor()
            with pytest.raises(NotSupportedError):
                await settle(mode, autocommit_cur.commit())
            with pytest.raises(NotSupportedError):
                await settle(mode, autocommit_cur.rollback())
            await settle(mode, autocommit_cur.close())

            tx = await settle(mode, client.begin_read_write_transaction(lazy_begin=True))
            borrowed_cur = tx.cursor()
            with pytest.raises(NotSupportedError):
                await settle(mode, borrowed_cur.commit())
            with pytest.raises(NotSupportedError):
                await settle(mode, borrowed_cur.rollback())
            await settle(mode, borrowed_cur.close())
            await settle(mode, tx.rollback())

            rpc_baseline = handler.rpc_count
            noop_commit_cur = client.cursor(lazy_begin=True)
            await settle(mode, noop_commit_cur.commit())
            await settle(mode, noop_commit_cur.close())

            noop_rb_cur = client.cursor(lazy_begin=True)
            await settle(mode, noop_rb_cur.rollback())
            await settle(mode, noop_rb_cur.close())
            assert handler.rpc_count == rpc_baseline

            commit_cur = client.cursor(lazy_begin=True)
            await settle(mode, commit_cur.execute("UPDATE t SET v = 1 WHERE true"))
            commits_before = len(handler.commit_requests)
            rollbacks_before = len(tracked["rollback_requests"])
            await settle(mode, commit_cur.commit())
            assert len(handler.commit_requests) == commits_before + 1
            await settle(mode, commit_cur.close())
            assert len(tracked["rollback_requests"]) == rollbacks_before

            with pytest.raises(InterfaceError):
                await settle(mode, commit_cur.commit())
            with pytest.raises(InterfaceError):
                await settle(mode, commit_cur.rollback())

            rb_cur = client.cursor(lazy_begin=True)
            await settle(mode, rb_cur.execute("UPDATE t SET v = 1 WHERE true"))
            rollbacks_before = len(tracked["rollback_requests"])
            await settle(mode, rb_cur.rollback())
            assert len(tracked["rollback_requests"]) == rollbacks_before + 1
            await settle(mode, rb_cur.close())
            assert len(tracked["rollback_requests"]) == rollbacks_before + 1

            close_cur = client.cursor(lazy_begin=True)
            await settle(mode, close_cur.execute("UPDATE t SET v = 1 WHERE true"))
            rollbacks_before = len(tracked["rollback_requests"])
            await settle(mode, close_cur.close())
            assert len(tracked["rollback_requests"]) == rollbacks_before + 1
            await settle(mode, close_cur.close())
            assert len(tracked["rollback_requests"]) == rollbacks_before + 1

            rollbacks_before = len(tracked["rollback_requests"])
            if mode == "async":
                async with client.cursor(lazy_begin=True) as ctx_cur:
                    await ctx_cur.execute("UPDATE t SET v = 1 WHERE true")
            else:
                with client.cursor(lazy_begin=True) as ctx_cur:
                    ctx_cur.execute("UPDATE t SET v = 1 WHERE true")
            assert len(tracked["rollback_requests"]) == rollbacks_before + 1
        finally:
            client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_async_cursor_context_manager_closes_and_propagates(raise_exc: bool) -> None:
    """Verify AsyncSpannerCursor async context manager closes on exit and propagates exceptions."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, _handler):
        client = AsyncSpannerClient(
            database="projects/p/instances/i/databases/d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        try:
            cur: AsyncSpannerCursor | None = None
            if raise_exc:
                with pytest.raises(RuntimeError, match="boom"):
                    async with client.cursor() as entered:
                        cur = entered
                        assert isinstance(cur, AsyncSpannerCursor)
                        assert await cur.execute("SELECT 1 AS a, 'x' AS b") is cur
                        assert await cur.fetchall() == [(1, "x")]
                        msg = "boom"
                        raise RuntimeError(msg)
            else:
                async with client.cursor() as entered:
                    cur = entered
                    assert isinstance(cur, AsyncSpannerCursor)
                    assert await cur.execute("SELECT 1 AS a, 'x' AS b") is cur
                    assert await cur.fetchall() == [(1, "x")]

            assert cur is not None
            with pytest.raises(InterfaceError):
                await cur.execute("SELECT 1")
            with pytest.raises(InterfaceError):
                cur.fetchone()
            await cur.close()
        finally:
            client.close()
