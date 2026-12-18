"""Unit tests for Google Cloud Spanner transactions, abort retries, and commit delay propagation."""

import asyncio
import contextlib
import time as _time
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from typing import Any, Literal

import pytest

from tests.unit.db._doubles import settle
from tests.unit.db.adapters.spanner._doubles import FakeAsyncSpannerClient, FakeSpannerClient
from tests.unit.db.adapters.spanner._doubles import in_process_spanner_wire_server as _in_process_spanner_wire_server
from vertebra._vertebra import (
    SpannerAbortedError,
)
from vertebra.db import NotSupportedError
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    AsyncSpannerTransaction,
    Mutation,
    SpannerConfig,
    SpannerCore,
    StalenessBound,
    SyncSpannerDriver,
    SyncSpannerTransaction,
)


@pytest.mark.parametrize(
    ("error_factory", "expected_calls"),
    [(lambda: SpannerAbortedError("aborted"), 2), (lambda: RuntimeError("aborted"), 1)],
)
def test_run_in_transaction_retries_only_aborted(error_factory: Callable[[], Exception], expected_calls: int) -> None:
    """Only SpannerAbortedError triggers a retry."""
    driver = SyncSpannerDriver(SpannerConfig(), client=FakeSpannerClient())
    calls: list[int] = []

    def work(tx: object) -> str:
        calls.append(1)
        if len(calls) == 1:
            raise error_factory()
        return "ok"

    if expected_calls == 2:
        assert driver.run_in_transaction(work, max_attempts=3) == "ok"
    else:
        with pytest.raises(RuntimeError):
            driver.run_in_transaction(work, max_attempts=3)
    assert len(calls) == expected_calls


@pytest.mark.anyio
@pytest.mark.parametrize("use_context_manager", [False, True])
async def test_spanner_interactive_rw_transaction_commits_mixed_dml_and_mutations_and_rolls_back(
    use_context_manager: bool,
) -> None:
    """Verify sync and async drivers support interactive mixed DML and mutations with atomic commit and rollback."""
    sync_client = FakeSpannerClient()
    sync_client.update_ddl(["CREATE TABLE items (id INT64 NOT NULL, name STRING(64) NOT NULL) PRIMARY KEY (id)"])
    sync_driver = SyncSpannerDriver(SpannerConfig(), client=sync_client)

    if use_context_manager:
        with sync_driver.transaction(transaction_tag="rw-cm") as tx_drv:
            assert tx_drv is sync_driver
            assert isinstance(sync_driver.transaction_id, bytes)
            tx_drv.execute("INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 1, "name": "dml_row"})
            rows_in_tx = tx_drv.select("SELECT id, name FROM items WHERE id = @id FOR UPDATE", {"id": 1})
            assert len(rows_in_tx) == 1
            tx_drv.apply_mutations([Mutation.insert("items", ("id", "name"), [(2, "mut_row")])])
        assert sync_driver.active_transaction is None
        with pytest.raises(RuntimeError, match="rolled_back"), sync_driver.transaction():
            sync_driver.execute("INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 3, "name": "abort_dml"})
            sync_driver.apply_mutations([Mutation.insert("items", ("id", "name"), [(4, "abort_mut")])])
            raise RuntimeError("rolled_back")
    else:
        sync_driver.begin(transaction_tag="rw-manual")
        assert isinstance(sync_driver.transaction_id, bytes)
        sync_driver.execute("INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 1, "name": "dml_row"})
        rows_in_tx = sync_driver.select("SELECT id, name FROM items WHERE id = @id", {"id": 1})
        assert len(rows_in_tx) == 1
        sync_driver.apply_mutations([Mutation.insert("items", ("id", "name"), [(2, "mut_row")])])
        sync_driver.commit()
        sync_driver.begin()
        sync_driver.execute("INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 3, "name": "abort_dml"})
        sync_driver.apply_mutations([Mutation.insert("items", ("id", "name"), [(4, "abort_mut")])])
        sync_driver.rollback()

    sync_rows = sync_driver.select("SELECT id, name FROM items ORDER BY id")
    assert [(r["id"], r["name"]) for r in sync_rows] == [(1, "dml_row"), (2, "mut_row")]
    assert len(sync_client.tx_rollbacks) == 1
    sync_driver.close()

    async_backing = FakeSpannerClient()
    async_backing.update_ddl(["CREATE TABLE items (id INT64 NOT NULL, name STRING(64) NOT NULL) PRIMARY KEY (id)"])
    async_driver = AsyncSpannerDriver(SpannerConfig(), client=FakeAsyncSpannerClient(async_backing))

    if use_context_manager:
        async with async_driver.transaction(transaction_tag="rw-async-cm") as tx_drv:
            assert tx_drv is async_driver
            assert isinstance(async_driver.transaction_id, bytes)
            await tx_drv.execute("INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 10, "name": "dml_row"})
            rows_in_tx = await tx_drv.select("SELECT id, name FROM items WHERE id = @id FOR UPDATE", {"id": 10})
            assert len(rows_in_tx) == 1
            await tx_drv.apply_mutations([Mutation.insert("items", ("id", "name"), [(20, "mut_row")])])
        assert async_driver.active_transaction is None
        with pytest.raises(RuntimeError, match="rolled_back"):
            async with async_driver.transaction():
                await async_driver.execute(
                    "INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 30, "name": "abort_dml"}
                )
                await async_driver.apply_mutations([Mutation.insert("items", ("id", "name"), [(40, "abort_mut")])])
                raise RuntimeError("rolled_back")
    else:
        await async_driver.begin(transaction_tag="rw-async-manual")
        assert isinstance(async_driver.transaction_id, bytes)
        await async_driver.execute("INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 10, "name": "dml_row"})
        rows_in_tx = await async_driver.select("SELECT id, name FROM items WHERE id = @id", {"id": 10})
        assert len(rows_in_tx) == 1
        await async_driver.apply_mutations([Mutation.insert("items", ("id", "name"), [(20, "mut_row")])])
        await async_driver.commit()
        await async_driver.begin()
        await async_driver.execute("INSERT INTO items (id, name) VALUES (@id, @name)", {"id": 30, "name": "abort_dml"})
        await async_driver.apply_mutations([Mutation.insert("items", ("id", "name"), [(40, "abort_mut")])])
        await async_driver.rollback()

    async_rows = await async_driver.select("SELECT id, name FROM items ORDER BY id")
    assert [(r["id"], r["name"]) for r in async_rows] == [(10, "dml_row"), (20, "mut_row")]
    assert len(async_backing.tx_rollbacks) == 1
    await async_driver.close()


@pytest.mark.parametrize("use_context_manager", [False, True])
def test_spanner_interactive_tx_rejects_ddl_and_nesting(use_context_manager: bool) -> None:
    """Verify interactive transactions reject DDL statements and nested transactions."""
    client = FakeSpannerClient()
    driver = SyncSpannerDriver(SpannerConfig(), client=client)
    if use_context_manager:
        with driver.transaction():
            with pytest.raises(NotSupportedError, match="DDL statements"):
                driver.execute("CREATE TABLE t (id INT64) PRIMARY KEY (id)")
            with pytest.raises(NotSupportedError, match="Nested"):
                driver.begin()
    else:
        driver.begin()
        with pytest.raises(NotSupportedError, match="Nested"):
            driver.begin()
        driver.rollback()
    driver.close()


@pytest.mark.anyio
async def test_spanner_max_commit_delay_propagates_to_clients_and_drivers() -> None:
    """Verify max_commit_delay_ms configures Rust clients and forwards through sync and async drivers."""
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        endpoint="http://127.0.0.1:9010",
        max_commit_delay_ms=25,
    )
    sync_rust = SpannerCore.create_sync_rust_client(cfg)
    async_rust = SpannerCore.create_async_rust_client(cfg)
    assert sync_rust.max_commit_delay_ms == 25
    assert async_rust.max_commit_delay_ms == 25

    sync_fake = FakeSpannerClient()
    sync_fake.update_ddl(["CREATE TABLE items (id INT64 NOT NULL, name STRING(64) NOT NULL) PRIMARY KEY (id)"])
    sync_driver = SyncSpannerDriver(cfg, client=sync_fake)
    sync_driver.apply_mutations(
        [Mutation.insert_or_update("items", ("id", "name"), [(1, "a")])],
        max_commit_delay_ms=40,
    )
    assert sync_fake.last_max_commit_delay_ms == 40

    def _sync_tx(tx: SyncSpannerTransaction) -> None:
        tx.insert_or_update("items", ("id", "name"), [(2, "b")])

    sync_driver.run_in_transaction(_sync_tx, max_commit_delay_ms=35)
    assert sync_fake.last_max_commit_delay_ms == 35
    sync_driver.close()

    async_fake_backing = FakeSpannerClient()
    async_fake_backing.update_ddl(["CREATE TABLE items (id INT64 NOT NULL, name STRING(64) NOT NULL) PRIMARY KEY (id)"])
    async_driver = AsyncSpannerDriver(cfg, client=FakeAsyncSpannerClient(async_fake_backing))
    await async_driver.apply_mutations(
        [Mutation.insert_or_update("items", ("id", "name"), [(1, "a")])],
        max_commit_delay_ms=45,
    )
    assert async_fake_backing.last_max_commit_delay_ms == 45

    async def _async_tx(tx: Any) -> None:
        tx.insert_or_update("items", ("id", "name"), [(2, "b")])

    await async_driver.run_in_transaction(_async_tx, max_commit_delay_ms=50)
    assert async_fake_backing.last_max_commit_delay_ms == 50
    await async_driver.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("retry_delay_ms", "expected_min_s", "expected_max_s"),
    [(25, 0.025, 0.025), (None, 0.01, 0.015)],
)
async def test_spanner_run_in_transaction_abort_backoff_and_previous_tx_id(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
    retry_delay_ms: int | None,
    expected_min_s: float,
    expected_max_s: float,
) -> None:
    """Verify sync and async Spanner drivers honor server retry_delay_ms, bounded jittered fallback, and previous_transaction_id."""
    sleep_delays: list[float] = []
    if mode == "sync":
        monkeypatch.setattr(_time, "sleep", sleep_delays.append)
    else:

        async def _fake_sleep(delay: float) -> None:
            sleep_delays.append(delay)

        monkeypatch.setattr(asyncio, "sleep", _fake_sleep)

    fake_backing = FakeSpannerClient()
    fake_backing.update_ddl(["CREATE TABLE items (id INT64 NOT NULL) PRIMARY KEY (id)"])
    driver_cls: Any = {"sync": SyncSpannerDriver, "async": AsyncSpannerDriver}[mode]
    client: Any = fake_backing if mode == "sync" else FakeAsyncSpannerClient(fake_backing)
    driver = driver_cls(SpannerConfig(project_id="p", instance_id="i", database_id="d"), client=client)
    seen_tx_ids: list[bytes] = []

    def _sync_op(tx: SyncSpannerTransaction) -> str:
        seen_tx_ids.append(tx.transaction_id)
        if len(seen_tx_ids) == 1:
            tx.execute("INSERT INTO items (id) VALUES (@id)", {"id": 1})
            exc = SpannerAbortedError("aborted")
            exc.retry_delay_ms = retry_delay_ms
            raise exc
        tx.execute("INSERT INTO items (id) VALUES (@id)", {"id": 2})
        return "committed"

    async def _async_op(tx: Any) -> str:
        seen_tx_ids.append(tx.transaction_id)
        if len(seen_tx_ids) == 1:
            await tx.execute("INSERT INTO items (id) VALUES (@id)", {"id": 1})
            exc = SpannerAbortedError("aborted")
            exc.retry_delay_ms = retry_delay_ms
            raise exc
        await tx.execute("INSERT INTO items (id) VALUES (@id)", {"id": 2})
        return "committed"

    op: Any = _sync_op if mode == "sync" else _async_op
    result = await settle(mode, driver.run_in_transaction(op, max_attempts=3, transaction_tag=f"retry-{mode}"))
    assert result == "committed"
    assert len(seen_tx_ids) == 2
    assert len(sleep_delays) == 1
    assert expected_min_s <= sleep_delays[0] <= expected_max_s
    assert fake_backing.begin_tx_calls[0]["previous_transaction_id"] is None
    assert fake_backing.begin_tx_calls[1]["previous_transaction_id"] == seen_tx_ids[0]
    assert fake_backing.tx_rollbacks == [seen_tx_ids[0]]
    assert await settle(mode, driver.select("SELECT id FROM items ORDER BY id")) == [{"id": 2}]
    await settle(mode, driver.close())


@pytest.mark.anyio
async def test_spanner_driver_base_and_generic_run_in_transaction() -> None:
    """Verify generic run_in_transaction inference across sync and async callbacks."""
    cfg = SpannerConfig(project_id="test-proj", instance_id="inst", database_id="db")
    fake_backing = FakeSpannerClient()
    sync_driver = SyncSpannerDriver(cfg, client=fake_backing)

    def _sync_bool(tx: SyncSpannerTransaction) -> bool:
        return bool(tx.transaction_id)

    sync_flag: bool = sync_driver.run_in_transaction(_sync_bool)
    assert sync_flag is True
    sync_driver.close()

    async_driver = AsyncSpannerDriver(cfg, client=FakeAsyncSpannerClient(FakeSpannerClient()))

    async def _async_bool(tx: AsyncSpannerTransaction) -> bool:
        return bool(tx.transaction_id)

    def _plain_sync_bool(tx: AsyncSpannerTransaction) -> bool:
        return bool(tx.transaction_id)

    async_flag: bool = await async_driver.run_in_transaction(_async_bool)
    plain_flag: bool = await async_driver.run_in_transaction(_plain_sync_bool)
    assert async_flag is True
    assert plain_flag is True
    await async_driver.close()


@contextlib.contextmanager
def _lazy_tx_wire_server() -> Iterator[tuple[str, str, Any, dict[str, list[Any]]]]:
    """Wrap the in-process Spanner wire server to track Begin/Rollback and streaming inline tx metadata."""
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


@asynccontextmanager
async def _sync_cm(cm: Any) -> AsyncIterator[Any]:
    with cm as value:
        yield value


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("entry_mode", ["begin", "transaction_cm", "cursor"])
async def test_spanner_lazy_begin_transactions_defer_rpc_and_commit_or_rollback(
    mode: Literal["sync", "async"],
    entry_mode: Literal["begin", "transaction_cm", "cursor"],
) -> None:
    """Verify begin(lazy_begin=True), transaction(lazy_begin=True), and cursor(lazy_begin=True) defer BeginTransaction."""
    driver_cls: Any = {"sync": SyncSpannerDriver, "async": AsyncSpannerDriver}[mode]
    with _lazy_tx_wire_server() as (endpoint, admin_endpoint, handler, tracked):
        cfg = SpannerConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        driver = driver_cls(cfg)
        try:
            if entry_mode == "begin":
                await settle(mode, driver.begin(transaction_tag="tx-lazy-begin", lazy_begin=True))
                assert handler.rpc_count == 0
                assert tracked["begin_requests"] == []
                assert driver.active_transaction is not None
                assert driver.active_transaction.lazy_begin is True
                assert driver.transaction_id == b""

                rows = await settle(mode, driver.select("SELECT 1 AS a, 'x' AS b"))
                assert rows == [{"a": 1, "b": "x"}]
                assert driver.transaction_id == b"tx-stream-1"
                assert handler.sql_requests[-1].transaction._pb.WhichOneof("selector") == "begin"

                assert await settle(mode, driver.execute("UPDATE t SET v = 1 WHERE true")) == 2
                assert handler.sql_requests[-1].transaction.id == b"tx-stream-1"

                await settle(mode, driver.commit())
                assert driver.active_transaction is None
                assert handler.commit_requests[-1].transaction_id == b"tx-stream-1"
                assert tracked["begin_requests"] == []
            elif entry_mode == "transaction_cm":
                tx_cm = (
                    driver.transaction(transaction_tag="tx-lazy-cm", lazy_begin=True)
                    if mode == "async"
                    else _sync_cm(driver.transaction(transaction_tag="tx-lazy-cm", lazy_begin=True))
                )
                async with tx_cm:
                    assert handler.rpc_count == 0
                    assert driver.active_transaction is not None
                    assert driver.active_transaction.lazy_begin is True
                    assert driver.transaction_id == b""

                    assert await settle(mode, driver.execute("UPDATE t SET v = 1 WHERE true")) == 2
                    assert driver.transaction_id == b"tx-inline-1"
                    reused_cur = driver.cursor(lazy_begin=True)
                    try:
                        await settle(mode, reused_cur.execute("SELECT @a AS a, 'x' AS b", {"a": 5}))
                        assert await settle(mode, reused_cur.fetchall()) == [(5, "x")]
                        assert handler.sql_requests[-1].transaction.id == b"tx-inline-1"
                    finally:
                        await settle(mode, reused_cur.close())

                exited_tx = driver.active_transaction
                assert exited_tx is None
                assert handler.commit_requests[-1].transaction_id == b"tx-inline-1"
                assert tracked["begin_requests"] == []

                rpc_before_noop = handler.rpc_count
                commits_before_noop = len(handler.commit_requests)
                noop_cm = (
                    driver.transaction(lazy_begin=True)
                    if mode == "async"
                    else _sync_cm(driver.transaction(lazy_begin=True))
                )
                async with noop_cm:
                    noop_tx = driver.active_transaction
                    assert noop_tx is not None
                    assert driver.transaction_id == b""
                assert handler.rpc_count == rpc_before_noop
                assert len(handler.commit_requests) == commits_before_noop
            else:
                cur = driver.cursor(transaction_tag="tx-lazy-cur", lazy_begin=True)
                try:
                    assert handler.rpc_count == 0
                    assert driver.active_transaction is not None
                    assert driver.active_transaction.lazy_begin is True
                    assert driver.transaction_id == b""

                    await settle(mode, cur.execute("SELECT 1 AS a, 'x' AS b"))
                    assert await settle(mode, cur.fetchall()) == [(1, "x")]
                    assert driver.transaction_id == b"tx-stream-1"
                    assert handler.sql_requests[-1].transaction._pb.WhichOneof("selector") == "begin"

                    await settle(mode, driver.rollback())
                    assert driver.active_transaction is None
                    assert tracked["rollback_requests"][-1].transaction_id == b"tx-stream-1"
                    assert tracked["begin_requests"] == []
                finally:
                    await settle(mode, cur.close())

            with pytest.raises(RuntimeError, match="abort-lazy"):
                err_cm = (
                    driver.transaction(lazy_begin=True)
                    if mode == "async"
                    else _sync_cm(driver.transaction(lazy_begin=True))
                )
                async with err_cm:
                    await settle(mode, driver.execute("UPDATE t SET v = 1 WHERE true"))
                    raise RuntimeError("abort-lazy")
            assert driver.active_transaction is None
            assert tracked["rollback_requests"][-1].transaction_id == b"tx-inline-1"
            assert tracked["begin_requests"] == []
        finally:
            await settle(mode, driver.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_lazy_begin_rejects_non_strong_staleness(mode: Literal["sync", "async"]) -> None:
    """Verify non-strong staleness with lazy_begin=True raises NotSupportedError even inside an active transaction."""
    driver_cls: Any = {"sync": SyncSpannerDriver, "async": AsyncSpannerDriver}[mode]
    with _lazy_tx_wire_server() as (endpoint, admin_endpoint, handler, _tracked):
        cfg = SpannerConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        driver = driver_cls(cfg)
        try:
            with pytest.raises(NotSupportedError, match="lazy_begin"):
                driver.cursor(staleness=StalenessBound.max_staleness(5000), lazy_begin=True)
            assert driver.active_transaction is None
            assert handler.rpc_count == 0

            tx_cm = (
                driver.transaction(lazy_begin=True)
                if mode == "async"
                else _sync_cm(driver.transaction(lazy_begin=True))
            )
            async with tx_cm:
                with pytest.raises(NotSupportedError, match="lazy_begin"):
                    driver.cursor(staleness=StalenessBound.exact_staleness(1000), lazy_begin=True)
                assert driver.active_transaction is not None
        finally:
            await settle(mode, driver.close())
