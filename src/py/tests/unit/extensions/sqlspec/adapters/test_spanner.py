"""Unit tests for Vertebra SQLSpec Spanner adapter, driver, cursor, and cache-hit execution."""

import asyncio
import inspect
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, contextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

import pyarrow as pa
import pytest
from sqlspec.core import SQL, ArrowResult, StackResult, StatementStack, TypedParameter
from sqlspec.data_dictionary import MetadataCapabilityProfile, get_data_dictionary_loader
from sqlspec.exceptions import (
    ImproperConfigurationError as SQLSpecImproperConfigurationError,
)
from sqlspec.exceptions import (
    NotFoundError,
    UniqueViolationError,
)
from sqlspec.utils.adapters import resolve_adapter_name

from tests._support import enter_context, settle
from tests._support.sql import (
    CountingAsyncCursor,
    CountingSyncCursor,
    RecordingAsyncCursor,
    RecordingSyncCursor,
    StoreFakeSpannerClient,
)
from tests._support.sql_adapters.spanner import (
    ClosableFakeSpannerClient,
    FakeAsyncSpannerClient,
    in_process_spanner_wire_server,
)
from vertebra._vertebra import SpannerError
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    Mutation,
    MutationGroup,
    SpannerConfig,
    StalenessBound,
    SyncSpannerDriver,
)
from vertebra.db.adapters.spanner._native import SyncSpannerCursor
from vertebra.db.adapters.spanner.farmhash import farm_fingerprint64
from vertebra.db.arrow import ArrowCursor
from vertebra.db.dbapi import connect
from vertebra.db.driver import NotSupportedError
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpangresAsyncConfig,
    SpangresSyncConfig,
    SpannerAsyncConfig,
    SpannerAsyncDataDictionary,
    SpannerAsyncDriver,
    SpannerConnection,
    SpannerEventQueueStore,
    SpannerLitestarStore,
    SpannerSyncConfig,
    SpannerSyncDataDictionary,
    SpannerSyncDriver,
    encode_spanner_parameters,
)
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpannerAsyncDriver as SQLSpecAsyncSpannerDriver,
)
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpannerSyncDriver as SQLSpecSyncSpannerDriver,
)
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    compile_spanner_statement,
    default_statement_config,
    farm_fingerprint_shard,
    farmhash_fingerprint64,
    normalize_spanner_dialect,
)
from vertebra.extensions.sqlspec.driver import (
    BaseAsyncDriver,
    BaseSyncDriver,
)
from vertebra.extensions.sqlspec.driver import _helpers as helpers_mod
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json


class _ClosableFakeAsyncSpannerClient(FakeAsyncSpannerClient):
    """FakeAsyncSpannerClient implementing AsyncSpannerClientProtocol.close."""

    __slots__ = ()

    async def close(self) -> None:
        return None


def test_spanner_sync_config_sessions_connection_shim_and_data_dictionary() -> None:
    """Verify SpannerSyncConfig ReadOnly vs ReadWrite sessions, SpannerConnection, and SpannerDataDictionary."""
    core_driver = SyncSpannerDriver(
        SpannerConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="sqlspec-sync-db",
        ),
        client=ClosableFakeSpannerClient(),
    )
    config = SpannerSyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="sqlspec-sync-db",
        storage_backend="memory://",
        connection_instance=core_driver,
    )
    shim = config.create_connection()
    shim.update_ddl(
        [
            """
            CREATE TABLE parent_users (
                user_id STRING(64) NOT NULL,
                email STRING(256) NOT NULL
            ) PRIMARY KEY (user_id)
            """,
            """
            CREATE TABLE child_orders (
                user_id STRING(64) NOT NULL,
                order_id STRING(64) NOT NULL,
                total INT64 NOT NULL
            ) PRIMARY KEY (user_id, order_id),
            INTERLEAVE IN PARENT parent_users ON DELETE CASCADE
            """,
            """
            CREATE NULL_FILTERED INDEX idx_child_orders_total
            ON child_orders (total)
            """,
        ]
    )

    with shim.batch() as batch:
        batch.insert_or_update("parent_users", ("user_id", "email"), [("u1", "u1@example.com")])
        batch.insert_or_update("child_orders", ("user_id", "order_id", "total"), [("u1", "o1", 100)])

    rows = shim.execute_sql("SELECT user_id, email FROM parent_users WHERE user_id = @uid", {"uid": "u1"})
    assert len(rows) == 1
    assert rows[0]["email"] == "u1@example.com"

    with config.provide_session(transaction=False, staleness=StalenessBound.exact_staleness(500)) as ro_session:
        assert ro_session.is_read_only is True
        assert ro_session.in_transaction is False
        fetched = ro_session.select_one(
            "SELECT order_id, total FROM child_orders WHERE user_id = @uid",
            {"uid": "u1"},
        )
        assert fetched["total"] == 100
        with pytest.raises(NotFoundError):
            ro_session.select_one(
                "SELECT order_id, total FROM child_orders WHERE user_id = @uid",
                {"uid": "missing-user"},
            )
        assert (
            ro_session.select_one_or_none(
                "SELECT order_id, total FROM child_orders WHERE user_id = @uid",
                {"uid": "missing-user"},
            )
            is None
        )
        with pytest.raises(ImproperConfigurationError):
            ro_session.execute("DELETE FROM child_orders WHERE user_id = 'u1'")

    with config.provide_session(transaction=True) as rw_session:
        assert rw_session.is_read_only is False
        assert rw_session.in_transaction is True
        rw_session.execute(
            "INSERT INTO child_orders (user_id, order_id, total) VALUES (@uid, @oid, @total)",
            {"uid": "u1", "oid": "o2", "total": 250},
        )
        stack_out = rw_session.execute_stack(
            StatementStack()
            .push_execute("SELECT user_id, order_id, total FROM child_orders")
            .push_execute("SELECT COUNT(*) AS cnt FROM child_orders")
        )
        row_data = stack_out[0].get_result().get_data()
        assert len(row_data) == 2
        assert {row["order_id"] for row in row_data} == {"o1", "o2"}
        assert stack_out[1].get_result().get_data() == [{"cnt": 2}]

        dd = rw_session.data_dictionary
        tables = dd.get_tables(rw_session)
        assert any(t.get("table_name") == "parent_users" for t in tables)
        interleaved = dd.get_interleaved_tables(rw_session, "parent_users")
        assert len(interleaved) == 1
        assert interleaved[0]["table_name"] == "child_orders"
        assert interleaved[0]["parent_table_name"] == "parent_users"
        assert interleaved[0]["on_delete_action"] == "CASCADE"

        cols = dd.get_columns(rw_session, "child_orders")
        assert any(c.get("column_name") == "total" for c in cols)
        idxs = dd.get_indexes(rw_session, "child_orders")
        assert any(i.get("index_name") == "idx_child_orders_total" for i in idxs)

        export_arrow = rw_session.select_to_arrow(
            "SELECT user_id, order_id, total FROM child_orders ORDER BY order_id ASC"
        )
        backend = config.resolve_storage_backend()
        assert backend is not None
        backend.write_arrow_sync("backups/orders.parquet", export_arrow.data, file_format="parquet")
        assert export_arrow.rows_affected == 2

    pg_cfg = SpannerSyncConfig(
        dsn="spangres://proj/inst/db?endpoint=http://127.0.0.1:9010",
    )
    pg_dd = pg_cfg.provide_driver().data_dictionary
    assert pg_dd.dialect == "spangres"
    pg_sql = get_data_dictionary_loader().get_domain_query_text("spanner", "tables", "by_schema", mode="postgresql")
    assert pg_sql is not None
    assert "information_schema.tables" in pg_sql.lower()
    shim.close()


class _ArrowOptionsSpannerClient(ClosableFakeSpannerClient):
    """External Spanner client port recording partition and staleness options."""

    def __init__(self) -> None:
        super().__init__()
        self.arrow_requests: list[tuple[int, bool, str, int]] = []

    def partitioned_query(
        self,
        sql: str,
        params_json: str | None = None,
        max_partitions: int = 8,
        data_boost_enabled: bool = True,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        self.arrow_requests.append((max_partitions, data_boost_enabled, staleness_mode, staleness_ms))
        return super().partitioned_query(
            sql, params_json, max_partitions, data_boost_enabled, staleness_mode, staleness_ms
        )


@pytest.mark.parametrize("config_created", [False, True])
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_native_driver_stack_results_and_batch_dml(
    mode: Literal["sync", "async"],
    config_created: bool,
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SQLSpec retains independent native Spanner reads and the raw batch DML contract in sync and async modes."""
    client = _ArrowOptionsSpannerClient()
    cfg = SpannerConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="stack-db" if mode == "sync" else "stack-async-db",
        dialect=dialect,
    )
    core: Any = (
        SyncSpannerDriver(cfg, client=client)
        if mode == "sync"
        else AsyncSpannerDriver(cfg, client=_ClosableFakeAsyncSpannerClient(client))
    )
    if config_created:
        cfg_cls = SpannerSyncConfig if mode == "sync" else SpannerAsyncConfig
        driver: Any = cfg_cls(core.config, connection_instance=core).create_driver()
    else:
        driver = SQLSpecSyncSpannerDriver(core) if mode == "sync" else SQLSpecAsyncSpannerDriver(core)
    select_sql = (
        "SELECT id FROM stack_items WHERE id = $1"
        if dialect == "spangres"
        else "SELECT id FROM stack_items WHERE id = @id"
    )
    args = (1,) if dialect == "spangres" else ()
    kwargs: dict[str, Any] = {} if dialect == "spangres" else {"id": 1}
    kwargs_two: dict[str, Any] = {} if dialect == "spangres" else {"id": 2}
    try:
        await settle(mode, core.update_ddl(["CREATE TABLE stack_items (id INT64 NOT NULL) PRIMARY KEY (id)"]))
        dml_res = await settle(
            mode,
            driver.execute_stack(
                StatementStack()
                .push_execute("INSERT INTO stack_items (id) VALUES (1)")
                .push_execute("INSERT INTO stack_items (id) VALUES (2)")
            ),
        )
        assert [item.rows_affected for item in dml_res] == [1, 1]
        result = await settle(
            mode,
            driver.execute_stack(
                StatementStack()
                .push_execute(select_sql, *args, **kwargs)
                .push_execute("SELECT COUNT(*) AS n FROM stack_items")
            ),
        )
        assert result[0].get_result().get_data() == [{"id": 1}]
        assert result[1].get_result().get_data() == [{"n": 2}]
        single = await settle(
            mode,
            driver.execute_stack(
                StatementStack().push_execute(select_sql, *((2,) if dialect == "spangres" else ()), **kwargs_two)
            ),
        )
        assert single[0].get_result().get_data() == [{"id": 2}]
        bound = StalenessBound.exact_staleness(750)
        arrow = (
            await settle(
                mode,
                driver.execute_stack(
                    StatementStack().push_execute_arrow(
                        select_sql, *args, data_boost=False, max_partitions=2, staleness=bound, **kwargs
                    )
                ),
            )
        )[0]
        assert arrow.is_arrow_result()
        assert arrow.rows_affected == 1
        assert arrow.get_result().data.to_pylist() == [{"id": 1}]
        assert arrow.get_result().statement.operation_type == "SELECT"
        assert client.arrow_requests == [(2, False, bound.mode, bound.effective_value())]
    finally:
        await settle(mode, core.close())


class _StalenessAndThreadTrackingSpannerClient(StoreFakeSpannerClient):
    """External Spanner client port recording staleness bounds and caller thread identities."""

    def __init__(self) -> None:
        super().__init__()
        self.read_staleness: list[tuple[str, int]] = []
        self.call_threads: list[int] = []

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        self.call_threads.append(threading.get_ident())
        self.read_staleness.append((staleness_mode, staleness_ms))
        return super().query(
            sql,
            params_json=params_json,
            staleness_mode=staleness_mode,
            staleness_ms=staleness_ms,
        )

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> int:
        self.call_threads.append(threading.get_ident())
        return super().execute_dml(
            sql,
            params_json=params_json,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )

    def apply_mutations(
        self,
        mutations_json: str,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> dict[str, Any]:
        self.call_threads.append(threading.get_ident())
        return super().apply_mutations(
            mutations_json,
            transaction_tag=transaction_tag,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            max_commit_delay_ms=max_commit_delay_ms,
        )

    def update_ddl(self, statements: Sequence[str]) -> str:
        self.call_threads.append(threading.get_ident())
        return super().update_ddl(statements)


async def test_spanner_sync_and_async_select_value_routes_through_active_snapshot(
    mode: Literal["sync", "async"],
) -> None:
    """ReadOnly snapshot sessions route select_value through _active_snapshot with the bound StalenessBound."""
    raw_client = _StalenessAndThreadTrackingSpannerClient()
    sp_cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id=f"snap-val-{mode}")
    core: Any = (
        AsyncSpannerDriver(sp_cfg, client=_ClosableFakeAsyncSpannerClient(raw_client))
        if mode == "async"
        else SyncSpannerDriver(sp_cfg, client=raw_client)
    )
    cfg: Any = (SpannerAsyncConfig if mode == "async" else SpannerSyncConfig)(core.config, connection_instance=core)
    bound = StalenessBound.exact_staleness(425)
    total = 27 if mode == "async" else 19
    try:
        await settle(
            mode,
            core.update_ddl(["CREATE TABLE counters (id STRING(32) NOT NULL, total INT64 NOT NULL) PRIMARY KEY (id)"]),
        )
        await settle(
            mode, core.execute("INSERT INTO counters (id, total) VALUES (@id, @total)", {"id": "c1", "total": total})
        )
        raw_client.read_staleness.clear()
        async with enter_context(mode, cfg.provide_session(transaction=False, staleness=bound)) as ro:
            assert await settle(
                mode, ro.select_value("SELECT total FROM counters WHERE id = @id", {"id": "c1"}, value_type=str)
            ) == str(total)
        assert raw_client.read_staleness == [(bound.mode, bound.effective_value())]
    finally:
        await settle(mode, core.close())


@pytest.mark.parametrize(
    ("config_cls", "dialect"),
    [
        (SpannerAsyncConfig, "googlesql"),
        (SpangresAsyncConfig, "spangres"),
    ],
)
async def test_spanner_async_config_native_execution_without_thread_pool(
    monkeypatch: pytest.MonkeyPatch,
    config_cls: type[SpannerAsyncConfig],
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SpannerAsyncConfig and SpangresAsyncConfig execute directly on AsyncSpannerDriver with zero thread offloading."""
    tracking_client = _StalenessAndThreadTrackingSpannerClient()
    async_core = AsyncSpannerDriver(
        SpannerConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="native-async-db",
            dialect=dialect,
        ),
        client=_ClosableFakeAsyncSpannerClient(tracking_client),
    )
    config = config_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="native-async-db",
        connection_instance=async_core,
        share_pool=False,
    )
    loop_tid = threading.get_ident()

    async def _forbidden_to_thread(*_args: Any, **_kwargs: Any) -> Any:
        msg = "asyncio.to_thread must not be used for native AsyncSpannerDriver execution"
        raise AssertionError(msg)

    monkeypatch.setattr(asyncio, "to_thread", _forbidden_to_thread)
    try:
        assert config._resolve_core_driver() is async_core
        await async_core.update_ddl(
            ["CREATE TABLE items (id STRING(64) NOT NULL, qty INT64 NOT NULL) PRIMARY KEY (id)"]
        )

        insert_sql = (
            "INSERT INTO items (id, qty) VALUES ($1, $2)"
            if dialect == "spangres"
            else "INSERT INTO items (id, qty) VALUES (@id, @qty)"
        )
        select_sql = (
            "SELECT qty FROM items WHERE id = $1" if dialect == "spangres" else "SELECT qty FROM items WHERE id = @id"
        )
        insert_params: Any = ("a", 10) if dialect == "spangres" else {"id": "a", "qty": 10}
        batch_params: Any = ("b", 20) if dialect == "spangres" else {"id": "b", "qty": 20}
        select_params: Any = ("b",) if dialect == "spangres" else {"id": "b"}

        tracking_client.call_threads.clear()
        async with config.provide_session(transaction=True) as tx_driver:
            await tx_driver.execute(insert_sql, insert_params)
            counts = await tx_driver.execute_batch_dml([(insert_sql, batch_params)])
            assert counts == [1]

        bound = StalenessBound.exact_staleness(250)
        async with config.provide_session(transaction=False, read_only=True, staleness=bound) as ro_driver:
            qty = await ro_driver.select_value(select_sql, select_params, value_type=int)
            assert qty == 20

        if dialect == "googlesql":
            kv_store = SpannerLitestarStore(config)
            await kv_store.create_table()
            await kv_store.set("sess-1", b"val-1", expires_in=timedelta(seconds=60))
            assert await kv_store.get("sess-1") == b"val-1"

        assert tracking_client.call_threads
        assert set(tracking_client.call_threads) == {loop_tid}
    finally:
        await async_core.close()


@pytest.mark.parametrize("config_cls", [SpannerAsyncConfig, SpangresAsyncConfig])
@pytest.mark.parametrize("sync_kind", ["sync_driver", "spanner_connection"])
async def test_spanner_async_rejects_sync_drivers(
    config_cls: type[SpannerAsyncConfig],
    sync_kind: Literal["sync_driver", "spanner_connection"],
) -> None:
    """Injecting SyncSpannerDriver or SpannerConnection into async configs or driver fails explicitly."""
    sync_core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="reject-sync-db"),
        client=ClosableFakeSpannerClient(),
    )
    injected: Any = sync_core if sync_kind == "sync_driver" else SpannerConnection(sync_core)
    cfg = config_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="reject-sync-db",
        connection_instance=injected,
        share_pool=False,
    )
    try:
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            cfg._resolve_core_driver()
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            cfg.create_driver()
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            async with cfg.provide_connection():
                pass
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            async with cfg.provide_session():
                pass
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            SpannerAsyncDriver(injected)
    finally:
        sync_core.close()


async def test_spanner_provide_session_rw_transactions_autocommit_and_snapshot_precedence(
    mode: Literal["sync", "async"],
) -> None:
    """provide_session begins/commits/rolls back RW transactions, defaults transaction=False to autocommit, and prioritizes active_snapshot."""
    fake_client = ClosableFakeSpannerClient()
    sp_cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id=f"tx-lifecycle-{mode}")
    core: Any = (
        AsyncSpannerDriver(sp_cfg, client=_ClosableFakeAsyncSpannerClient(fake_client))
        if mode == "async"
        else SyncSpannerDriver(sp_cfg, client=fake_client)
    )
    cfg: Any = (SpannerAsyncConfig if mode == "async" else SpannerSyncConfig)(
        core.config, connection_instance=core, share_pool=False
    )
    try:
        async with enter_context(mode, cfg.provide_session(transaction=False)) as autocommit:
            assert autocommit.is_read_only is False and autocommit.in_transaction is False
            await settle(
                mode,
                autocommit.execute(
                    "CREATE TABLE ledger (id STRING(64) NOT NULL, amount INT64 NOT NULL) PRIMARY KEY (id)"
                ),
            )
            await settle(
                mode,
                autocommit.execute(
                    "INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-0", "amount": 10}
                ),
            )

        before_tx = len(fake_client.begin_tx_calls)
        async with enter_context(mode, cfg.provide_session(transaction=True)) as rw:
            assert rw.in_transaction is True
            await settle(
                mode, rw.execute("INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-1", "amount": 25})
            )
        assert len(fake_client.begin_tx_calls) == before_tx + 1 and len(fake_client.tx_rollbacks) == 0

        with pytest.raises(RuntimeError, match="abort tx"):
            async with enter_context(mode, cfg.provide_session(transaction=True)) as rw_fail:
                await settle(
                    mode,
                    rw_fail.execute(
                        "INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-bad", "amount": 99}
                    ),
                )
                raise RuntimeError("abort tx")
        assert len(fake_client.tx_rollbacks) == 1

        async with enter_context(mode, cfg.provide_session(transaction=False, read_only=True)) as ro:
            assert ro.is_read_only is True
            rows = await settle(mode, ro.select("SELECT id, amount FROM ledger ORDER BY id"))
            assert [r["id"] for r in rows] == ["row-0", "row-1"]
    finally:
        await settle(mode, cfg.close())


async def test_spanner_farmhash_fingerprint_and_cached_core_close() -> None:
    """farmhash_fingerprint64 re-exports farm_fingerprint64, farm_fingerprint_shard delegates to it, and close() cleans cached cores."""
    assert farmhash_fingerprint64 is farm_fingerprint64
    medium_key = "user-session-identifier-with-forty-bytes"
    long_key = "x" * 96
    assert farm_fingerprint_shard(medium_key, 16) == abs(farm_fingerprint64(medium_key)) % 16
    assert farm_fingerprint_shard(long_key, 32) == abs(farm_fingerprint64(long_key)) % 32

    class _ClosableCoreStub:
        def __init__(self) -> None:
            self.closed_count = 0

        def close(self) -> None:
            self.closed_count += 1

    class _AsyncClosableCoreStub:
        def __init__(self) -> None:
            self.closed_count = 0

        async def close(self) -> None:
            self.closed_count += 1

    sync_stub = _ClosableCoreStub()
    sync_cfg = SpannerSyncConfig(project_id="p", instance_id="i", database_id="d", share_pool=False)
    cast("Any", sync_cfg)._cached_core = sync_stub
    sync_cfg.close()
    assert sync_stub.closed_count == 1
    assert sync_cfg._cached_core is None

    async_stub = _AsyncClosableCoreStub()
    sync_helper_stub = _ClosableCoreStub()
    async_cfg = SpannerAsyncConfig(project_id="p", instance_id="i", database_id="d", share_pool=False)
    cast("Any", async_cfg)._cached_core = async_stub
    cast("Any", async_cfg)._cached_sync_core = sync_helper_stub
    await async_cfg.close()
    assert async_stub.closed_count == 1
    assert sync_helper_stub.closed_count == 1
    assert async_cfg._cached_core is None
    assert async_cfg._cached_sync_core is None


class _CodedSpannerError(SpannerError):
    """Test subclass enabling explicit ``code`` attachment on ``SpannerError`` instances."""


def _make_spanner_error(message: str, code: int | None = None) -> SpannerError:
    if code is None:
        return SpannerError(message)
    exc = _CodedSpannerError(message)
    exc.code = code
    return exc


class _RecordingSyncSnapshot:
    """Offline synchronous snapshot handle for ``SpannerSyncConfig.provide_session`` tests."""

    def __init__(self, parent: "_RecordingSpannerSyncNative", staleness: StalenessBound | None) -> None:
        self.parent = parent
        self.staleness = staleness
        self.closed = False

    def query(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.parent.calls.append(("snapshot_query", (sql, parameters, self.staleness), dict(kwargs)))
        if self.parent.description_cols:
            return [dict(zip(self.parent.description_cols, row, strict=False)) for row in self.parent.description_rows]
        return list(self.parent.select_rows)

    def close(self) -> None:
        self.closed = True


class _RecordingSpannerSyncNative:
    """Offline synchronous double simulating ``SyncSpannerDriver`` calls."""

    def __init__(self, *, dialect: str = "googlesql") -> None:
        self.project_id = "proj-spanner"
        self.instance_id = "inst-spanner"
        self.database_id = "db-spanner"
        self.dialect = dialect
        self.spanner_dialect = dialect
        self.config = SpannerConfig(
            project_id="proj-spanner",
            instance_id="inst-spanner",
            database_id="db-spanner",
            dialect="spangres" if dialect == "spangres" else "googlesql",
        )
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.description_rows: list[Any] = []
        self.description_cols: list[str] = []
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def cursor(self, **kwargs: Any) -> RecordingSyncCursor:
        return RecordingSyncCursor(
            self,
            record_kwargs=kwargs,
            group_call_args=True,
            fallback_column=None,
            select_rowcount=None,
        )

    @contextmanager
    def snapshot(self, staleness: StalenessBound | None = None, *, multi_use: bool = True) -> Any:
        snap = _RecordingSyncSnapshot(self, staleness)
        self.calls.append(("snapshot", (staleness, multi_use), {}))
        try:
            yield snap
        finally:
            snap.close()

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute", (sql, parameters), dict(kwargs)))
        return 1

    def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        batch = list(param_sets or [])
        self.calls.append(("execute_many", (sql, batch), dict(kwargs)))
        return len(batch)

    def execute_batch_dml(self, statements: Any, **kwargs: Any) -> list[int]:
        items = list(statements)
        self.calls.append(("execute_batch_dml", items, dict(kwargs)))
        return [1 for _ in items]

    def execute_partitioned_dml(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute_partitioned_dml", (sql, parameters), dict(kwargs)))
        return 7

    def execute_script(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("execute_script", (sql, parameters), dict(kwargs)))
        return [{"ok": True}]

    def execute_with_description(self, sql: str, parameters: Any = None, **kwargs: Any) -> tuple[list[Any], list[str]]:
        self.calls.append(("execute_with_description", (sql, parameters), dict(kwargs)))
        return self.description_rows, self.description_cols

    def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("select", (sql, parameters), dict(kwargs)))
        return list(self.select_rows)

    def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 1, "name": "alpha"}], threshold_rows=1)

    def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> int:
        self.calls.append(("load_from_arrow", (table, source), dict(kwargs)))
        return int(getattr(source, "num_rows", 2))

    def run_in_transaction(self, fn: Any, **kwargs: Any) -> Any:
        self.calls.append(("run_in_transaction", fn, dict(kwargs)))
        return fn(self)

    def apply_mutations(self, mutations: Any, **kwargs: Any) -> dict[str, Any]:
        items = list(mutations)
        self.calls.append(("apply_mutations", items, dict(kwargs)))
        return {"commit_timestamp": "2026-11-16T00:00:00Z"}

    def batch_write(self, mutation_groups: Any, **kwargs: Any) -> list[dict[str, Any]]:
        groups = list(mutation_groups)
        self.calls.append(("batch_write", groups, dict(kwargs)))
        return [{"status": "OK"} for _ in groups]

    def update_ddl(self, statements: Any, **kwargs: Any) -> str:
        stmts = [statements] if isinstance(statements, str) else list(statements)
        self.calls.append(("update_ddl", stmts, dict(kwargs)))
        return "operations/ddl-1"

    def begin(self) -> None:
        self.calls.append(("begin", None, {}))

    def commit(self) -> None:
        self.calls.append(("commit", None, {}))

    def rollback(self) -> None:
        self.calls.append(("rollback", None, {}))


class _RecordingAsyncSnapshot:
    """Offline asynchronous snapshot handle for ``SpannerAsyncConfig.provide_session`` tests."""

    def __init__(self, parent: "_RecordingSpannerAsyncNative", staleness: StalenessBound | None) -> None:
        self.parent = parent
        self.staleness = staleness
        self.closed = False

    async def query(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.parent.calls.append(("snapshot_query", (sql, parameters, self.staleness), dict(kwargs)))
        if self.parent.description_cols:
            return [dict(zip(self.parent.description_cols, row, strict=False)) for row in self.parent.description_rows]
        return list(self.parent.select_rows)

    async def close(self) -> None:
        self.closed = True


class _RecordingSpannerAsyncNative:
    """Offline asynchronous double delegating to ``_RecordingSpannerSyncNative``."""

    def __init__(self, *, dialect: str = "googlesql") -> None:
        sync = _RecordingSpannerSyncNative(dialect=dialect)
        sync.project_id, sync.instance_id, sync.database_id = "proj-async", "inst-async", "db-async"
        sync.config = SpannerConfig(
            project_id="proj-async",
            instance_id="inst-async",
            database_id="db-async",
            dialect="spangres" if dialect == "spangres" else "googlesql",
        )
        self._sync = sync

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "_sync":
            super().__setattr__(name, value)
        else:
            setattr(self._sync, name, value)

    async def close(self) -> None:
        self._sync.closed = True

    def cursor(self, **kwargs: Any) -> RecordingAsyncCursor:
        return RecordingAsyncCursor(
            self, record_kwargs=kwargs, group_call_args=True, fallback_column=None, select_rowcount=None
        )

    @asynccontextmanager
    async def snapshot(
        self, staleness: StalenessBound | None = None, *, multi_use: bool = True
    ) -> AsyncIterator[_RecordingAsyncSnapshot]:
        snap = _RecordingAsyncSnapshot(self, staleness)
        self._sync.calls.append(("snapshot", (staleness, multi_use), {}))
        try:
            yield snap
        finally:
            await snap.close()

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        return self._sync.execute(sql, parameters, **kwargs)

    async def execute_batch_dml(self, statements: Any, **kwargs: Any) -> list[int]:
        return self._sync.execute_batch_dml(statements, **kwargs)

    async def execute_partitioned_dml(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self._sync.calls.append(("execute_partitioned_dml", (sql, parameters), dict(kwargs)))
        return 4

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[Any], list[str]]:
        return self._sync.execute_with_description(sql, parameters, **kwargs)

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.select(sql, parameters, **kwargs)

    async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self._sync.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 2, "name": "beta"}], threshold_rows=1)

    async def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> int:
        self._sync.calls.append(("load_from_arrow", (table, source), dict(kwargs)))
        return int(getattr(source, "num_rows", 2))

    async def batch_write(self, mutation_groups: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.batch_write(mutation_groups, **kwargs)

    async def update_ddl(self, statements: Any, **kwargs: Any) -> str:
        stmts = [statements] if isinstance(statements, str) else list(statements)
        self._sync.calls.append(("update_ddl", stmts, dict(kwargs)))
        return "operations/ddl-async"

    async def begin(self) -> None:
        self._sync.begin()

    async def commit(self) -> None:
        self._sync.commit()

    async def rollback(self) -> None:
        self._sync.rollback()


def test_spanner_and_spangres_config_and_store_resolution() -> None:
    """Verify GoogleSQL and Spangres SQLSpec dialect wiring, adapter resolution, and shim unwrapping."""
    native = _RecordingSpannerSyncNative(dialect="googlesql")
    shim = SpannerConnection(cast("Any", native))
    assert shim.project_id == "proj-spanner"
    assert shim.database_path == "projects/proj-spanner/instances/inst-spanner/databases/db-spanner"

    sync_cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=shim,
    )
    async_cfg = SpannerAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=_RecordingSpannerAsyncNative(dialect="googlesql"),
    )
    pg_sync_cfg = SpangresSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=_RecordingSpannerSyncNative(dialect="spangres"),
    )
    pg_async_cfg = SpangresAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=_RecordingSpannerAsyncNative(dialect="spangres"),
    )
    pg_via_flag = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        dialect="postgresql",
    )

    assert sync_cfg.adapter_name == "vertebra_spanner"
    assert sync_cfg.dialect == "spanner"
    assert sync_cfg.spanner_dialect == "googlesql"
    assert sync_cfg._resolve_core_driver() is native
    assert async_cfg.dialect == "spanner"
    assert async_cfg.spanner_dialect == "googlesql"
    assert pg_sync_cfg.dialect == "spangres"
    assert pg_sync_cfg.spanner_dialect == "spangres"
    assert pg_async_cfg.dialect == "spangres"
    assert pg_via_flag.dialect == "spangres"
    assert pg_via_flag.spanner_dialect == "spangres"

    assert resolve_adapter_name(pg_sync_cfg) == "vertebra_spanner"


@pytest.mark.parametrize(
    "factory",
    [
        lambda: SpannerSyncConfig(project_id="p", instance_id="i", database_id="d", tenant_predicate="tenant_id = @t"),
        lambda: SpannerAsyncConfig(project_id="p", instance_id="i", database_id="d", tenant_id="t-1"),
        lambda: SpannerSyncConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            driver_features={"tenant_predicate": "tenant_id = @t"},
        ),
        lambda: SpannerSyncDriver(_RecordingSpannerSyncNative(), tenant_id="t-2"),
        lambda: SpannerAsyncDriver(_RecordingSpannerAsyncNative(), tenant_predicate="tenant_id = @t"),
    ],
)
def test_spanner_rejects_tenant_enforcement(factory: Any) -> None:
    """Confirm unsupported tenant session enforcement fails loudly with ``NotSupportedError``."""
    with pytest.raises(NotSupportedError, match="Tenant session enforcement"):
        factory()


def test_spanner_encode_parameters_googlesql_and_spangres() -> None:
    """Verify typed parameter encoding and Spangres ``$N`` to ``pN`` normalization."""
    ts = datetime(2026, 11, 16, 1, 2, 3, tzinfo=UTC)
    google_encoded = encode_spanner_parameters(
        {
            "@id": 42,
            "raw": b"payload",
            "meta": {"a": 1},
            "event_doc": {"type": "click", "value": 99},
            "empty_json": TypedParameter([], list, semantic_name="JSON"),
            "ts": ts,
            "wrapped": TypedParameter("ok", str, semantic_name="STRING"),
            "nums": TypedParameter([1, 2], list, semantic_name="ARRAY<INT64>"),
        },
        dialect="googlesql",
    )
    assert google_encoded["id"] == 42
    assert google_encoded["raw"] == {"type": "BYTES", "value": "cGF5bG9hZA=="}
    assert google_encoded["meta"] == {"type": "JSON", "value": '{"a":1}'}
    assert google_encoded["event_doc"] == {"type": "JSON", "value": '{"type":"click","value":99}'}
    assert google_encoded["empty_json"] == {"type": "JSON", "value": "[]"}
    assert google_encoded["ts"] == {"type": "TIMESTAMP", "value": "2026-11-16T01:02:03Z"}
    assert google_encoded["wrapped"] == {"type": "STRING", "value": "ok"}
    assert google_encoded["nums"] == {"type": "ARRAY", "array_type": "INT64", "value": [1, 2]}

    spangres_pos = encode_spanner_parameters([10, "hello"], dialect="spangres")
    assert spangres_pos == {"p1": 10, "p2": "hello"}

    spangres_named = encode_spanner_parameters({"$1": 99, "$2": "world"}, dialect="spangres")
    assert spangres_named == {"p1": 99, "p2": "world"}


async def test_spanner_provide_session_snapshot_read_only_and_rw_transaction(mode: Literal["sync", "async"]) -> None:
    """Verify ReadOnly snapshot guardrails, ReadWrite primitives, Arrow ops, and savepoint rejection."""
    is_async = mode == "async"
    native: Any = (
        _RecordingSpannerAsyncNative(dialect="googlesql")
        if is_async
        else _RecordingSpannerSyncNative(dialect="googlesql")
    )
    native.description_cols = ["id", "name"]
    native.description_rows = [(2, "bob")] if is_async else [(1, "alice")]
    staleness = StalenessBound.exact_staleness(5000)
    cfg_cls: type[Any] = SpannerAsyncConfig if is_async else SpannerSyncConfig
    cfg = cfg_cls(
        project_id="proj-spanner", instance_id="inst-spanner", database_id="db-spanner", connection_instance=native
    )

    async with enter_context(mode, cfg.provide_session(transaction=False, read_only=True, staleness=staleness)) as ro:
        assert ro.is_read_only is True and ro.in_transaction is False and ro.staleness is staleness
        selected = await settle(mode, ro.select("SELECT id, name FROM users WHERE id = @id", {"id": 1}))
        assert selected == ([{"id": 2, "name": "bob"}] if is_async else [{"id": 1, "name": "alice"}])
        for forbidden in (
            lambda: ro.execute("DELETE FROM users WHERE id = @id", {"id": 1}),
            lambda: ro.execute_partitioned_dml("DELETE FROM users WHERE TRUE"),
            lambda: ro.execute_batch_dml([("DELETE FROM users WHERE id = @id", {"id": 1})]),
            lambda: ro.batch_write([MutationGroup((Mutation("insert", "users", ("id",), ((1,),)),))]),
            lambda: ro.update_ddl("CREATE TABLE t (id INT64) PRIMARY KEY (id)"),
            lambda: ro.load_from_arrow("users", pa.table({"id": [1]})),
            ro.begin,
        ):
            with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
                await settle(mode, forbidden())
        arrow_res = await settle(
            mode, ro.select_to_arrow("SELECT id, name FROM users", data_boost=True, max_partitions=6)
        )
        assert isinstance(arrow_res, ArrowResult) and arrow_res.rows_affected == 1

    async with enter_context(mode, cfg.provide_session(transaction=True)) as rw:
        assert rw.is_read_only is False and rw.in_transaction is True
        pdml_count = await settle(
            mode,
            rw.execute_partitioned_dml(
                "DELETE FROM users WHERE active = @active", {"active": False}, exclude_txn_from_change_streams=True
            ),
        )
        assert pdml_count == (4 if is_async else 7)
        batch_counts = await settle(
            mode,
            rw.execute_batch_dml(
                [("INSERT INTO users (id) VALUES (@id)", {"id": 1})], request_tag="req-1", transaction_tag="tx-1"
            ),
        )
        assert batch_counts == [1]
        bw_res = await settle(
            mode,
            rw.batch_write(
                [MutationGroup((Mutation("insert", "users", ("id",), ((2,),)),))], exclude_txn_from_change_streams=True
            ),
        )
        assert bw_res == [{"status": "OK"}]
        bw_call = [c for c in native.calls if c[0] == "batch_write"][-1]
        assert "max_commit_delay_ms" not in bw_call[2] and bw_call[2] == {"exclude_txn_from_change_streams": True}
        assert await settle(mode, rw.update_ddl("ALTER TABLE users ADD COLUMN bio STRING(MAX)")) == (
            "operations/ddl-async" if is_async else "operations/ddl-1"
        )
        job = await settle(mode, rw.load_from_arrow("users", pa.table({"id": [10, 20]}), overwrite=True))
        assert job.telemetry.get("rows_processed") == 2
        assert [c for c in native.calls if c[0] == "load_from_arrow"][-1][2]["upsert"] is False
        with pytest.raises(NotSupportedError, match="savepoints"):
            await settle(mode, rw.create_savepoint("sp_1"))

    arrow_call = [c for c in native.calls if c[0] == "select_to_arrow"][-1]
    assert arrow_call[2]["data_boost_enabled"] is True and arrow_call[2]["max_partitions"] == 6


def test_spanner_statement_stack_batch_dml_and_arrow_bridge() -> None:
    """Verify pure DML ``StatementStack`` coalescing vs mixed fallback plus Arrow bridge semantics."""
    native = _RecordingSpannerSyncNative(dialect="googlesql")
    native.description_cols = ["cnt"]
    native.description_rows = [(2,)]
    drv = SpannerSyncDriver(native, read_only=False, in_transaction=True)

    dml_stack = (
        StatementStack()
        .push_execute("INSERT INTO events (id) VALUES (@id)", {"id": 1})
        .push_execute("INSERT INTO events (id) VALUES (@id)", {"id": 2})
    )
    results = drv.execute_stack(dml_stack)
    assert len(results) == 2
    for item in results:
        assert isinstance(item, StackResult)
        assert item.rows_affected == 1
    assert any(call[0] == "execute_batch_dml" and len(call[1]) == 2 for call in native.calls)

    native.calls.clear()
    mixed_stack = (
        StatementStack()
        .push_execute("SELECT COUNT(*) AS cnt FROM events")
        .push_execute("DELETE FROM events WHERE id = @id", {"id": 99})
    )
    mixed_results = drv.execute_stack(mixed_stack)
    assert len(mixed_results) == 2
    assert not any(call[0] == "execute_batch_dml" for call in native.calls)

    staleness = StalenessBound.exact_staleness(2500)
    arrow_res = drv.select_to_arrow(
        "SELECT id, name FROM users",
        data_boost=True,
        max_partitions=8,
        staleness=staleness,
    )
    assert isinstance(arrow_res, ArrowResult)
    assert arrow_res.rows_affected == 1
    arrow_call = [c for c in native.calls if c[0] == "select_to_arrow"][-1]
    assert arrow_call[2] == {
        "data_boost_enabled": True,
        "max_partitions": 8,
        "staleness": staleness,
    }

    tbl = pa.table({"id": [1, 2, 3]})
    job = drv.load_from_arrow("events", tbl, overwrite=False)
    assert job.status == "completed"
    assert job.telemetry.get("rows_processed") == 3
    load_call = [c for c in native.calls if c[0] == "load_from_arrow"][-1]
    assert load_call[2]["upsert"] is True


def test_spanner_data_dictionary_capabilities() -> None:
    """Verify GoogleSQL and Spangres data dictionary metadata capability profiles and column queries."""
    google_native = _RecordingSpannerSyncNative(dialect="googlesql")
    google_native.description_cols = ["table_name", "column_name", "data_type", "is_nullable", "column_default"]
    google_native.description_rows = [("users", "id", "INT64", "NO", None)]
    spangres_native = _RecordingSpannerSyncNative(dialect="spangres")
    spangres_native.description_cols = ["table_name", "column_name", "data_type", "is_nullable", "column_default"]
    spangres_native.description_rows = [("users", "id", "bigint", "NO", None)]

    google_sync_drv = SpannerSyncDriver(google_native)
    spangres_sync_drv = SpannerSyncDriver(spangres_native)
    google_async_drv = SpannerAsyncDriver(_RecordingSpannerAsyncNative(dialect="googlesql"))

    sync_dd = SpannerSyncDataDictionary()
    spangres_dd = SpannerSyncDataDictionary(dialect="spangres")
    async_dd = SpannerAsyncDataDictionary()

    assert sync_dd.get_version(google_sync_drv) is None
    cap_google = sync_dd.get_metadata_capabilities(google_sync_drv)
    cap_spangres = spangres_dd.get_metadata_capabilities(spangres_sync_drv)
    cap_async = asyncio.run(async_dd.get_metadata_capabilities(google_async_drv))

    assert isinstance(cap_google, MetadataCapabilityProfile)
    assert isinstance(cap_spangres, MetadataCapabilityProfile)
    assert isinstance(cap_async, MetadataCapabilityProfile)
    assert cap_google.dialect == "spanner"
    assert cap_spangres.dialect == "spangres"
    assert cap_google.get("columns") is not None
    assert cap_google.get("change_streams") is not None
    assert cap_google.get("property_graphs") is not None
    assert cap_spangres.get("columns") is not None

    google_cols = sync_dd.get_columns(google_sync_drv, table="users")
    spangres_cols = spangres_dd.get_columns(spangres_sync_drv, table="users")
    assert len(google_cols) == 1 and google_cols[0].get("column_name") == "id"
    assert len(spangres_cols) == 1 and spangres_cols[0].get("column_name") == "id"
    assert any("INFORMATION_SCHEMA.COLUMNS" in c[1][0].upper() for c in google_native.calls)
    assert any("INFORMATION_SCHEMA.COLUMNS" in c[1][0].upper() for c in spangres_native.calls)


async def test_spanner_stores_events_and_litestar() -> None:
    """Verify Spanner EventQueue and Litestar stores across dialects."""
    google_native = _RecordingSpannerSyncNative(dialect="googlesql")
    google_cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=google_native,
    )
    spangres_cfg = SpangresSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=_RecordingSpannerSyncNative(dialect="spangres"),
    )

    ev_google = SpannerEventQueueStore(google_cfg)
    assert any("FARM_FINGERPRINT" in stmt and "ROW DELETION POLICY" in stmt for stmt in ev_google.create_statements())
    assert 0 <= ev_google.compute_shard_id("evt-123") < 16
    assert any(
        "TIMESTAMPTZ" in stmt and "TTL INTERVAL" in stmt
        for stmt in SpannerEventQueueStore(spangres_cfg).create_statements()
    )

    lit_google = SpannerLitestarStore(google_cfg)
    assert "BYTES(MAX)" in lit_google._table_ddl() and "ROW DELETION POLICY" in lit_google._table_ddl()
    assert 0 <= lit_google.compute_shard_id("sess-1") < 16
    await lit_google.create_table()
    await lit_google.set("sess-1", b"session-data", expires_in=timedelta(seconds=60))
    assert any("INSERT OR UPDATE" in c[1][0] or "MERGE" in c[1][0] for c in google_native.calls if c[0] == "execute")

    lit_spangres = SpannerLitestarStore(spangres_cfg)
    assert "BYTEA NOT NULL" in lit_spangres._table_ddl() and "TTL INTERVAL" in lit_spangres._table_ddl()


async def test_spanner_sessions_distinct_drivers_closed_and_stale_reads(mode: Literal["sync", "async"]) -> None:
    """Verify concurrent/repeated ``provide_session`` returns distinct drivers, marks closed, and preserves stale reads."""
    native: Any = _RecordingSpannerAsyncNative() if mode == "async" else _RecordingSpannerSyncNative()
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    cfg = cfg_cls(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=native,
        reset_session_on_release=True,
    )
    async with enter_context(mode, cfg.provide_session()) as d1, enter_context(mode, cfg.provide_session()) as d2:
        assert d1 is not d2
        assert cast("object", d1.connection) is native and cast("object", d2.connection) is native
    assert not d1.connection and not d2.connection
    assert repr(d1.connection) == "<ClosedConnection>" and repr(d2.connection) == "<ClosedConnection>"

    async with enter_context(mode, cfg.provide_connection("ignored-arg", custom_flag=True)) as conn:
        assert conn is native

    staleness = StalenessBound.exact_staleness(2500)
    async with enter_context(
        mode, cfg.provide_session(transaction=False, read_only=True, staleness=staleness)
    ) as ro_drv:
        assert ro_drv.is_read_only is True and ro_drv.in_transaction is False and ro_drv.staleness is staleness
    assert not any(call[0] == "begin" for call in native.calls)

    with pytest.raises(RuntimeError, match="boom"):
        async with enter_context(mode, cfg.provide_session(transaction=True)) as tx_drv:
            assert tx_drv.in_transaction is True
            raise RuntimeError("boom")
    assert tx_drv.in_transaction is False
    assert any(call[0] == "rollback" for call in native.calls)


@pytest.mark.parametrize(
    ("replica_spec", "expected_project", "expected_instance", "expected_database"),
    [
        ("spanner://ro-proj/ro-inst/ro-db", "ro-proj", "ro-inst", "ro-db"),
        ("db-ro", "primary-proj", "primary-inst", "db-ro"),
        (
            {"database_id": "db-dict", "staleness": StalenessBound.exact_staleness(1500)},
            "primary-proj",
            "primary-inst",
            "db-dict",
        ),
    ],
)
def test_spanner_replicas_routing_and_validation(
    mode: Literal["sync", "async"],
    replica_spec: str | dict[str, Any],
    expected_project: str,
    expected_instance: str,
    expected_database: str,
) -> None:
    """Verify ``replicas=`` configures derived Spanner and Spangres replica pools and rejects ``replicas=True``."""
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    pg_cls: type[Any] = SpangresAsyncConfig if mode == "async" else SpangresSyncConfig
    primary = cfg_cls(
        project_id="primary-proj", instance_id="primary-inst", database_id="db-primary", replicas=[replica_spec]
    )
    assert "default" in primary.replica_groups
    replica_cfg = primary.replica_groups["default"].specs[0].config
    assert isinstance(replica_cfg, cfg_cls) and replica_cfg.is_replica is True
    resolved = replica_cfg.resolve_spanner_config()
    assert (resolved.project_id, resolved.instance_id, resolved.database_id) == (
        expected_project,
        expected_instance,
        expected_database,
    )

    pg_replica = (
        pg_cls(project_id="primary-proj", instance_id="primary-inst", database_id="db-primary", replicas=[replica_spec])
        .replica_groups["default"]
        .specs[0]
        .config
    )
    assert isinstance(pg_replica, pg_cls) and pg_replica.dialect == "spangres"

    with pytest.raises((ImproperConfigurationError, SQLSpecImproperConfigurationError)):
        cfg_cls(project_id="primary-proj", instance_id="primary-inst", database_id="db-primary", replicas=True)


async def test_spanner_select_to_storage_streaming(tmp_path: Path, mode: Literal["sync", "async"]) -> None:
    """Verify ``select_to_storage`` streams rows through ``_select_for_storage`` and ``_write_storage_result``."""
    native: Any = _RecordingSpannerAsyncNative() if mode == "async" else _RecordingSpannerSyncNative()
    native.description_cols = ["id", "name"]
    native.description_rows = [(1, "alpha"), (2, "beta")]
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    cfg = cfg_cls(
        project_id="proj-spanner", instance_id="inst-spanner", database_id="db-spanner", connection_instance=native
    )
    out = tmp_path / f"{mode}-export.parquet"
    async with enter_context(mode, cfg.provide_session()) as drv:
        job = await settle(mode, drv.select_to_storage("SELECT id, name FROM users", out, format_hint="parquet"))
    assert job.status == "completed" and out.exists() and job.telemetry.get("rows_processed") == 2


type _SpannerProjection = tuple[list[tuple[int]], tuple[str]]


class _CountingSpannerConnection:
    """Minimal Spanner connection double issuing counting sync or async cursors."""

    execute_with_description: Callable[[str, tuple[int]], _SpannerProjection | Awaitable[_SpannerProjection]]

    def __init__(
        self,
        *,
        asynchronous: bool = False,
        rows: list[tuple[Any, ...]] | None = None,
        description: tuple[tuple[Any, ...], ...] | None = None,
        rowcount: int = 0,
        error: BaseException | None = None,
    ) -> None:
        self.config = SpannerConfig(project_id="p", instance_id="i", database_id="d")
        self.dialect = "googlesql"
        self.spanner_dialect = "googlesql"
        self._asynchronous = asynchronous
        self._rows = rows
        self._description = description
        self._rowcount = rowcount
        self._error = error
        self.cursor_kwargs: list[dict[str, Any]] = []
        self.cursors: list[CountingSyncCursor] = []

    def cursor(self, **kwargs: Any) -> Any:
        self.cursor_kwargs.append(dict(kwargs))
        sync_cursor = CountingSyncCursor(
            rows=self._rows,
            description=self._description,
            rowcount=self._rowcount,
            error=self._error,
        )
        self.cursors.append(sync_cursor)
        return CountingAsyncCursor(sync_cursor) if self._asynchronous else sync_cursor


@pytest.mark.parametrize("dml_method", ["execute", "execute_dml"])
async def test_spanner_cached_bound_calls_respect_session(mode: Literal["sync", "async"], dml_method: str) -> None:
    """Cached reads and writes recheck session tags and read-only protection for each call."""
    connection = _CountingSpannerConnection(
        asynchronous=mode == "async",
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    calls: list[tuple[str, Any]] = []

    def fetch(sql: str, params: tuple[int]) -> _SpannerProjection:
        calls.append(("fetch", params))
        return [(2,)], ("a",)

    def dml(sql: str, params: Any) -> int | tuple[int, int]:
        calls.append(("dml", params))
        return 3 if dml_method == "execute" else (3, 99)

    async def async_fetch(sql: str, params: tuple[int]) -> _SpannerProjection:
        return fetch(sql, params)

    async def async_dml(sql: str, params: Any) -> int | tuple[int, int]:
        return dml(sql, params)

    connection.execute_with_description = fetch if mode == "sync" else async_fetch
    setattr(connection, dml_method, dml if mode == "sync" else async_dml)
    connection.spanner_dialect = "spangres"
    driver = SpannerSyncDriver(connection) if mode == "sync" else SpannerAsyncDriver(connection)
    read = "SELECT a FROM items WHERE id = $1"
    update = "UPDATE items SET a = 1 WHERE id = $1"
    await settle(mode, driver.execute(read, (1,)))
    await settle(mode, driver.execute(update, (1,)))
    connection.cursor_kwargs.clear()
    calls.clear()
    rows = await settle(mode, driver.execute(read, (2,)))
    assert rows.all() == [{"a": 2}]
    changed = await settle(mode, driver.execute(update, (3,)))
    assert changed.rows_affected == 3
    assert changed.last_inserted_id is None
    assert calls == [("fetch", (2,)), ("dml", (3,))]
    assert connection.cursor_kwargs == []
    driver.driver_features["transaction_tag"] = "tag"
    await settle(mode, driver.execute(read, (4,)))
    assert connection.cursor_kwargs == [{"transaction_tag": "tag"}]
    driver.driver_features.clear()
    driver._read_only = True
    with pytest.raises(ImproperConfigurationError, match="read-only"):
        await settle(mode, driver.execute(update, (5,)))
    assert len(calls) == 2


async def test_spanner_native_cursor_cache_hit_and_rows(mode: Literal["sync", "async"]) -> None:
    """Second identical select performs exactly one native execute and one fetchall."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    driver: Any = SpannerAsyncDriver(conn) if mode == "async" else SpannerSyncDriver(conn)
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert len(conn.cursors) == 2
    second_cursor = conn.cursors[1]
    assert len(second_cursor.execute_calls) == 1
    assert second_cursor.fetchall_calls == 1 and second_cursor.close_calls == 1


async def test_spanner_native_cursor_dml_returning_and_execute_many(mode: Literal["sync", "async"]) -> None:
    """Verify UPDATE rowcount, INSERT ... THEN RETURN rows, and execute_many batching."""
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    dml_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=4)
    ret_conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(42,)],
        description=(("id", None, None, None, None, None, None),),
    )
    many_conn = _CountingSpannerConnection(asynchronous=(mode == "async"))

    dml_res = await settle(
        mode, driver_cls(dml_conn).execute("UPDATE users SET active = @a WHERE id = @id", {"a": True, "id": 1})
    )
    ret_rows = await settle(
        mode, driver_cls(ret_conn).select("INSERT INTO users (id) VALUES (@id) THEN RETURN id", {"id": 42})
    )
    many_res = await settle(
        mode,
        driver_cls(many_conn).execute_many("INSERT INTO users (id) VALUES (@id)", [{"id": 1}, {"id": 2}, {"id": 3}]),
    )
    assert dml_res.rows_affected == 4 and ret_rows == [{"id": 42}] and many_res.rows_affected == 3
    assert len(many_conn.cursors[0].executemany_calls) == 1
    batch_sql, batch_params = many_conn.cursors[0].executemany_calls[0]
    assert "INSERT INTO users" in batch_sql
    assert [decode_json(item) for item in batch_params] == [{"id": 1}, {"id": 2}, {"id": 3}]


@pytest.mark.parametrize("dialect", ["spanner", "spangres"])
def test_spanner_compile_statement_typed_parameter_and_cursor_tags(dialect: str) -> None:
    """compile_spanner_statement encodes TypedParameter timestamps and with_cursor forwards staleness and tags."""
    ts = datetime(2026, 11, 20, 12, 30, tzinfo=UTC)
    stmt_cfg = default_statement_config(dialect)
    sql_text = "SELECT $1 AS ts" if dialect == "spangres" else "SELECT @ts AS ts"
    params_arg: Any = (
        [TypedParameter(ts, semantic_name="TIMESTAMP")]
        if dialect == "spangres"
        else {"ts": TypedParameter(ts, semantic_name="TIMESTAMP")}
    )
    compiled_sql, params_json = compile_spanner_statement(
        SQL(sql_text, params_arg, statement_config=stmt_cfg), dialect=dialect
    )
    assert "SELECT" in compiled_sql and params_json is not None
    expected_key = "p1" if dialect == "spangres" else "ts"
    assert decode_json(params_json)[expected_key] == {"type": "TIMESTAMP", "value": "2026-11-20T12:30:00Z"}

    staleness = StalenessBound.exact_staleness(250)
    conn = _CountingSpannerConnection(rows=[(1,)], description=(("a", None, None, None, None, None, None),))
    driver = SpannerSyncDriver(
        conn,
        driver_features={"request_tag": "req-tag-1", "transaction_tag": "tx-tag-1"},
        staleness=staleness,
    )
    assert driver.select("SELECT 1 AS a") == [{"a": 1}]
    assert conn.cursor_kwargs == [{"staleness": staleness, "request_tag": "req-tag-1", "transaction_tag": "tx-tag-1"}]
    assert conn.cursors[0].close_calls == 1


async def test_spanner_native_cursor_already_exists_maps_to_unique_violation(mode: Literal["sync", "async"]) -> None:
    """Duplicate key SpannerError(code=6) raised by the cursor maps to UniqueViolationError."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), error=_make_spanner_error("Row already exists", code=6)
    )
    driver: Any = SpannerAsyncDriver(conn) if mode == "async" else SpannerSyncDriver(conn)
    with pytest.raises(UniqueViolationError):
        await settle(mode, driver.execute("INSERT INTO users (id) VALUES (1)"))


@pytest.mark.parametrize(
    "spanner_url",
    [
        "spanner://proj/inst/db?endpoint=http://127.0.0.1:9010",
        "spangres://proj/inst/db?endpoint=http://127.0.0.1:9010",
    ],
)
def test_spanner_dbapi_cursor_is_native(spanner_url: str) -> None:
    """Spanner DB-API connect().cursor() returns SyncSpannerCursor."""
    conn = connect(spanner_url)
    cursor = conn.cursor()
    try:
        assert isinstance(cursor, SyncSpannerCursor)
    finally:
        cursor.close()
        if conn._driver is not None:
            conn._driver.close()


def _instrument_spanner_cache_hit_state(adapter: Any, *, asynchronous: bool) -> dict[str, int]:
    """Wrap adapter._cache_hit_state callables with invocation counters."""
    counts = {"fetch": 0, "dml": 0}
    orig_fetch, orig_dml, orig_mapper, *rest = adapter._cache_hit_state

    def _wrap(fn: Any, key: str) -> Any:
        if asynchronous:

            async def _async(*args: Any, **kwargs: Any) -> Any:
                counts[key] += 1
                return await fn(*args, **kwargs)

            return _async

        def _sync(*args: Any, **kwargs: Any) -> Any:
            counts[key] += 1
            return fn(*args, **kwargs)

        return _sync

    runner = BaseAsyncDriver._run_cached_statement if asynchronous else BaseSyncDriver._run_cached_statement
    adapter.set_cached_statement_executor(
        runner, state=(_wrap(orig_fetch, "fetch"), _wrap(orig_dml, "dml"), orig_mapper, *rest)
    )
    return counts


@pytest.mark.parametrize(
    ("sql", "kind", "rows", "description", "rowcount"),
    [
        pytest.param("SELECT 1 AS a", "fetch", [(1,)], (("a", None, None, None, None, None, None),), 0, id="select"),
        pytest.param("UPDATE users SET active = TRUE WHERE id = 1", "dml", None, None, 3, id="update"),
    ],
)
async def test_spanner_cache_hit_makes_one_adapter_call_and_one_cursor(
    mode: Literal["sync", "async"],
    sql: str,
    kind: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """A cached Spanner statement invokes one adapter callable and opens and closes one cursor."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
    )
    adapter: Any = SpannerAsyncDriver(conn) if mode == "async" else SpannerSyncDriver(conn)
    counts = _instrument_spanner_cache_hit_state(adapter, asynchronous=(mode == "async"))
    await settle(mode, adapter.execute(sql))
    conn.cursor_kwargs.clear()
    conn.cursors.clear()
    counts["fetch"] = counts["dml"] = 0
    await settle(mode, adapter.execute(sql))

    assert counts[kind] == 1 and counts["dml" if kind == "fetch" else "fetch"] == 0
    assert len(conn.cursor_kwargs) == 1 and len(conn.cursors) == 1
    assert len(conn.cursors[0].execute_calls) == 1 and conn.cursors[0].close_calls == 1


@pytest.mark.parametrize(
    ("sql", "rows", "description", "rowcount"),
    [
        pytest.param("SELECT 1 AS a", [(1,)], (("a", None, None, None, None, None, None),), 0, id="select"),
        pytest.param(
            "SELECT 1 AS a WHERE FALSE", [], (("a", None, None, None, None, None, None),), 0, id="empty_select"
        ),
        pytest.param("UPDATE users SET active = TRUE WHERE id = 1", None, None, 4, id="update"),
        pytest.param(
            "INSERT INTO users (id) VALUES (42) THEN RETURN id",
            [(42,)],
            (("id", None, None, None, None, None, None),),
            0,
            id="dml_returning",
        ),
    ],
)
async def test_spanner_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    sql: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """Cached Spanner executor results match the method path across selects, empty selects, and DML."""
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    fast_adapter = driver_cls(
        _CountingSpannerConnection(
            asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
        )
    )
    method_adapter = driver_cls(
        _CountingSpannerConnection(
            asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
        )
    )
    method_adapter.set_cached_statement_executor(None)
    await settle(mode, fast_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    fast_res = await settle(mode, fast_adapter.execute(sql))
    method_res = await settle(mode, method_adapter.execute(sql))
    assert fast_res.all() == method_res.all()
    assert fast_res.column_names == method_res.column_names
    assert fast_res.rows_affected == method_res.rows_affected
    assert fast_res.last_inserted_id == method_res.last_inserted_id is None


async def test_spanner_cache_hit_keeps_session_staleness_and_tags(mode: Literal["sync", "async"]) -> None:
    """Cached Spanner runs read session staleness and driver_features request_tag dynamically."""
    staleness = StalenessBound.exact_staleness(2500)
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=[(1,)], description=(("a", None, None, None, None, None, None),)
    )
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    adapter = driver_cls(conn, staleness=staleness, driver_features={"request_tag": "first"})
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    first_kwargs = dict(conn.cursor_kwargs[-1])
    adapter.driver_features["request_tag"] = "second"
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    second_kwargs = dict(conn.cursor_kwargs[-1])
    assert first_kwargs["staleness"] == staleness and first_kwargs["request_tag"] == "first"
    assert second_kwargs["staleness"] == staleness and second_kwargs["request_tag"] == "second"


async def test_spanner_cache_hit_read_only_session_refuses_write(mode: Literal["sync", "async"]) -> None:
    """A read-only Spanner session refuses cached writes before creating a cursor and still runs reads."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=[(1,)], description=(("a", None, None, None, None, None, None),)
    )
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    config = cfg_cls(project_id="p", instance_id="i", database_id="d", connection_instance=conn)
    try:
        async with enter_context(mode, config.provide_session(read_only=False)) as writer:
            await settle(mode, writer.execute("UPDATE t SET a = 1"))
            await settle(mode, writer.execute("SELECT 1 AS a"))
        conn.cursor_kwargs.clear()
        async with enter_context(mode, config.provide_session(read_only=True)) as reader:
            with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
                await settle(mode, reader.execute("UPDATE t SET a = 1"))
            assert conn.cursor_kwargs == []
            result = await settle(mode, reader.execute("SELECT 1 AS a"))
    finally:
        await settle(mode, config.close())
    assert result.all() == [{"a": 1}] and result.column_names == ["a"] and len(conn.cursor_kwargs) == 1


async def test_spanner_cache_hit_not_registered_without_cursor() -> None:
    """Async Spanner adapter skips cache-hit registration and fails on with_cursor when connection lacks cursor()."""

    class _SyncOnlySpannerConnection:
        def __init__(self) -> None:
            self.config = SpannerConfig(project_id="p", instance_id="i", database_id="d")
            self.dialect = "googlesql"
            self.spanner_dialect = "googlesql"
            self._sync = _CountingSpannerConnection(
                rows=[(1,)], description=(("a", None, None, None, None, None, None),)
            )

    adapter = SpannerAsyncDriver(_SyncOnlySpannerConnection())
    assert adapter._cache_hit_callables() is None
    with pytest.raises(AttributeError, match="does not provide cursor"):
        await adapter.execute("SELECT 1 AS a")


@pytest.mark.parametrize("entry_mode", ["provide_session_kwarg", "driver_features", "driver_begin"])
@pytest.mark.parametrize("outcome", ["commit", "rollback"])
async def test_spanner_async_sqlspec_lazy_begin_lifecycle(
    entry_mode: Literal["provide_session_kwarg", "driver_features", "driver_begin"],
    outcome: Literal["commit", "rollback"],
) -> None:
    """Native async SQLSpec Spanner lazy_begin avoids BeginTransaction, inlines Begin on first SQL, and commits or rolls back."""
    with in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        begin_requests: list[Any] = []
        rollback_requests: list[Any] = []
        orig_begin = handler._begin_transaction
        orig_rollback = handler._rollback

        def _wrapped_begin(request_bytes: bytes, context: Any) -> bytes:
            begin_requests.append(handler._spanner_pb.BeginTransactionRequest.deserialize(request_bytes))
            return bytes(orig_begin(request_bytes, context))

        def _wrapped_rollback(request_bytes: bytes, context: Any) -> bytes:
            rollback_requests.append(handler._spanner_pb.RollbackRequest.deserialize(request_bytes))
            return bytes(orig_rollback(request_bytes, context))

        handler._begin_transaction = _wrapped_begin
        handler._rollback = _wrapped_rollback

        async_core = AsyncSpannerDriver(
            SpannerConfig(
                project_id="p", instance_id="i", database_id="d", endpoint=endpoint, admin_endpoint=admin_endpoint
            )
        )
        features: dict[str, Any] = {"lazy_begin": True} if entry_mode == "driver_features" else {}
        async_cfg = SpannerAsyncConfig(
            async_core.config, connection_instance=async_core, driver_features=features, share_pool=False
        )
        try:

            async def _exercise(session: SpannerAsyncDriver) -> None:
                assert session.lazy_begin is True and session.in_transaction is True and begin_requests == []
                assert async_core.active_transaction is not None and async_core.active_transaction.lazy_begin is True

                await session.execute("UPDATE items SET qty = 2 WHERE id = 1")
                assert begin_requests == []
                first_req = handler.sql_requests[-1]
                assert first_req.transaction._pb.WhichOneof("selector") == "begin"
                assert first_req.transaction.begin._pb.WhichOneof("mode") == "read_write"

                await session.execute("SELECT 1 AS ok")
                second_req = handler.sql_requests[-1]
                assert second_req.transaction._pb.WhichOneof("selector") == "id"
                assert second_req.transaction.id == async_core.transaction_id

                if outcome == "rollback":
                    raise RuntimeError("abort lazy tx")

            if entry_mode == "driver_begin":
                session = async_cfg.create_driver()
                await session.begin(lazy_begin=True)
                try:
                    await _exercise(session)
                except RuntimeError:
                    await session.rollback()
                    assert len(rollback_requests) == 1
                else:
                    await session.commit()
                    assert len(handler.commit_requests) == 1
            else:
                session_kwargs: dict[str, Any] = {"transaction": True}
                if entry_mode == "provide_session_kwarg":
                    session_kwargs["lazy_begin"] = True
                with pytest.raises(RuntimeError, match="abort lazy tx") if outcome == "rollback" else nullcontext():
                    async with async_cfg.provide_session(**session_kwargs) as session:
                        await _exercise(session)
                assert len(rollback_requests if outcome == "rollback" else handler.commit_requests) == 1

            assert async_core.active_transaction is None and begin_requests == []
        finally:
            await async_core.close()


async def test_spanner_cache_hit_errors_match_method_path(mode: Literal["sync", "async"]) -> None:
    """Native errors raised on a cached Spanner run map to the same SQLSpec exception class with __cause__."""
    native_error = _make_spanner_error("already exists", code=6)
    fast_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=1)
    method_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=1)
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    fast_adapter, method_adapter = driver_cls(fast_conn), driver_cls(method_conn)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, fast_adapter.execute("INSERT INTO users (id) VALUES (1)"))
    await settle(mode, method_adapter.execute("INSERT INTO users (id) VALUES (1)"))
    fast_conn._error = method_conn._error = native_error
    with pytest.raises(UniqueViolationError) as fast_exc:
        await settle(mode, fast_adapter.execute("INSERT INTO users (id) VALUES (1)"))
    with pytest.raises(UniqueViolationError) as method_exc:
        await settle(mode, method_adapter.execute("INSERT INTO users (id) VALUES (1)"))

    assert type(fast_exc.value) is type(method_exc.value)
    assert fast_exc.value.__cause__ is native_error
    assert fast_conn.cursors[-1].close_calls == 1


@pytest.mark.parametrize(
    ("expected_dialect", "mismatched_dialect"),
    [("googlesql", "spangres"), ("spangres", "googlesql")],
    ids=["spanner", "spangres"],
)
async def test_spanner_configs_reuse_statement_config_and_cache_holder_across_sessions(
    mode: Literal["sync", "async"],
    expected_dialect: Literal["googlesql", "spangres"],
    mismatched_dialect: Literal["googlesql", "spangres"],
) -> None:
    """Spanner and Spangres configs align dialect once and reuse StatementConfig and cache holder across sessions."""
    config_cls: type[Any] = (
        (SpangresAsyncConfig if expected_dialect == "spangres" else SpannerAsyncConfig)
        if mode == "async"
        else (SpangresSyncConfig if expected_dialect == "spangres" else SpannerSyncConfig)
    )
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=[(1,)], description=(("a", None, None, None, None, None, None),)
    )
    conn.config = SpannerConfig(project_id="p", instance_id="i", database_id="d", dialect=expected_dialect)
    conn.dialect = expected_dialect
    conn.spanner_dialect = expected_dialect
    cfg = config_cls(
        project_id="p",
        instance_id="i",
        database_id="d",
        connection_instance=conn,
        statement_config=default_statement_config(mismatched_dialect),
    )
    assert normalize_spanner_dialect(cfg.statement_config.dialect) == expected_dialect
    initial_holder = cfg.driver_features["_statement_cache_holder"]

    try:
        async with enter_context(mode, cfg.provide_session()) as first:
            first_stmt, first_holder = first.statement_config, first._cache_holder
        async with enter_context(mode, cfg.provide_session()) as second:
            second_stmt, second_holder = second.statement_config, second._cache_holder
    finally:
        await settle(mode, cfg.close())

    assert first_stmt is cfg.statement_config and second_stmt is cfg.statement_config
    assert first_holder is initial_holder and second_holder is initial_holder


async def test_spanner_lazy_begin_signature_probe_is_cached(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated `begin(lazy_begin=True)` calls reuse cached `callable_accepts_param` without re-inspecting."""
    seen: list[bool] = []

    class _SyncConn:
        def begin(self, *, lazy_begin: bool = False) -> None:
            seen.append(lazy_begin)

        def commit(self) -> None:
            return None

    class _AsyncConn:
        async def begin(self, *, lazy_begin: bool = False) -> None:
            seen.append(lazy_begin)

        async def commit(self) -> None:
            return None

    helpers_mod._fn_accepts_param_cached.cache_clear()
    calls = 0
    real_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)
    driver: Any = SpannerAsyncDriver(_AsyncConn()) if mode == "async" else SpannerSyncDriver(_SyncConn())
    for _ in range(3):
        await settle(mode, driver.begin(lazy_begin=True))
        await settle(mode, driver.commit())
    assert seen == [True, True, True]
    assert calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_session_context_lazy_begin_without_kwarg_support(mode: Literal["sync", "async"]) -> None:
    """Spanner session context with `lazy_begin=True` calls bare `begin()` when `lazy_begin` is unsupported."""
    events: list[str] = []

    class _SyncPlainConn:
        in_transaction = False

        def begin(self) -> None:
            self.in_transaction = True
            events.append("begin")

        def commit(self) -> None:
            self.in_transaction = False
            events.append("commit")

        def rollback(self) -> None:
            self.in_transaction = False
            events.append("rollback")

    class _AsyncPlainConn:
        in_transaction = False

        async def begin(self) -> None:
            self.in_transaction = True
            events.append("begin")

        async def commit(self) -> None:
            self.in_transaction = False
            events.append("commit")

        async def rollback(self) -> None:
            self.in_transaction = False
            events.append("rollback")

    cfg_cls: Any = SpannerSyncConfig if mode == "sync" else SpannerAsyncConfig
    cfg = cfg_cls(project_id="proj", instance_id="inst", database_id="db", share_pool=False)
    cfg.connection_instance = _SyncPlainConn() if mode == "sync" else _AsyncPlainConn()
    async with enter_context(mode, cfg.provide_session(transaction=True, lazy_begin=True)):
        assert events == ["begin"]
    assert "commit" in events
