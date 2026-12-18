"""Unit tests for Vertebra SQLSpec Spanner adapter, driver, cursor, and cache-hit execution."""

import asyncio
import inspect
import json
import subprocess
import sys
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, contextmanager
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

from tests.unit.db._doubles import settle
from tests.unit.db.adapters.spanner._doubles import (
    ClosableFakeSpannerClient,
    FakeAsyncSpannerClient,
    in_process_spanner_wire_server,
)
from tests.unit.extensions.sqlspec._doubles import (
    CountingAsyncCursor,
    CountingSyncCursor,
    FakeCursorWithRowId,
    RecordingAsyncCursor,
    RecordingSyncCursor,
)
from tests.unit.extensions.sqlspec.adapters._doubles import StoreFakeSpannerClient
from vertebra._spanner import SyncSpannerCursor
from vertebra._vertebra import SpannerError, SyncGcpTokenCache
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    Mutation,
    MutationGroup,
    SpannerConfig,
    StalenessBound,
    SyncSpannerDriver,
)
from vertebra.db.adapters.spanner.farmhash import farm_fingerprint64
from vertebra.db.arrow import ArrowCursor
from vertebra.db.dbapi import connect
from vertebra.db.driver import NotSupportedError
from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpangresAsyncConfig,
    SpangresSyncConfig,
    SpannerAsyncADKMemoryStore,
    SpannerAsyncADKStore,
    SpannerAsyncConfig,
    SpannerAsyncDataDictionary,
    SpannerAsyncDriver,
    SpannerConnection,
    SpannerEventQueueStore,
    SpannerLitestarStore,
    SpannerSyncADKArtifactStore,
    SpannerSyncADKMemoryStore,
    SpannerSyncADKStore,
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
    resolve_spanner_config,
)
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    BaseAsyncDriver,
    BaseSyncDriver,
    SyncAdapterConfig,
)
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.storage import ArtifactReference
from vertebra.typing import ImproperConfigurationError, MissingDependencyError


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
def test_spanner_native_driver_stack_results_and_batch_dml(
    config_created: bool, dialect: Literal["googlesql", "spangres"]
) -> None:
    """SQLSpec retains independent native Spanner reads and the raw batch DML contract."""
    client = _ArrowOptionsSpannerClient()
    core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="stack-db", dialect=dialect),
        client=client,
    )
    driver = (
        SpannerSyncConfig(core.config, connection_instance=core).create_driver()
        if config_created
        else SQLSpecSyncSpannerDriver(core)
    )
    select_sql = (
        "SELECT id FROM stack_items WHERE id = $1"
        if dialect == "spangres"
        else "SELECT id FROM stack_items WHERE id = @id"
    )
    args = (1,) if dialect == "spangres" else ()
    kwargs: dict[str, Any] = {} if dialect == "spangres" else {"id": 1}
    kwargs_two: dict[str, Any] = {} if dialect == "spangres" else {"id": 2}
    try:
        core.update_ddl(["CREATE TABLE stack_items (id INT64 NOT NULL) PRIMARY KEY (id)"])
        dml_res = driver.execute_stack(
            StatementStack()
            .push_execute("INSERT INTO stack_items (id) VALUES (1)")
            .push_execute("INSERT INTO stack_items (id) VALUES (2)")
        )
        assert [item.rows_affected for item in dml_res] == [1, 1]
        result = driver.execute_stack(
            StatementStack()
            .push_execute(select_sql, *args, **kwargs)
            .push_execute("SELECT COUNT(*) AS n FROM stack_items")
        )
        assert result[0].get_result().get_data() == [{"id": 1}]
        assert result[1].get_result().get_data() == [{"n": 2}]
        single = driver.execute_stack(
            StatementStack().push_execute(select_sql, *((2,) if dialect == "spangres" else ()), **kwargs_two)
        )
        assert single[0].get_result().get_data() == [{"id": 2}]
        bound = StalenessBound.exact_staleness(750)
        arrow = driver.execute_stack(
            StatementStack().push_execute_arrow(
                select_sql, *args, data_boost=False, max_partitions=2, staleness=bound, **kwargs
            )
        )[0]
        assert arrow.is_arrow_result()
        assert arrow.rows_affected == 1
        assert arrow.get_result().data.to_pylist() == [{"id": 1}]
        assert arrow.get_result().statement.operation_type == "SELECT"
        assert client.arrow_requests == [(2, False, bound.mode, bound.effective_value())]
    finally:
        core.close()


@pytest.mark.anyio
@pytest.mark.parametrize("config_created", [False, True])
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_async_native_driver_stack_results_and_batch_dml(
    config_created: bool, dialect: Literal["googlesql", "spangres"]
) -> None:
    """Async SQLSpec uses the real Spanner driver with its external client boundary."""
    client = _ArrowOptionsSpannerClient()
    core = AsyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="stack-async-db", dialect=dialect),
        client=_ClosableFakeAsyncSpannerClient(client),
    )
    driver = (
        SpannerAsyncConfig(core.config, connection_instance=core).create_driver()
        if config_created
        else SQLSpecAsyncSpannerDriver(core)
    )
    select_sql = (
        "SELECT id FROM stack_items WHERE id = $1"
        if dialect == "spangres"
        else "SELECT id FROM stack_items WHERE id = @id"
    )
    args = (1,) if dialect == "spangres" else ()
    kwargs: dict[str, Any] = {} if dialect == "spangres" else {"id": 1}
    kwargs_two: dict[str, Any] = {} if dialect == "spangres" else {"id": 2}
    try:
        await core.update_ddl(["CREATE TABLE stack_items (id INT64 NOT NULL) PRIMARY KEY (id)"])
        dml_res = await driver.execute_stack(
            StatementStack()
            .push_execute("INSERT INTO stack_items (id) VALUES (1)")
            .push_execute("INSERT INTO stack_items (id) VALUES (2)")
        )
        assert [item.rows_affected for item in dml_res] == [1, 1]
        result = await driver.execute_stack(
            StatementStack()
            .push_execute(select_sql, *args, **kwargs)
            .push_execute("SELECT COUNT(*) AS n FROM stack_items")
        )
        assert result[0].get_result().get_data() == [{"id": 1}]
        assert result[1].get_result().get_data() == [{"n": 2}]
        single = await driver.execute_stack(
            StatementStack().push_execute(select_sql, *((2,) if dialect == "spangres" else ()), **kwargs_two)
        )
        assert single[0].get_result().get_data() == [{"id": 2}]
        bound = StalenessBound.exact_staleness(750)
        arrow = (
            await driver.execute_stack(
                StatementStack().push_execute_arrow(
                    select_sql, *args, data_boost=False, max_partitions=2, staleness=bound, **kwargs
                )
            )
        )[0]
        assert arrow.is_arrow_result()
        assert arrow.rows_affected == 1
        assert arrow.get_result().data.to_pylist() == [{"id": 1}]
        assert arrow.get_result().statement.operation_type == "SELECT"
        assert client.arrow_requests == [(2, False, bound.mode, bound.effective_value())]
    finally:
        await core.close()


@pytest.mark.parametrize("kind", ["sync-driver", "async-driver", "sync-config", "async-config"])
def test_configured_tenant_predicate_rejected_before_constructor_effects(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unsupported isolation fails before base, core, resolver, broker, or native access."""

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Constructor performed a side effect before rejecting tenant isolation")

    class ForbiddenCore:
        def __getattribute__(self, name: str) -> Any:
            forbidden(name)

    monkeypatch.setattr(BaseSyncDriver, "__init__", forbidden)
    monkeypatch.setattr(BaseAsyncDriver, "__init__", forbidden)
    monkeypatch.setattr(SyncAdapterConfig, "__init__", forbidden)
    monkeypatch.setattr(AsyncAdapterConfig, "__init__", forbidden)
    predicate = TenantPredicate(table_alias="t", tenant_value="tenant")
    constructors: dict[str, Callable[[], Any]] = {
        "sync-driver": lambda: SQLSpecSyncSpannerDriver(ForbiddenCore(), tenant_predicate=predicate),
        "async-driver": lambda: SQLSpecAsyncSpannerDriver(ForbiddenCore(), tenant_predicate=predicate),
        "sync-config": lambda: SpannerSyncConfig(tenant_predicate=predicate),
        "async-config": lambda: SpannerAsyncConfig(tenant_predicate=predicate),
    }
    monkeypatch.setattr(SpannerSyncConfig, "resolve_spanner_config", forbidden)
    monkeypatch.setattr(SpannerAsyncConfig, "resolve_spanner_config", forbidden)
    monkeypatch.setattr(SQLSpecSyncSpannerDriver, "__setattr__", forbidden)
    monkeypatch.setattr(SQLSpecAsyncSpannerDriver, "__setattr__", forbidden)
    monkeypatch.setattr(SpannerSyncConfig, "__setattr__", forbidden)
    monkeypatch.setattr(SpannerAsyncConfig, "__setattr__", forbidden)
    with pytest.raises(NotSupportedError):
        constructors[kind]()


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


@pytest.mark.anyio
async def test_spanner_sync_and_async_select_value_routes_through_active_snapshot() -> None:
    """ReadOnly snapshot sessions route select_value through _active_snapshot with the bound StalenessBound."""
    sync_client = _StalenessAndThreadTrackingSpannerClient()
    sync_core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="snap-val-sync"),
        client=sync_client,
    )
    sync_cfg = SpannerSyncConfig(sync_core.config, connection_instance=sync_core)
    bound = StalenessBound.exact_staleness(425)
    try:
        sync_core.update_ddl(["CREATE TABLE counters (id STRING(32) NOT NULL, total INT64 NOT NULL) PRIMARY KEY (id)"])
        sync_core.execute("INSERT INTO counters (id, total) VALUES (@id, @total)", {"id": "c1", "total": 19})
        sync_client.read_staleness.clear()
        with sync_cfg.provide_session(transaction=False, staleness=bound) as ro_sync:
            val = ro_sync.select_value("SELECT total FROM counters WHERE id = @id", {"id": "c1"}, value_type=str)
            assert val == "19"
        assert sync_client.read_staleness == [(bound.mode, bound.effective_value())]
    finally:
        sync_core.close()

    async_raw = _StalenessAndThreadTrackingSpannerClient()
    async_core = AsyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="snap-val-async"),
        client=_ClosableFakeAsyncSpannerClient(async_raw),
    )
    async_cfg = SpannerAsyncConfig(async_core.config, connection_instance=async_core)
    try:
        await async_core.update_ddl(
            ["CREATE TABLE counters (id STRING(32) NOT NULL, total INT64 NOT NULL) PRIMARY KEY (id)"]
        )
        await async_core.execute("INSERT INTO counters (id, total) VALUES (@id, @total)", {"id": "c1", "total": 27})
        async_raw.read_staleness.clear()
        async with async_cfg.provide_session(transaction=False, staleness=bound) as ro_async:
            aval = await ro_async.select_value(
                "SELECT total FROM counters WHERE id = @id", {"id": "c1"}, value_type=str
            )
            assert aval == "27"
        assert async_raw.read_staleness == [(bound.mode, bound.effective_value())]
    finally:
        await async_core.close()


@pytest.mark.anyio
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

            adk_store = SpannerAsyncADKStore(config)
            await adk_store.create_tables()
            created = await adk_store.create_session("s-native-1", "demo", "u1", state={"step": 1})
            fetched = await adk_store.get_session("demo", "u1", created["id"])
            assert fetched is not None

        assert tracking_client.call_threads
        assert set(tracking_client.call_threads) == {loop_tid}
    finally:
        await async_core.close()


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_sqlspec_spanner_batch_write_rejects_max_commit_delay_ms() -> None:
    """SQLSpec sync and async Spanner drivers reject max_commit_delay_ms on batch_write."""
    sync_backing = ClosableFakeSpannerClient()
    sync_core = SyncSpannerDriver(SpannerConfig(), client=sync_backing)
    async_core = AsyncSpannerDriver(SpannerConfig(), client=_ClosableFakeAsyncSpannerClient(sync_backing))
    sync_cfg = SpannerSyncConfig(sync_core.config, connection_instance=sync_core)
    async_cfg = SpannerAsyncConfig(async_core.config, connection_instance=async_core)
    try:
        with sync_cfg.provide_session() as sync_driver:
            assert "max_commit_delay_ms" not in inspect.signature(sync_driver.batch_write).parameters
            with pytest.raises(TypeError, match="max_commit_delay_ms"):
                cast("Any", sync_driver).batch_write([], max_commit_delay_ms=10)
        async with async_cfg.provide_session() as async_driver:
            assert "max_commit_delay_ms" not in inspect.signature(async_driver.batch_write).parameters
            with pytest.raises(TypeError, match="max_commit_delay_ms"):
                await cast("Any", async_driver).batch_write([], max_commit_delay_ms=10)
    finally:
        sync_core.close()
        await async_core.close()


@pytest.mark.anyio
async def test_spanner_provide_session_rw_transactions_autocommit_and_snapshot_precedence() -> None:
    """provide_session begins/commits/rolls back RW transactions, defaults transaction=False to autocommit, and prioritizes active_snapshot."""
    fake_client = ClosableFakeSpannerClient()
    sync_core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="tx-lifecycle-db"),
        client=fake_client,
    )
    async_core = AsyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="tx-lifecycle-db"),
        client=_ClosableFakeAsyncSpannerClient(fake_client),
    )
    sync_cfg = SpannerSyncConfig(sync_core.config, connection_instance=sync_core, share_pool=False)
    async_cfg = SpannerAsyncConfig(async_core.config, connection_instance=async_core, share_pool=False)
    try:
        with sync_cfg.provide_session(transaction=False) as autocommit:
            assert autocommit.is_read_only is False
            assert autocommit.in_transaction is False
            autocommit.execute("CREATE TABLE ledger (id STRING(64) NOT NULL, amount INT64 NOT NULL) PRIMARY KEY (id)")
            autocommit.execute("INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-0", "amount": 10})

        before_tx = len(fake_client.begin_tx_calls)
        with sync_cfg.provide_session(transaction=True) as rw_sync:
            assert rw_sync.in_transaction is True
            rw_sync.execute("INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-1", "amount": 25})
        assert len(fake_client.begin_tx_calls) == before_tx + 1
        assert len(fake_client.tx_rollbacks) == 0

        with pytest.raises(RuntimeError, match="abort sync tx"), sync_cfg.provide_session(transaction=True) as rw_fail:
            rw_fail.execute("INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-bad", "amount": 99})
            raise RuntimeError("abort sync tx")
        assert len(fake_client.tx_rollbacks) == 1

        with sync_cfg.provide_session(transaction=False, read_only=True) as ro_sync:
            assert ro_sync.is_read_only is True
            rows = ro_sync.select("SELECT id, amount FROM ledger ORDER BY id")
            assert [r["id"] for r in rows] == ["row-0", "row-1"]

        async with async_cfg.provide_session(transaction=True) as rw_async:
            assert rw_async.in_transaction is True
            await rw_async.execute(
                "INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-2", "amount": 50}
            )

        with pytest.raises(RuntimeError, match="abort async tx"):
            async with async_cfg.provide_session(transaction=True) as rw_async_fail:
                await rw_async_fail.execute(
                    "INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-async-bad", "amount": 77}
                )
                raise RuntimeError("abort async tx")
        assert len(fake_client.tx_rollbacks) == 2

        async with async_cfg.provide_session(transaction=False, read_only=True) as ro_async:
            assert ro_async.is_read_only is True
            arows = await ro_async.select("SELECT id, amount FROM ledger ORDER BY id")
            assert [r["id"] for r in arows] == ["row-0", "row-1", "row-2"]
    finally:
        sync_cfg.close()
        await async_cfg.close()


@pytest.mark.anyio
async def test_spanner_farmhash_fingerprint_cached_core_close_and_adk_error_propagation() -> None:
    """farmhash_fingerprint64 re-exports farm_fingerprint64, farm_fingerprint_shard delegates to it, close() cleans cached cores, and ADK search propagates errors."""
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

    class _BrokenSpannerClient(ClosableFakeSpannerClient):
        def query(
            self,
            sql: str,
            params_json: str | None = None,
            staleness_mode: str = "strong",
            staleness_ms: int = 0,
        ) -> dict[str, Any]:
            if "COSINE_DISTANCE" in sql or "SEARCH(" in sql:
                raise RuntimeError("broken search index")
            return super().query(sql, params_json, staleness_mode, staleness_ms)

    broken_core = SyncSpannerDriver(SpannerConfig(), client=_BrokenSpannerClient())
    broken_sync_cfg = SpannerSyncConfig(broken_core.config, connection_instance=broken_core, share_pool=False)
    mem_store = SpannerSyncADKMemoryStore(broken_sync_cfg)
    with pytest.raises(RuntimeError, match="broken search index"):
        mem_store.search_entries("hello", "app", "u1", embedding=[0.1, 0.2])

    broken_async_core = AsyncSpannerDriver(
        SpannerConfig(),
        client=_ClosableFakeAsyncSpannerClient(_BrokenSpannerClient()),
    )
    broken_async_cfg = SpannerAsyncConfig(
        broken_async_core.config, connection_instance=broken_async_core, share_pool=False
    )
    async_mem_store = SpannerAsyncADKMemoryStore(broken_async_cfg)
    try:
        with pytest.raises(RuntimeError, match="broken search index"):
            await async_mem_store.search_entries("hello", "app", "u1", embedding=[0.1, 0.2])
    finally:
        broken_core.close()
        await broken_async_core.close()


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
    """Offline asynchronous double simulating ``AsyncSpannerDriver`` calls."""

    def __init__(self, *, dialect: str = "googlesql") -> None:
        self.project_id = "proj-async"
        self.instance_id = "inst-async"
        self.database_id = "db-async"
        self.dialect = dialect
        self.spanner_dialect = dialect
        self.config = SpannerConfig(
            project_id="proj-async",
            instance_id="inst-async",
            database_id="db-async",
            dialect="spangres" if dialect == "spangres" else "googlesql",
        )
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.description_rows: list[Any] = []
        self.description_cols: list[str] = []
        self.closed = False

    async def close(self) -> None:
        self.closed = True

    def cursor(self, **kwargs: Any) -> RecordingAsyncCursor:
        return RecordingAsyncCursor(
            self,
            record_kwargs=kwargs,
            group_call_args=True,
            fallback_column=None,
            select_rowcount=None,
        )

    @asynccontextmanager
    async def snapshot(
        self, staleness: StalenessBound | None = None, *, multi_use: bool = True
    ) -> AsyncIterator[_RecordingAsyncSnapshot]:
        snap = _RecordingAsyncSnapshot(self, staleness)
        self.calls.append(("snapshot", (staleness, multi_use), {}))
        try:
            yield snap
        finally:
            await snap.close()

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute", (sql, parameters), dict(kwargs)))
        return 1

    async def execute_batch_dml(self, statements: Any, **kwargs: Any) -> list[int]:
        items = list(statements)
        self.calls.append(("execute_batch_dml", items, dict(kwargs)))
        return [1 for _ in items]

    async def execute_partitioned_dml(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute_partitioned_dml", (sql, parameters), dict(kwargs)))
        return 4

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[Any], list[str]]:
        self.calls.append(("execute_with_description", (sql, parameters), dict(kwargs)))
        return self.description_rows, self.description_cols

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("select", (sql, parameters), dict(kwargs)))
        return list(self.select_rows)

    async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 2, "name": "beta"}], threshold_rows=1)

    async def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> int:
        self.calls.append(("load_from_arrow", (table, source), dict(kwargs)))
        return int(getattr(source, "num_rows", 2))

    async def batch_write(self, mutation_groups: Any, **kwargs: Any) -> list[dict[str, Any]]:
        groups = list(mutation_groups)
        self.calls.append(("batch_write", groups, dict(kwargs)))
        return [{"status": "OK"} for _ in groups]

    async def update_ddl(self, statements: Any, **kwargs: Any) -> str:
        stmts = [statements] if isinstance(statements, str) else list(statements)
        self.calls.append(("update_ddl", stmts, dict(kwargs)))
        return "operations/ddl-async"


def test_spanner_lazy_exports_and_no_adk_eager_import() -> None:
    """Verify Spanner config import does not eagerly import ``pyarrow`` or ``google.adk``."""
    probe = (
        "import sys; "
        "import vertebra.extensions.sqlspec.adapters.spanner as sp; "
        "cfg = sp.SpannerSyncConfig(project_id='p', instance_id='i', database_id='d'); "
        "acfg = sp.SpannerAsyncConfig(project_id='p', instance_id='i', database_id='d'); "
        "assert cfg.dialect == 'spanner' and acfg.dialect == 'spanner'; "
        "assert 'pyarrow' not in sys.modules; "
        "assert 'google.adk' not in sys.modules"
    )
    proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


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
            "ts": ts,
            "wrapped": TypedParameter("ok", str, semantic_name="STRING"),
            "nums": TypedParameter([1, 2], list, semantic_name="ARRAY<INT64>"),
        },
        dialect="googlesql",
    )
    assert google_encoded["id"] == 42
    assert google_encoded["raw"] == {"type": "BYTES", "value": "cGF5bG9hZA=="}
    assert google_encoded["meta"] == {"type": "JSON", "value": '{"a":1}'}
    assert google_encoded["ts"] == {"type": "TIMESTAMP", "value": "2026-11-16T01:02:03Z"}
    assert google_encoded["wrapped"] == {"type": "STRING", "value": "ok"}
    assert google_encoded["nums"] == {"type": "ARRAY", "array_type": "INT64", "value": [1, 2]}

    spangres_pos = encode_spanner_parameters([10, "hello"], dialect="spangres")
    assert spangres_pos == {"p1": 10, "p2": "hello"}

    spangres_named = encode_spanner_parameters({"$1": 99, "$2": "world"}, dialect="spangres")
    assert spangres_named == {"p1": 99, "p2": "world"}


def test_spanner_provide_session_snapshot_read_only_and_rw_transaction() -> None:
    """Verify ReadOnly snapshot guardrails, ReadWrite primitives, and savepoint rejection."""
    native = _RecordingSpannerSyncNative(dialect="googlesql")
    native.description_cols = ["id", "name"]
    native.description_rows = [(1, "alice")]
    staleness = StalenessBound.exact_staleness(5000)
    cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=native,
    )

    with cfg.provide_session(transaction=False, staleness=staleness) as ro_driver:
        assert ro_driver.is_read_only is True
        assert ro_driver.in_transaction is False
        assert ro_driver.staleness is staleness
        selected = ro_driver.select("SELECT id, name FROM users WHERE id = @id", {"id": 1})
        assert selected == [{"id": 1, "name": "alice"}]
        with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
            ro_driver.execute("DELETE FROM users WHERE id = @id", {"id": 1})
        with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
            ro_driver.execute_partitioned_dml("DELETE FROM users WHERE TRUE")
        with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
            ro_driver.execute_batch_dml([("DELETE FROM users WHERE id = @id", {"id": 1})])
        with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
            ro_driver.batch_write([MutationGroup((Mutation("insert", "users", ("id",), ((1,),)),))])
        with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
            ro_driver.update_ddl("CREATE TABLE t (id INT64) PRIMARY KEY (id)")
        with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
            ro_driver.load_from_arrow("users", pa.table({"id": [1]}))
        with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
            ro_driver.begin()

    with cfg.provide_session(transaction=True) as rw_driver:
        assert rw_driver.is_read_only is False
        assert rw_driver.in_transaction is True
        pdml_count = rw_driver.execute_partitioned_dml(
            "DELETE FROM users WHERE active = @active",
            {"active": False},
            exclude_txn_from_change_streams=True,
        )
        assert pdml_count == 7
        batch_counts = rw_driver.execute_batch_dml(
            [("INSERT INTO users (id) VALUES (@id)", {"id": 1})],
            request_tag="req-1",
            transaction_tag="tx-1",
        )
        assert batch_counts == [1]
        bw_res = rw_driver.batch_write(
            [MutationGroup((Mutation("insert", "users", ("id",), ((2,),)),))],
            exclude_txn_from_change_streams=True,
        )
        assert bw_res == [{"status": "OK"}]
        bw_call = [c for c in native.calls if c[0] == "batch_write"][-1]
        assert "max_commit_delay_ms" not in bw_call[2]
        assert bw_call[2] == {"exclude_txn_from_change_streams": True}
        assert rw_driver.update_ddl("ALTER TABLE users ADD COLUMN bio STRING(MAX)") == "operations/ddl-1"
        with pytest.raises(NotSupportedError, match="savepoints"):
            rw_driver.create_savepoint("sp_1")


def test_spanner_async_provide_session_and_driver() -> None:
    """Verify asynchronous snapshot read-only enforcement, ReadWrite execution, and Arrow ops."""
    async_native = _RecordingSpannerAsyncNative(dialect="googlesql")
    async_native.description_cols = ["id", "name"]
    async_native.description_rows = [(2, "bob")]
    cfg = SpannerAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=async_native,
    )

    async def _run() -> None:
        async with cfg.provide_session(transaction=False, read_only=True) as ro:
            assert ro.is_read_only is True
            rows = await ro.select("SELECT id, name FROM users")
            assert rows == [{"id": 2, "name": "bob"}]
            with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
                await ro.execute("DELETE FROM users WHERE id = 2")
            arrow_res = await ro.select_to_arrow(
                "SELECT id, name FROM users",
                data_boost=True,
                max_partitions=6,
            )
            assert isinstance(arrow_res, ArrowResult)
            assert arrow_res.rows_affected == 1

        async with cfg.provide_session(transaction=True) as rw:
            assert rw.in_transaction is True
            assert await rw.execute_partitioned_dml("DELETE FROM users WHERE TRUE") == 4
            job = await rw.load_from_arrow("users", pa.table({"id": [10, 20]}), overwrite=True)
            assert job.telemetry.get("rows_processed") == 2
            load_call = [c for c in async_native.calls if c[0] == "load_from_arrow"][-1]
            assert load_call[2]["upsert"] is False
            with pytest.raises(NotSupportedError, match="savepoints"):
                await rw.create_savepoint("sp_async")

    asyncio.run(_run())
    arrow_call = [c for c in async_native.calls if c[0] == "select_to_arrow"][-1]
    assert arrow_call[2]["data_boost_enabled"] is True
    assert arrow_call[2]["max_partitions"] == 6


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


def test_spanner_stores_adk_artifacts_events_and_litestar() -> None:
    """Verify Spanner ADK, Memory RRF, Artifact, EventQueue, and Litestar stores across dialects."""
    google_native = _RecordingSpannerSyncNative(dialect="googlesql")
    google_native.select_rows = [
        {
            "id": "mem-1",
            "session_id": "s1",
            "app_name": "app1",
            "user_id": "user1",
            "scope": "user",
            "event_id": "e1",
            "author": "agent",
            "timestamp": "2026-11-16T00:00:00Z",
            "content_json": '{"text":"alpha beta"}',
            "content_text": "alpha beta",
            "metadata_json": "{}",
            "inserted_at": "2026-11-16T00:00:00Z",
            "embedding": "[1.0, 0.0]",
        },
        {
            "id": "mem-2",
            "session_id": "s1",
            "app_name": "app1",
            "user_id": "user1",
            "scope": "user",
            "event_id": "e2",
            "author": "agent",
            "timestamp": "2026-11-16T00:01:00Z",
            "content_json": '{"text":"gamma delta"}',
            "content_text": "gamma delta",
            "metadata_json": "{}",
            "inserted_at": "2026-11-16T00:01:00Z",
            "embedding": "[0.0, 1.0]",
        },
    ]
    google_native.description_cols = list(google_native.select_rows[0].keys())
    google_native.description_rows = [tuple(row.values()) for row in google_native.select_rows]
    backend = ObjectStoreBackend("memory://")
    google_cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        storage_backend=backend,
        connection_instance=google_native,
    )
    spangres_cfg = SpangresSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=_RecordingSpannerSyncNative(dialect="spangres"),
    )

    adk_google = SpannerSyncADKStore(google_cfg)
    google_ddls = adk_google.ddl_statements()
    assert any("INTERLEAVE IN PARENT" in stmt and "ON DELETE CASCADE" in stmt for stmt in google_ddls)
    assert any("ROW DELETION POLICY" in stmt for stmt in google_ddls)
    adk_google.create_tables()
    assert sum(1 for c in google_native.calls if c[0] == "execute" and "CREATE TABLE IF NOT EXISTS" in c[1][0]) == len(
        google_ddls
    )

    adk_spangres = SpannerSyncADKStore(spangres_cfg)
    spangres_ddls = adk_spangres.ddl_statements()
    assert any("INTERLEAVE IN PARENT" in stmt and "TTL INTERVAL" in stmt and "JSONB" in stmt for stmt in spangres_ddls)

    mem_store = SpannerSyncADKMemoryStore(google_cfg)
    vec_idx = mem_store.build_vector_index_sql("idx_vec")
    assert "CREATE VECTOR INDEX IF NOT EXISTS idx_vec" in vec_idx
    assert "tree_type = 'SCANN'" in vec_idx
    assert "CREATE SEARCH INDEX IF NOT EXISTS idx_fts" in mem_store.build_search_index_sql("idx_fts")
    assert "CREATE OR REPLACE PROPERTY GRAPH mem_g" in mem_store.build_property_graph_sql("mem_g")
    vec_sql, vec_params = mem_store.build_vector_search_sql(app_name="app1", user_id="user1", top_k=5)
    assert "APPROX_COSINE_DISTANCE" in vec_sql and vec_params["top_k"] == 5
    fts_sql, fts_params = mem_store.build_fts_search_sql(app_name="app1", user_id="user1", query="alpha", top_k=5)
    assert "SEARCH(content_tokens, @query)" in fts_sql and fts_params["query"] == "alpha"
    graph_sql, _ = mem_store.build_graph_search_sql(app_name="app1", user_id="user1", graph_name="mem_g")
    assert "GRAPH mem_g MATCH" in graph_sql
    rrf_hits = mem_store.hybrid_rrf_search(
        app_name="app1", user_id="user1", query="alpha", embedding=[1.0, 0.0], top_k=2
    )
    assert len(rrf_hits) == 2 and rrf_hits[0]["id"] == "mem-1"

    google_native.select_rows = []
    google_native.description_cols = []
    google_native.description_rows = []
    art_store = SpannerSyncADKArtifactStore(google_cfg, storage_backend=backend)
    saved_ref = art_store.save_artifact_object(
        "app1", "user1", "doc.bin", b"spanner-bytes", mime_type="application/octet-stream"
    )
    assert isinstance(saved_ref, ArtifactReference)
    assert saved_ref.size == 13
    stored_keys = backend.list_objects_sync()
    assert len(stored_keys) == 1
    assert backend.read_bytes_sync(stored_keys[0]) == b"spanner-bytes"

    ev_google = SpannerEventQueueStore(google_cfg)
    ev_google_stmts = ev_google.create_statements()
    assert any("FARM_FINGERPRINT" in stmt and "ROW DELETION POLICY" in stmt for stmt in ev_google_stmts)
    assert 0 <= ev_google.compute_shard_id("evt-123") < 16
    ev_spangres = SpannerEventQueueStore(spangres_cfg)
    assert any("TIMESTAMPTZ" in stmt and "TTL INTERVAL" in stmt for stmt in ev_spangres.create_statements())

    lit_google = SpannerLitestarStore(google_cfg)
    assert "BYTES(MAX)" in lit_google._table_ddl()
    assert "ROW DELETION POLICY" in lit_google._table_ddl()
    assert 0 <= lit_google.compute_shard_id("sess-1") < 16
    asyncio.run(lit_google.create_table())
    asyncio.run(lit_google.set("sess-1", b"session-data", expires_in=timedelta(seconds=60)))
    assert any("INSERT OR UPDATE" in c[1][0] or "MERGE" in c[1][0] for c in google_native.calls if c[0] == "execute")

    lit_spangres = SpannerLitestarStore(spangres_cfg)
    assert "BYTEA NOT NULL" in lit_spangres._table_ddl()
    assert "TTL INTERVAL" in lit_spangres._table_ddl()


@pytest.mark.parametrize("method_name", ["select_to_arrow", "load_from_arrow"])
def test_spanner_arrow_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
) -> None:
    """Verify Arrow methods raise ``MissingDependencyError`` with ``extra='arrow'`` when ``pyarrow`` is absent."""
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    sync_cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=_RecordingSpannerSyncNative(),
    )
    async_cfg = SpannerAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=_RecordingSpannerAsyncNative(),
    )

    with sync_cfg.provide_session() as sync_driver, pytest.raises(MissingDependencyError, match="arrow"):
        if method_name == "select_to_arrow":
            sync_driver.select_to_arrow("SELECT 1")
        else:
            sync_driver.load_from_arrow("items", b"arrow-bytes")

    async def _run_async() -> None:
        async with async_cfg.provide_session() as async_driver:
            with pytest.raises(MissingDependencyError, match="arrow"):
                if method_name == "select_to_arrow":
                    await async_driver.select_to_arrow("SELECT 1")
                else:
                    await async_driver.load_from_arrow("items", b"arrow-bytes")

    asyncio.run(_run_async())


def test_spanner_sessions_distinct_drivers_closed_and_stale_reads() -> None:
    """Verify concurrent/repeated ``provide_session`` returns distinct drivers, marks closed, and preserves stale reads."""
    sync_native = _RecordingSpannerSyncNative()
    sync_cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=sync_native,
        reset_session_on_release=True,
    )
    with sync_cfg.provide_session() as driver_one, sync_cfg.provide_session() as driver_two:
        assert driver_one is not driver_two
        active_conn_one: object = driver_one.connection
        active_conn_two: object = driver_two.connection
        assert active_conn_one is sync_native
        assert active_conn_two is sync_native
    closed_conn_one: object = driver_one.connection
    closed_conn_two: object = driver_two.connection
    assert not closed_conn_one
    assert not closed_conn_two
    assert repr(driver_one.connection) == "<ClosedConnection>"
    assert repr(driver_two.connection) == "<ClosedConnection>"

    with sync_cfg.provide_connection("ignored-arg", custom_flag=True) as conn:
        assert conn is sync_native

    staleness = StalenessBound.exact_staleness(2500)
    with sync_cfg.provide_session(transaction=False, read_only=True, staleness=staleness) as ro_drv:
        assert ro_drv.is_read_only is True
        assert ro_drv.in_transaction is False
        assert ro_drv.staleness is staleness
    assert not any(call[0] == "begin" for call in sync_native.calls)

    with pytest.raises(RuntimeError, match="boom"), sync_cfg.provide_session(transaction=True) as tx_drv:
        in_tx_before = tx_drv.in_transaction
        assert in_tx_before is True
        raise RuntimeError("boom")
    assert tx_drv.in_transaction is False
    assert any(call[0] == "rollback" for call in sync_native.calls)

    async_native = _RecordingSpannerAsyncNative()
    async_cfg = SpannerAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=async_native,
        reset_session_on_release=True,
    )

    async def _verify_async() -> None:
        async with async_cfg.provide_session() as a_one, async_cfg.provide_session() as a_two:
            assert a_one is not a_two
            active_a_one: object = a_one.connection
            active_a_two: object = a_two.connection
            assert active_a_one is async_native
            assert active_a_two is async_native
        closed_a_one: object = a_one.connection
        closed_a_two: object = a_two.connection
        assert not closed_a_one
        assert not closed_a_two
        assert repr(a_one.connection) == "<ClosedConnection>"
        assert repr(a_two.connection) == "<ClosedConnection>"

        async with async_cfg.provide_connection("ignored-arg", custom_flag=True) as a_conn:
            assert a_conn is async_native

        async with async_cfg.provide_session(transaction=False, read_only=True, staleness=staleness) as a_ro:
            assert a_ro.is_read_only is True
            assert a_ro.in_transaction is False
            assert a_ro.staleness is staleness

    asyncio.run(_verify_async())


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
    replica_spec: str | dict[str, Any],
    expected_project: str,
    expected_instance: str,
    expected_database: str,
) -> None:
    """Verify ``replicas=`` configures derived Spanner and Spangres replica pools and rejects ``replicas=True``."""
    sync_primary = SpannerSyncConfig(
        project_id="primary-proj",
        instance_id="primary-inst",
        database_id="db-primary",
        replicas=[replica_spec],
    )
    assert "default" in sync_primary.replica_groups
    replica_cfg = sync_primary.replica_groups["default"].specs[0].config
    assert isinstance(replica_cfg, SpannerSyncConfig)
    assert replica_cfg.is_replica is True
    assert replica_cfg.resolve_spanner_config().project_id == expected_project
    assert replica_cfg.resolve_spanner_config().instance_id == expected_instance
    assert replica_cfg.resolve_spanner_config().database_id == expected_database

    async_primary = SpannerAsyncConfig(
        project_id="primary-proj",
        instance_id="primary-inst",
        database_id="db-primary",
        replicas=[replica_spec],
    )
    assert "default" in async_primary.replica_groups
    async_replica = async_primary.replica_groups["default"].specs[0].config
    assert isinstance(async_replica, SpannerAsyncConfig)
    assert async_replica.is_replica is True
    assert async_replica.resolve_spanner_config().database_id == expected_database

    pg_primary = SpangresSyncConfig(
        project_id="primary-proj",
        instance_id="primary-inst",
        database_id="db-primary",
        replicas=[replica_spec],
    )
    pg_replica = pg_primary.replica_groups["default"].specs[0].config
    assert isinstance(pg_replica, SpangresSyncConfig)
    assert pg_replica.dialect == "spangres"

    with pytest.raises((ImproperConfigurationError, SQLSpecImproperConfigurationError)):
        SpannerSyncConfig(
            project_id="primary-proj",
            instance_id="primary-inst",
            database_id="db-primary",
            replicas=True,
        )


def test_spanner_select_to_storage_streaming(tmp_path: Path) -> None:
    """Verify ``select_to_storage`` streams rows through ``_select_for_storage`` and ``_write_storage_result``."""
    sync_native = _RecordingSpannerSyncNative()
    sync_native.description_cols = ["id", "name"]
    sync_native.description_rows = [(1, "alpha"), (2, "beta")]
    sync_cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=sync_native,
    )
    sync_out = tmp_path / "sync-export.parquet"
    with sync_cfg.provide_session() as sync_drv:
        sync_job = sync_drv.select_to_storage("SELECT id, name FROM users", sync_out, format_hint="parquet")
    assert sync_job.status == "completed"
    assert sync_out.exists()
    assert sync_job.telemetry.get("rows_processed") == 2

    async_native = _RecordingSpannerAsyncNative()
    async_native.description_cols = ["id", "name"]
    async_native.description_rows = [(3, "gamma")]
    async_cfg = SpannerAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=async_native,
    )
    async_out = tmp_path / "async-export.parquet"

    async def _run_async() -> Any:
        async with async_cfg.provide_session() as async_drv:
            return await async_drv.select_to_storage("SELECT id, name FROM users", async_out, format_hint="parquet")

    async_job = asyncio.run(_run_async())
    assert async_job.status == "completed"
    assert async_out.exists()
    assert async_job.telemetry.get("rows_processed") == 1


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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_spanner_native_cursor_cache_hit_and_rows(mode: str) -> None:
    """Second identical select performs exactly one native execute and one fetchall."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    if mode == "sync":
        driver = SpannerSyncDriver(conn)
        first = driver.select("SELECT 1 AS a")
        second = driver.select("SELECT 1 AS a")
    else:
        async_driver = SpannerAsyncDriver(conn)

        async def _run() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
            return await async_driver.select("SELECT 1 AS a"), await async_driver.select("SELECT 1 AS a")

        first, second = asyncio.run(_run())

    assert first == [{"a": 1}]
    assert second == [{"a": 1}]
    assert len(conn.cursors) == 2
    second_cursor = conn.cursors[1]
    assert len(second_cursor.execute_calls) == 1
    assert second_cursor.fetchall_calls == 1
    assert second_cursor.close_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_spanner_native_cursor_dml_returning_and_execute_many(mode: str) -> None:
    """Verify UPDATE rowcount, INSERT ... THEN RETURN rows, and execute_many batching."""
    dml_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=4)
    ret_conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(42,)],
        description=(("id", None, None, None, None, None, None),),
    )
    many_conn = _CountingSpannerConnection(asynchronous=(mode == "async"))

    if mode == "sync":
        dml_res = SpannerSyncDriver(dml_conn).execute(
            "UPDATE users SET active = @a WHERE id = @id", {"a": True, "id": 1}
        )
        ret_rows = SpannerSyncDriver(ret_conn).select("INSERT INTO users (id) VALUES (@id) THEN RETURN id", {"id": 42})
        many_res = SpannerSyncDriver(many_conn).execute_many(
            "INSERT INTO users (id) VALUES (@id)",
            [{"id": 1}, {"id": 2}, {"id": 3}],
        )
    else:

        async def _run() -> tuple[Any, list[dict[str, Any]], Any]:
            r1 = await SpannerAsyncDriver(dml_conn).execute(
                "UPDATE users SET active = @a WHERE id = @id", {"a": True, "id": 1}
            )
            r2 = await SpannerAsyncDriver(ret_conn).select(
                "INSERT INTO users (id) VALUES (@id) THEN RETURN id", {"id": 42}
            )
            r3 = await SpannerAsyncDriver(many_conn).execute_many(
                "INSERT INTO users (id) VALUES (@id)",
                [{"id": 1}, {"id": 2}, {"id": 3}],
            )
            return r1, r2, r3

        dml_res, ret_rows, many_res = asyncio.run(_run())

    assert dml_res.rows_affected == 4
    assert ret_rows == [{"id": 42}]
    assert many_res.rows_affected == 3
    assert len(many_conn.cursors[0].executemany_calls) == 1
    batch_sql, batch_params = many_conn.cursors[0].executemany_calls[0]
    assert "INSERT INTO users" in batch_sql
    assert [json.loads(item) for item in batch_params] == [{"id": 1}, {"id": 2}, {"id": 3}]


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
    stmt = SQL(sql_text, params_arg, statement_config=stmt_cfg)

    compiled_sql, params_json = compile_spanner_statement(stmt, dialect=dialect)
    assert "SELECT" in compiled_sql
    assert params_json is not None
    decoded = json.loads(params_json)
    expected_key = "p1" if dialect == "spangres" else "ts"
    assert decoded[expected_key] == {"type": "TIMESTAMP", "value": "2026-11-20T12:30:00Z"}

    staleness = StalenessBound.exact_staleness(250)
    conn = _CountingSpannerConnection(
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    driver = SpannerSyncDriver(
        conn,
        driver_features={"request_tag": "req-tag-1", "transaction_tag": "tx-tag-1"},
        staleness=staleness,
    )
    assert driver.select("SELECT 1 AS a") == [{"a": 1}]
    assert conn.cursor_kwargs == [{"staleness": staleness, "request_tag": "req-tag-1", "transaction_tag": "tx-tag-1"}]
    assert conn.cursors[0].close_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_spanner_native_cursor_already_exists_maps_to_unique_violation(mode: str) -> None:
    """Duplicate key SpannerError(code=6) raised by the cursor maps to UniqueViolationError."""
    err = _make_spanner_error("Row already exists", code=6)
    conn = _CountingSpannerConnection(asynchronous=(mode == "async"), error=err)
    if mode == "sync":
        with pytest.raises(UniqueViolationError):
            SpannerSyncDriver(conn).execute("INSERT INTO users (id) VALUES (1)")
    else:

        async def _run() -> None:
            await SpannerAsyncDriver(conn).execute("INSERT INTO users (id) VALUES (1)")

        with pytest.raises(UniqueViolationError):
            asyncio.run(_run())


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
    orig_fetch, orig_dml, orig_mapper = adapter._cache_hit_state
    if asynchronous:

        async def _wrapped_async_fetch(*args: Any, **kwargs: Any) -> Any:
            counts["fetch"] += 1
            return await orig_fetch(*args, **kwargs)

        async def _wrapped_async_dml(*args: Any, **kwargs: Any) -> Any:
            counts["dml"] += 1
            return await orig_dml(*args, **kwargs)

        adapter.set_cached_statement_executor(
            BaseAsyncDriver._run_cached_statement, state=(_wrapped_async_fetch, _wrapped_async_dml, orig_mapper)
        )
    else:

        def _wrapped_sync_fetch(*args: Any, **kwargs: Any) -> Any:
            counts["fetch"] += 1
            return orig_fetch(*args, **kwargs)

        def _wrapped_sync_dml(*args: Any, **kwargs: Any) -> Any:
            counts["dml"] += 1
            return orig_dml(*args, **kwargs)

        adapter.set_cached_statement_executor(
            BaseSyncDriver._run_cached_statement, state=(_wrapped_sync_fetch, _wrapped_sync_dml, orig_mapper)
        )
    return counts


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "kind", "rows", "description", "rowcount"),
    [
        pytest.param(
            "SELECT 1 AS a",
            "fetch",
            [(1,)],
            (("a", None, None, None, None, None, None),),
            0,
            id="select",
        ),
        pytest.param(
            "UPDATE users SET active = TRUE WHERE id = 1",
            "dml",
            None,
            None,
            3,
            id="update",
        ),
    ],
)
def test_spanner_cache_hit_makes_one_adapter_call_and_one_cursor(
    mode: str,
    sql: str,
    kind: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """A cached Spanner statement invokes one adapter callable and opens and closes one cursor."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=rows,
        description=description,
        rowcount=rowcount,
    )
    if mode == "sync":
        adapter: Any = SpannerSyncDriver(conn)
        counts = _instrument_spanner_cache_hit_state(adapter, asynchronous=False)
        adapter.execute(sql)
        conn.cursor_kwargs.clear()
        conn.cursors.clear()
        counts["fetch"] = 0
        counts["dml"] = 0
        adapter.execute(sql)
    else:
        adapter = SpannerAsyncDriver(conn)
        counts = _instrument_spanner_cache_hit_state(adapter, asynchronous=True)

        async def _run() -> None:
            await adapter.execute(sql)
            conn.cursor_kwargs.clear()
            conn.cursors.clear()
            counts["fetch"] = 0
            counts["dml"] = 0
            await adapter.execute(sql)

        asyncio.run(_run())

    expected_other = "dml" if kind == "fetch" else "fetch"
    assert counts[kind] == 1
    assert counts[expected_other] == 0
    assert len(conn.cursor_kwargs) == 1
    assert len(conn.cursors) == 1
    assert len(conn.cursors[0].execute_calls) == 1
    assert conn.cursors[0].close_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "rows", "description", "rowcount"),
    [
        pytest.param(
            "SELECT 1 AS a",
            [(1,)],
            (("a", None, None, None, None, None, None),),
            0,
            id="select",
        ),
        pytest.param(
            "SELECT 1 AS a WHERE FALSE",
            [],
            (("a", None, None, None, None, None, None),),
            0,
            id="empty_select",
        ),
        pytest.param(
            "UPDATE users SET active = TRUE WHERE id = 1",
            None,
            None,
            4,
            id="update",
        ),
        pytest.param(
            "INSERT INTO users (id) VALUES (42) THEN RETURN id",
            [(42,)],
            (("id", None, None, None, None, None, None),),
            0,
            id="dml_returning",
        ),
    ],
)
def test_spanner_cache_hit_result_matches_method_path(
    mode: str,
    sql: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """Cached Spanner executor results match the method path across selects, empty selects, and DML."""
    fast_conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=rows,
        description=description,
        rowcount=rowcount,
    )
    method_conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=rows,
        description=description,
        rowcount=rowcount,
    )
    if mode == "sync":
        fast_adapter: Any = SpannerSyncDriver(fast_conn)
        method_adapter: Any = SpannerSyncDriver(method_conn)
        method_adapter.set_cached_statement_executor(None)
        fast_adapter.execute(sql)
        method_adapter.execute(sql)
        fast_res = fast_adapter.execute(sql)
        method_res = method_adapter.execute(sql)
    else:
        fast_adapter = SpannerAsyncDriver(fast_conn)
        method_adapter = SpannerAsyncDriver(method_conn)
        method_adapter.set_cached_statement_executor(None)

        async def _run() -> tuple[Any, Any]:
            await fast_adapter.execute(sql)
            await method_adapter.execute(sql)
            return await fast_adapter.execute(sql), await method_adapter.execute(sql)

        fast_res, method_res = asyncio.run(_run())

    assert fast_res.all() == method_res.all()
    assert fast_res.column_names == method_res.column_names
    assert fast_res.rows_affected == method_res.rows_affected
    assert fast_res.last_inserted_id == method_res.last_inserted_id
    assert fast_res.last_inserted_id is None


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_spanner_cache_hit_keeps_session_staleness_and_tags(mode: str) -> None:
    """Cached Spanner runs read session staleness and driver_features request_tag dynamically."""
    staleness = StalenessBound.exact_staleness(2500)
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    if mode == "sync":
        adapter: Any = SpannerSyncDriver(conn, staleness=staleness, driver_features={"request_tag": "first"})
        adapter.execute("SELECT 1 AS a")
        adapter.execute("SELECT 1 AS a")
        first_kwargs = dict(conn.cursor_kwargs[-1])
        adapter.driver_features["request_tag"] = "second"
        adapter.execute("SELECT 1 AS a")
        second_kwargs = dict(conn.cursor_kwargs[-1])
    else:
        adapter = SpannerAsyncDriver(conn, staleness=staleness, driver_features={"request_tag": "first"})

        async def _run() -> tuple[dict[str, Any], dict[str, Any]]:
            await adapter.execute("SELECT 1 AS a")
            await adapter.execute("SELECT 1 AS a")
            first_kw = dict(conn.cursor_kwargs[-1])
            adapter.driver_features["request_tag"] = "second"
            await adapter.execute("SELECT 1 AS a")
            second_kw = dict(conn.cursor_kwargs[-1])
            return first_kw, second_kw

        first_kwargs, second_kwargs = asyncio.run(_run())

    assert first_kwargs["staleness"] == staleness
    assert first_kwargs["request_tag"] == "first"
    assert second_kwargs["staleness"] == staleness
    assert second_kwargs["request_tag"] == "second"


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_spanner_cache_hit_read_only_session_refuses_write(mode: str) -> None:
    """A read-only Spanner session refuses cached writes before creating a cursor and still runs reads."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    if mode == "sync":
        config = SpannerSyncConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            connection_instance=conn,
        )
        try:
            with config.provide_session(read_only=False) as writer:
                writer.execute("UPDATE t SET a = 1")
                writer.execute("SELECT 1 AS a")
            conn.cursor_kwargs.clear()
            with config.provide_session(read_only=True) as reader:
                with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
                    reader.execute("UPDATE t SET a = 1")
                assert conn.cursor_kwargs == []
                result = reader.execute("SELECT 1 AS a")
        finally:
            config.close()
    else:
        async_config = SpannerAsyncConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            connection_instance=conn,
        )

        async def _run() -> Any:
            try:
                async with async_config.provide_session(read_only=False) as writer:
                    await writer.execute("UPDATE t SET a = 1")
                    await writer.execute("SELECT 1 AS a")
                conn.cursor_kwargs.clear()
                async with async_config.provide_session(read_only=True) as reader:
                    with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
                        await reader.execute("UPDATE t SET a = 1")
                    assert conn.cursor_kwargs == []
                    return await reader.execute("SELECT 1 AS a")
            finally:
                await async_config.close()

        result = asyncio.run(_run())

    assert result.all() == [{"a": 1}]
    assert result.column_names == ["a"]
    assert len(conn.cursor_kwargs) == 1


def test_spanner_cache_hit_not_registered_without_cursor() -> None:
    """Async Spanner adapter skips cache-hit registration and fails on with_cursor when connection lacks cursor()."""

    class _SyncOnlySpannerConnection:
        def __init__(self) -> None:
            self.config = SpannerConfig(project_id="p", instance_id="i", database_id="d")
            self.dialect = "googlesql"
            self.spanner_dialect = "googlesql"
            self._sync = _CountingSpannerConnection(
                rows=[(1,)],
                description=(("a", None, None, None, None, None, None),),
            )

    conn = _SyncOnlySpannerConnection()
    adapter = SpannerAsyncDriver(conn)
    assert adapter._cache_hit_callables() is None

    async def _run() -> Any:
        return await adapter.execute("SELECT 1 AS a")

    with pytest.raises(AttributeError, match="does not provide cursor"):
        asyncio.run(_run())


@pytest.mark.anyio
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
                project_id="p",
                instance_id="i",
                database_id="d",
                endpoint=endpoint,
                admin_endpoint=admin_endpoint,
            )
        )
        features: dict[str, Any] = {"lazy_begin": True} if entry_mode == "driver_features" else {}
        async_cfg = SpannerAsyncConfig(
            async_core.config,
            connection_instance=async_core,
            driver_features=features,
            share_pool=False,
        )
        try:

            async def _exercise(session: SpannerAsyncDriver) -> None:
                assert session.lazy_begin is True
                assert session.in_transaction is True
                assert begin_requests == []
                assert async_core.active_transaction is not None
                assert async_core.active_transaction.lazy_begin is True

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
                    msg = "abort lazy tx"
                    raise RuntimeError(msg)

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
                if outcome == "rollback":
                    with pytest.raises(RuntimeError, match="abort lazy tx"):
                        async with async_cfg.provide_session(**session_kwargs) as session:
                            await _exercise(session)
                    assert len(rollback_requests) == 1
                else:
                    async with async_cfg.provide_session(**session_kwargs) as session:
                        await _exercise(session)
                    assert len(handler.commit_requests) == 1

            assert async_core.active_transaction is None
            assert begin_requests == []
        finally:
            await async_core.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_spanner_cache_hit_errors_match_method_path(mode: str) -> None:
    """Native errors raised on a cached Spanner run map to the same SQLSpec exception class with __cause__."""
    native_error = _make_spanner_error("already exists", code=6)
    fast_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=1)
    method_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=1)
    sql = "INSERT INTO users (id) VALUES (1)"

    if mode == "sync":
        fast_adapter: Any = SpannerSyncDriver(fast_conn)
        method_adapter: Any = SpannerSyncDriver(method_conn)
        method_adapter.set_cached_statement_executor(None)
        fast_adapter.execute(sql)
        method_adapter.execute(sql)
        fast_conn._error = native_error
        method_conn._error = native_error
        with pytest.raises(UniqueViolationError) as fast_exc:
            fast_adapter.execute(sql)
        with pytest.raises(UniqueViolationError) as method_exc:
            method_adapter.execute(sql)
    else:
        fast_adapter = SpannerAsyncDriver(fast_conn)
        method_adapter = SpannerAsyncDriver(method_conn)
        method_adapter.set_cached_statement_executor(None)

        async def _run() -> tuple[BaseException, BaseException]:
            await fast_adapter.execute(sql)
            await method_adapter.execute(sql)
            fast_conn._error = native_error
            method_conn._error = native_error
            with pytest.raises(UniqueViolationError) as f_exc:
                await fast_adapter.execute(sql)
            with pytest.raises(UniqueViolationError) as m_exc:
                await method_adapter.execute(sql)
            return f_exc.value, m_exc.value

        fast_val, method_val = asyncio.run(_run())
        assert type(fast_val) is type(method_val)
        assert fast_val.__cause__ is native_error
        assert fast_conn.cursors[-1].close_calls == 1
        return

    assert type(fast_exc.value) is type(method_exc.value)
    assert fast_exc.value.__cause__ is native_error
    assert fast_conn.cursors[-1].close_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_spanner_resolve_last_inserted_id_returns_none(mode: str) -> None:
    """Spanner drivers override resolve_last_inserted_id to return None matching dispatch_execute."""
    conn = _CountingSpannerConnection(asynchronous=(mode == "async"))
    adapter: Any = SpannerSyncDriver(conn) if mode == "sync" else SpannerAsyncDriver(conn)
    assert adapter.resolve_last_inserted_id(FakeCursorWithRowId()) is None


@pytest.mark.parametrize("source_kind", ["kwargs", "mapping", "dsn", "config"])
def test_resolve_spanner_config_forwards_token_cache(source_kind: str) -> None:
    """Verify resolve_spanner_config forwards shared GcpTokenCache instances across all input forms."""
    cache = SyncGcpTokenCache(
        {"access_token": "sqlspec-sp-tok"},
        ["https://www.googleapis.com/auth/spanner.data"],
        allow_ambient_adc=False,
    )
    if source_kind == "kwargs":
        resolved = resolve_spanner_config(project_id="p", instance_id="i", database_id="d", token_cache=cache)
    elif source_kind == "mapping":
        resolved = resolve_spanner_config(
            {"project_id": "p", "instance_id": "i", "database_id": "d", "token_cache": cache}
        )
    elif source_kind == "dsn":
        resolved = resolve_spanner_config("spanner://p/i/d", token_cache=cache)
    else:
        base_cfg = SpannerConfig(project_id="p", instance_id="i", database_id="d")
        resolved = resolve_spanner_config(base_cfg, token_cache=cache)
    assert resolved.token_cache is cache


@pytest.mark.parametrize(
    ("config_cls", "mode", "expected_dialect", "mismatched_dialect"),
    [
        pytest.param(SpannerSyncConfig, "sync", "googlesql", "spangres", id="spanner-sync"),
        pytest.param(SpannerAsyncConfig, "async", "googlesql", "spangres", id="spanner-async"),
        pytest.param(SpangresSyncConfig, "sync", "spangres", "googlesql", id="spangres-sync"),
        pytest.param(SpangresAsyncConfig, "async", "spangres", "googlesql", id="spangres-async"),
    ],
)
def test_spanner_configs_reuse_statement_config_and_cache_holder_across_sessions(
    config_cls: type[Any],
    mode: Literal["sync", "async"],
    expected_dialect: Literal["googlesql", "spangres"],
    mismatched_dialect: Literal["googlesql", "spangres"],
) -> None:
    """Spanner and Spangres configs align dialect once and reuse StatementConfig and cache holder across sessions."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    conn.config = SpannerConfig(project_id="p", instance_id="i", database_id="d", dialect=expected_dialect)
    conn.dialect = expected_dialect
    conn.spanner_dialect = expected_dialect
    unaligned_stmt = default_statement_config(mismatched_dialect)
    cfg = config_cls(
        project_id="p",
        instance_id="i",
        database_id="d",
        connection_instance=conn,
        statement_config=unaligned_stmt,
    )
    assert cfg.statement_config is not unaligned_stmt
    assert normalize_spanner_dialect(cfg.statement_config.dialect) == expected_dialect
    initial_holder = cfg.driver_features["_statement_cache_holder"]

    if mode == "sync":
        try:
            with cfg.provide_session() as first:
                first_stmt = first.statement_config
                first_holder = first._cache_holder
            with cfg.provide_session() as second:
                second_stmt = second.statement_config
                second_holder = second._cache_holder
        finally:
            cfg.close()
    else:

        async def _run() -> tuple[Any, Any, Any, Any]:
            try:
                async with cfg.provide_session() as first:
                    f_stmt = first.statement_config
                    f_holder = first._cache_holder
                async with cfg.provide_session() as second:
                    s_stmt = second.statement_config
                    s_holder = second._cache_holder
                return f_stmt, f_holder, s_stmt, s_holder
            finally:
                await cfg.close()

        first_stmt, first_holder, second_stmt, second_holder = asyncio.run(_run())

    assert first_stmt is cfg.statement_config
    assert second_stmt is cfg.statement_config
    assert first_holder is initial_holder
    assert second_holder is initial_holder
