"""Unit tests for BigQuery sync and async drivers, Arrow loads, fallbacks, and row hydration."""

import inspect
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any, Literal, cast

import msgspec
import pyarrow as pa
import pytest
from sqlspec.core import StatementStack

import vertebra.db.adapters.bigquery as bq_pkg
import vertebra.db.adapters.bigquery.object_tables as bq_object_tables_mod
from tests._support import settle
from tests._support.sql_adapters.bigquery import AsyncBigQueryToolClient, BigQueryToolClient, MockBigQueryRestServer
from vertebra._vertebra import (
    BigQueryError,
)
from vertebra.db import (
    ArrowCursor,
)
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    AsyncBigQueryPipeline,
    BigQueryConfig,
    BigQueryCore,
    BigQueryDryRunResult,
    ObjectRef,
    ObjectTableConfig,
    SyncBigQueryDriver,
    SyncBigQueryPipeline,
)
from vertebra.db.adapters.bigquery._native import (
    AsyncBigQueryClient,
    SyncBigQueryClient,
)
from vertebra.db.adapters.bigquery.object_tables import hydrate_object_refs_async, hydrate_object_refs_sync
from vertebra.db.driver.capabilities import (
    AsyncPipeline,
    AsyncPipelineCapable,
    SyncPipeline,
    SyncPipelineCapable,
)
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryAsyncDriver as SQLSpecBigQueryAsyncDriver,
)
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQuerySyncDriver as SQLSpecBigQuerySyncDriver,
)
from vertebra.extensions.sqlspec.storage import SQLSpecObjectStoreBackend
from vertebra.storage import SigningConfig, SyncObjectStore
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import (
    FrozenBaseStruct,
    ImproperConfigurationError,
    VertebraError,
)
from vertebra.utils.schema import can_vectorcall_hydrate_schema


class MetricRow(FrozenBaseStruct, frozen=True, gc=False):
    """Typed row struct for BigQuery hydration tests."""

    id: int
    """Row identifier."""

    name: str
    """Metric name."""

    score: float
    """Metric score."""


@pytest.fixture(scope="module")
def _bq_rest_server() -> Iterator[MockBigQueryRestServer]:
    """Yield a module-scoped loopback BigQuery REST v2 server."""
    server = MockBigQueryRestServer()
    try:
        yield server
    finally:
        server.close()


@pytest.fixture
def bq_rest_server(_bq_rest_server: MockBigQueryRestServer) -> MockBigQueryRestServer:
    """Reset per-test state and yield the shared loopback BigQuery REST v2 server."""
    _bq_rest_server.requests.clear()
    _bq_rest_server.inserted_rows.clear()
    _bq_rest_server.session_counter = 0
    _bq_rest_server.job_poll_states.clear()
    _bq_rest_server.job_destination_table = {
        "projectId": "test-proj",
        "datasetId": "_anon_ds",
        "tableId": "anon_tbl_1",
    }
    _bq_rest_server.job_error = None
    _bq_rest_server.cancel_requests.clear()
    return _bq_rest_server


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(("count", "expected"), [(3, 3), (-1, 0), (None, 0), (True, 0)])
async def test_bigquery_execute_dml_preserves_job_metadata(
    mode: Literal["sync", "async"], count: int | None, expected: int
) -> None:
    """Each DML execution submits one query and records its job and session."""

    class Client(BigQueryToolClient):
        def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            result = super().query(*args, **kwargs)
            result.update(job_id="job-id", session_id="session-id", num_dml_affected_rows=count)
            return result

    cfg = BigQueryConfig(project_id="test-proj")
    client = Client()
    driver = (
        SyncBigQueryDriver(cfg, client=client)
        if mode == "sync"
        else AsyncBigQueryDriver(cfg, client=AsyncBigQueryToolClient(client))
    )
    try:
        assert await settle(mode, driver.execute_dml("DELETE FROM events WHERE id = @id", {"id": 7})) == (
            expected,
            None,
        )
        assert len(client.requests) == 1
        assert driver.last_query_metadata["job_id"] == "job-id"
        assert driver.last_query_metadata["num_dml_affected_rows"] == count
        assert driver.session_id == "session-id"
    finally:
        await settle(mode, driver.close())


def test_sync_bigquery_driver_queries_dry_run_and_transactions(
    bq_rest_server: MockBigQueryRestServer,
    tmp_path: Path,
) -> None:
    """Verify SyncBigQueryDriver over the pure-Rust BigQuery REST v2 wire engine."""
    cfg = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        rest_endpoint=f"http://{bq_rest_server.host_port}",
        labels={"Env Name!": "Prod-01"},
    )
    store = SyncObjectStore(f"file://{tmp_path}")
    backend = SQLSpecObjectStoreBackend(f"file://{tmp_path}/warehouse", store=store)
    with SyncBigQueryDriver(cfg) as driver:
        rows = driver.select("SELECT id, name, score FROM metrics WHERE id >= @min_id", {"min_id": 1})
        assert rows == [
            {"id": 1, "name": "alpha", "score": 9.5},
            {"id": 2, "name": "beta", "score": 4.25},
        ]

        exported_sync = driver.export_to_object_store(
            "SELECT id, name, score FROM metrics",
            f"file://{tmp_path}/warehouse/exports/sync_metrics.parquet",
            store=backend,
            format="parquet",
        )
        assert exported_sync == 2

        loaded_sync = driver.load_from_object_store(
            "analytics.metrics",
            f"file://{tmp_path}/warehouse/exports/sync_metrics.parquet",
            store=backend,
            format="parquet",
        )
        assert loaded_sync == 2

        typed_rows = driver.select("SELECT id, name, score FROM metrics", schema_type=MetricRow)
        assert len(typed_rows) == 2
        assert isinstance(typed_rows[0], MetricRow)
        assert typed_rows[0].name == "alpha"

        first_row = driver.select_one("SELECT id, name, score FROM metrics")
        assert first_row == {"id": 1, "name": "alpha", "score": 9.5}
        assert driver.select_value("SELECT id, name, score FROM metrics") == 1

        dry: BigQueryDryRunResult = driver.dry_run("SELECT id, name FROM analytics.events")
        assert dry.total_bytes_processed == (1 << 40)
        assert dry.total_bytes_billed == (1 << 40)
        assert dry.cache_hit is False
        assert dry.estimated_cost_usd == pytest.approx(6.25)
        assert dry.referenced_tables == ("test-proj.analytics.events",)

        with driver.transaction():
            assert driver.in_transaction is True
            assert driver.session_id == "bq-session-1"
            affected = driver.execute(
                "INSERT INTO metrics (id, name, score) VALUES (@id, @name, @score)",
                {"id": 3, "name": "gamma", "score": 7.0},
            )
            assert affected == 1
        assert driver.in_transaction is False


def test_bigquery_client_invalid_params_raise_typed_error() -> None:
    """Sync BigQuery binding raises BigQueryError with INVALID_ARGUMENT for malformed parameters."""
    client = SyncBigQueryClient(project_id="p1", rest_endpoint="http://127.0.0.1:9")
    with pytest.raises(BigQueryError) as excinfo:
        client.query("SELECT 1", "not json")
    assert excinfo.value.code == 3
    assert excinfo.value.code_name == "INVALID_ARGUMENT"
    assert isinstance(excinfo.value, VertebraError)


async def test_bigquery_client_invalid_params_raise_typed_error_async() -> None:
    """Async BigQuery binding raises the same BigQueryError as the sync binding."""
    client = AsyncBigQueryClient(project_id="p1", rest_endpoint="http://127.0.0.1:9")
    with pytest.raises(BigQueryError) as excinfo:
        await client.query("SELECT 1", "not json")
    assert excinfo.value.code == 3


@pytest.mark.parametrize(
    ("code", "expected"),
    [(7, True), (9, True), (12, True), (14, True), (5, False), (3, False)],
)
def test_storage_api_fallback_uses_status_codes(code: int, expected: bool) -> None:
    """BigQuery Storage API fallback decisions use canonical codes, not message text."""
    err = BigQueryError("storage read failure")
    err.code = code
    assert BigQueryCore.is_storage_api_fallback_error(err) is expected


def test_storage_api_fallback_ignores_untyped_errors() -> None:
    """A RuntimeError mentioning HTTP 403 is not a Storage API fallback signal."""
    assert BigQueryCore.is_storage_api_fallback_error(RuntimeError("status 403")) is False


async def test_bigquery_select_to_arrow_keeps_small_rest_fallback_in_memory_and_direct_object_store(
    bq_rest_server: MockBigQueryRestServer,
) -> None:
    """Verify 1-row REST fallback cursors remain in-memory by default and ObjectStore export/load works directly."""
    cfg = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        rest_endpoint=f"http://{bq_rest_server.host_port}",
    )
    mem_store = SyncObjectStore("memory://")
    with SyncBigQueryDriver(cfg) as sync_driver:
        with sync_driver.select_to_arrow("SELECT uri, size FROM object_table_docs") as sync_cursor:
            assert sync_cursor.row_count == 1
            assert not sync_cursor.used_shm
        exported = sync_driver.export_to_object_store(
            "SELECT id, name, score FROM metrics",
            "memory://warehouse/one_metric.parquet",
            store=mem_store,
            format="parquet",
        )
        assert exported == 2
        loaded = sync_driver.load_from_object_store(
            "analytics.metrics",
            "memory://warehouse/one_metric.parquet",
            store=mem_store,
            format="parquet",
        )
        assert loaded == 2

    async with AsyncBigQueryDriver(cfg) as async_driver:
        with await async_driver.select_to_arrow("SELECT uri, size FROM object_table_docs") as async_cursor:
            assert async_cursor.row_count == 1
            assert not async_cursor.used_shm
        exported_async = await async_driver.export_to_object_store(
            "SELECT id, name, score FROM metrics",
            "memory://warehouse/async_one_metric.parquet",
            store=mem_store,
            format="parquet",
        )
        assert exported_async == 2
        loaded_async = await async_driver.load_from_object_store(
            "analytics.metrics",
            "memory://warehouse/async_one_metric.parquet",
            store=mem_store,
            format="parquet",
        )
        assert loaded_async == 2


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    ("table_name", "columns"),
    [
        ("analytics.metrics; DROP TABLE x", None),
        ("analytics.metrics", ["id", "name) VALUES (1); --"]),
    ],
    ids=["bad-table", "bad-column"],
)
async def test_bigquery_load_from_arrow_validates_identifiers_before_io(
    asynchronous: bool,
    table_name: str,
    columns: list[str] | None,
) -> None:
    """load_from_arrow validates table and column identifiers before touching the wire client."""
    config = BigQueryConfig(project_id="test-proj", dataset_id="analytics", rest_endpoint="http://127.0.0.1:9")
    driver: Any = AsyncBigQueryDriver(config) if asynchronous else SyncBigQueryDriver(config)
    try:
        with pytest.raises(ValueError):
            if asynchronous:
                await driver.load_from_arrow(table_name, [{"id": 1, "name": "a"}], columns=columns)
            else:
                driver.load_from_arrow(table_name, [{"id": 1, "name": "a"}], columns=columns)
    finally:
        if asynchronous:
            await driver.close()
        else:
            driver.close()


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "bad_uri",
    [
        "exports/metrics.parquet",
        "memory://exports/metrics.parquet",
        "s3://",
    ],
)
async def test_bigquery_staging_rejects_missing_or_ephemeral_memory_store(
    asynchronous: bool,
    bad_uri: str,
) -> None:
    """BigQuery ObjectStore export/load rejects relative, memory://, or malformed URIs when store is None."""
    config = BigQueryConfig(project_id="test-proj", dataset_id="analytics", rest_endpoint="http://127.0.0.1:9")
    if asynchronous:
        driver = AsyncBigQueryDriver(config)
        try:
            with pytest.raises(ImproperConfigurationError):
                await driver.export_to_object_store("SELECT id, name, score FROM metrics", bad_uri, store=None)
            with pytest.raises(ImproperConfigurationError):
                await driver.load_from_object_store("analytics.metrics", bad_uri, store=None)
        finally:
            await driver.close()
    else:
        sync_driver = SyncBigQueryDriver(config)
        try:
            with pytest.raises(ImproperConfigurationError):
                sync_driver.export_to_object_store("SELECT id, name, score FROM metrics", bad_uri, store=None)
            with pytest.raises(ImproperConfigurationError):
                sync_driver.load_from_object_store("analytics.metrics", bad_uri, store=None)
        finally:
            sync_driver.close()


def test_bigquery_select_one_forwards_maximum_bytes_billed() -> None:
    """Verify select_one and select_one_or_none forward kwargs and preserve explicit zero billing cap."""
    client = BigQueryToolClient()
    cfg = BigQueryConfig(project_id="test-proj", maximum_bytes_billed=10_000)
    driver = SyncBigQueryDriver(cfg, client=client)
    try:
        sql = "SELECT 1 AS val"
        assert driver.select_one(sql, maximum_bytes_billed=0) == {"val": 1}
        assert driver.select_one_or_none(sql, maximum_bytes_billed=250) == {"val": 1}
        assert driver.select_one(sql) == {"val": 1}
        assert client.billing_caps == [0, 250, 10_000]
    finally:
        driver.close()
    assert bq_pkg.ObjectRef is bq_object_tables_mod.ObjectRef


@pytest.mark.parametrize(
    ("mode", "awaitable_close"),
    [
        pytest.param("sync", False, id="sync"),
        pytest.param("async", False, id="async-sync_close"),
        pytest.param("async", True, id="async-awaitable_close"),
    ],
)
@pytest.mark.parametrize(
    ("with_tx", "fail_rollback", "fail_close"),
    [
        (False, False, False),
        (True, False, False),
        (True, True, False),
        (False, False, True),
        (True, False, True),
    ],
)
async def test_bigquery_driver_close_invokes_client_close_and_clears_state(
    mode: Literal["sync", "async"],
    awaitable_close: bool,
    with_tx: bool,
    fail_rollback: bool,
    fail_close: bool,
) -> None:
    """Verify BigQueryDriver.close rolls back before client.close, handles sync/async close, and clears state."""
    events: list[tuple[str, bool]] = []
    driver_ref: list[Any] = []

    def _run_query(sql: str) -> dict[str, Any]:
        if sql == "BEGIN TRANSACTION":
            return {"session_id": f"spy-session-{mode}", "columns": [], "rows": []}
        if sql == "ROLLBACK TRANSACTION":
            events.append(("rollback", driver_ref[0]._client is not None))
            if fail_rollback:
                msg = "rollback boom"
                raise RuntimeError(msg)
        return {"columns": [], "rows": []}

    def _record_close() -> None:
        events.append(("close", driver_ref[0]._client is not None))
        if fail_close:
            msg = "close boom"
            raise RuntimeError(msg)

    class _SpySyncBigQueryClient:
        def query(
            self,
            sql: str,
            params_json: str | None = None,
            session_id: str | None = None,
            create_session: bool = False,
            destination_table: str | None = None,
            write_disposition: str | None = None,
            maximum_bytes_billed: int | None = None,
            job_timeout_ms: int | None = None,
            priority: str | None = None,
            labels: dict[str, str] | None = None,
        ) -> dict[str, Any]:
            _ = (
                params_json,
                session_id,
                create_session,
                destination_table,
                write_disposition,
                maximum_bytes_billed,
                job_timeout_ms,
                priority,
                labels,
            )
            return _run_query(sql)

        def dry_run(self, sql: str, params_json: str | None = None) -> dict[str, Any]:
            _ = (sql, params_json)
            return {}

        def read_table_arrow(self, *args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise NotImplementedError

        def append_arrow(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def cursor(self, **kwargs: Any) -> Any:
            _ = kwargs
            client = self

            class _SpyCursor:
                arraysize: int = 1
                description: tuple[tuple[Any, ...], ...] | None = None
                rowcount: int = 0
                lastrowid: int | None = None
                query_metadata: dict[str, Any] | None = None

                def execute(self, sql: str, params: Any = ()) -> Any:
                    _ = params
                    self.query_metadata = client.query(sql)
                    return self

                def fetchall(self) -> list[tuple[Any, ...]]:
                    return []

                def close(self) -> None:
                    return None

            return _SpyCursor()

        def close(self) -> None:
            _record_close()

    class _SpyAsyncBigQueryClient:
        async def query(
            self,
            sql: str,
            params_json: str | None = None,
            session_id: str | None = None,
            create_session: bool = False,
            destination_table: str | None = None,
            write_disposition: str | None = None,
            maximum_bytes_billed: int | None = None,
            job_timeout_ms: int | None = None,
            priority: str | None = None,
            labels: dict[str, str] | None = None,
        ) -> dict[str, Any]:
            _ = (
                params_json,
                session_id,
                create_session,
                destination_table,
                write_disposition,
                maximum_bytes_billed,
                job_timeout_ms,
                priority,
                labels,
            )
            return _run_query(sql)

        async def dry_run(self, sql: str, params_json: str | None = None) -> dict[str, Any]:
            _ = (sql, params_json)
            return {}

        async def read_table_arrow(self, *args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise NotImplementedError

        async def append_arrow(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def cursor(self, **kwargs: Any) -> Any:
            _ = kwargs
            client = self

            class _SpyAsyncCursor:
                arraysize: int = 1
                description: tuple[tuple[Any, ...], ...] | None = None
                rowcount: int = 0
                lastrowid: int | None = None
                query_metadata: dict[str, Any] | None = None

                async def execute(self, sql: str, params: Any = ()) -> Any:
                    _ = params
                    self.query_metadata = await client.query(sql)
                    return self

                async def fetchall(self) -> list[tuple[Any, ...]]:
                    return []

                async def close(self) -> None:
                    return None

            return _SpyAsyncCursor()

        def close(self) -> Any:
            if awaitable_close:

                async def _finish() -> None:
                    _record_close()

                return _finish()
            _record_close()
            return None

    spy_cls: Any = {"sync": _SpySyncBigQueryClient, "async": _SpyAsyncBigQueryClient}[mode]
    driver_cls: Any = {"sync": SyncBigQueryDriver, "async": AsyncBigQueryDriver}[mode]
    spy: Any = spy_cls()
    driver = driver_cls(BigQueryConfig(project_id="test-proj"), client=spy)
    driver_ref.append(driver)
    if with_tx:
        await settle(mode, driver.begin())

    if fail_close:
        with pytest.raises(RuntimeError, match="close boom"):
            await settle(mode, driver.close())
    else:
        await settle(mode, driver.close())

    expected: list[tuple[str, bool]] = []
    if with_tx:
        expected.append(("rollback", True))
    expected.append(("close", True))
    assert events == expected
    assert driver._client is None
    assert driver._closed is True
    assert driver._in_transaction is False
    assert driver.session_id is None

    await settle(mode, driver.close())
    assert events == expected


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "method_name",
    ["query", "dry_run", "submit_query_job_and_wait", "cancel_job", "read_table_arrow", "append_arrow"],
)
async def test_bigquery_native_client_close_is_idempotent_and_rejects_operations(
    mode: Literal["sync", "async"],
    method_name: str,
) -> None:
    """Verify native BigQuery client close is idempotent and subsequent operations raise BigQueryError."""
    client_cls: Any = {"sync": SyncBigQueryClient, "async": AsyncBigQueryClient}[mode]
    client = client_cls(project_id="p1", rest_endpoint="http://127.0.0.1:9", storage_endpoint="http://127.0.0.1:9")
    client.close()
    client.close()

    with pytest.raises(BigQueryError) as excinfo:
        if method_name == "query":
            await settle(mode, client.query("SELECT 1"))
        elif method_name == "dry_run":
            await settle(mode, client.dry_run("SELECT 1"))
        elif method_name == "submit_query_job_and_wait":
            await settle(mode, client.submit_query_job_and_wait("SELECT 1"))
        elif method_name == "cancel_job":
            await settle(mode, client.cancel_job("job-1"))
        elif method_name == "read_table_arrow":
            await settle(mode, client.read_table_arrow("p1", "ds", "tbl"))
        else:
            await settle(mode, client.append_arrow("projects/p1/datasets/ds/tables/tbl", b""))
    assert excinfo.value.code == 3
    assert "BigQuery client is closed" in str(excinfo.value)


@pytest.mark.parametrize("source_kind", ["table", "reader", "stream_capsule", "arrow_cursor"])
async def test_bigquery_load_from_arrow_passes_c_data_interface_and_columns(source_kind: str) -> None:
    """Verify sync and async BigQuery load_from_arrow pass Arrow C Data Interface producers directly to append_arrow."""
    base_table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "label": pa.array(["x", "y"], type=pa.string()),
        }
    )

    def _make_source() -> Any:
        if source_kind == "table":
            return base_table
        if source_kind == "reader":
            return pa.RecordBatchReader.from_batches(base_table.schema, base_table.to_batches())
        if source_kind == "stream_capsule":
            return base_table.__arrow_c_stream__()
        return ArrowCursor.from_rows([(1, "x"), (2, "y")], columns=("id", "label"))

    recorded: list[tuple[str, Any, str, Sequence[str] | None]] = []

    class _RecordingBqClient:
        def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def dry_run(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def submit_query_job_and_wait(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def cancel_job(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def read_table_arrow(self, *args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise NotImplementedError

        def append_arrow(
            self,
            parent_table: str,
            arrow_ipc_bytes: Any,
            mode: str = "_default",
            *,
            columns: Sequence[str] | None = None,
        ) -> dict[str, Any]:
            recorded.append((parent_table, arrow_ipc_bytes, mode, columns))
            return {"appended_rows": 2, "write_stream": f"{parent_table}/streams/_default"}

        def cursor(self, **kwargs: Any) -> Any:
            _ = kwargs
            raise NotImplementedError

        def close(self) -> None:
            return None

    class _RecordingAsyncBqClient:
        async def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def dry_run(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def submit_query_job_and_wait(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def cancel_job(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def read_table_arrow(self, *args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise NotImplementedError

        async def append_arrow(
            self,
            parent_table: str,
            arrow_ipc_bytes: Any,
            mode: str = "_default",
            *,
            columns: Sequence[str] | None = None,
        ) -> dict[str, Any]:
            recorded.append((parent_table, arrow_ipc_bytes, mode, columns))
            return {"appended_rows": 2, "write_stream": f"{parent_table}/streams/_default"}

        def cursor(self, **kwargs: Any) -> Any:
            _ = kwargs
            raise NotImplementedError

        def close(self) -> None:
            return None

    cfg = BigQueryConfig(project_id="proj-a", dataset_id="ds_a")
    src_sync = _make_source()
    sync_driver = SyncBigQueryDriver(cfg, client=_RecordingBqClient())
    assert sync_driver.load_from_arrow("events", src_sync, columns=("id", "label"), mode="COMMITTED") == 2
    assert recorded[-1][0] == "projects/proj-a/datasets/ds_a/tables/events"
    assert recorded[-1][1] is src_sync
    assert recorded[-1][2] == "COMMITTED"
    assert recorded[-1][3] == ["id", "label"]

    src_async = _make_source()
    async_driver = AsyncBigQueryDriver(cfg, client=_RecordingAsyncBqClient())
    assert await async_driver.load_from_arrow("events", src_async, columns=("id", "label"), mode="PENDING") == 2
    assert recorded[-1][0] == "projects/proj-a/datasets/ds_a/tables/events"
    assert recorded[-1][1] is src_async
    assert recorded[-1][2] == "PENDING"
    assert recorded[-1][3] == ["id", "label"]

    native_client = SyncBigQueryClient(project_id="proj-a", dataset_id="ds_a", rest_endpoint="http://127.0.0.1:9")
    try:
        with pytest.raises(BigQueryError, match="not found"):
            native_client.append_arrow("events", base_table, columns=["missing_col"])
    finally:
        native_client.close()


def test_bigquery_driver_base_mro_slots_and_shared_members() -> None:
    """Verify sync and async BigQuery drivers initialize matching metadata and state from a DSN."""
    sync_drv = SyncBigQueryDriver("bigquery://proj-mro/ds_mro?location=EU")
    async_drv = AsyncBigQueryDriver("bigquery://proj-mro/ds_mro?location=EU")
    assert sync_drv.project_id == async_drv.project_id == "proj-mro"
    assert sync_drv.dataset_id == async_drv.dataset_id == "ds_mro"
    assert sync_drv.session_id is None
    assert async_drv.session_id is None
    assert sync_drv.in_transaction is False
    assert async_drv.in_transaction is False
    assert sync_drv.last_query_metadata == async_drv.last_query_metadata == {}


def test_bigquery_driver_base_query_job_config_and_preparation_parity() -> None:
    """Verify identical options on sync and async BigQuery drivers produce the same query job config and prepared state."""

    class _CapturingCursorClient:
        def __init__(self) -> None:
            self.cursor_calls: list[dict[str, Any]] = []

        def cursor(self, **kwargs: Any) -> Any:
            self.cursor_calls.append(dict(kwargs))
            return kwargs

        def query(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def dry_run(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def submit_query_job_and_wait(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def cancel_job(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def read_table_arrow(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def append_arrow(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def close(self) -> None:
            return None

    cfg = BigQueryConfig(
        project_id="proj-parity",
        dataset_id="analytics",
        location="US",
        maximum_bytes_billed=4096,
        job_timeout_ms=15000,
        priority="BATCH",
        labels={"Env Name!": "Prod-01"},
    )
    sync_client = _CapturingCursorClient()
    async_client = _CapturingCursorClient()
    sync_drv = SyncBigQueryDriver(cfg, client=sync_client)
    async_drv = AsyncBigQueryDriver(cfg, client=async_client)

    assert sync_drv.config == async_drv.config

    sql = "SELECT id FROM analytics.events WHERE id = @id"
    params = {"id": 42}
    assert sync_drv._prepare_sql_and_params(sql, params) == async_drv._prepare_sql_and_params(sql, params)
    assert sync_drv._encode_for_cursor(sql, params) == async_drv._encode_for_cursor(sql, params)

    metadata = {
        "job_id": "job-99",
        "session_id": "sess-99",
        "total_rows": 3,
        "total_bytes_processed": 1024,
        "total_bytes_billed": 2048,
        "slot_ms": 50,
        "cache_hit": True,
        "num_dml_affected_rows": None,
    }
    sync_drv._after_query(metadata)
    async_drv._after_query(metadata)
    assert sync_drv.session_id == async_drv.session_id == "sess-99"
    assert sync_drv.last_query_metadata == async_drv.last_query_metadata

    sync_drv.cursor(
        job_labels={"Team": "Data"},
        destination_table="proj-parity.analytics.out",
        write_disposition="WRITE_TRUNCATE",
        maximum_bytes_billed=8192,
        lazy_begin=True,
    )
    async_drv.cursor(
        job_labels={"Team": "Data"},
        destination_table="proj-parity.analytics.out",
        write_disposition="WRITE_TRUNCATE",
        maximum_bytes_billed=8192,
        lazy_begin=True,
    )
    sync_opts = {k: v for k, v in sync_client.cursor_calls[0].items() if k != "param_encoder"}
    async_opts = {k: v for k, v in async_client.cursor_calls[0].items() if k != "param_encoder"}
    assert sync_opts == async_opts
    assert sync_opts["session_id"] == "sess-99"
    assert sync_opts["maximum_bytes_billed"] == 8192
    assert sync_opts["job_timeout_ms"] == 15000
    assert sync_opts["priority"] == "BATCH"
    assert sync_opts["lazy_begin"] is True


def test_hydrate_query_rows_raises_on_invalid_schema_or_row() -> None:
    """Row hydration propagates vectorcall and to_schema errors instead of retrying or swallowing."""

    class _RejectingRow:
        def __init__(self, *, id: int, name: str) -> None:
            _ = (id, name)
            msg = "rejected row payload"
            raise ValueError(msg)

    class _CamelRow(msgspec.Struct, rename="camel"):
        row_id: int
        label: str

    assert can_vectorcall_hydrate_schema(_RejectingRow) is True
    assert can_vectorcall_hydrate_schema(MetricRow) is True
    assert can_vectorcall_hydrate_schema(_CamelRow) is False

    with pytest.raises(ValueError, match="rejected row payload"):
        BigQueryCore.hydrate_query_rows(("id", "name"), [(1, "alpha")], schema_type=_RejectingRow)

    with pytest.raises(TypeError):
        BigQueryCore.hydrate_query_rows(("id", "name"), [(1, "alpha")], schema_type=MetricRow)

    with pytest.raises(msgspec.ValidationError):
        BigQueryCore.hydrate_query_rows(("rowId", "label"), [("not-an-int", "alpha")], schema_type=_CamelRow)

    hydrated_camel = BigQueryCore.hydrate_query_rows(("rowId", "label"), [(7, "ok")], schema_type=_CamelRow)
    assert hydrated_camel == [_CamelRow(row_id=7, label="ok")]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_driver_cursor_create_session_establishes_and_reuses_session(
    bq_rest_server: MockBigQueryRestServer,
    mode: Literal["sync", "async"],
) -> None:
    """Verify Sync/AsyncBigQueryDriver.cursor(create_session=True) forwards create_session and captures session_id."""
    cfg = BigQueryConfig(project_id="test-proj", rest_endpoint=f"http://{bq_rest_server.host_port}")
    driver: Any = SyncBigQueryDriver(cfg) if mode == "sync" else AsyncBigQueryDriver(cfg)
    try:
        cur = driver.cursor(create_session=True)
        await settle(mode, cur.execute("SELECT id, name, score FROM metrics"))
        assert cur.query_metadata is not None
        assert cur.query_metadata["session_id"] == "bq-session-1"
        assert bool(bq_rest_server.requests[-1]["body"].get("createSession", False)) is True
        assert not bq_rest_server.requests[-1]["body"].get("connectionProperties")

        await settle(mode, cur.execute("SELECT id, name, score FROM metrics"))
        assert bool(bq_rest_server.requests[-1]["body"].get("createSession", False)) is False
        assert bq_rest_server.requests[-1]["body"].get("connectionProperties") == [
            {"key": "session_id", "value": "bq-session-1"}
        ]
        driver._after_query(cur.query_metadata)
        assert driver.session_id == "bq-session-1"
        await settle(mode, cur.close())

        follow_cur = driver.cursor()
        await settle(mode, follow_cur.execute("SELECT id, name, score FROM metrics"))
        assert bool(bq_rest_server.requests[-1]["body"].get("createSession", False)) is False
        assert bq_rest_server.requests[-1]["body"].get("connectionProperties") == [
            {"key": "session_id", "value": "bq-session-1"}
        ]
        await settle(mode, follow_cur.close())

        new_cur = driver.cursor(create_session=True)
        await settle(mode, new_cur.execute("SELECT id, name, score FROM metrics"))
        assert new_cur.query_metadata is not None
        assert new_cur.query_metadata["session_id"] == "bq-session-2"
        assert bool(bq_rest_server.requests[-1]["body"].get("createSession", False)) is True
        driver._after_query(new_cur.query_metadata)
        assert driver.session_id == "bq-session-2"
        await settle(mode, new_cur.close())
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_driver_cursor_omits_create_session_when_falsy(
    mode: Literal["sync", "async"],
) -> None:
    """Verify default cursor() does not pass create_session to minimal ClientProtocol doubles."""

    class _MinimalClient:
        def __init__(self) -> None:
            self.calls: list[dict[str, Any]] = []

        def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def dry_run(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def submit_query_job_and_wait(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def cancel_job(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def read_table_arrow(self, *args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise NotImplementedError

        def append_arrow(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def cursor(
            self,
            *,
            session_id: str | None = None,
            destination_table: str | None = None,
            write_disposition: str | None = None,
            maximum_bytes_billed: int | None = None,
            job_timeout_ms: int | None = None,
            priority: str | None = None,
            labels: Any = None,
            param_encoder: Any = None,
            lazy_begin: bool = False,
        ) -> Any:
            self.calls.append({"session_id": session_id, "lazy_begin": lazy_begin})
            return {
                "session_id": session_id,
                "destination_table": destination_table,
                "write_disposition": write_disposition,
                "maximum_bytes_billed": maximum_bytes_billed,
                "job_timeout_ms": job_timeout_ms,
                "priority": priority,
                "labels": labels,
                "param_encoder": param_encoder,
                "lazy_begin": lazy_begin,
            }

        def close(self) -> None:
            return None

    client: Any = _MinimalClient()
    cfg = BigQueryConfig(project_id="test-proj")
    driver: Any = SyncBigQueryDriver(cfg, client=client) if mode == "sync" else AsyncBigQueryDriver(cfg, client=client)
    try:
        driver.cursor()
        assert client.calls == [{"session_id": None, "lazy_begin": False}]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_pipeline_exports_and_protocol_capabilities(mode: Literal["sync", "async"]) -> None:
    """BigQuery package exports pipeline classes and drivers satisfy pipeline capability protocols."""
    assert "SyncBigQueryPipeline" in bq_pkg.__all__
    assert "AsyncBigQueryPipeline" in bq_pkg.__all__
    assert bq_pkg.SyncBigQueryPipeline is SyncBigQueryPipeline
    assert bq_pkg.AsyncBigQueryPipeline is AsyncBigQueryPipeline

    cfg = BigQueryConfig(project_id="test-proj", rest_endpoint="http://127.0.0.1:9")
    if mode == "sync":
        sync_driver = SyncBigQueryDriver(cfg)
        try:
            assert isinstance(sync_driver, SyncPipelineCapable)
            sync_pipe = sync_driver.pipeline()
            assert isinstance(sync_pipe, SyncBigQueryPipeline)
            assert isinstance(sync_pipe, SyncPipeline)
        finally:
            sync_driver.close()
    else:
        async_driver = AsyncBigQueryDriver(cfg)
        try:
            assert isinstance(async_driver, AsyncPipelineCapable)
            async_pipe = async_driver.pipeline()
            assert isinstance(async_pipe, AsyncBigQueryPipeline)
            assert isinstance(async_pipe, AsyncPipeline)
        finally:
            await async_driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_pipeline_ordered_results_empty_and_failure_clearing(
    bq_rest_server: MockBigQueryRestServer,
    mode: Literal["sync", "async"],
) -> None:
    """pipeline() executes execute + select in FIFO order, handles empty pipelines, and clears ops on failure."""
    cfg = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        rest_endpoint=f"http://{bq_rest_server.host_port}",
    )
    driver: Any = SyncBigQueryDriver(cfg) if mode == "sync" else AsyncBigQueryDriver(cfg)
    try:
        if mode == "sync":
            with driver.pipeline() as empty_pipe:
                assert empty_pipe.results() == []
        else:
            async with driver.pipeline() as empty_pipe:
                assert await empty_pipe.results() == []
        assert bq_rest_server.requests == []

        if mode == "sync":
            with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO metrics (id, name, score) VALUES (3, 'gamma', 7.0)")
                pipe.select(
                    "SELECT id, name, score FROM metrics WHERE id >= @min_id", {"min_id": 1}, schema_type=MetricRow
                )
                mid_results = pipe.results()
                assert mid_results == [
                    1,
                    [MetricRow(id=1, name="alpha", score=9.5), MetricRow(id=2, name="beta", score=4.25)],
                ]
                pipe.execute("UPDATE metrics SET score = 8.0 WHERE id = 1")
        else:
            async with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO metrics (id, name, score) VALUES (3, 'gamma', 7.0)")
                pipe.select(
                    "SELECT id, name, score FROM metrics WHERE id >= @min_id", {"min_id": 1}, schema_type=MetricRow
                )
                mid_results = await pipe.results()
                assert mid_results == [
                    1,
                    [MetricRow(id=1, name="alpha", score=9.5), MetricRow(id=2, name="beta", score=4.25)],
                ]
                pipe.execute("UPDATE metrics SET score = 8.0 WHERE id = 1")

        assert driver.in_transaction is False
        executed_queries = [req["body"].get("query", "") for req in bq_rest_server.requests]
        assert len(executed_queries) == 3
        assert executed_queries[0].startswith("INSERT INTO metrics")
        assert executed_queries[1].startswith("SELECT id, name, score FROM metrics")
        assert executed_queries[2].startswith("UPDATE metrics")
        assert not any("BEGIN TRANSACTION" in q or "COMMIT TRANSACTION" in q for q in executed_queries)
    finally:
        await settle(mode, driver.close())

    tool_client = BigQueryToolClient()
    fail_driver: Any = (
        SyncBigQueryDriver(BigQueryConfig(project_id="test-proj"), client=cast("Any", tool_client))
        if mode == "sync"
        else AsyncBigQueryDriver(
            BigQueryConfig(project_id="test-proj"), client=cast("Any", AsyncBigQueryToolClient(tool_client))
        )
    )
    try:
        if mode == "sync":
            with fail_driver.pipeline() as fail_pipe:
                fail_pipe.execute("DELETE FROM events WHERE id = 1")
                fail_pipe.select("SELECT FAIL_QUERY")
                fail_pipe.execute("INSERT INTO skipped VALUES (2)")
                with pytest.raises(RuntimeError, match="BigQuery query failed"):
                    fail_pipe.results()
                fail_pipe.execute("INSERT INTO should_skip VALUES (3)")
                assert fail_pipe.results() == []
        else:
            async with fail_driver.pipeline() as fail_pipe:
                fail_pipe.execute("DELETE FROM events WHERE id = 1")
                fail_pipe.select("SELECT FAIL_QUERY")
                fail_pipe.execute("INSERT INTO skipped VALUES (2)")
                with pytest.raises(RuntimeError, match="BigQuery query failed"):
                    await fail_pipe.results()
                fail_pipe.execute("INSERT INTO should_skip VALUES (3)")
                assert await fail_pipe.results() == []

        assert [sql for _, sql, _ in tool_client.requests] == [
            "DELETE FROM events WHERE id = 1",
            "SELECT FAIL_QUERY",
        ]
    finally:
        await settle(mode, fail_driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_pipeline_transaction_commit_rollback_and_nesting(
    bq_rest_server: MockBigQueryRestServer,
    mode: Literal["sync", "async"],
) -> None:
    """pipeline(transaction=True) manages begin/commit/rollback and respects outer transactions."""
    cfg = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        rest_endpoint=f"http://{bq_rest_server.host_port}",
    )
    driver: Any = SyncBigQueryDriver(cfg) if mode == "sync" else AsyncBigQueryDriver(cfg)
    try:
        if mode == "sync":
            with driver.pipeline(transaction=True) as pipe:
                assert bool(driver.in_transaction) is True
                pipe.execute("INSERT INTO metrics (id, name, score) VALUES (3, 'gamma', 7.0)")
                pipe.select("SELECT id, name, score FROM metrics")
            assert bool(driver.in_transaction) is False

            with pytest.raises(RuntimeError, match="abort"), driver.pipeline(transaction=True) as pipe:
                assert bool(driver.in_transaction) is True
                pipe.execute("INSERT INTO metrics (id, name, score) VALUES (4, 'delta', 1.0)")
                raise RuntimeError("abort")
            assert bool(driver.in_transaction) is False

            with driver.transaction():
                assert bool(driver.in_transaction) is True
                with driver.pipeline(transaction=True) as nested_pipe:
                    nested_pipe.execute("UPDATE metrics SET score = 2.0 WHERE id = 1")
                assert bool(driver.in_transaction) is True
            assert bool(driver.in_transaction) is False
        else:
            async with driver.pipeline(transaction=True) as pipe:
                assert bool(driver.in_transaction) is True
                pipe.execute("INSERT INTO metrics (id, name, score) VALUES (3, 'gamma', 7.0)")
                pipe.select("SELECT id, name, score FROM metrics")
            assert bool(driver.in_transaction) is False

            with pytest.raises(RuntimeError, match="abort"):
                async with driver.pipeline(transaction=True) as pipe:
                    assert bool(driver.in_transaction) is True
                    pipe.execute("INSERT INTO metrics (id, name, score) VALUES (4, 'delta', 1.0)")
                    raise RuntimeError("abort")
            assert bool(driver.in_transaction) is False

            async with driver.transaction():
                assert bool(driver.in_transaction) is True
                async with driver.pipeline(transaction=True) as nested_pipe:
                    nested_pipe.execute("UPDATE metrics SET score = 2.0 WHERE id = 1")
                assert bool(driver.in_transaction) is True
            assert bool(driver.in_transaction) is False

        queries = [req["body"].get("query", "") for req in bq_rest_server.requests]
        assert queries == [
            "BEGIN TRANSACTION",
            "INSERT INTO metrics (id, name, score) VALUES (3, 'gamma', 7.0)",
            "SELECT id, name, score FROM metrics",
            "COMMIT TRANSACTION",
            "BEGIN TRANSACTION",
            "ROLLBACK TRANSACTION",
            "BEGIN TRANSACTION",
            "UPDATE metrics SET score = 2.0 WHERE id = 1",
            "COMMIT TRANSACTION",
        ]
    finally:
        await settle(mode, driver.close())

    tool_client = BigQueryToolClient()
    fail_driver: Any = (
        SyncBigQueryDriver(BigQueryConfig(project_id="test-proj"), client=cast("Any", tool_client))
        if mode == "sync"
        else AsyncBigQueryDriver(
            BigQueryConfig(project_id="test-proj"), client=cast("Any", AsyncBigQueryToolClient(tool_client))
        )
    )
    try:
        if mode == "sync":
            with (
                pytest.raises(RuntimeError, match="BigQuery query failed"),
                fail_driver.pipeline(transaction=True) as exit_fail_pipe,
            ):
                exit_fail_pipe.execute("DELETE FROM events WHERE id = 1")
                exit_fail_pipe.select("SELECT FAIL_QUERY")
                exit_fail_pipe.execute("INSERT INTO skipped VALUES (2)")
            assert fail_driver.in_transaction is False

            with fail_driver.pipeline(transaction=True) as caught_fail_pipe:
                caught_fail_pipe.execute("DELETE FROM events WHERE id = 2")
                caught_fail_pipe.select("SELECT FAIL_QUERY")
                with pytest.raises(RuntimeError, match="BigQuery query failed"):
                    caught_fail_pipe.results()
                caught_fail_pipe.execute("INSERT INTO never_runs VALUES (3)")
            assert fail_driver.in_transaction is False
        else:
            with pytest.raises(RuntimeError, match="BigQuery query failed"):
                async with fail_driver.pipeline(transaction=True) as exit_fail_pipe:
                    exit_fail_pipe.execute("DELETE FROM events WHERE id = 1")
                    exit_fail_pipe.select("SELECT FAIL_QUERY")
                    exit_fail_pipe.execute("INSERT INTO skipped VALUES (2)")
            assert fail_driver.in_transaction is False

            async with fail_driver.pipeline(transaction=True) as caught_fail_pipe:
                caught_fail_pipe.execute("DELETE FROM events WHERE id = 2")
                caught_fail_pipe.select("SELECT FAIL_QUERY")
                with pytest.raises(RuntimeError, match="BigQuery query failed"):
                    await caught_fail_pipe.results()
                caught_fail_pipe.execute("INSERT INTO never_runs VALUES (3)")
            assert fail_driver.in_transaction is False

        assert [sql for _, sql, _ in tool_client.requests] == [
            "BEGIN TRANSACTION",
            "DELETE FROM events WHERE id = 1",
            "SELECT FAIL_QUERY",
            "ROLLBACK TRANSACTION",
            "BEGIN TRANSACTION",
            "DELETE FROM events WHERE id = 2",
            "SELECT FAIL_QUERY",
            "ROLLBACK TRANSACTION",
        ]
    finally:
        await settle(mode, fail_driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_pipeline_sqlspec_execute_stack_compatibility(
    bq_rest_server: MockBigQueryRestServer,
    mode: Literal["sync", "async"],
) -> None:
    """SQLSpec execute_stack dispatches multi-statement stacks through driver.pipeline() without extra transactions."""
    cfg = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        rest_endpoint=f"http://{bq_rest_server.host_port}",
    )
    core: Any = SyncBigQueryDriver(cfg) if mode == "sync" else AsyncBigQueryDriver(cfg)
    sqlspec_driver: Any = SQLSpecBigQuerySyncDriver(core) if mode == "sync" else SQLSpecBigQueryAsyncDriver(core)
    try:
        stack = (
            StatementStack()
            .push_execute("INSERT INTO metrics (id, name, score) VALUES (3, 'gamma', 7.0)")
            .push_execute("SELECT id, name, score FROM metrics WHERE id >= @min_id", min_id=1)
        )
        results = await settle(mode, sqlspec_driver.execute_stack(stack))
        assert len(results) == 2
        assert results[0].rows_affected == 1
        assert results[1].rows_affected == 2
        assert results[1].get_result().get_data() == [
            {"id": 1, "name": "alpha", "score": 9.5},
            {"id": 2, "name": "beta", "score": 4.25},
        ]
        queries = [req["body"].get("query", "") for req in bq_rest_server.requests]
        assert len(queries) == 2
        assert not any("BEGIN TRANSACTION" in q or "COMMIT TRANSACTION" in q for q in queries)
    finally:
        await settle(mode, core.close())


async def test_async_bigquery_driver_arrow_object_store_and_object_tables(
    bq_rest_server: MockBigQueryRestServer,
    tmp_path: Path,
) -> None:
    """Verify AsyncBigQueryDriver, ArrowCursor, multicloud ObjectStore stage/load, and ObjectRef presigning."""
    cfg = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        rest_endpoint=f"http://{bq_rest_server.host_port}",
    )
    store = SyncObjectStore(
        f"file://{tmp_path}",
        signing=SigningConfig(
            provider="hmac",
            hmac_secret="test-bq-signing-secret",
            endpoint="https://storage.example.com",
        ),
    )
    backend = SQLSpecObjectStoreBackend(f"file://{tmp_path}/warehouse", store=store)

    async with AsyncBigQueryDriver(cfg) as driver:
        cursor = await driver.select_to_arrow("SELECT id, name, score FROM metrics")
        assert isinstance(cursor, ArrowCursor)
        assert cursor.row_count == 2
        assert cursor.to_pylist() == [
            {"id": 1, "name": "alpha", "score": 9.5},
            {"id": 2, "name": "beta", "score": 4.25},
        ]

        exported_count = await driver.export_to_object_store(
            "SELECT id, name, score FROM metrics",
            f"file://{tmp_path}/warehouse/exports/metrics.parquet",
            store=backend,
            format="parquet",
        )
        assert exported_count == 2

        loaded_count = await driver.load_from_object_store(
            "analytics.metrics",
            f"file://{tmp_path}/warehouse/exports/metrics.parquet",
            store=backend,
            format="parquet",
        )
        assert loaded_count == 2

        gcs_export_rows = await driver.export_to_object_store(
            "analytics.metrics",
            "gs://my-export-bucket/metrics/*.parquet",
            format="parquet",
            compression="ZSTD",
        )
        assert gcs_export_rows == 1

        obj_cfg = ObjectTableConfig(
            table_name="analytics.object_table_docs",
            connection_id="us.gcs-conn",
            uris=("gs://my-bucket/docs/*",),
            max_staleness="INTERVAL 1 HOUR",
            metadata_cache_mode="AUTOMATIC",
        )
        ddl = obj_cfg.create_object_table_sql()
        assert "CREATE EXTERNAL TABLE IF NOT EXISTS `analytics`.`object_table_docs`" in ddl
        assert "WITH CONNECTION `us.gcs-conn`" in ddl
        assert "WITH MAX STALENESS INTERVAL 1 HOUR" in ddl
        assert "object_metadata = 'SIMPLE'" in ddl

        hyphen_ddl = ObjectTableConfig(
            table_name="analytics.object-table-docs",
            connection_id="us.gcs-conn",
            uris=("gs://my-bucket/docs/*",),
        ).create_object_table_sql()
        assert "CREATE EXTERNAL TABLE IF NOT EXISTS `analytics`.`object-table-docs`" in hyphen_ddl

        with pytest.raises(ValueError, match="table_name"):
            ObjectTableConfig(
                table_name="bad-dataset.object_table_docs",
                connection_id="us.gcs-conn",
                uris=("gs://my-bucket/docs/*",),
            ).create_object_table_sql()

        with pytest.raises(ValueError, match="connection_id"):
            ObjectTableConfig(
                table_name="analytics.object_table_docs",
                connection_id="us.gcs-conn`; DROP TABLE x",
                uris=("gs://my-bucket/docs/*",),
            ).create_object_table_sql()

        await driver.create_object_table(obj_cfg)
        refs: list[ObjectRef] = await driver.list_object_table_refs(
            obj_cfg,
            store=store,
            expires_in_secs=1800,
        )
        assert len(refs) == 1
        assert refs[0].uri == "gs://my-bucket/docs/report.pdf"
        assert refs[0].content_type == "application/pdf"
        assert refs[0].size == 2048
        assert refs[0].signed_url is not None
        assert "X-Vtb-Signature=" in refs[0].signed_url


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_bigquery_object_table_hydration_and_presigning(
    tmp_path: Path,
    asynchronous: bool,
) -> None:
    """Verify ObjectTableConfig and module functions hydrate and presign ObjectRef entries."""
    signing = SigningConfig(
        provider="hmac",
        hmac_secret="test-secret-key-32-bytes-minimum!",
        endpoint="https://storage.example.com",
    )
    store = SyncObjectStore(f"file://{tmp_path}", signing=signing)
    raw_rows = [
        {
            "uri": "gs://test-bucket/docs/report.pdf",
            "generation": 101,
            "content_type": "application/pdf",
            "size": 2048,
            "md5_hash": "abc123md5",
            "updated": "2026-11-14T00:00:00Z",
        },
        {
            "uri": "gs://test-bucket/images/logo.png",
            "generation": 102,
            "content_type": "image/png",
            "size": 4096,
            "md5_hash": "def456md5",
            "updated": "2026-11-14T01:00:00Z",
        },
    ]
    cfg = ObjectTableConfig(
        table_name="analytics.docs_obj",
        connection_id="us.gcs-conn",
        uris=("gs://test-bucket/docs/*",),
    )
    try:
        if asynchronous:
            async_store = store.to_async()
            try:
                refs = await cfg.hydrate_object_refs_async(raw_rows, async_store)
                assert len(refs) == 2
                assert refs[0].signed_url is not None
                assert refs[0].signed_url.startswith("https://storage.example.com/")
                assert "docs/report.pdf" in refs[0].signed_url
                assert "X-Vtb-Signature=" in refs[0].signed_url
                assert refs[0].uri == "gs://test-bucket/docs/report.pdf"
                assert refs[0].size == 2048
                unsigned_refs = [msgspec.structs.replace(r, signed_url=None) for r in refs]
                fn_refs = await hydrate_object_refs_async(unsigned_refs, async_store)
                assert len(fn_refs) == 2
                assert fn_refs[1].signed_url is not None
                assert fn_refs[1].signed_url.startswith("https://storage.example.com/")
                assert "images/logo.png" in fn_refs[1].signed_url
                assert "X-Vtb-Signature=" in fn_refs[1].signed_url
                assert fn_refs[1].size == 4096
            finally:
                async_store.close()
        else:
            refs = cfg.hydrate_object_refs_sync(raw_rows, store)
            assert len(refs) == 2
            assert refs[0].signed_url is not None
            assert refs[0].signed_url.startswith("https://storage.example.com/")
            assert "docs/report.pdf" in refs[0].signed_url
            assert "X-Vtb-Signature=" in refs[0].signed_url
            assert refs[0].uri == "gs://test-bucket/docs/report.pdf"
            assert refs[0].size == 2048
            unsigned_refs = [msgspec.structs.replace(r, signed_url=None) for r in refs]
            fn_refs = hydrate_object_refs_sync(unsigned_refs, store)
            assert len(fn_refs) == 2
            assert fn_refs[1].signed_url is not None
            assert fn_refs[1].signed_url.startswith("https://storage.example.com/")
            assert "images/logo.png" in fn_refs[1].signed_url
            assert "X-Vtb-Signature=" in fn_refs[1].signed_url
            assert fn_refs[1].size == 4096
    finally:
        store.close()


def test_bigquery_object_table_limit_zero_and_empty_bucket_scheme(tmp_path: Path) -> None:
    """Verify list_from_store_sync respects limit=0 and empty-bucket URIs retain URL scheme."""
    store = SyncObjectStore(f"file://{tmp_path}")
    try:
        (tmp_path / "docs").mkdir()
        (tmp_path / "docs" / "sample.parquet").write_bytes(b"PAR1")
        cfg = ObjectTableConfig(
            table_name="analytics.local_docs",
            connection_id="us.file-conn",
            uris=(f"file://{tmp_path}/docs/*",),
        )
        assert cfg.list_from_store_sync(store, limit=0) == []
        row = ObjectTableConfig._normalize_store_item_to_row(
            {"path": "docs/sample.parquet", "size": 4},
            scheme="file",
            bucket="",
        )
        assert row["uri"] == "file://docs/sample.parquet"
        assert row["size"] == 4
    finally:
        store.close()


def test_bigquery_prepare_sql_skips_identity_cache_and_caches_create_session_signature(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify `_prepare_sql_and_params` skips identity cache round-trips and caches `create_session` probing."""

    class _CachedCursorClient:
        def cursor(self, *, create_session: bool = False, **kwargs: Any) -> Any:
            return {"create_session": create_session, **kwargs}

    cfg = BigQueryConfig(project_id="proj-cache", dataset_id="ds")
    drv = SyncBigQueryDriver(
        cfg,
        client=cast("Any", _CachedCursorClient()),
    )

    sql = "SELECT @val AS v"
    rewritten, params_json = drv._prepare_sql_and_params(sql, {"val": 7})
    assert rewritten is sql
    assert params_json is not None and "7" in params_json

    sig_calls = 0
    real_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal sig_calls
        sig_calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)
    first_cur = drv.cursor(create_session=True)
    second_cur = drv.cursor(create_session=True)
    third_cur = drv.cursor(create_session=True)
    assert cast("Any", first_cur)["create_session"] is True
    assert cast("Any", second_cur)["create_session"] is True
    assert cast("Any", third_cur)["create_session"] is True
    assert sig_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_submit_query_job_and_wait_and_cancel_job(
    mode: Literal["sync", "async"],
) -> None:
    """Verify submit_query_job_and_wait and cancel_job inherit config defaults and propagate errors."""
    recorded_submit: list[tuple[Any, ...]] = []
    recorded_cancel: list[tuple[str, str | None, str | None]] = []

    class _RecordingJobClient(BigQueryToolClient):
        def submit_query_job_and_wait(
            self,
            sql: str,
            params_json: str | None = None,
            session_id: str | None = None,
            create_session: bool = False,
            destination_table: str | None = None,
            write_disposition: str | None = None,
            maximum_bytes_billed: int | None = None,
            job_timeout_ms: int | None = None,
            priority: str | None = None,
            labels: dict[str, str] | None = None,
        ) -> dict[str, Any]:
            recorded_submit.append(
                (
                    sql,
                    params_json,
                    session_id,
                    create_session,
                    destination_table,
                    write_disposition,
                    maximum_bytes_billed,
                    job_timeout_ms,
                    priority,
                    labels,
                )
            )
            if "FAIL_JOB" in sql:
                err = BigQueryError("query job failed")
                err.code = 3
                raise err
            return {
                "project_id": "proj-jobs",
                "dataset_id": "_anon",
                "table_id": "anon_99",
                "job_id": "job-99",
                "location": "EU",
                "table_resource": "projects/proj-jobs/datasets/_anon/tables/anon_99",
            }

        def cancel_job(
            self,
            job_id: str,
            *,
            project_id: str | None = None,
            location: str | None = None,
        ) -> dict[str, Any]:
            recorded_cancel.append((job_id, project_id, location))
            if job_id == "missing-job":
                err = BigQueryError("job not found")
                err.code = 5
                raise err
            return {
                "project_id": project_id or "proj-jobs",
                "job_id": job_id,
                "location": location,
                "state": "DONE",
            }

    cfg = BigQueryConfig(
        project_id="proj-jobs",
        dataset_id="analytics",
        location="EU",
        maximum_bytes_billed=10_000_000,
        job_timeout_ms=30_000,
        priority="BATCH",
        labels={"Env Name": "Prod"},
    )
    sync_client = _RecordingJobClient()
    driver = (
        SyncBigQueryDriver(cfg, client=sync_client)
        if mode == "sync"
        else AsyncBigQueryDriver(cfg, client=AsyncBigQueryToolClient(sync_client))
    )
    try:
        dest = await settle(
            mode,
            driver.submit_query_job_and_wait(
                "SELECT * FROM events WHERE id > @min_id",
                {"min_id": 5},
                job_labels={"Team": "Data"},
                destination_table="analytics.out_tbl",
                write_disposition="WRITE_TRUNCATE",
            ),
        )
        assert dest["table_resource"] == "projects/proj-jobs/datasets/_anon/tables/anon_99"
        assert dest["job_id"] == "job-99"
        assert len(recorded_submit) == 1
        call = recorded_submit[0]
        assert call[0] == "SELECT * FROM events WHERE id > @min_id"
        assert call[1] is not None and "min_id" in call[1]
        assert call[4] == "analytics.out_tbl"
        assert call[5] == "WRITE_TRUNCATE"
        assert call[6] == 10_000_000
        assert call[7] == 30_000
        assert call[8] == "BATCH"
        assert call[9] == {"env_name": "prod", "team": "data"}

        with pytest.raises(BigQueryError, match="query job failed"):
            await settle(mode, driver.submit_query_job_and_wait("SELECT FAIL_JOB"))

        cancel_default = await settle(mode, driver.cancel_job("job-99"))
        assert cancel_default == {
            "project_id": "proj-jobs",
            "job_id": "job-99",
            "location": "EU",
            "state": "DONE",
        }
        cancel_override = await settle(
            mode,
            driver.cancel_job("job-100", project_id="other-proj", location="US"),
        )
        assert cancel_override["project_id"] == "other-proj"
        assert cancel_override["location"] == "US"
        assert recorded_cancel == [
            ("job-99", "proj-jobs", "EU"),
            ("job-100", "other-proj", "US"),
        ]

        with pytest.raises(BigQueryError, match="job not found"):
            await settle(mode, driver.cancel_job("missing-job"))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_native_submit_query_job_and_wait_and_cancel_job_over_rest(
    bq_rest_server: MockBigQueryRestServer,
    mode: Literal["sync", "async"],
) -> None:
    """Verify Sync/AsyncBigQueryDriver native clients execute submit_query_job_and_wait and cancel_job over REST."""
    bq_rest_server.job_poll_states = ["RUNNING", "DONE"]
    bq_rest_server.job_destination_table = {
        "projectId": "test-proj",
        "datasetId": "_anon_ds",
        "tableId": "anon_result_42",
    }
    cfg = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        location="US",
        rest_endpoint=f"http://{bq_rest_server.host_port}",
        storage_endpoint="http://127.0.0.1:9",
        labels={"Env": "Test"},
    )
    driver: Any = SyncBigQueryDriver(cfg) if mode == "sync" else AsyncBigQueryDriver(cfg)
    trace = TraceContext.generate(sampled=True)
    token = TraceContext.set_current(trace)
    try:
        dest = await settle(
            mode,
            driver.submit_query_job_and_wait(
                "SELECT id, name FROM metrics WHERE id >= @min_id",
                {"min_id": 1},
                job_labels={"Team": "Data"},
            ),
        )
        assert dest["project_id"] == "test-proj"
        assert dest["dataset_id"] == "_anon_ds"
        assert dest["table_id"] == "anon_result_42"
        assert dest["table_resource"] == "projects/test-proj/datasets/_anon_ds/tables/anon_result_42"
        assert isinstance(dest["job_id"], str) and dest["job_id"]
        assert dest["location"] == "US"

        assert len(bq_rest_server.requests) == 3
        post_req = bq_rest_server.requests[0]
        assert post_req["method"] == "POST"
        assert post_req["path"] == "/bigquery/v2/projects/test-proj/jobs"
        submitted_sql = post_req["body"]["configuration"]["query"]["query"]
        assert "db_driver='vertebra-bigquery'" in submitted_sql
        assert f"traceparent='{trace.format()}'" in submitted_sql
        assert post_req["body"]["configuration"]["labels"] == {"env": "test", "team": "data"}
        assert bq_rest_server.requests[1]["method"] == "GET"
        assert bq_rest_server.requests[1]["path"].startswith("/bigquery/v2/projects/test-proj/jobs/")
        assert bq_rest_server.requests[2]["method"] == "GET"
        assert bq_rest_server.requests[2]["path"].startswith("/bigquery/v2/projects/test-proj/jobs/")
        assert not any("/queries/" in req["path"] for req in bq_rest_server.requests)

        with pytest.raises(BigQueryError) as submit_err:
            await settle(mode, driver.submit_query_job_and_wait("SELECT FAIL_HTTP_JOB"))
        assert submit_err.value.code == 3
        assert submit_err.value.http_status == 400

        cancelled = await settle(mode, driver.cancel_job("job-cancel-7"))
        assert cancelled == {
            "project_id": "test-proj",
            "job_id": "job-cancel-7",
            "location": "US",
            "state": "DONE",
        }
        assert bq_rest_server.cancel_requests[-1]["route"] == "/bigquery/v2/projects/test-proj/jobs/job-cancel-7/cancel"
        assert bq_rest_server.cancel_requests[-1]["query"] == {"location": ["US"]}

        cancelled_other = await settle(
            mode,
            driver.cancel_job("job/special", project_id="other-proj", location="EU"),
        )
        assert cancelled_other == {
            "project_id": "other-proj",
            "job_id": "job/special",
            "location": "EU",
            "state": "DONE",
        }
        assert (
            bq_rest_server.cancel_requests[-1]["route"] == "/bigquery/v2/projects/other-proj/jobs/job%2Fspecial/cancel"
        )
        assert bq_rest_server.cancel_requests[-1]["query"] == {"location": ["EU"]}

        with pytest.raises(BigQueryError) as cancel_err:
            await settle(mode, driver.cancel_job("missing-job"))
        assert cancel_err.value.code == 5
        assert cancel_err.value.http_status == 404
    finally:
        TraceContext.reset_current(token)
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_select_to_arrow_snapshot_time_forwarding_and_rest_fallback(
    mode: Literal["sync", "async"],
) -> None:
    """Verify snapshot_time_unix_micros forwards to Storage Read, rewrites table REST fallback, and rejects raw SQL."""
    storage_calls: list[tuple[Any, ...]] = []
    rest_queries: list[str] = []

    class _SnapshotClient(BigQueryToolClient):
        def __init__(self, *, fallback_storage: bool = False) -> None:
            super().__init__()
            self._fallback_storage = fallback_storage

        def read_table_arrow(
            self,
            project_id: str,
            dataset_id: str,
            table_id: str,
            selected_fields: Sequence[str] | None = None,
            row_restriction: str | None = None,
            max_streams: int = 4,
            compression: str = "LZ4_FRAME",
            snapshot_time_unix_micros: int | None = None,
        ) -> Any:
            storage_calls.append(
                (
                    project_id,
                    dataset_id,
                    table_id,
                    selected_fields,
                    row_restriction,
                    max_streams,
                    compression,
                    snapshot_time_unix_micros,
                )
            )
            if self._fallback_storage:
                err = BigQueryError("Storage API unavailable")
                err.code = 14
                raise err
            return bytes(ArrowCursor.from_rows([[1, "snap"]], columns=["id", "name"]).buffer_view())

        def query(self, sql: str, *args: Any, **kwargs: Any) -> dict[str, Any]:
            rest_queries.append(sql)
            return {"columns": ["id", "name"], "rows": [[1, "rest-snap"]], "total_rows": 1}

    snapshot_us = 1_700_000_000_123_456
    cfg = BigQueryConfig(project_id="snap-proj", dataset_id="analytics")

    direct_client = _SnapshotClient(fallback_storage=False)
    driver = (
        SyncBigQueryDriver(cfg, client=direct_client)
        if mode == "sync"
        else AsyncBigQueryDriver(cfg, client=AsyncBigQueryToolClient(direct_client))
    )
    try:
        cursor = await settle(
            mode,
            driver.select_to_arrow(
                "analytics.events",
                selected_fields=["id", "name"],
                row_restriction="id > 0",
                snapshot_time_unix_micros=snapshot_us,
            ),
        )
        assert cursor.to_pylist() == [{"id": 1, "name": "snap"}]
        assert len(storage_calls) == 1
        assert storage_calls[0][0:3] == ("snap-proj", "analytics", "events")
        assert storage_calls[0][7] == snapshot_us

        with pytest.raises(ValueError, match="snapshot_time_unix_micros"):
            await settle(
                mode,
                driver.select_to_arrow(
                    "SELECT id, name FROM analytics.events",
                    snapshot_time_unix_micros=snapshot_us,
                ),
            )

        with pytest.raises(ValueError, match="snapshot_time_unix_micros"):
            await settle(
                mode,
                driver.select_to_arrow(
                    "analytics.events",
                    snapshot_time_unix_micros=cast("Any", True),
                ),
            )
    finally:
        await settle(mode, driver.close())

    fallback_client = _SnapshotClient(fallback_storage=True)
    fallback_driver = (
        SyncBigQueryDriver(cfg, client=fallback_client)
        if mode == "sync"
        else AsyncBigQueryDriver(cfg, client=AsyncBigQueryToolClient(fallback_client))
    )
    try:
        rest_cursor = await settle(
            mode,
            fallback_driver.select_to_arrow(
                "analytics.events",
                selected_fields=["id", "name"],
                row_restriction="id > 0",
                snapshot_time_unix_micros=snapshot_us,
            ),
        )
        assert rest_cursor.to_pylist() == [{"id": 1, "name": "rest-snap"}]
        assert len(rest_queries) == 1
        assert (
            rest_queries[0]
            == f"SELECT id, name FROM `analytics`.`events` FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS({snapshot_us}) WHERE id > 0"
        )
    finally:
        await settle(mode, fallback_driver.close())
