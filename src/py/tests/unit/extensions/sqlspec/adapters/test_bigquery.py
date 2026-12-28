"""Unit tests for Vertebra SQLSpec BigQuery adapter, driver, cursor, and cache-hit execution."""

import inspect
import json
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace
from typing import Any, Literal, NoReturn, cast

import pyarrow as pa
import pytest
from sqlspec import StatementStack
from sqlspec.core import SQL, ParameterStyle, StatementConfig, TypedParameter
from sqlspec.exceptions import (
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DialectNotSupportedError,
    IntegrityError,
    OperationalError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLParsingError,
    SQLSpecError,
    StackExecutionError,
)
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError
from sqlspec.exceptions import NotFoundError as SQLSpecNotFoundError

from tests._support import enter_context, settle
from tests._support.sql import (
    CountingAsyncCursor,
    CountingSyncCursor,
    InMemoryBigQueryEngine,
    RecordingAsyncCursor,
    RecordingSyncCursor,
    SimulatedAsyncCoreDriver,
    SimulatedSyncCoreDriver,
)
from tests._support.sql_adapters.bigquery import MockBigQueryRestServer
from vertebra._vertebra import ArrowCursor as RustArrowCursor
from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    DatabaseError,
    GoogleCloudAuthError,
    GoogleCloudError,
    NotSupportedError,
)
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver as CoreAsyncBigQueryDriver,
)
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryDryRunResult, ObjectRef, ObjectTableConfig
from vertebra.db.adapters.bigquery import SyncBigQueryDriver as CoreSyncBigQueryDriver
from vertebra.db.adapters.bigquery._native import SyncBigQueryCursor
from vertebra.db.arrow import ArrowCursor
from vertebra.db.dbapi import connect
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryAsyncConfig,
    BigQueryAsyncDataDictionary,
    BigQueryAsyncDriver,
    BigQueryConnection,
    BigQueryConnectionQueryJob,
    BigQueryEventQueueStore,
    BigQueryLitestarStore,
    BigQueryMetadataScope,
    BigQuerySyncConfig,
    BigQuerySyncDataDictionary,
    BigQuerySyncDriver,
    default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.bigquery import core as bq_core
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    bigquery_partition_clauses,
    compile_bigquery_statement,
    encode_typed_bigquery_parameters,
    is_compound_googlesql_script,
)
from vertebra.extensions.sqlspec.adapters.bigquery.driver import _open_cursor
from vertebra.extensions.sqlspec.driver import (
    BaseAsyncDriver,
    BaseSyncDriver,
    native_statement_config,
)
from vertebra.extensions.sqlspec.driver import _helpers as helpers_mod
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.typing import ImproperConfigurationError


def test_bigquery_sync_config_driver_data_dictionary_and_connection_shim() -> None:
    """Verify BigQuerySyncConfig, BigQuerySyncDriver, BigQueryDataDictionary, and BigQueryConnection."""
    engine = InMemoryBigQueryEngine()
    core_sync = SimulatedSyncCoreDriver(engine)
    storage = ObjectStoreBackend("memory://bq-stage")

    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        storage_backend=storage,
        connection_instance=core_sync,
    )
    driver = cfg.create_driver()
    assert isinstance(driver, BigQuerySyncDriver)
    assert driver.dialect == "bigquery"

    tables = driver.data_dictionary.get_tables(driver)
    assert len(tables) == 1
    assert tables[0]["table_name"] == "metrics"

    columns = driver.data_dictionary.get_columns(driver, "metrics")
    assert columns[0]["column_name"] == "id"

    partitions = driver.data_dictionary.get_partitions(driver, "metrics")
    assert cast("dict[str, Any]", partitions[0])["partition_id"] == "20261102"

    arrow_cur = driver.select_to_arrow("SELECT id, name, score FROM metrics")
    assert arrow_cur.rows_affected == 2
    appended = driver.load_from_arrow("metrics", arrow_cur)
    assert appended.telemetry["rows_processed"] == 2

    with pytest.raises(SQLSpecNotFoundError):
        driver.select_one(
            "SELECT store_key FROM vertebra_kv_store WHERE store_key = @store_key", {"store_key": "missing"}
        )
    assert (
        driver.select_one_or_none(
            "SELECT store_key FROM vertebra_kv_store WHERE store_key = @store_key",
            {"store_key": "missing"},
        )
        is None
    )

    arrow_export = driver.select_to_arrow("SELECT id, name, score FROM metrics")
    storage.write_arrow_sync("exports/metrics.parquet", arrow_export.data, file_format="parquet")
    exported_table = storage.read_arrow_sync("exports/metrics.parquet", file_format="parquet")
    assert exported_table.num_rows == 4
    loaded = driver.load_from_arrow("metrics", exported_table)
    assert loaded.telemetry["rows_processed"] == 4

    dry = driver.dry_run("SELECT * FROM metrics")
    assert dry.cache_hit is True
    assert dry.estimated_cost_usd == 0.0

    stack_out = driver.execute_stack(
        StatementStack()
        .push_execute("CREATE TABLE IF NOT EXISTS t1 (id INT64)")
        .push_execute("SELECT id, name FROM metrics")
    )
    assert len(stack_out) == 2

    conn = cfg.create_connection()
    assert isinstance(conn, BigQueryConnection)
    assert conn.project == "test-proj"
    assert conn.dataset_id == "app_ds"
    job = conn.query("SELECT id, name FROM metrics")
    assert len(job.result()) == 8
    assert job.job_id == "job-sim-1"


@pytest.mark.parametrize("config_created", [False, True])
async def test_bigquery_statement_stack_preserves_rows_over_native_rest_port(
    mode: Literal["sync", "async"],
    config_created: bool,
) -> None:
    """Real BigQuery sync and async driver requests retain each SQLSpec read result and session transaction."""
    core_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": CoreSyncBigQueryDriver,
        "async": CoreAsyncBigQueryDriver,
    }
    config_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": BigQuerySyncConfig,
        "async": BigQueryAsyncConfig,
    }
    driver_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": BigQuerySyncDriver,
        "async": BigQueryAsyncDriver,
    }
    server = MockBigQueryRestServer()
    core = core_cls[mode](BigQueryConfig(project_id="test-proj", rest_endpoint=f"http://{server.host_port}"))
    driver = (
        config_cls[mode](project_id="test-proj", connection_instance=core).create_driver()
        if config_created
        else driver_cls[mode](core)
    )
    try:
        result = await settle(
            mode,
            driver.execute_stack(
                StatementStack()
                .push_execute("SELECT id FROM metrics WHERE id >= @min_id", min_id=1)
                .push_execute("SELECT name FROM metrics")
            ),
        )
        assert len(result) == 2
        assert [item.rows_affected for item in result] == [2, 2]
        assert result[0].get_result().get_data()[0]["id"] == 1
        assert result[1].get_result().get_data()[1]["name"] == "beta"
        single = await settle(
            mode,
            driver.execute_stack(StatementStack().push_execute("SELECT id FROM metrics WHERE id >= @min_id", min_id=2)),
        )
        assert single[0].get_result().get_data()[1]["id"] == 2
        arrow = (
            await settle(
                mode,
                driver.execute_stack(
                    StatementStack().push_execute_arrow("SELECT id FROM metrics WHERE id >= @min_id", min_id=1)
                ),
            )
        )[0]
        assert arrow.is_arrow_result()
        assert arrow.rows_affected == 2
        assert [row["id"] for row in arrow.get_result().data.to_pylist()] == [1, 2]
        assert arrow.get_result().statement.named_parameters == {"min_id": 1}
        queries = [request["body"].get("query", "") for request in server.requests]
        assert any("BEGIN TRANSACTION" in query for query in queries)
        assert any("COMMIT TRANSACTION" in query for query in queries)
        assert sum("FROM metrics" in query for query in queries) == 4
        bound_request = next(
            request["body"] for request in server.requests if "min_id" in request["body"].get("query", "")
        )
        assert "@min_id" in bound_request["query"]
        assert bound_request["queryParameters"][0]["name"] == "min_id"
        assert bound_request["queryParameters"][0]["parameterValue"]["value"] == "1"
    finally:
        await settle(mode, core.close())
        server.close()


class _ArrowOptionsBigQueryClient:
    """External Storage Read client port recording native Arrow request options."""

    def __init__(self) -> None:
        self.requests: list[tuple[Any, ...]] = []

    def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        _ = (args, kwargs)
        return {"session_id": "arrow-options-session"}

    def dry_run(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        _ = (args, kwargs)
        return {}

    def read_table_arrow(
        self,
        project_id: str,
        dataset_id: str,
        table_id: str,
        selected_fields: Sequence[str] | None = None,
        row_restriction: str | None = None,
        max_streams: int = 4,
        compression: str = "LZ4_FRAME",
    ) -> RustArrowCursor:
        self.requests.append(
            (project_id, dataset_id, table_id, selected_fields, row_restriction, max_streams, compression)
        )
        raise RuntimeError("external Arrow read reached")

    def append_arrow(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        _ = (args, kwargs)
        raise NotImplementedError

    def cursor(self, **kwargs: Any) -> NoReturn:
        _ = kwargs
        raise AssertionError("Arrow options client double does not serve cursors")

    def close(self) -> None:
        return None


class _AsyncArrowOptionsBigQueryClient:
    """Async Storage Read client port sharing the exact native request observations."""

    def __init__(self, sync: _ArrowOptionsBigQueryClient) -> None:
        self.sync = sync

    async def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.sync.query(*args, **kwargs)

    async def dry_run(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.sync.dry_run(*args, **kwargs)

    async def read_table_arrow(self, *args: Any, **kwargs: Any) -> RustArrowCursor:
        return self.sync.read_table_arrow(*args, **kwargs)

    async def append_arrow(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.sync.append_arrow(*args, **kwargs)

    def cursor(self, **kwargs: Any) -> NoReturn:
        self.sync.cursor(**kwargs)

    def close(self) -> None:
        self.sync.close()


async def test_bigquery_arrow_stack_preserves_native_storage_options(mode: Literal["sync", "async"]) -> None:
    """BigQuery sync and async stack options reach the real native driver's external Storage Read port."""
    client = _ArrowOptionsBigQueryClient()
    core_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": CoreSyncBigQueryDriver,
        "async": CoreAsyncBigQueryDriver,
    }
    driver_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": BigQuerySyncDriver,
        "async": BigQueryAsyncDriver,
    }
    bound_client: Any = client if mode == "sync" else _AsyncArrowOptionsBigQueryClient(client)
    core = core_cls[mode](BigQueryConfig(project_id="test-proj", dataset_id="analytics"), client=bound_client)
    driver = driver_cls[mode](core)
    try:
        with pytest.raises((RuntimeError, StackExecutionError), match="external Arrow read reached"):
            await settle(
                mode,
                driver.execute_stack(
                    StatementStack().push_execute_arrow(
                        "metrics", selected_fields=["id"], row_restriction="id = 7", max_streams=1
                    )
                ),
            )
        assert client.requests == [
            ("test-proj", "analytics", "metrics", ["id"], "id = 7", 1, core.config.arrow_compression)
        ]
    finally:
        await settle(mode, core.close())


@pytest.mark.parametrize(
    "method_name",
    [
        "execute",
        "execute_many",
        "execute_stack",
        "select",
        "select_one",
        "select_one_or_none",
        "select_value",
        "dry_run",
    ],
)
async def test_bigquery_driver_rejects_per_call_tenant_id(mode: Literal["sync", "async"], method_name: str) -> None:
    """Sync and async BigQuery query methods raise NotSupportedError when tenant_id is supplied."""
    engine = InMemoryBigQueryEngine()
    driver_factories: dict[Literal["sync", "async"], Callable[[], Any]] = {
        "sync": lambda: BigQuerySyncDriver(SimulatedSyncCoreDriver(engine)),
        "async": lambda: BigQueryAsyncDriver(SimulatedAsyncCoreDriver(engine)),
    }
    driver = driver_factories[mode]()
    calls: dict[str, Callable[[], Any]] = {
        "execute": lambda: driver.execute("SELECT 1", tenant_id="tenant-a"),
        "execute_many": lambda: driver.execute_many("INSERT INTO metrics VALUES (1)", [(1,)], tenant_id="tenant-a"),
        "execute_stack": lambda: driver.execute_stack(StatementStack().push_execute("SELECT 1"), tenant_id="tenant-a"),
        "select": lambda: driver.select("SELECT 1", tenant_id="tenant-a"),
        "select_one": lambda: driver.select_one("SELECT 1", tenant_id="tenant-a"),
        "select_one_or_none": lambda: driver.select_one_or_none("SELECT 1", tenant_id="tenant-a"),
        "select_value": lambda: driver.select_value("SELECT 1", tenant_id="tenant-a"),
        "dry_run": lambda: driver.dry_run("SELECT 1", tenant_id="tenant-a"),
    }
    with pytest.raises(NotSupportedError, match="Tenant session enforcement is unsupported for BigQuery"):
        await settle(mode, calls[method_name]())
    assert engine.executed_sql == []


async def test_bigquery_execute_many_compiles_parameters_and_maps_arrow_dry_run_exceptions(
    mode: Literal["sync", "async"],
) -> None:
    """BigQuery drivers compile execute_many parameters and map native errors on select_to_arrow, load_from_arrow, and dry_run."""
    recorded_many: list[tuple[str, list[Any]]] = []

    class _ManyRecordingSyncDriver(SimulatedSyncCoreDriver):
        def execute_many(self, sql: str, parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]]) -> int:
            recorded_many.append((sql, [dict(p) if isinstance(p, Mapping) else list(p) for p in parameter_sets]))
            return len(parameter_sets)

    class _ManyRecordingAsyncDriver(SimulatedAsyncCoreDriver):
        async def execute_many(self, sql: str, parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]]) -> int:
            recorded_many.append((sql, [dict(p) if isinstance(p, Mapping) else list(p) for p in parameter_sets]))
            return len(parameter_sets)

    class _FailingSyncCore(SimulatedSyncCoreDriver):
        def select_to_arrow(self, sql: str, parameters: Any = None, **_kwargs: Any) -> ArrowCursor:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

        def load_from_arrow(self, table_name: str, data: Any, **_kwargs: Any) -> int:
            _ = (table_name, data)
            raise BigQueryError("Permission denied on dataset")

        def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

    class _FailingAsyncCore(SimulatedAsyncCoreDriver):
        async def select_to_arrow(self, sql: str, parameters: Any = None, **_kwargs: Any) -> ArrowCursor:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

        async def load_from_arrow(self, table_name: str, data: Any, **_kwargs: Any) -> int:
            _ = (table_name, data)
            raise BigQueryError("Permission denied on dataset")

        async def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

    engine = InMemoryBigQueryEngine()
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    many_core_cls: type[Any] = _ManyRecordingAsyncDriver if mode == "async" else _ManyRecordingSyncDriver
    fail_core_cls: type[Any] = _FailingAsyncCore if mode == "async" else _FailingSyncCore

    driver = driver_cls(many_core_cls(engine))
    if mode == "sync":
        await settle(
            mode,
            driver.execute_many(
                "INSERT INTO metrics (id, name, score) VALUES (?, ?, ?)",
                [(10, "ten", 1.5), (20, "twenty", 2.5)],
            ),
        )
        compiled_sql, compiled_sets = recorded_many[0]
        assert "@" in compiled_sql and "?" not in compiled_sql
        assert list(compiled_sets[0].values()) == [10, "ten", 1.5]
        assert list(compiled_sets[1].values()) == [20, "twenty", 2.5]
    else:
        await settle(
            mode,
            driver.execute_many(
                "INSERT INTO metrics (id, name, score) VALUES (:id, :name, :score)",
                [{"id": 30, "name": "thirty", "score": 3.5}, {"id": 40, "name": "forty", "score": 4.5}],
            ),
        )
        compiled_sql, compiled_sets = recorded_many[0]
        assert "@id" in compiled_sql and ":id" not in compiled_sql
        assert compiled_sets == [{"id": 30, "name": "thirty", "score": 3.5}, {"id": 40, "name": "forty", "score": 4.5}]

    sample_tbl = pa.table({"id": [1], "name": ["x"], "score": [1.0]})
    failing = driver_cls(fail_core_cls(engine))
    with pytest.raises(PermissionDeniedError):
        await settle(mode, failing.select_to_arrow("SELECT * FROM metrics"))
    with pytest.raises(PermissionDeniedError):
        await settle(mode, failing.load_from_arrow("metrics", sample_tbl))
    with pytest.raises(PermissionDeniedError):
        await settle(mode, failing.dry_run("SELECT * FROM metrics"))


class _RecordingBigQuerySyncCursor(RecordingSyncCursor):
    """PEP 249 cursor adapter recording calls onto `_RecordingBigQuerySyncNative`."""

    def __init__(self, driver: "_RecordingBigQuerySyncNative") -> None:
        super().__init__(driver, group_call_args=True, fallback_column=None, select_rowcount=None)
        self.query_metadata: dict[str, Any] | None = None

    def execute(self, sql: str, parameters: Any = None) -> "_RecordingBigQuerySyncCursor":
        super().execute(sql, parameters)
        self.query_metadata = dict(self._driver.last_query_metadata)
        return self

    def executemany(self, sql: str, parameter_sets: Any) -> "_RecordingBigQuerySyncCursor":
        super().executemany(sql, list(parameter_sets or []))
        self.query_metadata = dict(self._driver.last_query_metadata)
        return self


class _RecordingBigQueryAsyncCursor(RecordingAsyncCursor):
    """Async PEP 249 cursor adapter recording calls onto `_RecordingBigQueryAsyncNative`."""

    def __init__(self, driver: "_RecordingBigQueryAsyncNative") -> None:
        super().__init__(driver, group_call_args=True, fallback_column=None, select_rowcount=None)
        self.query_metadata: dict[str, Any] | None = None

    async def execute(self, sql: str, parameters: Any = None) -> "_RecordingBigQueryAsyncCursor":
        await super().execute(sql, parameters)
        self.query_metadata = dict(getattr(self._driver, "last_query_metadata", {}))
        return self

    async def executemany(self, sql: str, parameter_sets: Any) -> "_RecordingBigQueryAsyncCursor":
        await super().executemany(sql, list(parameter_sets or []))
        self.query_metadata = dict(getattr(self._driver, "last_query_metadata", {}))
        return self


class _RecordingBigQuerySyncNative:
    """Offline double simulating native `SyncBigQueryDriver` calls for SQLSpec adapter verification."""

    def __init__(self) -> None:
        self.project_id = "proj-test"
        self.dataset_id = "ds_test"
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.description_rows: list[Any] = []
        self.description_cols: list[str] = []
        self.select_rows: list[dict[str, Any]] = []
        self.last_query_metadata: dict[str, Any] = {
            "job_id": "job-123",
            "session_id": "sess-456",
            "total_bytes_processed": 1024,
            "total_bytes_billed": 1048576,
            "cache_hit": True,
            "num_dml_affected_rows": 2,
        }
        self.closed = False
        self._session_id: str | None = None
        self._in_transaction: bool = False
        self._client: Any = None

    def connect(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def cursor(self) -> _RecordingBigQuerySyncCursor:
        return _RecordingBigQuerySyncCursor(self)

    def _after_query(self, metadata: dict[str, Any]) -> None:
        self.last_query_metadata = dict(metadata)

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute", (sql, parameters), dict(kwargs)))
        return 1

    def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        batch = list(param_sets or [])
        self.calls.append(("execute_many", (sql, batch), dict(kwargs)))
        return len(batch)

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
        return ArrowCursor.from_rows([{"id": 1, "label": "ok"}], threshold_rows=1)

    def load_from_arrow(self, table: str, payload: bytes, **kwargs: Any) -> int:
        self.calls.append(("load_from_arrow", (table, len(payload)), dict(kwargs)))
        return 3

    def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
        self.calls.append(("dry_run", (sql, parameters), {}))
        return BigQueryDryRunResult(total_bytes_processed=2048, total_bytes_billed=2048, cache_hit=False)

    def create_object_table(self, config: ObjectTableConfig, *, if_not_exists: bool = True) -> None:
        self.calls.append(("create_object_table", config.table_name, {"if_not_exists": if_not_exists}))

    def list_object_table_refs(self, config: ObjectTableConfig, **kwargs: Any) -> list[ObjectRef]:
        self.calls.append(("list_object_table_refs", config.table_name, dict(kwargs)))
        return [
            ObjectRef(
                uri="gs://bkt/obj.json",
                version="7",
                content_type="application/json",
                size=64,
                updated="2026-11-16T00:00:00Z",
                signed_url="https://signed.invalid/obj.json",
            )
        ]

    def begin(self) -> None:
        self.calls.append(("begin", None, {}))

    def commit(self) -> None:
        self.calls.append(("commit", None, {}))

    def rollback(self) -> None:
        self.calls.append(("rollback", None, {}))


class _RecordingBigQueryAsyncNative:
    """Offline async double delegating to `_RecordingBigQuerySyncNative`."""

    def __init__(self) -> None:
        self._sync = _RecordingBigQuerySyncNative()
        self._sync.project_id, self._sync.dataset_id = "proj-async", "ds_async"

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "_sync":
            super().__setattr__(name, value)
        else:
            setattr(self._sync, name, value)

    async def close(self) -> None:
        self._sync.closed = True

    def cursor(self) -> _RecordingBigQueryAsyncCursor:
        return _RecordingBigQueryAsyncCursor(self)

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        return self._sync.execute(sql, parameters, **kwargs)

    async def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        return self._sync.execute_many(sql, param_sets, **kwargs)

    async def execute_script(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.execute_script(sql, parameters, **kwargs)

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[Any], list[str]]:
        return self._sync.execute_with_description(sql, parameters, **kwargs)

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.select(sql, parameters, **kwargs)

    async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self._sync.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 2, "label": "async"}], threshold_rows=1)

    async def load_from_arrow(self, table: str, payload: bytes, **kwargs: Any) -> int:
        self._sync.calls.append(("load_from_arrow", (table, len(payload)), dict(kwargs)))
        return 4

    async def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
        self._sync.calls.append(("dry_run", (sql, parameters), {}))
        return BigQueryDryRunResult(total_bytes_processed=4096, total_bytes_billed=4096, cache_hit=True)


def test_bigquery_config_identity_connection_instance_and_tenant_rejection() -> None:
    """Verify BigQuery ``connection_instance`` preservation, connection shim metadata, and tenant rejection."""
    native = _RecordingBigQuerySyncNative()
    sync_cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
    )

    drv = sync_cfg.create_driver()
    assert isinstance(drv, BigQuerySyncDriver)
    assert drv.connection is native
    shim = sync_cfg.create_connection()
    assert isinstance(shim, BigQueryConnection)
    job = shim.query("SELECT @id AS id", {"id": 1})
    assert isinstance(job, BigQueryConnectionQueryJob)
    assert job.job_id == "job-123"
    assert job.session_id == "sess-456"
    assert job.cache_hit is True
    assert job.total_bytes_processed == 1024

    with pytest.raises(NotSupportedError):
        BigQuerySyncConfig(project_id="p", dataset_id="d", tenant_predicate=object())

    with pytest.raises(NotSupportedError):
        BigQueryAsyncConfig(project_id="p", dataset_id="d", tenant_predicate=object())


def test_bigquery_statement_config_typed_parameters_and_compound_scripts() -> None:
    """Verify `@name` GoogleSQL compilation, `TypedParameter` encoding, and procedural script detection."""
    stmt_cfg = default_statement_config()
    assert isinstance(stmt_cfg, StatementConfig)
    assert stmt_cfg.dialect == "bigquery"
    assert stmt_cfg.parameter_config.default_execution_parameter_style == ParameterStyle.NAMED_AT

    encoded = encode_typed_bigquery_parameters(
        {
            "vec": TypedParameter([0.1, 0.2], list, semantic_name="ARRAY<FLOAT64>"),
            "meta": TypedParameter({"ok": True}, dict, semantic_name="JSON"),
            "id": 9,
        }
    )
    assert encoded["vec"] == {"type": "ARRAY<FLOAT64>", "values": [0.1, 0.2]}
    assert encoded["meta"] == {"type": "JSON", "value": '{"ok":true}'}
    assert encoded["id"] == 9

    compound = "DECLARE x INT64 DEFAULT 1; BEGIN SELECT x; END;"
    assert is_compound_googlesql_script(compound) is True
    assert is_compound_googlesql_script("SELECT 'DECLARE BEGIN END'; SELECT 1;") is False


async def test_bigquery_driver_zero_row_arrow_object_table_and_dry_run(mode: Literal["sync", "async"]) -> None:
    """Verify zero-row metadata, compound script routing, Arrow I/O, ObjectTable RPCs, and dry-run delegation."""
    is_async = mode == "async"
    native: Any = _RecordingBigQueryAsyncNative() if is_async else _RecordingBigQuerySyncNative()
    native.description_rows = [{"id": 2}] if is_async else []
    native.description_cols = ["id"] if is_async else ["id", "title"]
    cfg_cls: type[Any] = BigQueryAsyncConfig if is_async else BigQuerySyncConfig
    cfg = cfg_cls(project_id="proj-test", dataset_id="ds_test", connection_instance=native)

    async with enter_context(mode, cfg.provide_session()) as driver:
        res = await settle(mode, driver.execute("SELECT id, title FROM items WHERE id = @id", {"id": 5}))
        if is_async:
            assert res.get_data() == [{"id": 2}]
        else:
            assert res.data == [] and res.column_names == ["id", "title"]

        arrow_res = await settle(
            mode,
            driver.select_to_arrow(
                "SELECT id, label FROM items", selected_fields=["id", "label"], max_streams=2, threshold_rows=10
            ),
        )
        assert isinstance(arrow_res.data, pa.Table) and arrow_res.rows_affected == 1
        assert native.calls[-1][0] == "select_to_arrow"
        assert native.calls[-1][2] == {"threshold_rows": 10, "selected_fields": ["id", "label"], "max_streams": 2}

        tbl = pa.table({"id": [1, 2], "name": ["a", "b"]})
        job = await settle(mode, driver.load_from_arrow("`proj-test`.`ds_test`.`items`", tbl, overwrite=not is_async))
        assert job.telemetry is not None and job.telemetry["rows_processed"] == (4 if is_async else 3)
        assert native.calls[-1][0] == "load_from_arrow"
        assert native.calls[-1][2] == {
            "mode": "PENDING",
            "write_disposition": "WRITE_APPEND" if is_async else "WRITE_TRUNCATE",
        }

        dry = await settle(mode, driver.dry_run("SELECT 1"))
        assert dry.cache_hit is is_async and dry.total_bytes_processed == (4096 if is_async else 2048)

        if not is_async:
            compound_sql = "DECLARE v INT64 DEFAULT 1; BEGIN SELECT v; END;"
            script_res = driver.execute_script(compound_sql)
            assert script_res.total_statements == 1 and script_res.successful_statements == 1
            assert native.calls[-1][0] == "execute" and native.calls[-1][1][0] == compound_sql

            ot_cfg = ObjectTableConfig(
                table_name="`proj-test`.`ds_test`.`assets`", connection_id="us.conn", uris=("gs://bkt/*",)
            )
            driver.create_object_table(ot_cfg)
            refs = driver.list_object_table_refs(ot_cfg, limit=5)
            assert (
                len(refs) == 1
                and isinstance(refs[0], ObjectRef)
                and refs[0].uri == "gs://bkt/obj.json"
                and refs[0].version == "7"
            )
            with pytest.raises(NotImplementedError):
                driver.create_savepoint("sp_unsupported")


def test_bigquery_data_dictionary_metadata_scope_and_feature_flags() -> None:
    """Verify `BigQueryMetadataScope` and data dictionary version, tables, and feature capability flags."""
    scope = BigQueryMetadataScope(project="proj-test", dataset="ds_test", region="us")
    assert scope.project == "proj-test"
    assert scope.dataset == "ds_test"
    assert scope.region == "us"

    native = _RecordingBigQuerySyncNative()
    native.select_rows = [{"table_name": "events", "table_type": "BASE TABLE", "schema_name": "ds_test"}]
    native.description_rows = [{"table_name": "events", "table_type": "BASE TABLE", "schema_name": "ds_test"}]
    native.description_cols = ["table_name", "table_type", "schema_name"]
    driver = BigQuerySyncDriver(native)

    dd = BigQuerySyncDataDictionary()
    assert dd.get_feature_flag(driver, "supports_json") is True
    assert dd.get_feature_flag(driver, "supports_vectors") is True
    assert dd.get_feature_flag(driver, "supports_transactions") is True
    assert dd.get_feature_flag(driver, "supports_savepoints") is False
    tables = dd.get_tables(driver, schema="ds_test")
    assert len(tables) == 1
    assert tables[0]["table_name"] == "events"
    assert isinstance(BigQueryAsyncDataDictionary(), BigQueryAsyncDataDictionary)


async def test_bigquery_stores_events_and_litestar() -> None:
    """Verify BigQuery EventQueue and Litestar DDL & store flows."""
    native = _RecordingBigQuerySyncNative()
    cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
        extension_config={
            "events": {"with_partitioning": True, "require_partition_filter": True},
            "litestar": {"with_partitioning": True, "partition_expiration_days": 7},
        },
    )

    partition_clause, options_clause = bigquery_partition_clauses(
        "available_at", enabled=True, expiration_days=14, require_filter=True
    )
    assert "PARTITION BY DATE(available_at)" in partition_clause
    assert "partition_expiration_days = 14" in options_clause
    assert "require_partition_filter = TRUE" in options_clause

    events_store = BigQueryEventQueueStore(cfg)
    assert any("PARTITION BY DATE(available_at)" in s and "CLUSTER BY" in s for s in events_store.create_statements())

    lit_store = BigQueryLitestarStore(cfg)
    lit_ddl = lit_store._table_ddl()
    assert "BYTES NOT NULL" in lit_ddl and "PARTITION BY DATE(expires_at)" in lit_ddl
    assert lit_store._drop_table_sql() == ["DROP TABLE IF EXISTS `proj-test`.`ds_test`.`litestar_session`"]

    await lit_store.create_table()
    await lit_store.set("sid-1", b"val-bytes", expires_in=timedelta(seconds=30))
    assert any("MERGE" in call[1][0] for call in native.calls if call[0] == "execute")


async def test_bigquery_sessions_create_distinct_drivers_and_mark_closed(mode: Literal["sync", "async"]) -> None:
    """Verify repeated `provide_session` entries yield fresh drivers and mark exited drivers closed."""
    native: Any = _RecordingBigQueryAsyncNative() if mode == "async" else _RecordingBigQuerySyncNative()
    cfg_cls: type[Any] = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    cfg = cfg_cls(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
        driver_features={"reset_session_on_release": True},
    )
    async with enter_context(mode, cfg.provide_session(statement_config=default_statement_config())) as driver_one:
        assert cast("object", driver_one.connection) is native
    assert not driver_one.connection and repr(driver_one.connection) == "<ClosedConnection>"

    async with enter_context(mode, cfg.provide_session()) as driver_two:
        assert driver_two is not driver_one and cast("object", driver_two.connection) is native
    assert not driver_two.connection and repr(driver_two.connection) == "<ClosedConnection>"
    assert cast("Any", native).calls == []

    async with enter_context(mode, cfg.provide_connection("ignored-arg", custom_flag=True)) as conn:
        assert conn is native


def test_bigquery_reset_session_on_release_clears_active_session() -> None:
    """Verify `reset_session_on_release=True` resets active session state without failing on stateless REST."""
    sync_native = _RecordingBigQuerySyncNative()
    sync_native._session_id = "sess-sync-1"
    sync_native._in_transaction = True
    sync_native._client = object()
    sync_cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=sync_native,
        reset_session_on_release=True,
    )
    with sync_cfg.provide_session():
        pass
    assert cast("str | None", sync_native._session_id) is None
    assert not sync_native._in_transaction
    assert any("ABORT_SESSION" in call[1][0] for call in sync_native.calls if call[0] == "execute")


@pytest.mark.parametrize(
    ("replica_spec", "expected_project", "expected_dataset"),
    [
        ("bigquery://reader-proj/ds_ro", "reader-proj", "ds_ro"),
        ({"project": "reader-dict", "dataset_id": "ds_dict"}, "reader-dict", "ds_dict"),
        ("reader-plain-project", "reader-plain-project", "ds_primary"),
    ],
)
def test_bigquery_replicas_routing_and_validation(
    mode: Literal["sync", "async"],
    replica_spec: str | dict[str, Any],
    expected_project: str,
    expected_dataset: str | None,
) -> None:
    """Verify `replicas=` configures derived replica pools and rejects boolean `replicas=True`."""
    cfg_cls: type[Any] = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    primary = cfg_cls(project_id="primary-proj", dataset_id="ds_primary", replicas=[replica_spec])
    assert "default" in primary.replica_groups
    replica_cfg = primary.replica_groups["default"].specs[0].config
    assert isinstance(replica_cfg, cfg_cls) and replica_cfg.is_replica is True
    assert (replica_cfg.project_id, replica_cfg.dataset_id) == (expected_project, expected_dataset)
    with pytest.raises((ImproperConfigurationError, SQLSpecImproperConfigurationError)):
        cfg_cls(project_id="primary-proj", dataset_id="ds_primary", replicas=True)


async def test_bigquery_select_to_storage_native_export_and_streaming(mode: Literal["sync", "async"]) -> None:
    """Verify `select_to_storage` uses native `EXPORT DATA` for GCS and streams local destinations."""
    native: Any = _RecordingBigQueryAsyncNative() if mode == "async" else _RecordingBigQuerySyncNative()
    native.select_rows = [{"id": 1, "label": "row-1"}]
    native.description_rows = [{"id": 1, "label": "row-1"}]
    native.description_cols = ["id", "label"]
    cfg_cls: type[Any] = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    cfg = cfg_cls(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
        driver_features={"native_export_connection": "proj-test.us.conn1"},
    )
    async with enter_context(mode, cfg.provide_session()) as driver:
        gcs_uri = "gcs://bkt/part-*.parquet" if mode == "async" else "gs://my-bucket/out/*.parquet"
        gcs_job = await settle(mode, driver.select_to_storage("SELECT id, label FROM items", gcs_uri))
        assert gcs_job.telemetry is not None and gcs_job.telemetry["extra"] == {"native_export": True}
        assert native.calls[-1][0] == "execute" and "EXPORT DATA" in native.calls[-1][1][0]
        assert gcs_uri.replace("gcs://", "gs://") in native.calls[-1][1][0]

        if mode == "sync":
            s3_job = await settle(
                mode,
                driver.select_to_storage("SELECT id, label FROM items", "s3://my-bucket/out/*.csv", format_hint="csv"),
            )
            assert s3_job.telemetry is not None and "WITH CONNECTION `proj-test.us.conn1`" in native.calls[-1][1][0]

        stream_job = await settle(
            mode,
            driver.select_to_storage(
                "SELECT id, label FROM items", f"memory://{mode}-export/items.parquet", format_hint="parquet"
            ),
        )
        assert stream_job.telemetry is not None


class _CountingBigQueryCursor(CountingSyncCursor):
    """Sync counting PEP 249 cursor verifying single-execute, fetchall, close, and metadata behavior."""

    def __init__(
        self,
        *,
        rows: list[tuple[Any, ...]] | None = None,
        description: tuple[tuple[Any, ...], ...] | None = None,
        rowcount: int = 0,
        query_metadata: dict[str, Any] | None = None,
        error: BaseException | None = None,
    ) -> None:
        super().__init__(rows=rows, description=description, rowcount=rowcount, error=error)
        self._initial_metadata = dict(query_metadata) if query_metadata is not None else None
        self.query_metadata: dict[str, Any] | None = None

    def execute(self, sql: str, params: Any = None) -> Any:
        super().execute(sql, params)
        self.query_metadata = dict(self._initial_metadata) if self._initial_metadata is not None else None
        return self

    def executemany(self, sql: str, params_seq: Any) -> Any:
        batch = list(params_seq)
        if self._error is not None:
            self.executemany_calls.append((sql, batch))
            raise self._error
        super().executemany(sql, batch)
        self.query_metadata = dict(self._initial_metadata) if self._initial_metadata is not None else None
        return self


class _AsyncCountingBigQueryCursor(CountingAsyncCursor):
    """Async counting PEP 249 cursor delegating to `_CountingBigQueryCursor`."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(_CountingBigQueryCursor(**kwargs))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _CountingBigQueryConnection:
    """Connection double yielding counting cursors and recording `_after_query` metadata updates."""

    def __init__(self, *, asynchronous: bool = False, **kwargs: Any) -> None:
        self._asynchronous = asynchronous
        self._rows = kwargs.get("rows")
        self._description = kwargs.get("description")
        self._rowcount = kwargs.get("rowcount", 0)
        self._query_metadata = kwargs.get("query_metadata")
        self._error = kwargs.get("error")
        self.cursors: list[_CountingBigQueryCursor | _AsyncCountingBigQueryCursor] = []
        self.last_query_metadata: dict[str, Any] = {}

    def cursor(self) -> _CountingBigQueryCursor | _AsyncCountingBigQueryCursor:
        cls = _AsyncCountingBigQueryCursor if self._asynchronous else _CountingBigQueryCursor
        cur = cls(
            rows=self._rows,
            description=self._description,
            rowcount=self._rowcount,
            query_metadata=self._query_metadata,
            error=self._error,
        )
        self.cursors.append(cur)
        return cur

    def _after_query(self, metadata: dict[str, Any]) -> None:
        self.last_query_metadata = dict(metadata)


async def test_bigquery_cached_bound_queries_use_native_calls(
    mode: Literal["sync", "async"], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cache hits send one bound request and record fresh job metadata without opening a cursor."""
    server = MockBigQueryRestServer()
    config = BigQueryConfig(project_id="test-proj", rest_endpoint=f"http://{server.host_port}")
    native = CoreSyncBigQueryDriver(config) if mode == "sync" else CoreAsyncBigQueryDriver(config)
    adapter = BigQuerySyncDriver if mode == "sync" else BigQueryAsyncDriver
    driver = adapter(native, statement_config=native_statement_config("bigquery", ParameterStyle.QMARK))
    read = "SELECT id FROM metrics WHERE id >= ?"
    update = "UPDATE metrics SET score = 2 WHERE id = ?"

    def unexpected_cursor(*args: Any, **kwargs: Any) -> NoReturn:
        pytest.fail("cached execution opened a cursor")

    try:
        named = adapter(native)
        named_read = "SELECT id FROM metrics WHERE id >= @item_id"
        for value in (1, 2):
            await settle(mode, named.execute(named_read, item_id=value))
            assert server.requests[-1]["body"]["queryParameters"][0]["parameterValue"]["value"] == str(value)
        await settle(mode, driver.execute(read, (1,)))
        await settle(mode, driver.execute(update, (1,)))
        server.requests.clear()
        monkeypatch.setattr(type(native), "cursor", unexpected_cursor)
        rows = await settle(mode, driver.execute(read, (2,)))
        assert [row["id"] for row in rows.all()] == [1, 2]
        assert native.last_query_metadata["total_rows"] == 2
        result = await settle(mode, driver.execute(update, (3,)))
        assert result.rows_affected == 1
        assert result.last_inserted_id is None
        assert native.last_query_metadata["num_dml_affected_rows"] == 1
        assert [request["body"]["queryParameters"][0]["parameterValue"]["value"] for request in server.requests] == [
            "2",
            "3",
        ]
    finally:
        await settle(mode, native.close())
        server.close()


async def test_bigquery_native_cursor_cache_hit_rows_and_cost_metadata(mode: Literal["sync", "async"]) -> None:
    """Repeated select performs one execute and one fetchall on cache hit and updates last_query_metadata."""
    metadata = {
        "job_id": "job-bq-77",
        "session_id": "sess-bq-99",
        "total_bytes_processed": 4096,
        "total_bytes_billed": 10485760,
        "cache_hit": True,
    }
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    driver: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert len(conn.cursors) == 2
    second_cursor = conn.cursors[1]
    assert len(second_cursor.execute_calls) == 1
    assert second_cursor.fetchall_calls == 1 and second_cursor.close_calls == 1
    assert conn.last_query_metadata == metadata


async def test_bigquery_native_cursor_dml_execute_many_and_script(mode: Literal["sync", "async"]) -> None:
    """Verify UPDATE rowcount, execute_many batching, and two-statement execute_script on native cursor."""
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    dml_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"), rowcount=5)
    many_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"))
    script_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"))

    dml_res = await settle(
        mode, driver_cls(dml_conn).execute("UPDATE items SET active = @a WHERE id = @id", {"a": True, "id": 1})
    )
    many_res = await settle(
        mode,
        driver_cls(many_conn).execute_many("INSERT INTO items (id) VALUES (@id)", [{"id": 1}, {"id": 2}, {"id": 3}]),
    )
    script_res = await settle(mode, driver_cls(script_conn).execute_script("SELECT 1; SELECT 2;"))
    assert dml_res.rows_affected == 5
    assert many_res.rows_affected == 3 and len(many_conn.cursors[0].executemany_calls) == 1
    assert script_res.total_statements == 2 and script_res.successful_statements == 2
    assert len(script_conn.cursors[0].execute_calls) == 2


def test_bigquery_compile_statement_typed_date_parameter() -> None:
    """compile_bigquery_statement compiles once and encodes a date TypedParameter with its BigQuery type."""
    target_date = date(2026, 11, 20)
    stmt = SQL(
        "SELECT @d AS d",
        {"d": TypedParameter(target_date, date, semantic_name="DATE")},
        statement_config=default_statement_config(),
    )
    compiled_sql, compiled_params = compile_bigquery_statement(stmt)
    assert "SELECT" in compiled_sql
    assert compiled_params == {"d": {"type": "DATE", "value": target_date}}


async def test_bigquery_native_cursor_invalid_query_maps_to_sql_parsing_error(mode: Literal["sync", "async"]) -> None:
    """Syntax error BigQueryError raised by the native cursor maps to SQLParsingError."""
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        error=BigQueryError("HTTP 400: Syntax error: Unexpected identifier SELEC"),
    )
    driver: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    with pytest.raises(SQLParsingError):
        await settle(mode, driver.execute("SELEC 1"))


def test_bigquery_dbapi_cursor_is_native() -> None:
    """BigQuery DB-API connect().cursor() returns SyncBigQueryCursor."""
    conn = connect("bigquery://proj/ds?rest_endpoint=http://127.0.0.1:9050", autocommit=True)
    cursor = conn.cursor()
    try:
        assert isinstance(cursor, SyncBigQueryCursor)
    finally:
        cursor.close()
        if conn._driver is not None:
            conn._driver.close()


def _instrument_bigquery_cache_hit_state(adapter: Any, *, asynchronous: bool) -> dict[str, int]:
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
        pytest.param("UPDATE items SET active = TRUE WHERE id = 1", "dml", None, None, 5, id="update"),
    ],
)
async def test_bigquery_cache_hit_makes_one_adapter_call_and_one_cursor(
    mode: Literal["sync", "async"],
    sql: str,
    kind: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """A cached BigQuery statement invokes one adapter callable and opens and closes one cursor."""
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
    )
    adapter: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    counts = _instrument_bigquery_cache_hit_state(adapter, asynchronous=(mode == "async"))
    await settle(mode, adapter.execute(sql))
    conn.cursors.clear()
    counts["fetch"] = counts["dml"] = 0
    await settle(mode, adapter.execute(sql))

    assert counts[kind] == 1 and counts["dml" if kind == "fetch" else "fetch"] == 0
    assert len(conn.cursors) == 1 and len(conn.cursors[0].execute_calls) == 1 and conn.cursors[0].close_calls == 1


@pytest.mark.parametrize(
    ("sql", "rows", "description", "rowcount"),
    [
        pytest.param("SELECT 1 AS a", [(1,)], (("a", None, None, None, None, None, None),), 0, id="select"),
        pytest.param(
            "SELECT 1 AS a WHERE FALSE", [], (("a", None, None, None, None, None, None),), 0, id="empty_select"
        ),
        pytest.param("UPDATE items SET active = TRUE WHERE id = 1", None, None, 5, id="update"),
    ],
)
async def test_bigquery_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    sql: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """Cached BigQuery executor results match the method path across selects, empty selects, and DML."""
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    fast_adapter = driver_cls(
        _CountingBigQueryConnection(
            asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
        )
    )
    method_adapter = driver_cls(
        _CountingBigQueryConnection(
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


async def test_bigquery_cache_hit_records_query_metadata(mode: Literal["sync", "async"]) -> None:
    """Cached BigQuery execution forwards cursor query_metadata to connection._after_query."""
    metadata = {
        "job_id": "job-bq-cached",
        "session_id": "sess-bq-cached",
        "total_bytes_processed": 100,
        "total_bytes_billed": 10,
        "cache_hit": False,
    }
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    adapter: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    conn.last_query_metadata.clear()
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    assert conn.last_query_metadata == metadata


async def test_bigquery_cache_hit_error_records_no_metadata_and_matches_method_path(
    mode: Literal["sync", "async"],
) -> None:
    """Failed cached BigQuery runs map errors identically, record no metadata, and close the cursor."""
    native_error = BigQueryError("HTTP 400: Syntax error: Unexpected identifier SELEC")
    metadata = {"job_id": "job-bq-ok", "total_bytes_billed": 10, "cache_hit": False}
    fast_conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    method_conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    fast_adapter, method_adapter = driver_cls(fast_conn), driver_cls(method_conn)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, fast_adapter.execute("SELECT 1 AS a"))
    await settle(mode, method_adapter.execute("SELECT 1 AS a"))
    fast_conn.last_query_metadata.clear()
    method_conn.last_query_metadata.clear()
    fast_conn._error = method_conn._error = native_error
    with pytest.raises(SQLParsingError) as fast_exc:
        await settle(mode, fast_adapter.execute("SELECT 1 AS a"))
    with pytest.raises(SQLParsingError) as method_exc:
        await settle(mode, method_adapter.execute("SELECT 1 AS a"))

    assert type(fast_exc.value) is type(method_exc.value)
    assert fast_exc.value.__cause__ is native_error
    assert fast_conn.last_query_metadata == {}
    assert fast_conn.cursors[-1].close_calls == 1


async def test_bigquery_cache_hit_not_registered_without_cursor(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BigQuery adapters route cached runs through with_cursor when connection provides no cursor at init."""

    class _NoCursorBigQueryConnection:
        pass

    conn: Any = _NoCursorBigQueryConnection()
    adapter_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    adapter = adapter_cls(conn)
    conn.cursor = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    ).cursor

    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    with_cursor_calls = 0
    cached = await settle(mode, adapter.execute("SELECT 1 AS a"))
    assert with_cursor_calls == 1 and cached.all() == [{"a": 1}]


@pytest.mark.parametrize("config_cls", [BigQuerySyncConfig, BigQueryAsyncConfig])
@pytest.mark.parametrize(
    ("factory", "expected_session", "expected_key"),
    [
        (lambda cls: cls(project_id="test-proj", session_enabled=True), True, None),
        (lambda cls: cls(dsn="bigquery://test-proj/app_ds", session_enabled=True), True, None),
        (lambda cls: cls(project_id="test-proj", connection_config={"session_enabled": True}), True, None),
        (lambda cls: cls({"project_id": "test-proj", "session_enabled": True}), True, None),
        (
            lambda cls: cls(
                project_id="test-proj",
                driver_features={"session_enabled": True, "tenant_session_key": "org_id"},
            ),
            True,
            "org_id",
        ),
        (
            lambda cls: cls(project_id="test-proj").derive_pool(session_enabled=True, tenant_session_key="org_id"),
            True,
            "org_id",
        ),
        (lambda cls: cls(project_id="test-proj", session_enabled=False), False, None),
    ],
    ids=["kwarg", "dsn", "connection_config", "mapping", "driver_features", "derive_pool", "disabled"],
)
def test_bigquery_config_preserves_session_enabled_and_tenant_key(
    config_cls: type[BigQuerySyncConfig] | type[BigQueryAsyncConfig],
    factory: Callable[[Any], Any],
    expected_session: bool,
    expected_key: str | None,
) -> None:
    """SQLSpec BigQuery configs persist session_enabled and tenant_session_key into driver_features."""
    cfg = factory(config_cls)
    assert cfg.driver_features.get("session_enabled") is expected_session
    assert cfg.driver_features.get("tenant_session_key") == expected_key


@pytest.mark.parametrize("use_dsn", [False, True])
async def test_bigquery_session_mode_propagates_tenant_id_and_reuses_session(
    mode: Literal["sync", "async"],
    use_dsn: bool,
) -> None:
    """Session-enabled BigQuery SQLSpec drivers emit DECLARE once per session and SET on tenant switches."""
    requests_log: list[dict[str, Any]] = []
    session_counter = 0

    class _SessionAwareHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

        def do_GET(self) -> None:
            requests_log.append({"method": "GET", "path": self.path, "body": {}})
            job_id = self.path.split("/queries/", 1)[-1].split("?", 1)[0]
            self._send_json(
                200,
                {
                    "jobComplete": True,
                    "jobReference": {"projectId": "test-proj", "jobId": job_id, "location": "US"},
                    "schema": {"fields": []},
                    "rows": [],
                    "totalRows": "0",
                    "numDmlAffectedRows": "1",
                },
            )

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            body = json.loads(raw_body) if raw_body else {}
            requests_log.append({"method": "POST", "path": self.path, "body": body})
            query_cfg = body.get("configuration", {}).get("query", {})
            sql = str(query_cfg.get("query") or body.get("query") or "")
            conn_props = query_cfg.get("connectionProperties") or body.get("connectionProperties") or []
            session_id = next((p.get("value") for p in conn_props if p.get("key") == "session_id"), None)
            nonlocal session_counter
            if bool(query_cfg.get("createSession") or body.get("createSession")) and not session_id:
                session_counter += 1
                session_id = f"bq-session-{session_counter}"
            resp: dict[str, Any] = {
                "jobComplete": True,
                "jobReference": {"projectId": "test-proj", "jobId": f"job-{len(requests_log)}", "location": "US"},
                "totalBytesProcessed": "1024",
                "cacheHit": False,
            }
            if session_id:
                if self.path.rstrip("/").endswith("/jobs"):
                    resp["statistics"] = {"sessionInfo": {"sessionId": session_id}}
                else:
                    resp["sessionInfo"] = {"sessionId": session_id}
            if sql.lstrip().upper().startswith("SELECT"):
                resp.update(
                    {
                        "schema": {
                            "fields": [
                                {"name": "id", "type": "INT64", "mode": "NULLABLE"},
                                {"name": "name", "type": "STRING", "mode": "NULLABLE"},
                            ]
                        },
                        "rows": [{"f": [{"v": "1"}, {"v": "alpha"}]}, {"f": [{"v": "2"}, {"v": "beta"}]}],
                        "totalRows": "2",
                    }
                )
            else:
                resp.update({"schema": {"fields": []}, "rows": [], "totalRows": "0", "numDmlAffectedRows": "1"})
            self._send_json(200, resp)

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    server = HTTPServer(("127.0.0.1", 0), _SessionAwareHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        core_cls: type[Any] = CoreSyncBigQueryDriver if mode == "sync" else CoreAsyncBigQueryDriver
        cfg_cls: type[Any] = BigQuerySyncConfig if mode == "sync" else BigQueryAsyncConfig
        rest_endpoint = f"http://127.0.0.1:{server.server_port}"
        core_cfg = BigQueryConfig(project_id="test-proj", dataset_id="app_ds", rest_endpoint=rest_endpoint)
        core = core_cls(core_cfg)
        try:
            sqlspec_cfg = (
                cfg_cls(
                    dsn=f"bigquery://test-proj/app_ds?rest_endpoint={rest_endpoint}",
                    session_enabled=True,
                    connection_instance=core,
                )
                if use_dsn
                else cfg_cls(
                    project_id="test-proj",
                    dataset_id="app_ds",
                    rest_endpoint=rest_endpoint,
                    session_enabled=True,
                    tenant_session_key="org_id",
                    connection_instance=core,
                )
            )
            expected_var = "tenant_id" if use_dsn else "org_id"
            driver: Any = sqlspec_cfg.create_driver()

            first = await settle(mode, driver.select("SELECT id, name FROM metrics", tenant_id="tenant-a"))
            assert len(first) == 2
            assert core.session_id == "bq-session-1"

            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            assert len(post_bodies) == 2
            declare_cfg = post_bodies[0].get("configuration", {}).get("query", post_bodies[0])
            assert bool(declare_cfg.get("createSession", False)) is True
            assert declare_cfg.get("query") == f"DECLARE {expected_var} STRING DEFAULT @tenant_id"
            assert declare_cfg["queryParameters"][0]["name"] == "tenant_id"
            assert declare_cfg["queryParameters"][0]["parameterValue"]["value"] == "tenant-a"

            query_cfg = post_bodies[1].get("configuration", {}).get("query", post_bodies[1])
            assert bool(query_cfg.get("createSession", False)) is False
            assert query_cfg.get("connectionProperties") == [{"key": "session_id", "value": "bq-session-1"}]
            assert query_cfg.get("query") == "SELECT id, name FROM metrics"

            second = await settle(mode, driver.execute("UPDATE metrics SET score = 1.0", tenant_id="tenant-b"))
            assert second.rows_affected >= 0
            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            set_cfg = post_bodies[2].get("configuration", {}).get("query", post_bodies[2])
            assert bool(set_cfg.get("createSession", False)) is False
            assert set_cfg.get("connectionProperties") == [{"key": "session_id", "value": "bq-session-1"}]
            assert set_cfg.get("query") == f"SET {expected_var} = @tenant_id"
            assert set_cfg["queryParameters"][0]["parameterValue"]["value"] == "tenant-b"

            def _assert_set_tenant(expected_tenant: str) -> None:
                bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
                assert any(
                    (cfg := body.get("configuration", {}).get("query", body)).get("query")
                    == f"SET {expected_var} = @tenant_id"
                    and cfg["queryParameters"][0]["parameterValue"]["value"] == expected_tenant
                    for body in bodies
                )

            assert (
                len(
                    await settle(
                        mode,
                        driver.execute_stack(
                            StatementStack().push_execute("SELECT id FROM metrics"), tenant_id="tenant-c"
                        ),
                    )
                )
                == 1
            )
            _assert_set_tenant("tenant-c")
            many_res = await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO metrics (id, name, score) VALUES (@id, @name, @score)",
                    [{"id": 3, "name": "gamma", "score": 7.5}],
                    tenant_id="tenant-d",
                ),
            )
            assert many_res.rows_affected == 1
            _assert_set_tenant("tenant-d")
            script_res = await settle(
                mode, driver.execute_script("SELECT id FROM metrics; SELECT name FROM metrics", tenant_id="tenant-e")
            )
            assert script_res.rows_affected >= 0
            _assert_set_tenant("tenant-e")
            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            assert not any(
                (body.get("configuration", {}).get("query", body)).get("query", "").startswith("DECLARE ")
                for body in post_bodies[1:]
            )

            with pytest.raises(NotSupportedError, match="metadata-only"):
                await settle(mode, driver.dry_run("SELECT 1", tenant_id="tenant-a"))
        finally:
            await settle(mode, core.close())
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("bad_key", ["123bad", "bad-key", "tenant; DROP TABLE x"])
async def test_bigquery_session_mode_rejects_invalid_tenant_session_key(
    mode: Literal["sync", "async"],
    bad_key: str,
) -> None:
    """Invalid tenant_session_key identifiers raise ImproperConfigurationError before issuing queries."""
    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedSyncCoreDriver(engine) if mode == "sync" else SimulatedAsyncCoreDriver(engine)
    driver: Any = (
        BigQuerySyncDriver(core, driver_features={"session_enabled": True, "tenant_session_key": bad_key})
        if mode == "sync"
        else BigQueryAsyncDriver(core, driver_features={"session_enabled": True, "tenant_session_key": bad_key})
    )
    with pytest.raises(ImproperConfigurationError, match="Invalid BigQuery tenant_session_key"):
        await settle(mode, driver.select("SELECT 1", tenant_id="tenant-a"))
    assert engine.executed_sql == []


async def test_bigquery_session_disabled_config_rejects_tenant_id(mode: Literal["sync", "async"]) -> None:
    """Explicit session_enabled=False on BigQuery configs keeps rejecting tenant_id calls."""
    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedSyncCoreDriver(engine) if mode == "sync" else SimulatedAsyncCoreDriver(engine)
    cfg: Any = (
        BigQuerySyncConfig(project_id="test-proj", session_enabled=False, connection_instance=core)
        if mode == "sync"
        else BigQueryAsyncConfig(project_id="test-proj", session_enabled=False, connection_instance=core)
    )
    driver = cfg.create_driver()
    with pytest.raises(NotSupportedError, match="Tenant session enforcement is unsupported for BigQuery"):
        await settle(mode, driver.select("SELECT 1", tenant_id="tenant-a"))
    assert engine.executed_sql == []


async def test_bigquery_pending_tenant_id_cleared_on_prepare_and_cursor_open_errors(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exceptions during prepare_statement or with_cursor setup must clear _pending_tenant_id."""
    from vertebra.extensions.sqlspec.adapters.bigquery import driver as bq_driver_mod

    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedSyncCoreDriver(engine) if mode == "sync" else SimulatedAsyncCoreDriver(engine)
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    driver = driver_cls(core, driver_features={"session_enabled": True})
    base_cls: type[Any] = BaseAsyncDriver if mode == "async" else BaseSyncDriver

    def _fail_prepare(*_args: Any, **_kwargs: Any) -> NoReturn:
        raise ValueError("prepare boom")

    with monkeypatch.context() as mp:
        mp.setattr(base_cls, "prepare_statement", _fail_prepare)
        with pytest.raises(ValueError, match="prepare boom"):
            driver.prepare_statement("SELECT 1", kwargs={"tenant_id": "tenant-leaked"})
        assert driver._pending_tenant_id is None

    bad_driver = driver_cls(core, driver_features={"session_enabled": True, "tenant_session_key": "123bad"})
    bad_driver._pending_tenant_id = "tenant-leaked"
    with pytest.raises(ImproperConfigurationError, match="Invalid BigQuery tenant_session_key"):
        async with enter_context(mode, bad_driver.with_cursor(core)):
            pass
    assert bad_driver._pending_tenant_id is None

    def _fail_open_cursor(*_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError("open cursor boom")

    with monkeypatch.context() as mp:
        mp.setattr(bq_driver_mod, "_open_cursor", _fail_open_cursor)
        driver._pending_tenant_id = "tenant-leaked"
        with pytest.raises(RuntimeError, match="open cursor boom"):
            async with enter_context(mode, driver.with_cursor(core)):
                pass
        assert driver._pending_tenant_id is None

    await settle(mode, driver.select("SELECT 1 AS ok"))
    assert not any("tenant_id" in sql for sql in engine.executed_sql)


def test_bigquery_open_cursor_signature_probe_is_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated `_open_cursor(..., create_session=True)` calls reuse cached signature detection."""
    seen: list[bool] = []

    class _SessionConn:
        def cursor(self, *, create_session: bool = False) -> str:
            seen.append(create_session)
            return "cursor"

    helpers_mod._fn_accepts_param_cached.cache_clear()
    calls = 0
    real_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)
    conn = _SessionConn()
    assert _open_cursor(conn, create_session=True) == "cursor"
    assert _open_cursor(conn, create_session=True) == "cursor"
    assert _open_cursor(conn, create_session=True) == "cursor"
    assert seen == [True, True, True]
    assert calls == 1


def test_bigquery_core_parameters_scripts_config_and_exceptions() -> None:
    """Exercise BigQuery core typed encoding, script detection, config resolution, and exception mapping."""
    assert bq_core.build_profile().name == "BigQuery"
    assert bq_core.default_statement_config() is not None

    encoded = bq_core.encode_typed_bigquery_parameters(
        {
            "json_obj": TypedParameter({"a": 1}, original_type=dict),
            "flag": TypedParameter(True),
            "num": TypedParameter(7),
            "flt": TypedParameter(1.5),
            "dec": TypedParameter(Decimal("12.34")),
            "raw": TypedParameter(memoryview(b"abc")),
            "ts": TypedParameter(datetime(2026, 1, 1, tzinfo=UTC)),
            "dt": TypedParameter(date(2026, 1, 1)),
            "tm": TypedParameter(time(12, 30)),
            "empty_arr": TypedParameter([]),
            "int_arr": TypedParameter([1, 2]),
            "struct_val": TypedParameter({"x": TypedParameter(5), "y": "ok"}, semantic_name="STRUCT"),
            "mv": memoryview(b"z"),
        }
    )
    assert encoded["json_obj"]["type"] == "JSON"
    assert encoded["flag"]["type"] == "BOOL"
    assert encoded["num"]["type"] == "INT64"
    assert encoded["flt"]["type"] == "FLOAT64"
    assert encoded["dec"]["type"] == "NUMERIC"
    assert encoded["raw"] == {"type": "BYTES", "value": b"abc"}
    assert encoded["ts"]["type"] == "TIMESTAMP"
    assert encoded["dt"]["type"] == "DATE"
    assert encoded["tm"]["type"] == "TIME"
    assert encoded["empty_arr"] == {"type": "ARRAY<STRING>", "values": []}
    assert encoded["int_arr"] == {"type": "ARRAY<INT64>", "values": [1, 2]}
    assert encoded["struct_val"]["fields"]["x"] == {"type": "INT64", "value": 5}
    assert encoded["mv"] == b"z"

    assert bq_core.encode_typed_bigquery_parameters(None) is None
    assert bq_core.encode_typed_bigquery_parameters([memoryview(b"a")]) == [b"a"]
    assert bq_core.encode_typed_bigquery_parameters(99) == 99
    assert bq_core.encode_typed_bigquery_many(None) == []
    assert bq_core.encode_typed_bigquery_many([{"a": 1}]) == [{"a": 1}]
    assert bq_core.encode_typed_bigquery_many({"a": 1}) == [{"a": 1}]

    sql_text, params = bq_core.compile_bigquery_statement(
        SQL("SELECT 1", statement_config=bq_core.BIGQUERY_STATEMENT_CONFIG)
    )
    assert "SELECT 1" in sql_text
    assert params is None

    assert bq_core.is_compound_googlesql_script("") is False
    assert bq_core.is_compound_googlesql_script("SELECT 'BEGIN END' -- DECLARE x") is False
    assert bq_core.is_compound_googlesql_script("DECLARE x INT64 DEFAULT 1; SELECT x;") is True
    assert bq_core.is_compound_googlesql_script("BEGIN SELECT 1; END;") is True

    assert bq_core.positive_int_or_none(None, "x") is None
    assert bq_core.positive_int_or_none(5, "x") == 5

    assert bq_core.quote_bigquery_identifier(" my_col ") == "`my_col`"
    with pytest.raises(ImproperConfigurationError):
        bq_core.quote_bigquery_identifier("   ")

    nested_src = SimpleNamespace(
        connection_instance=SimpleNamespace(config=SimpleNamespace(effective_project_id="p-eff", dataset_id="ds1"))
    )
    assert bq_core.resolve_project_id(nested_src) == "p-eff"
    assert bq_core.resolve_dataset_id(nested_src) == "ds1"
    assert bq_core.qualify_store_table(nested_src, "events") == "`p-eff`.`ds1`.`events`"
    assert bq_core.qualify_store_table({"dataset_id": "ds2"}, "events") == "`ds2`.`events`"
    assert bq_core.qualify_store_table({}, "ds3.events") == "`ds3`.`events`"

    part, opts = bq_core.bigquery_partition_clauses(
        "created_at", enabled=True, expiration_days=7, require_filter=True, cluster_by=("channel",)
    )
    assert "PARTITION BY DATE(created_at)" in part
    assert "CLUSTER BY channel" in part
    assert "partition_expiration_days = 7" in opts
    assert "require_partition_filter = TRUE" in opts
    assert bq_core.bigquery_partition_clauses("created_at", enabled=False, cluster_by=("id",)) == (
        "\nCLUSTER BY id",
        "",
    )

    existing_cfg = BigQueryConfig(project_id="proj-a")
    assert bq_core.resolve_bigquery_config(existing_cfg) is existing_cfg
    assert bq_core.resolve_bigquery_config("bigquery://proj-b/ds-b").project_id == "proj-b"
    with pytest.raises(ImproperConfigurationError, match="bigquery:// or bq://"):
        bq_core.resolve_bigquery_config("postgres://localhost/db")
    mapped_cfg = bq_core.resolve_bigquery_config(
        {"project": "proj-c", "dataset": "ds-c", "statement_cache_size": 32, "rest_endpoint": "http://localhost:9050"}
    )
    assert mapped_cfg.project_id == "proj-c"
    assert mapped_cfg.dataset_id == "ds-c"

    assert bq_core.parse_utc_timestamp(None).tzinfo == UTC
    assert bq_core.parse_utc_timestamp(datetime(2026, 1, 1)).tzinfo == UTC
    assert bq_core.parse_utc_timestamp(1_700_000_000).tzinfo == UTC
    assert bq_core.parse_utc_timestamp("2026-01-01T00:00:00Z").tzinfo == UTC
    with pytest.raises(DataError):
        bq_core.parse_utc_timestamp(object())

    job_cfg = SimpleNamespace(
        query_parameters=[
            SimpleNamespace(name="p1", value=10, type_="INT64"),
            SimpleNamespace(name="arr", values=[1, 2], array_type="INT64"),
            SimpleNamespace(
                name="st",
                sub_parameters={"a": SimpleNamespace(name=None, value="v", type_="STRING")},
            ),
            SimpleNamespace(
                name="st_seq",
                sub_parameters=[SimpleNamespace(name="k", value=1, type_="INT64")],
            ),
            SimpleNamespace(name=None, value="pos", type_=None),
        ],
        maximum_bytes_billed=1024,
        labels={"env": "test"},
        destination="p.d.t",
        write_disposition="WRITE_TRUNCATE",
    )
    merged, job_kwargs = bq_core.extract_bigquery_job_config({"base": 1}, job_cfg)
    assert isinstance(merged, dict)
    assert merged["p1"] == {"type": "INT64", "value": 10}
    assert merged["arr"] == {"type": "ARRAY<INT64>", "values": [1, 2]}
    assert merged["st"]["type"] == "STRUCT"
    assert merged["st_seq"]["fields"]["k"] == {"type": "INT64", "value": 1}
    assert job_kwargs == {
        "maximum_bytes_billed": 1024,
        "job_labels": {"env": "test"},
        "destination_table": "p.d.t",
        "write_disposition": "WRITE_TRUNCATE",
    }

    assert bq_core.is_bigquery_table_missing(SQLSpecNotFoundError("missing")) is True
    assert bq_core.is_bigquery_table_missing(RuntimeError("HTTP 404 table not found")) is True
    assert bq_core.is_bigquery_table_missing(RuntimeError("other")) is False

    existing_err = SQLSpecError("already")
    assert bq_core.map_bigquery_exception(existing_err) is existing_err
    assert isinstance(bq_core.map_bigquery_exception(NotSupportedError("no")), DialectNotSupportedError)
    assert isinstance(bq_core.map_bigquery_exception(GoogleCloudAuthError("auth")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryRowError("row")), DataError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 403 denied")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 404 missing")), SQLSpecNotFoundError)
    assert isinstance(
        bq_core.map_bigquery_exception(RuntimeError("HTTP 408 query deadline exceeded")), QueryTimeoutError
    )
    assert isinstance(
        bq_core.map_bigquery_exception(RuntimeError("HTTP 408 connect timed out")), ConnectionTimeoutError
    )
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 409 already exists")), IntegrityError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 503 unavailable")), OperationalError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 400 syntax error")), SQLParsingError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 400 bad value")), DataError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("permission denied")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("table does not exist")), SQLSpecNotFoundError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("invalid query")), SQLParsingError)
    assert isinstance(bq_core.map_bigquery_exception(GoogleCloudError("network error")), DatabaseConnectionError)
    assert isinstance(bq_core.map_bigquery_exception(DatabaseError("generic failure")), OperationalError)
    assert bq_core.map_bigquery_exception(ValueError("plain")) is None


@pytest.mark.parametrize("bad_int", [0, -1, True, "5"])
def test_bigquery_core_positive_int_or_none_rejects_invalid(bad_int: Any) -> None:
    """BigQuery positive_int_or_none rejects non-positive, boolean, and non-integer inputs."""
    with pytest.raises(ImproperConfigurationError):
        bq_core.positive_int_or_none(bad_int, "x")


def test_bigquery_connection_and_query_job_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise BigQueryConnection wrapper methods and BigQueryConnectionQueryJob accessors."""
    calls: list[str] = []

    class _FakeBQDriver:
        project_id = "proj-x"
        dataset_id = "ds-x"
        config = SimpleNamespace(location="EU")
        last_query_metadata = {
            "job_id": "job-1",
            "session_id": "sess-1",
            "total_bytes_processed": 512,
            "total_bytes_billed": 1024,
            "cache_hit": True,
            "num_dml_affected_rows": 2,
        }

        def connect(self) -> None:
            calls.append("connect")

        def close(self) -> None:
            calls.append("close")

        def select(self, _sql: str, _params: Any = None, **_kw: Any) -> list[dict[str, Any]]:
            calls.append("select")
            return [{"id": 1, "name": "a"}]

        def cursor(self, **_kw: Any) -> str:
            calls.append("cursor")
            return "cur"

        def execute(self, _sql: str, _params: Any = None, **_kw: Any) -> int:
            calls.append("execute")
            return 3

        def execute_with_description(
            self, _sql: str, _params: Any = None, **_kw: Any
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            calls.append("execute_with_description")
            return [(1,)], ("id",)

        def execute_script(self, _sql: str, _params: Any = None) -> list[dict[str, Any]]:
            calls.append("execute_script")
            return [{"ok": True}]

        def dry_run(self, _sql: str, _params: Any = None) -> dict[str, int]:
            calls.append("dry_run")
            return {"bytes": 10}

        def select_to_arrow(self, _sql: str, _params: Any = None, **_kw: Any) -> str:
            calls.append("select_to_arrow")
            return "arrow"

        def load_from_arrow(self, _table: str, _data: Any, **_kw: Any) -> int:
            calls.append("load_from_arrow")
            return 4

        def begin(self) -> None:
            calls.append("begin")

        def commit(self) -> None:
            calls.append("commit")

        def rollback(self) -> None:
            calls.append("rollback")

        def _after_query(self, _meta: dict[str, Any]) -> None:
            calls.append("_after_query")

    with bq_core.BigQueryConnection(_FakeBQDriver()) as conn:
        assert conn.project == "proj-x"
        assert conn.dataset_id == "ds-x"
        assert conn.location == "EU"
        job = conn.query("SELECT 1", job_config=SimpleNamespace(maximum_bytes_billed=2048))
        assert job.job_id == "job-1"
        assert job.session_id == "sess-1"
        assert job.total_bytes_processed == 512
        assert job.total_bytes_billed == 1024
        assert job.cache_hit is True
        assert job.num_dml_affected_rows == 2
        assert job.result() == [{"id": 1, "name": "a"}]
        assert list(job) == [{"id": 1, "name": "a"}]
        assert len(job) == 1

        explicit_cursor = SimpleNamespace(to_arrow_table=lambda: "explicit-arrow")
        job_with_cursor = bq_core.BigQueryConnectionQueryJob([{"id": 1}], {}, arrow_cursor=cast("Any", explicit_cursor))
        assert job_with_cursor.to_arrow() == "explicit-arrow"
        monkeypatch.setattr(
            ArrowCursor,
            "from_rows",
            staticmethod(lambda _rows, **_kw: SimpleNamespace(to_arrow_table=lambda: "fallback-arrow")),
        )
        assert job.to_arrow() == "fallback-arrow"

        assert conn.cursor() == "cur"
        assert conn.execute("DELETE FROM t", job_config=SimpleNamespace(labels={"k": "v"})) == 3
        assert conn.execute("DELETE FROM t") == 3
        assert conn.execute_with_description("SELECT 1") == ([(1,)], ("id",))
        assert conn.select("SELECT 1") == [{"id": 1, "name": "a"}]
        assert conn.execute_script("BEGIN SELECT 1; END;") == [{"ok": True}]
        assert conn.dry_run("SELECT 1") == {"bytes": 10}
        assert conn.select_to_arrow("SELECT 1") == "arrow"
        assert conn.load_from_arrow("t", []) == 4
        conn.begin()
        conn.commit()
        conn.rollback()
        conn._after_query({})

    assert "connect" in calls and "close" in calls


@pytest.mark.parametrize("raw_value", [[], (1, 2), True, 42, {"k": "v"}])
def test_bigquery_declared_json_coercer_encodes_json_descriptor(raw_value: Any) -> None:
    """BigQuery declared JSON coercion tags values as JSON rather than untyped ARRAY<STRING>."""
    coerced = bq_core._coerce_declared_json(raw_value, "json")
    assert isinstance(coerced, TypedParameter)
    assert coerced.semantic_name == "JSON"
    encoded = bq_core.encode_typed_bigquery_parameters({"payload": coerced})
    assert encoded["payload"]["type"] == "JSON"
    assert isinstance(encoded["payload"]["value"], str)
