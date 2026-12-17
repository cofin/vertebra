"""Unit tests for Vertebra SQLSpec BigQuery adapter, driver, cursor, and cache-hit execution."""

import asyncio
import json
import subprocess
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Literal, NoReturn, cast

import pyarrow as pa
import pytest
from sqlspec import StatementStack
from sqlspec.core import SQL, ParameterStyle, StatementConfig, TypedParameter
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError
from sqlspec.exceptions import NotFoundError as SQLSpecNotFoundError
from sqlspec.exceptions import (
    PermissionDeniedError,
    SQLParsingError,
    StackExecutionError,
)

from tests.unit.db._doubles import settle
from tests.unit.db.adapters.bigquery._doubles import MockBigQueryRestServer
from tests.unit.extensions.sqlspec._doubles import FakeCursorWithRowId
from tests.unit.extensions.sqlspec.adapters._doubles import (
    InMemoryBigQueryEngine,
    SimulatedAsyncCoreDriver,
    SimulatedSyncCoreDriver,
)
from vertebra._bigquery import SyncBigQueryCursor
from vertebra._vertebra import ArrowCursor as RustArrowCursor
from vertebra._vertebra import (
    BigQueryError,
    NotSupportedError,
    SyncGcpTokenCache,
)
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver as CoreAsyncBigQueryDriver,
)
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryDryRunResult, ObjectRef, ObjectTableConfig
from vertebra.db.adapters.bigquery import SyncBigQueryDriver as CoreSyncBigQueryDriver
from vertebra.db.arrow import ArrowCursor
from vertebra.db.dbapi import connect
from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryAsyncConfig,
    BigQueryAsyncDataDictionary,
    BigQueryAsyncDriver,
    BigQueryConnection,
    BigQueryConnectionQueryJob,
    BigQueryEventQueueStore,
    BigQueryLitestarStore,
    BigQueryMetadataScope,
    BigQuerySyncADKArtifactStore,
    BigQuerySyncConfig,
    BigQuerySyncDataDictionary,
    BigQuerySyncDriver,
    default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.bigquery import config as bq_config_mod
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    bigquery_partition_clauses,
    compile_bigquery_statement,
    encode_typed_bigquery_parameters,
    is_compound_googlesql_script,
    object_ref_to_artifact_reference,
    resolve_bigquery_config,
)
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    BaseAsyncDriver,
    BaseSyncDriver,
    SyncAdapterConfig,
    native_statement_config,
)
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.storage import ArtifactReference
from vertebra.typing import ImproperConfigurationError, MissingDependencyError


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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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
        return {"session_id": "arrow-options-session"}

    def dry_run(self, sql: str, params_json: str | None = None) -> dict[str, Any]:
        _ = (sql, params_json)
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

    def append_arrow(
        self,
        parent_table: str,
        arrow_ipc_bytes: Any,
        mode: str = "_default",
        *,
        columns: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        _ = (parent_table, arrow_ipc_bytes, mode, columns)
        raise NotImplementedError

    def cursor(
        self,
        *,
        session_id: str | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: Mapping[str, str] | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> NoReturn:
        """Reject cursor creation; the Arrow read path never opens a cursor."""
        _ = (
            session_id,
            destination_table,
            write_disposition,
            maximum_bytes_billed,
            job_timeout_ms,
            priority,
            labels,
            param_encoder,
            lazy_begin,
        )
        msg = "Arrow options client double does not serve cursors"
        raise AssertionError(msg)

    def close(self) -> None:
        return None


class _AsyncArrowOptionsBigQueryClient:
    """Async Storage Read client port sharing the exact native request observations."""

    def __init__(self, sync: _ArrowOptionsBigQueryClient) -> None:
        self.sync = sync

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
        return self.sync.query(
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

    async def dry_run(self, sql: str, params_json: str | None = None) -> dict[str, Any]:
        return self.sync.dry_run(sql, params_json)

    async def read_table_arrow(
        self,
        project_id: str,
        dataset_id: str,
        table_id: str,
        selected_fields: Sequence[str] | None = None,
        row_restriction: str | None = None,
        max_streams: int = 4,
        compression: str = "LZ4_FRAME",
    ) -> RustArrowCursor:
        return self.sync.read_table_arrow(
            project_id,
            dataset_id,
            table_id,
            selected_fields,
            row_restriction,
            max_streams,
            compression,
        )

    async def append_arrow(
        self,
        parent_table: str,
        arrow_ipc_bytes: Any,
        mode: str = "_default",
        *,
        columns: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        return self.sync.append_arrow(parent_table, arrow_ipc_bytes, mode, columns=columns)

    def cursor(
        self,
        *,
        session_id: str | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: Mapping[str, str] | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> NoReturn:
        """Reject cursor creation; the Arrow read path never opens a cursor."""
        _ = (
            session_id,
            destination_table,
            write_disposition,
            maximum_bytes_billed,
            job_timeout_ms,
            priority,
            labels,
            param_encoder,
            lazy_begin,
        )
        msg = "Arrow options client double does not serve cursors"
        raise AssertionError(msg)

    def close(self) -> None:
        self.sync.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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

    for base in (BaseSyncDriver, BaseAsyncDriver, SyncAdapterConfig, AsyncAdapterConfig):
        monkeypatch.setattr(base, "__init__", forbidden)
    predicate = TenantPredicate(table_alias="t", tenant_value="tenant")
    constructors: dict[str, Callable[[], Any]] = {
        "sync-driver": lambda: BigQuerySyncDriver(ForbiddenCore(), tenant_predicate=predicate),
        "async-driver": lambda: BigQueryAsyncDriver(ForbiddenCore(), tenant_predicate=predicate),
        "sync-config": lambda: BigQuerySyncConfig(tenant_predicate=predicate),
        "async-config": lambda: BigQueryAsyncConfig(tenant_predicate=predicate),
    }
    monkeypatch.setattr(bq_config_mod, "_merge_connection_config", forbidden)
    for constructor_type in (BigQuerySyncDriver, BigQueryAsyncDriver, BigQuerySyncConfig, BigQueryAsyncConfig):
        monkeypatch.setattr(constructor_type, "__setattr__", forbidden)
    with pytest.raises(NotSupportedError):
        constructors[kind]()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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


@pytest.mark.anyio
async def test_bigquery_execute_many_compiles_parameters_and_maps_arrow_dry_run_exceptions() -> None:
    """BigQuery drivers compile execute_many parameters and map native errors on select_to_arrow, load_from_arrow, and dry_run."""
    recorded_many: list[tuple[str, list[Any]]] = []

    class _ManyRecordingSyncDriver(SimulatedSyncCoreDriver):
        def execute_many(
            self,
            sql: str,
            parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]],
        ) -> int:
            recorded_many.append((sql, [dict(p) if isinstance(p, Mapping) else list(p) for p in parameter_sets]))
            return len(parameter_sets)

    class _ManyRecordingAsyncDriver(SimulatedAsyncCoreDriver):
        async def execute_many(
            self,
            sql: str,
            parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]],
        ) -> int:
            recorded_many.append((sql, [dict(p) if isinstance(p, Mapping) else list(p) for p in parameter_sets]))
            return len(parameter_sets)

    engine = InMemoryBigQueryEngine()
    sync_driver = BigQuerySyncDriver(_ManyRecordingSyncDriver(engine))
    sync_driver.execute_many(
        "INSERT INTO metrics (id, name, score) VALUES (?, ?, ?)",
        [(10, "ten", 1.5), (20, "twenty", 2.5)],
    )
    assert len(recorded_many) == 1
    compiled_sql, compiled_sets = recorded_many[0]
    assert "@" in compiled_sql
    assert "?" not in compiled_sql
    assert len(compiled_sets) == 2
    assert all(isinstance(item, dict) and len(item) == 3 for item in compiled_sets)
    assert list(compiled_sets[0].values()) == [10, "ten", 1.5]
    assert list(compiled_sets[1].values()) == [20, "twenty", 2.5]

    recorded_many.clear()
    async_driver = BigQueryAsyncDriver(_ManyRecordingAsyncDriver(engine))
    await async_driver.execute_many(
        "INSERT INTO metrics (id, name, score) VALUES (:id, :name, :score)",
        [
            {"id": 30, "name": "thirty", "score": 3.5},
            {"id": 40, "name": "forty", "score": 4.5},
        ],
    )
    assert len(recorded_many) == 1
    acompiled_sql, acompiled_sets = recorded_many[0]
    assert "@id" in acompiled_sql
    assert ":id" not in acompiled_sql
    assert acompiled_sets == [
        {"id": 30, "name": "thirty", "score": 3.5},
        {"id": 40, "name": "forty", "score": 4.5},
    ]

    class _FailingSyncCore(SimulatedSyncCoreDriver):
        def select_to_arrow(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            **_kwargs: Any,
        ) -> ArrowCursor:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

        def load_from_arrow(self, table_name: str, data: Any, **_kwargs: Any) -> int:
            _ = (table_name, data)
            raise BigQueryError("Permission denied on dataset")

        def dry_run(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> BigQueryDryRunResult:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

    class _FailingAsyncCore(SimulatedAsyncCoreDriver):
        async def select_to_arrow(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            **_kwargs: Any,
        ) -> ArrowCursor:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

        async def load_from_arrow(self, table_name: str, data: Any, **_kwargs: Any) -> int:
            _ = (table_name, data)
            raise BigQueryError("Permission denied on dataset")

        async def dry_run(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> BigQueryDryRunResult:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

    sample_tbl = pa.table({"id": [1], "name": ["x"], "score": [1.0]})
    failing_sync = BigQuerySyncDriver(_FailingSyncCore(engine))
    with pytest.raises(PermissionDeniedError):
        failing_sync.select_to_arrow("SELECT * FROM metrics")
    with pytest.raises(PermissionDeniedError):
        failing_sync.load_from_arrow("metrics", sample_tbl)
    with pytest.raises(PermissionDeniedError):
        failing_sync.dry_run("SELECT * FROM metrics")

    failing_async = BigQueryAsyncDriver(_FailingAsyncCore(engine))
    with pytest.raises(PermissionDeniedError):
        await failing_async.select_to_arrow("SELECT * FROM metrics")
    with pytest.raises(PermissionDeniedError):
        await failing_async.load_from_arrow("metrics", sample_tbl)
    with pytest.raises(PermissionDeniedError):
        await failing_async.dry_run("SELECT * FROM metrics")


@pytest.mark.parametrize("source_kind", ["kwargs", "mapping", "dsn", "config", "sync_adapter", "async_adapter"])
def test_resolve_bigquery_config_forwards_token_cache(source_kind: str) -> None:
    """Verify resolve_bigquery_config and BigQuery SQLSpec configs preserve shared token_cache instances."""
    cache = SyncGcpTokenCache(
        {"access_token": "sqlspec-bq-tok"},
        ["https://www.googleapis.com/auth/bigquery"],
        allow_ambient_adc=False,
    )
    if source_kind == "kwargs":
        resolved = resolve_bigquery_config(project_id="proj-a", dataset_id="ds_a", token_cache=cache)
        assert resolved.token_cache is cache
    elif source_kind == "mapping":
        resolved = resolve_bigquery_config({"project_id": "proj-a", "token_cache": cache})
        assert resolved.token_cache is cache
    elif source_kind == "dsn":
        resolved = resolve_bigquery_config("bigquery://proj-a/ds_a", token_cache=cache)
        assert resolved.token_cache is cache
    elif source_kind == "config":
        base_cfg = BigQueryConfig(project_id="proj-a", dataset_id="ds_a")
        resolved = resolve_bigquery_config(base_cfg, token_cache=cache)
        assert resolved.token_cache is cache
    elif source_kind == "sync_adapter":
        adapter_sync = BigQuerySyncConfig(project_id="proj-a", dataset_id="ds_a", token_cache=cache)
        assert adapter_sync.driver_config.token_cache is cache
    else:
        adapter_async = BigQueryAsyncConfig(project_id="proj-a", dataset_id="ds_a", token_cache=cache)
        assert adapter_async.driver_config.token_cache is cache


class _RecordingBigQuerySyncCursor:
    """PEP 249 cursor adapter recording calls onto `_RecordingBigQuerySyncNative`."""

    def __init__(self, driver: "_RecordingBigQuerySyncNative") -> None:
        self._driver = driver
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.query_metadata: dict[str, Any] | None = None
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, parameters: Any = None) -> None:
        self._driver.calls.append(("execute", (sql, parameters), {}))
        upper = sql.lstrip().upper()
        if upper.startswith(("SELECT", "WITH")):
            cols = list(self._driver.description_cols)
            raw_rows = self._driver.description_rows
            if not cols and raw_rows and isinstance(raw_rows[0], dict):
                cols = list(raw_rows[0].keys())
            self.description = tuple((str(col), None, None, None, None, None, None) for col in cols)
            self._rows = [
                tuple(row.get(col) for col in cols) if isinstance(row, dict) else tuple(row) for row in raw_rows
            ]
            self.rowcount = len(self._rows)
        else:
            self.description = None
            self._rows = []
            self.rowcount = 1
        self.query_metadata = dict(self._driver.last_query_metadata)

    def executemany(self, sql: str, seq_of_parameters: Any) -> None:
        batch = list(seq_of_parameters or [])
        self._driver.calls.append(("executemany", (sql, batch), {}))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        self.query_metadata = dict(self._driver.last_query_metadata)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        self._rows.clear()


class _RecordingBigQueryAsyncCursor:
    """Async PEP 249 cursor adapter recording calls onto `_RecordingBigQueryAsyncNative`."""

    def __init__(self, driver: "_RecordingBigQueryAsyncNative") -> None:
        self._driver = driver
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.query_metadata: dict[str, Any] | None = None
        self._rows: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, parameters: Any = None) -> None:
        self._driver.calls.append(("execute", (sql, parameters), {}))
        upper = sql.lstrip().upper()
        if upper.startswith(("SELECT", "WITH")):
            cols = list(self._driver.description_cols)
            raw_rows = self._driver.description_rows
            if not cols and raw_rows and isinstance(raw_rows[0], dict):
                cols = list(raw_rows[0].keys())
            self.description = tuple((str(col), None, None, None, None, None, None) for col in cols)
            self._rows = [
                tuple(row.get(col) for col in cols) if isinstance(row, dict) else tuple(row) for row in raw_rows
            ]
            self.rowcount = len(self._rows)
        else:
            self.description = None
            self._rows = []
            self.rowcount = 1
        self.query_metadata = dict(getattr(self._driver, "last_query_metadata", {}))

    async def executemany(self, sql: str, seq_of_parameters: Any) -> None:
        batch = list(seq_of_parameters or [])
        self._driver.calls.append(("executemany", (sql, batch), {}))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        self.query_metadata = dict(getattr(self._driver, "last_query_metadata", {}))

    async def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    async def close(self) -> None:
        self._rows.clear()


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
    """Offline async double simulating `AsyncBigQueryDriver` calls for SQLSpec adapter verification."""

    def __init__(self) -> None:
        self.project_id = "proj-async"
        self.dataset_id = "ds_async"
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.description_rows: list[Any] = []
        self.description_cols: list[str] = []
        self.select_rows: list[dict[str, Any]] = []
        self.closed = False
        self._session_id: str | None = None
        self._in_transaction: bool = False
        self._client: Any = None

    async def close(self) -> None:
        self.closed = True

    def cursor(self) -> _RecordingBigQueryAsyncCursor:
        return _RecordingBigQueryAsyncCursor(self)

    def _after_query(self, metadata: dict[str, Any]) -> None:
        self.last_query_metadata = dict(metadata)

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute", (sql, parameters), dict(kwargs)))
        return 1

    async def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        batch = list(param_sets or [])
        self.calls.append(("execute_many", (sql, batch), dict(kwargs)))
        return len(batch)

    async def execute_script(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("execute_script", (sql, parameters), dict(kwargs)))
        return [{"ok": True}]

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
        return ArrowCursor.from_rows([{"id": 2, "label": "async"}], threshold_rows=1)

    async def load_from_arrow(self, table: str, payload: bytes, **kwargs: Any) -> int:
        self.calls.append(("load_from_arrow", (table, len(payload)), dict(kwargs)))
        return 4

    async def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
        self.calls.append(("dry_run", (sql, parameters), {}))
        return BigQueryDryRunResult(total_bytes_processed=4096, total_bytes_billed=4096, cache_hit=True)


def test_bigquery_pep562_exports_and_zero_sdk_import_isolation() -> None:
    """Verify BigQuery adapter config import does not eagerly load `pyarrow` or `google.adk`."""
    probe = (
        "import sys; "
        "import vertebra.extensions.sqlspec.adapters.bigquery as bq; "
        "cfg = bq.BigQuerySyncConfig(project_id='p', dataset_id='d'); "
        "assert cfg.project_id == 'p'; "
        "assert 'pyarrow' not in sys.modules; "
        "assert 'google.adk' not in sys.modules"
    )
    proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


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


def test_bigquery_sync_driver_zero_row_arrow_object_table_and_dry_run() -> None:
    """Verify zero-row metadata preservation, compound script routing, Arrow APIs, and ObjectTable RPCs."""
    native = _RecordingBigQuerySyncNative()
    native.description_rows = []
    native.description_cols = ["id", "title"]
    cfg = BigQuerySyncConfig(project_id="proj-test", dataset_id="ds_test", connection_instance=native)

    with cfg.provide_session() as driver:
        res = driver.execute("SELECT id, title FROM items WHERE id = @id", {"id": 5})
        assert res.data == []
        assert res.column_names == ["id", "title"]

        compound_sql = "DECLARE v INT64 DEFAULT 1; BEGIN SELECT v; END;"
        script_res = driver.execute_script(compound_sql)
        assert script_res.total_statements == 1
        assert script_res.successful_statements == 1
        assert native.calls[-1][0] == "execute"
        assert native.calls[-1][1][0] == compound_sql

        arrow_res = driver.select_to_arrow(
            "SELECT id, label FROM items",
            selected_fields=["id", "label"],
            max_streams=2,
            threshold_rows=10,
        )
        assert isinstance(arrow_res.data, pa.Table)
        assert arrow_res.rows_affected == 1
        assert native.calls[-1][0] == "select_to_arrow"
        assert native.calls[-1][2] == {
            "threshold_rows": 10,
            "selected_fields": ["id", "label"],
            "max_streams": 2,
        }

        tbl = pa.table({"id": [1, 2], "name": ["a", "b"]})
        job = driver.load_from_arrow("`proj-test`.`ds_test`.`items`", tbl, overwrite=True)
        assert job.telemetry is not None
        assert job.telemetry["rows_processed"] == 3
        assert native.calls[-1][0] == "load_from_arrow"
        assert native.calls[-1][2] == {"mode": "PENDING", "write_disposition": "WRITE_TRUNCATE"}

        dry = driver.dry_run("SELECT 1")
        assert dry.total_bytes_processed == 2048

        ot_cfg = ObjectTableConfig(
            table_name="`proj-test`.`ds_test`.`assets`",
            connection_id="us.conn",
            uris=("gs://bkt/*",),
        )
        driver.create_object_table(ot_cfg)
        refs = driver.list_object_table_refs(ot_cfg, limit=5)
        assert len(refs) == 1
        artifact_ref = object_ref_to_artifact_reference(refs[0])
        assert isinstance(artifact_ref, ArtifactReference)
        assert artifact_ref.uri == "gs://bkt/obj.json"
        assert artifact_ref.version == 7

        with pytest.raises(NotImplementedError):
            driver.create_savepoint("sp_unsupported")


@pytest.mark.anyio
async def test_bigquery_async_driver_dispatch_and_arrow() -> None:
    """Verify `BigQueryAsyncDriver` query dispatch, Arrow I/O, and dry-run delegation."""
    native = _RecordingBigQueryAsyncNative()
    native.description_rows = [{"id": 2}]
    native.description_cols = ["id"]
    cfg = BigQueryAsyncConfig(project_id="proj-async", dataset_id="ds_async", connection_instance=native)

    async with cfg.provide_session() as driver:
        assert isinstance(driver, BigQueryAsyncDriver)
        res = await driver.execute("SELECT id FROM items WHERE id = @id", {"id": 2})
        assert res.get_data() == [{"id": 2}]

        arrow_res = await driver.select_to_arrow("SELECT id FROM items", max_streams=1)
        assert isinstance(arrow_res.data, pa.Table)
        assert arrow_res.rows_affected == 1

        load_job = await driver.load_from_arrow("items", pa.table({"id": [1]}))
        assert load_job.telemetry is not None
        assert load_job.telemetry["rows_processed"] == 4
        assert native.calls[-1][2] == {"mode": "PENDING", "write_disposition": "WRITE_APPEND"}

        dry = await driver.dry_run("SELECT 1")
        assert dry.cache_hit is True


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


def test_bigquery_stores_adk_artifacts_events_and_litestar() -> None:
    """Verify BigQuery ADK, Artifact (`ArtifactReference`), EventQueue, and Litestar DDL & store flows."""
    from vertebra.extensions.sqlspec.adapters.bigquery.adk import (
        BigQuerySyncADKMemoryStore,
        BigQuerySyncADKStore,
    )

    native = _RecordingBigQuerySyncNative()
    backend = ObjectStoreBackend("memory://")
    cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
        extension_config={
            "adk": {"enable_memory": True, "memory_use_fts": True},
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
    ev_stmts = events_store.create_statements()
    assert any("PARTITION BY DATE(available_at)" in s and "CLUSTER BY" in s for s in ev_stmts)

    lit_store = BigQueryLitestarStore(cfg)
    lit_ddl = lit_store._table_ddl()
    assert "BYTES NOT NULL" in lit_ddl
    assert "PARTITION BY DATE(expires_at)" in lit_ddl
    assert lit_store._drop_table_sql() == ["DROP TABLE IF EXISTS `proj-test`.`ds_test`.`litestar_session`"]

    asyncio.run(lit_store.create_table())
    asyncio.run(lit_store.set("sid-1", b"val-bytes", expires_in=timedelta(seconds=30)))
    assert any("MERGE" in call[1][0] for call in native.calls if call[0] == "execute")

    art_store = BigQuerySyncADKArtifactStore(cfg, storage_backend=backend)
    saved_ref = art_store.save_artifact_object("app1", "user1", "notes.txt", b"hello-bq", mime_type="text/plain")
    assert isinstance(saved_ref, ArtifactReference)
    assert saved_ref.size == 8
    stored_keys = backend.list_objects_sync()
    assert len(stored_keys) == 1
    assert backend.read_bytes_sync(stored_keys[0]) == b"hello-bq"

    converted_ref = BigQuerySyncADKArtifactStore.to_artifact_reference(
        ObjectRef(
            uri="gs://bucket/app1/user1/report.pdf",
            version="2",
            content_type="application/pdf",
            size=128,
            updated="2026-11-16T00:00:00Z",
        )
    )
    assert isinstance(converted_ref, ArtifactReference)
    assert converted_ref.uri == "gs://bucket/app1/user1/report.pdf"
    assert converted_ref.version == 2

    mem_store = BigQuerySyncADKMemoryStore(cfg)
    vec_sql, vec_params = mem_store.build_vector_search_sql(app_name="app1", user_id="user1", top_k=5)
    assert "VECTOR_SEARCH" in vec_sql
    assert vec_params["app_name"] == "app1"
    fts_sql, fts_params = mem_store.build_fts_search_sql(app_name="app1", user_id="user1", query="memory", top_k=5)
    assert "SEARCH(" in fts_sql
    assert "memory" in fts_params.values()
    native.calls.clear()
    adk_store = BigQuerySyncADKStore(cfg)
    adk_store.create_tables()
    assert sum(1 for call in native.calls if call[0] == "execute" and "CREATE TABLE IF NOT EXISTS" in call[1][0]) == 5


@pytest.mark.parametrize("method_name", ["select_to_arrow", "load_from_arrow"])
def test_bigquery_missing_pyarrow_raises_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
) -> None:
    """Verify Arrow methods raise `MissingDependencyError` naming `extra='arrow'` when `pyarrow` is absent."""
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    sync_cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=_RecordingBigQuerySyncNative(),
    )
    async_cfg = BigQueryAsyncConfig(
        project_id="proj-async",
        dataset_id="ds_async",
        connection_instance=_RecordingBigQueryAsyncNative(),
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


def test_bigquery_sessions_create_distinct_drivers_and_mark_closed() -> None:
    """Verify repeated `provide_session` entries yield fresh drivers and mark exited drivers closed."""
    sync_native = _RecordingBigQuerySyncNative()
    sync_cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=sync_native,
        driver_features={"reset_session_on_release": True},
    )

    with sync_cfg.provide_session(statement_config=default_statement_config()) as driver_one:
        active_conn_one: object = driver_one.connection
        assert active_conn_one is sync_native
    closed_conn_one: object = driver_one.connection
    assert not closed_conn_one
    assert repr(driver_one.connection) == "<ClosedConnection>"

    with sync_cfg.provide_session() as driver_two:
        assert driver_two is not driver_one
        active_conn_two: object = driver_two.connection
        assert active_conn_two is sync_native
    closed_conn_two: object = driver_two.connection
    assert not closed_conn_two
    assert repr(driver_two.connection) == "<ClosedConnection>"
    assert sync_native.calls == []

    with sync_cfg.provide_connection("ignored-arg", custom_flag=True) as conn:
        assert conn is sync_native

    async_native = _RecordingBigQueryAsyncNative()
    async_cfg = BigQueryAsyncConfig(
        project_id="proj-async",
        dataset_id="ds_async",
        connection_instance=async_native,
        reset_session_on_release=True,
    )

    async def _verify_async() -> None:
        async with async_cfg.provide_session(statement_config=default_statement_config()) as a_one:
            active_a_one: object = a_one.connection
            assert active_a_one is async_native
        closed_a_one: object = a_one.connection
        assert not closed_a_one
        assert repr(a_one.connection) == "<ClosedConnection>"

        async with async_cfg.provide_session() as a_two:
            assert a_two is not a_one
            active_a_two: object = a_two.connection
            assert active_a_two is async_native
        closed_a_two: object = a_two.connection
        assert not closed_a_two
        assert repr(a_two.connection) == "<ClosedConnection>"
        assert async_native.calls == []

        async with async_cfg.provide_connection("ignored-arg", custom_flag=True) as a_conn:
            assert a_conn is async_native

    asyncio.run(_verify_async())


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
    session_id_after: str | None = sync_native._session_id
    in_tx_after: bool = sync_native._in_transaction
    assert session_id_after is None
    assert in_tx_after is False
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
    replica_spec: str | dict[str, Any],
    expected_project: str,
    expected_dataset: str | None,
) -> None:
    """Verify `replicas=` configures derived replica pools and rejects boolean `replicas=True`."""
    sync_primary = BigQuerySyncConfig(
        project_id="primary-proj",
        dataset_id="ds_primary",
        replicas=[replica_spec],
    )
    assert "default" in sync_primary.replica_groups
    replica_cfg = sync_primary.replica_groups["default"].specs[0].config
    assert isinstance(replica_cfg, BigQuerySyncConfig)
    assert replica_cfg.is_replica is True
    assert replica_cfg.project_id == expected_project
    assert replica_cfg.dataset_id == expected_dataset

    async_primary = BigQueryAsyncConfig(
        project_id="primary-proj",
        dataset_id="ds_primary",
        replicas=[replica_spec],
    )
    assert "default" in async_primary.replica_groups
    async_replica = async_primary.replica_groups["default"].specs[0].config
    assert isinstance(async_replica, BigQueryAsyncConfig)
    assert async_replica.is_replica is True
    assert async_replica.project_id == expected_project
    assert async_replica.dataset_id == expected_dataset

    with pytest.raises((ImproperConfigurationError, SQLSpecImproperConfigurationError)):
        BigQuerySyncConfig(project_id="primary-proj", dataset_id="ds_primary", replicas=True)


def test_bigquery_select_to_storage_native_export_and_streaming() -> None:
    """Verify `select_to_storage` uses native `EXPORT DATA` for GCS and streams local destinations."""
    native = _RecordingBigQuerySyncNative()
    native.select_rows = [{"id": 1, "label": "row-1"}]
    native.description_rows = [{"id": 1, "label": "row-1"}]
    native.description_cols = ["id", "label"]
    cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
        driver_features={"native_export_connection": "proj-test.us.conn1"},
    )
    with cfg.provide_session() as driver:
        gcs_job = driver.select_to_storage("SELECT id, label FROM items", "gs://my-bucket/out/*.parquet")
        assert gcs_job.telemetry is not None
        assert gcs_job.telemetry["extra"] == {"native_export": True}
        assert native.calls[-1][0] == "execute"
        assert "EXPORT DATA" in native.calls[-1][1][0]
        assert "gs://my-bucket/out/*.parquet" in native.calls[-1][1][0]

        s3_job = driver.select_to_storage(
            "SELECT id, label FROM items",
            "s3://my-bucket/out/*.csv",
            format_hint="csv",
        )
        assert s3_job.telemetry is not None
        assert "WITH CONNECTION `proj-test.us.conn1`" in native.calls[-1][1][0]

        local_backend = ObjectStoreBackend("memory://")
        stream_job = driver.select_to_storage(
            "SELECT id, label FROM items",
            "memory://local-export/items.parquet",
            format_hint="parquet",
        )
        assert stream_job.telemetry is not None
        assert local_backend is not None

    async_native = _RecordingBigQueryAsyncNative()
    async_native.select_rows = [{"id": 2, "label": "async-row"}]
    async_native.description_rows = [{"id": 2, "label": "async-row"}]
    async_native.description_cols = ["id", "label"]
    async_cfg = BigQueryAsyncConfig(
        project_id="proj-async",
        dataset_id="ds_async",
        connection_instance=async_native,
    )

    async def _run_async_storage() -> None:
        async with async_cfg.provide_session() as a_driver:
            a_gcs = await a_driver.select_to_storage("SELECT id FROM items", "gcs://bkt/part-*.parquet")
            assert a_gcs.telemetry is not None
            assert a_gcs.telemetry["extra"] == {"native_export": True}
            assert "gs://bkt/part-*.parquet" in async_native.calls[-1][1][0]

            a_local = await a_driver.select_to_storage(
                "SELECT id, label FROM items",
                "memory://async-export/items.parquet",
                format_hint="parquet",
            )
            assert a_local.telemetry is not None

    asyncio.run(_run_async_storage())


class _CountingBigQueryCursor:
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
        self._initial_rows = list(rows or [])
        self._rows: list[tuple[Any, ...]] = []
        self._initial_description = description
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self._initial_rowcount = rowcount
        self.rowcount: int = -1
        self._initial_metadata = dict(query_metadata) if query_metadata is not None else None
        self.query_metadata: dict[str, Any] | None = None
        self._error = error
        self.execute_calls: list[tuple[str, Any]] = []
        self.executemany_calls: list[tuple[str, list[Any]]] = []
        self.fetchall_calls: int = 0
        self.close_calls: int = 0

    def execute(self, sql: str, params: Any = None) -> None:
        self.execute_calls.append((sql, params))
        if self._error is not None:
            raise self._error
        self.description = self._initial_description
        self._rows = list(self._initial_rows)
        self.rowcount = len(self._rows) if self.description is not None else self._initial_rowcount
        self.query_metadata = dict(self._initial_metadata) if self._initial_metadata is not None else None

    def executemany(self, sql: str, seq_of_params: Any) -> None:
        batch = list(seq_of_params)
        self.executemany_calls.append((sql, batch))
        if self._error is not None:
            raise self._error
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        self.query_metadata = dict(self._initial_metadata) if self._initial_metadata is not None else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        self.fetchall_calls += 1
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        self.close_calls += 1


class _AsyncCountingBigQueryCursor:
    """Async counting PEP 249 cursor mirroring `_CountingBigQueryCursor`."""

    def __init__(
        self,
        *,
        rows: list[tuple[Any, ...]] | None = None,
        description: tuple[tuple[Any, ...], ...] | None = None,
        rowcount: int = 0,
        query_metadata: dict[str, Any] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self._inner = _CountingBigQueryCursor(
            rows=rows,
            description=description,
            rowcount=rowcount,
            query_metadata=query_metadata,
            error=error,
        )

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        return self._inner.description

    @property
    def rowcount(self) -> int:
        return self._inner.rowcount

    @property
    def query_metadata(self) -> dict[str, Any] | None:
        return self._inner.query_metadata

    @property
    def execute_calls(self) -> list[tuple[str, Any]]:
        return self._inner.execute_calls

    @property
    def executemany_calls(self) -> list[tuple[str, list[Any]]]:
        return self._inner.executemany_calls

    @property
    def fetchall_calls(self) -> int:
        return self._inner.fetchall_calls

    @property
    def close_calls(self) -> int:
        return self._inner.close_calls

    async def execute(self, sql: str, params: Any = None) -> None:
        self._inner.execute(sql, params)

    async def executemany(self, sql: str, seq_of_params: Any) -> None:
        self._inner.executemany(sql, seq_of_params)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._inner.fetchall()

    async def close(self) -> None:
        self._inner.close()


class _CountingBigQueryConnection:
    """Connection double yielding counting cursors and recording `_after_query` metadata updates."""

    def __init__(
        self,
        *,
        asynchronous: bool = False,
        rows: list[tuple[Any, ...]] | None = None,
        description: tuple[tuple[Any, ...], ...] | None = None,
        rowcount: int = 0,
        query_metadata: dict[str, Any] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self._asynchronous = asynchronous
        self._rows = rows
        self._description = description
        self._rowcount = rowcount
        self._query_metadata = query_metadata
        self._error = error
        self.cursors: list[_CountingBigQueryCursor | _AsyncCountingBigQueryCursor] = []
        self.last_query_metadata: dict[str, Any] = {}

    def cursor(self) -> _CountingBigQueryCursor | _AsyncCountingBigQueryCursor:
        cur: _CountingBigQueryCursor | _AsyncCountingBigQueryCursor
        if self._asynchronous:
            cur = _AsyncCountingBigQueryCursor(
                rows=self._rows,
                description=self._description,
                rowcount=self._rowcount,
                query_metadata=self._query_metadata,
                error=self._error,
            )
        else:
            cur = _CountingBigQueryCursor(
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_bigquery_native_cursor_cache_hit_rows_and_cost_metadata(mode: str) -> None:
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
    if mode == "sync":
        driver = BigQuerySyncDriver(conn)
        first = driver.select("SELECT 1 AS a")
        second = driver.select("SELECT 1 AS a")
    else:

        async def _run() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
            driver = BigQueryAsyncDriver(conn)
            r1 = await driver.select("SELECT 1 AS a")
            r2 = await driver.select("SELECT 1 AS a")
            return r1, r2

        first, second = asyncio.run(_run())

    assert first == [{"a": 1}]
    assert second == [{"a": 1}]
    assert len(conn.cursors) == 2
    second_cursor = conn.cursors[1]
    assert len(second_cursor.execute_calls) == 1
    assert second_cursor.fetchall_calls == 1
    assert second_cursor.close_calls == 1
    assert conn.last_query_metadata == metadata


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_bigquery_native_cursor_dml_execute_many_and_script(mode: str) -> None:
    """Verify UPDATE rowcount, execute_many batching, and two-statement execute_script on native cursor."""
    dml_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"), rowcount=5)
    many_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"))
    script_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"))

    if mode == "sync":
        dml_res = BigQuerySyncDriver(dml_conn).execute(
            "UPDATE items SET active = @a WHERE id = @id", {"a": True, "id": 1}
        )
        many_res = BigQuerySyncDriver(many_conn).execute_many(
            "INSERT INTO items (id) VALUES (@id)",
            [{"id": 1}, {"id": 2}, {"id": 3}],
        )
        script_res = BigQuerySyncDriver(script_conn).execute_script("SELECT 1; SELECT 2;")
    else:

        async def _run() -> tuple[Any, Any, Any]:
            r1 = await BigQueryAsyncDriver(dml_conn).execute(
                "UPDATE items SET active = @a WHERE id = @id", {"a": True, "id": 1}
            )
            r2 = await BigQueryAsyncDriver(many_conn).execute_many(
                "INSERT INTO items (id) VALUES (@id)",
                [{"id": 1}, {"id": 2}, {"id": 3}],
            )
            r3 = await BigQueryAsyncDriver(script_conn).execute_script("SELECT 1; SELECT 2;")
            return r1, r2, r3

        dml_res, many_res, script_res = asyncio.run(_run())

    assert dml_res.rows_affected == 5
    assert many_res.rows_affected == 3
    assert len(many_conn.cursors[0].executemany_calls) == 1
    assert script_res.total_statements == 2
    assert script_res.successful_statements == 2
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


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_bigquery_native_cursor_invalid_query_maps_to_sql_parsing_error(mode: str) -> None:
    """Syntax error BigQueryError raised by the native cursor maps to SQLParsingError."""
    err = BigQueryError("HTTP 400: Syntax error: Unexpected identifier SELEC")
    conn = _CountingBigQueryConnection(asynchronous=(mode == "async"), error=err)
    if mode == "sync":
        with pytest.raises(SQLParsingError):
            BigQuerySyncDriver(conn).execute("SELEC 1")
    else:

        async def _run() -> None:
            await BigQueryAsyncDriver(conn).execute("SELEC 1")

        with pytest.raises(SQLParsingError):
            asyncio.run(_run())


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
            "UPDATE items SET active = TRUE WHERE id = 1",
            "dml",
            None,
            None,
            5,
            id="update",
        ),
    ],
)
def test_bigquery_cache_hit_makes_one_adapter_call_and_one_cursor(
    mode: str,
    sql: str,
    kind: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """A cached BigQuery statement invokes one adapter callable and opens and closes one cursor."""
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=rows,
        description=description,
        rowcount=rowcount,
    )
    if mode == "sync":
        adapter: Any = BigQuerySyncDriver(conn)
        counts = _instrument_bigquery_cache_hit_state(adapter, asynchronous=False)
        adapter.execute(sql)
        conn.cursors.clear()
        counts["fetch"] = 0
        counts["dml"] = 0
        adapter.execute(sql)
    else:
        adapter = BigQueryAsyncDriver(conn)
        counts = _instrument_bigquery_cache_hit_state(adapter, asynchronous=True)

        async def _run() -> None:
            await adapter.execute(sql)
            conn.cursors.clear()
            counts["fetch"] = 0
            counts["dml"] = 0
            await adapter.execute(sql)

        asyncio.run(_run())

    expected_other = "dml" if kind == "fetch" else "fetch"
    assert counts[kind] == 1
    assert counts[expected_other] == 0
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
            "UPDATE items SET active = TRUE WHERE id = 1",
            None,
            None,
            5,
            id="update",
        ),
    ],
)
def test_bigquery_cache_hit_result_matches_method_path(
    mode: str,
    sql: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """Cached BigQuery executor results match the method path across selects, empty selects, and DML."""
    fast_conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=rows,
        description=description,
        rowcount=rowcount,
    )
    method_conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=rows,
        description=description,
        rowcount=rowcount,
    )
    if mode == "sync":
        fast_adapter: Any = BigQuerySyncDriver(fast_conn)
        method_adapter: Any = BigQuerySyncDriver(method_conn)
        method_adapter.set_cached_statement_executor(None)
        fast_adapter.execute(sql)
        method_adapter.execute(sql)
        fast_res = fast_adapter.execute(sql)
        method_res = method_adapter.execute(sql)
    else:
        fast_adapter = BigQueryAsyncDriver(fast_conn)
        method_adapter = BigQueryAsyncDriver(method_conn)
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
def test_bigquery_cache_hit_records_query_metadata(mode: str) -> None:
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
    if mode == "sync":
        adapter: Any = BigQuerySyncDriver(conn)
        adapter.execute("SELECT 1 AS a")
        conn.last_query_metadata.clear()
        adapter.execute("SELECT 1 AS a")
    else:
        adapter = BigQueryAsyncDriver(conn)

        async def _run() -> None:
            await adapter.execute("SELECT 1 AS a")
            conn.last_query_metadata.clear()
            await adapter.execute("SELECT 1 AS a")

        asyncio.run(_run())

    assert conn.last_query_metadata == metadata


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_bigquery_cache_hit_error_records_no_metadata_and_matches_method_path(mode: str) -> None:
    """Failed cached BigQuery runs map errors identically, record no metadata, and close the cursor."""
    native_error = BigQueryError("HTTP 400: Syntax error: Unexpected identifier SELEC")
    metadata = {
        "job_id": "job-bq-ok",
        "total_bytes_billed": 10,
        "cache_hit": False,
    }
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
    sql = "SELECT 1 AS a"

    if mode == "sync":
        fast_adapter: Any = BigQuerySyncDriver(fast_conn)
        method_adapter: Any = BigQuerySyncDriver(method_conn)
        method_adapter.set_cached_statement_executor(None)
        fast_adapter.execute(sql)
        method_adapter.execute(sql)
        fast_conn.last_query_metadata.clear()
        method_conn.last_query_metadata.clear()
        fast_conn._error = native_error
        method_conn._error = native_error
        with pytest.raises(SQLParsingError) as fast_exc:
            fast_adapter.execute(sql)
        with pytest.raises(SQLParsingError) as method_exc:
            method_adapter.execute(sql)
    else:
        fast_adapter = BigQueryAsyncDriver(fast_conn)
        method_adapter = BigQueryAsyncDriver(method_conn)
        method_adapter.set_cached_statement_executor(None)

        async def _run() -> tuple[BaseException, BaseException]:
            await fast_adapter.execute(sql)
            await method_adapter.execute(sql)
            fast_conn.last_query_metadata.clear()
            method_conn.last_query_metadata.clear()
            fast_conn._error = native_error
            method_conn._error = native_error
            with pytest.raises(SQLParsingError) as f_exc:
                await fast_adapter.execute(sql)
            with pytest.raises(SQLParsingError) as m_exc:
                await method_adapter.execute(sql)
            return f_exc.value, m_exc.value

        fast_val, method_val = asyncio.run(_run())
        assert type(fast_val) is type(method_val)
        assert fast_val.__cause__ is native_error
        assert fast_conn.last_query_metadata == {}
        assert fast_conn.cursors[-1].close_calls == 1
        return

    assert type(fast_exc.value) is type(method_exc.value)
    assert fast_exc.value.__cause__ is native_error
    assert fast_conn.last_query_metadata == {}
    assert fast_conn.cursors[-1].close_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_bigquery_cache_hit_not_registered_without_cursor(
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BigQuery adapters route cached runs through with_cursor when connection provides no cursor at init."""

    class _NoCursorBigQueryConnection:
        pass

    conn: Any = _NoCursorBigQueryConnection()
    adapter_cls: type[Any] = BigQuerySyncDriver if mode == "sync" else BigQueryAsyncDriver
    adapter: Any = adapter_cls(conn)
    backing = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    conn.cursor = backing.cursor

    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)

    if mode == "sync":
        adapter.execute("SELECT 1 AS a")
        with_cursor_calls = 0
        cached = adapter.execute("SELECT 1 AS a")
    else:

        async def _run() -> Any:
            nonlocal with_cursor_calls
            await adapter.execute("SELECT 1 AS a")
            with_cursor_calls = 0
            return await adapter.execute("SELECT 1 AS a")

        cached = asyncio.run(_run())

    assert with_cursor_calls == 1
    assert cached.all() == [{"a": 1}]


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_bigquery_resolve_last_inserted_id_returns_none(mode: str) -> None:
    """BigQuery drivers override resolve_last_inserted_id to return None matching dispatch_execute."""
    conn = _CountingBigQueryConnection(asynchronous=(mode == "async"))
    adapter: Any = BigQuerySyncDriver(conn) if mode == "sync" else BigQueryAsyncDriver(conn)
    assert adapter.resolve_last_inserted_id(FakeCursorWithRowId()) is None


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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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
            resp: dict[str, Any] = {
                "jobComplete": True,
                "jobReference": {"projectId": "test-proj", "jobId": job_id, "location": "US"},
                "schema": {"fields": []},
                "rows": [],
                "totalRows": "0",
                "numDmlAffectedRows": "1",
            }
            self._send_json(200, resp)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            body = json.loads(raw_body) if raw_body else {}
            requests_log.append({"method": "POST", "path": self.path, "body": body})
            query_cfg = body.get("configuration", {}).get("query", {})
            sql = str(query_cfg.get("query") or body.get("query") or "")
            create_session = bool(query_cfg.get("createSession") or body.get("createSession"))
            conn_props = query_cfg.get("connectionProperties") or body.get("connectionProperties") or []
            session_id = None
            for prop in conn_props:
                if prop.get("key") == "session_id":
                    session_id = prop.get("value")
            nonlocal session_counter
            if create_session and not session_id:
                session_counter += 1
                session_id = f"bq-session-{session_counter}"
            job_id = f"job-{len(requests_log)}"
            resp: dict[str, Any] = {
                "jobComplete": True,
                "jobReference": {"projectId": "test-proj", "jobId": job_id, "location": "US"},
                "totalBytesProcessed": "1024",
                "cacheHit": False,
            }
            if session_id:
                if self.path.rstrip("/").endswith("/jobs"):
                    resp["statistics"] = {"sessionInfo": {"sessionId": session_id}}
                else:
                    resp["sessionInfo"] = {"sessionId": session_id}
            if sql.lstrip().upper().startswith("SELECT"):
                resp["schema"] = {
                    "fields": [
                        {"name": "id", "type": "INT64", "mode": "NULLABLE"},
                        {"name": "name", "type": "STRING", "mode": "NULLABLE"},
                    ]
                }
                resp["rows"] = [{"f": [{"v": "1"}, {"v": "alpha"}]}, {"f": [{"v": "2"}, {"v": "beta"}]}]
                resp["totalRows"] = "2"
            else:
                resp["schema"] = {"fields": []}
                resp["rows"] = []
                resp["totalRows"] = "0"
                resp["numDmlAffectedRows"] = "1"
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

            stack_res = await settle(
                mode,
                driver.execute_stack(
                    StatementStack().push_execute("SELECT id FROM metrics"),
                    tenant_id="tenant-c",
                ),
            )
            assert len(stack_res) == 1
            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            assert any(
                (cfg := body.get("configuration", {}).get("query", body)).get("query")
                == f"SET {expected_var} = @tenant_id"
                and cfg["queryParameters"][0]["parameterValue"]["value"] == "tenant-c"
                for body in post_bodies
            )

            many_res = await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO metrics (id, name, score) VALUES (@id, @name, @score)",
                    [{"id": 3, "name": "gamma", "score": 7.5}],
                    tenant_id="tenant-d",
                ),
            )
            assert many_res.rows_affected == 1
            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            assert any(
                (cfg := body.get("configuration", {}).get("query", body)).get("query")
                == f"SET {expected_var} = @tenant_id"
                and cfg["queryParameters"][0]["parameterValue"]["value"] == "tenant-d"
                for body in post_bodies
            )

            script_res = await settle(
                mode,
                driver.execute_script(
                    "SELECT id FROM metrics; SELECT name FROM metrics",
                    tenant_id="tenant-e",
                ),
            )
            assert script_res.rows_affected >= 0
            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            assert any(
                (cfg := body.get("configuration", {}).get("query", body)).get("query")
                == f"SET {expected_var} = @tenant_id"
                and cfg["queryParameters"][0]["parameterValue"]["value"] == "tenant-e"
                for body in post_bodies
            )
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_pending_tenant_id_cleared_on_prepare_and_cursor_open_errors(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exceptions during prepare_statement or with_cursor setup must clear _pending_tenant_id."""
    from vertebra.extensions.sqlspec.adapters.bigquery import driver as bq_driver_mod

    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedSyncCoreDriver(engine) if mode == "sync" else SimulatedAsyncCoreDriver(engine)
    driver: Any = (
        BigQuerySyncDriver(core, driver_features={"session_enabled": True})
        if mode == "sync"
        else BigQueryAsyncDriver(core, driver_features={"session_enabled": True})
    )

    base_cls: type[Any] = BaseSyncDriver if mode == "sync" else BaseAsyncDriver

    def _fail_prepare(*_args: Any, **_kwargs: Any) -> NoReturn:
        raise ValueError("prepare boom")

    with monkeypatch.context() as mp:
        mp.setattr(base_cls, "prepare_statement", _fail_prepare)
        with pytest.raises(ValueError, match="prepare boom"):
            driver.prepare_statement("SELECT 1", kwargs={"tenant_id": "tenant-leaked"})
        assert driver._pending_tenant_id is None

    bad_driver: Any = (
        BigQuerySyncDriver(core, driver_features={"session_enabled": True, "tenant_session_key": "123bad"})
        if mode == "sync"
        else BigQueryAsyncDriver(core, driver_features={"session_enabled": True, "tenant_session_key": "123bad"})
    )
    bad_driver._pending_tenant_id = "tenant-leaked"
    with pytest.raises(ImproperConfigurationError, match="Invalid BigQuery tenant_session_key"):
        if mode == "sync":
            with bad_driver.with_cursor(core):
                pass
        else:
            async with bad_driver.with_cursor(core):
                pass
    assert bad_driver._pending_tenant_id is None

    def _fail_open_cursor(*_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError("open cursor boom")

    with monkeypatch.context() as mp:
        mp.setattr(bq_driver_mod, "_open_cursor", _fail_open_cursor)
        driver._pending_tenant_id = "tenant-leaked"
        with pytest.raises(RuntimeError, match="open cursor boom"):
            if mode == "sync":
                with driver.with_cursor(core):
                    pass
            else:
                async with driver.with_cursor(core):
                    pass
        assert driver._pending_tenant_id is None

    await settle(mode, driver.select("SELECT 1 AS ok"))
    assert not any("tenant_id" in sql for sql in engine.executed_sql)
