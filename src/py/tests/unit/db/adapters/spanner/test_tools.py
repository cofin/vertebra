"""Unit tests for SpannerToolProvider and joint GCP database tool governance."""

import importlib
import threading
from collections.abc import Sequence
from typing import Any

import pytest

import vertebra._bigquery as bigquery_native
import vertebra._spanner as spanner_native
import vertebra.agent as vertebra_agent
from tests.unit.db.adapters.bigquery._doubles import AsyncBigQueryToolClient, BigQueryToolClient
from tests.unit.db.adapters.spanner._doubles import (
    ClosableFakeSpannerClient,
    FakeAsyncReadWriteTransaction,
    FakeAsyncSpannerCursor,
)
from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.core import PermissionDeniedError
from vertebra.agent.tools import build_tools
from vertebra.db import DatabaseRegistry, provide_driver
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    BigQueryToolProvider,
    SyncBigQueryDriver,
)
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    SpannerConfig,
    SpannerToolProvider,
    SyncSpannerDriver,
)
from vertebra.typing import ToolProvider


class _SpannerToolClient(ClosableFakeSpannerClient):
    """Spanner wire port recording read-only snapshot bounds and queries."""

    def __init__(self) -> None:
        super().__init__()
        self.queries: list[tuple[str, str | None, str, int, int]] = []

    def query(
        self, sql: str, params_json: str | None = None, staleness_mode: str = "strong", staleness_ms: int = 0
    ) -> dict[str, Any]:
        """Record snapshot options before executing the SQL on the wire double."""
        self.queries.append((sql, params_json, staleness_mode, staleness_ms, threading.get_ident()))
        return super().query(sql, params_json, staleness_mode, staleness_ms)


class _AsyncSpannerToolClient:
    """Async Spanner wire port backed by the same deterministic database."""

    def __init__(self, client: _SpannerToolClient) -> None:
        self.client = client

    def cursor(
        self,
        *,
        staleness_mode: str = "strong",
        staleness_value: int = 0,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        param_encoder: Any = None,
        lazy_begin: bool = False,
    ) -> FakeAsyncSpannerCursor:
        """Create an asynchronous cursor backed by the sync tool client double."""
        return FakeAsyncSpannerCursor(
            self.client.cursor(
                staleness_mode=staleness_mode,
                staleness_value=staleness_value,
                request_tag=request_tag,
                transaction_tag=transaction_tag,
                param_encoder=param_encoder,
                lazy_begin=lazy_begin,
            )
        )

    async def query(
        self, sql: str, params_json: str | None = None, staleness_mode: str = "strong", staleness_ms: int = 0
    ) -> dict[str, Any]:
        """Execute an async read-only request."""
        return self.client.query(sql, params_json, staleness_mode, staleness_ms)

    async def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> int:
        """Execute confirmed DML."""
        return self.client.execute_dml(sql, params_json, request_tag, transaction_tag)

    async def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> list[int]:
        """Execute batch DML."""
        return self.client.execute_batch_dml(statements_json, request_tag, transaction_tag)

    async def execute_partitioned_dml(
        self,
        sql: str,
        params_json: str | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Execute Partitioned DML."""
        return self.client.execute_partitioned_dml(sql, params_json, exclude_txn_from_change_streams)

    async def apply_mutations(
        self,
        mutations_json: str,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> dict[str, Any]:
        """Apply mutations."""
        return self.client.apply_mutations(
            mutations_json,
            transaction_tag,
            exclude_txn_from_change_streams,
            max_commit_delay_ms,
        )

    async def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        columns: Sequence[str] | None = None,
        mutation_mode: str = "insert_or_update",
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> int:
        """Stream Arrow inputs into the backing sync tool client."""
        return self.client.load_from_arrow(
            table,
            source,
            columns=columns,
            mutation_mode=mutation_mode,
            transaction_tag=transaction_tag,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            max_commit_delay_ms=max_commit_delay_ms,
        )

    async def batch_write(
        self,
        mutation_groups_json: str,
        exclude_txn_from_change_streams: bool = False,
    ) -> list[dict[str, Any]]:
        """Commit mutation groups."""
        return self.client.batch_write(mutation_groups_json, exclude_txn_from_change_streams)

    async def update_ddl(self, statements: Sequence[str]) -> str:
        """Apply confirmed DDL."""
        return self.client.update_ddl(statements)

    async def partitioned_query(
        self,
        sql: str,
        params_json: str | None = None,
        max_partitions: int = 4,
        data_boost_enabled: bool = False,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        """Execute a partitioned query."""
        return self.client.partitioned_query(
            sql,
            params_json,
            max_partitions,
            data_boost_enabled,
            staleness_mode,
            staleness_ms,
        )

    async def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> FakeAsyncReadWriteTransaction:
        """Open an async interactive transaction."""
        sync_tx = self.client.begin_read_write_transaction(
            transaction_tag,
            previous_transaction_id,
            exclude_txn_from_change_streams,
            max_commit_delay_ms,
        )
        return FakeAsyncReadWriteTransaction(sync_tx)

    def close(self) -> None:
        """Close the async wire double."""
        self.client.close()


@pytest.mark.anyio
async def test_governed_mcp_and_a2a_gcp_database_tools() -> None:
    """Verify governed BigQuery and Spanner MCP tools, cost ceilings, and ConfirmationGate enforcement."""
    gate = AsyncConfirmationGate()
    bq_driver = SyncBigQueryDriver(
        BigQueryConfig(
            project_id="analytics-proj",
            dataset_id="warehouse",
            rest_endpoint="http://localhost:9050",
            maximum_bytes_billed=1_000,
        ),
        client=BigQueryToolClient(),
    )
    spanner_driver = SyncSpannerDriver(
        SpannerConfig(
            project_id="core-proj",
            instance_id="prod-inst",
            database_id="orders-db",
            endpoint="http://localhost:9010",
        ),
        client=ClosableFakeSpannerClient(),
    )
    spanner_driver.update_ddl(["CREATE TABLE orders (id INT64 NOT NULL, status STRING(32)) PRIMARY KEY (id)"])
    tools = build_tools(BigQueryToolProvider(bq_driver, maximum_bytes_billed=1_000), confirmation_gate=gate)
    tools.update(
        build_tools(SpannerToolProvider(spanner_driver, read_only_staleness_seconds=5.0), confirmation_gate=gate)
    )
    assert list(tools.keys()) == [
        "bigquery_dry_run",
        "bigquery_query",
        "bigquery_object_table_inspect",
        "spanner_query",
        "spanner_schema_inspect",
    ]

    dry_run_res = await tools["bigquery_dry_run"].invoke({"sql": "SELECT 1"})
    assert dry_run_res["statement_type"] == "SELECT"
    assert dry_run_res["within_budget"] is True

    select_res = await tools["bigquery_query"].invoke({"sql": "SELECT 1"})
    assert select_res["mode"] == "query"

    with pytest.raises(PermissionDeniedError, match="maximum_bytes_billed"):
        await tools["bigquery_query"].invoke({"sql": "SELECT 1", "max_bytes_billed": 0})

    with pytest.raises(PermissionDeniedError, match="exceeds maximum_bytes_billed"):
        await tools["bigquery_query"].invoke({"sql": "SELECT * FROM LARGE_SCAN"})

    obj_inspect = await tools["bigquery_object_table_inspect"].invoke(
        {"table_name": "warehouse.invoices_obj", "connection_id": "us.gcs-conn"}
    )
    assert obj_inspect["row_count"] == 1
    assert "CREATE EXTERNAL TABLE" in obj_inspect["ddl"]

    mutate_sql = "DELETE FROM orders WHERE order_id = 42"
    with pytest.raises(PermissionDeniedError, match="ConfirmationGate") as exc_info:
        await tools["bigquery_query"].invoke({"sql": mutate_sql})
    err_text = str(exc_info.value)
    token = err_text.split("ticket=", 1)[1].rstrip(")")

    await gate.approve(token)
    confirmed_bq = await tools["bigquery_query"].invoke({"sql": mutate_sql, "confirmation_token": token})
    assert confirmed_bq["mode"] == "dml"
    assert confirmed_bq["affected_rows"] == 3

    sp_select = await tools["spanner_query"].invoke({"sql": "SELECT 1"})
    assert sp_select["mode"] == "read_only_snapshot"

    with pytest.raises(PermissionDeniedError, match="ConfirmationGate") as sp_exc:
        await tools["spanner_query"].invoke({"sql": "UPDATE orders SET status = 'PAID' WHERE id = 1"})
    sp_token = str(sp_exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(sp_token)
    sp_confirmed = await tools["spanner_query"].invoke(
        {"sql": "UPDATE orders SET status = 'PAID' WHERE id = 1", "confirmation_token": sp_token}
    )
    assert sp_confirmed["mode"] == "dml"

    schema_res = await tools["spanner_schema_inspect"].invoke({"table_name": "orders"})
    assert schema_res["table_name"] == "orders"


@pytest.fixture
def gcp_database_tools() -> dict[str, Any]:
    """Governed GCP database tools backed by the stub BigQuery driver and the fake Spanner client."""
    bq_driver = SyncBigQueryDriver(
        BigQueryConfig(
            project_id="analytics-proj",
            dataset_id="warehouse",
            rest_endpoint="http://localhost:9050",
            maximum_bytes_billed=1_000,
        ),
        client=BigQueryToolClient(),
    )
    spanner_driver = SyncSpannerDriver(
        SpannerConfig(
            project_id="core-proj",
            instance_id="prod-inst",
            database_id="orders-db",
            endpoint="http://localhost:9010",
        ),
        client=ClosableFakeSpannerClient(),
    )
    return build_tools(BigQueryToolProvider(bq_driver, maximum_bytes_billed=1_000)) | build_tools(
        SpannerToolProvider(spanner_driver)
    )


@pytest.mark.parametrize(
    ("provider_cls", "op_name"),
    [(BigQueryToolProvider, "bigquery_query"), (SpannerToolProvider, "spanner_query")],
)
@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM users", False),
        ("WITH cte AS (SELECT 1) SELECT * FROM cte", True),
        ("WITH cte AS (SELECT 1) DELETE FROM users", True),
        ("EXPLAIN SELECT * FROM users", True),
        ("SELECT 1;", False),
        ("/* audit */ SELECT 1", False),
        ("# audit\nSELECT 1", False),
        ("# audit\nDELETE FROM users", True),
        ("INSERT INTO users (id) VALUES (1)", True),
        ("DROP TABLE users", True),
        ("EXECUTE IMMEDIATE 'DELETE FROM users WHERE TRUE'", True),
        ("CALL warehouse.cleanup()", True),
        ("GRANT `roles/bigquery.dataViewer` ON TABLE warehouse.t TO 'user:a@example.com'", True),
        ("REVOKE SELECT ON TABLE orders FROM ROLE analyst", True),
        ("EXPORT DATA OPTIONS (uri = 'gs://bucket/*.csv', format = 'CSV') AS SELECT * FROM t", True),
        ("LOAD DATA INTO warehouse.t FROM FILES (format = 'CSV', uris = ['gs://bucket/a.csv'])", True),
    ],
)
def test_provider_classifies_confirmation(
    provider_cls: type[BigQueryToolProvider | SpannerToolProvider],
    op_name: str,
    sql: str,
    expected: bool,
) -> None:
    """Providers classify simple reads separately from executable statements needing approval."""
    assert bool(provider_cls().confirmation_reason(op_name, {"sql": sql})) is expected


@pytest.mark.parametrize(
    ("provider_cls", "op_name"),
    [
        (BigQueryToolProvider, "bigquery_query"),
        (BigQueryToolProvider, "bigquery_dry_run"),
        (SpannerToolProvider, "spanner_query"),
    ],
)
@pytest.mark.parametrize(
    "arguments",
    [
        {},
        {"sql": None},
        {"sql": 42},
        {"sql": ""},
        {"sql": "   \n\t "},
        {"sql": "/* comment only */"},
        {"sql": "-- line comment\n"},
        {"sql": "# hash comment\n"},
    ],
)
def test_provider_confirmation_reason_ignores_missing_or_blank_sql(
    provider_cls: type[BigQueryToolProvider | SpannerToolProvider],
    op_name: str,
    arguments: dict[str, Any],
) -> None:
    """Missing, non-string, blank, or comment-only SQL does not trigger a spurious confirmation prompt."""
    assert provider_cls().confirmation_reason(op_name, arguments) is None


@pytest.mark.parametrize(
    ("provider_cls", "op_name"),
    [(BigQueryToolProvider, "bigquery_query"), (SpannerToolProvider, "spanner_query")],
)
@pytest.mark.parametrize(
    "sql",
    ["SELECT 1; DELETE FROM orders", "SELECT 1; -- done", "SELECT 'a;b' AS v"],
    ids=["second-statement", "trailing-comment", "semicolon-in-literal"],
)
def test_provider_rejects_non_trailing_semicolons(
    provider_cls: type[BigQueryToolProvider | SpannerToolProvider],
    op_name: str,
    sql: str,
) -> None:
    """Any semicolon before the trailing terminator is rejected, so no second statement can hide."""
    with pytest.raises(PermissionError, match="Multi-statement SQL is not allowed"):
        provider_cls().confirmation_reason(op_name, {"sql": sql})


@pytest.mark.anyio
async def test_spanner_query_rejects_multiple_statements(gcp_database_tools: dict[str, Any]) -> None:
    """spanner_query rejects a SELECT followed by a second statement."""
    with pytest.raises(PermissionDeniedError, match="Multi-statement SQL is not allowed"):
        await gcp_database_tools["spanner_query"].invoke({"sql": "SELECT 1; DELETE FROM orders WHERE id = 1"})


@pytest.mark.anyio
@pytest.mark.parametrize(
    "sql",
    ["GRANT SELECT ON TABLE orders TO ROLE analyst", "CALL cancel_query('12345')"],
)
async def test_spanner_query_requires_confirmation_for_privilege_and_procedure_calls(
    gcp_database_tools: dict[str, Any],
    sql: str,
) -> None:
    """GRANT and CALL statements are gated by the ConfirmationGate."""
    with pytest.raises(PermissionDeniedError, match="ConfirmationGate"):
        await gcp_database_tools["spanner_query"].invoke({"sql": sql})


@pytest.mark.anyio
@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
@pytest.mark.parametrize("target_kind", ["alias", "config"])
async def test_agent_tools_resolve_registry_at_invocation(
    monkeypatch: pytest.MonkeyPatch, engine: str, target_kind: str
) -> None:
    """Real registry resolution stays lazy and uses native adapter client ports."""
    registry = DatabaseRegistry()
    bq_client = BigQueryToolClient()
    sp_client = _SpannerToolClient()
    constructors: list[dict[str, Any]] = []
    resolutions: list[Any] = []

    def resolve(config: Any, *, registry: Any) -> Any:
        resolutions.append(config)
        return provide_driver(config, registry=registry)

    monkeypatch.setattr(importlib.import_module(f"vertebra.db.adapters.{engine}.tools"), "provide_driver", resolve)

    def make_bq_client(**options: Any) -> AsyncBigQueryToolClient:
        constructors.append(options)
        return AsyncBigQueryToolClient(bq_client)

    def make_sp_client(**options: Any) -> _AsyncSpannerToolClient:
        constructors.append(options)
        return _AsyncSpannerToolClient(sp_client)

    monkeypatch.setattr(bigquery_native, "AsyncBigQueryClient", make_bq_client)
    monkeypatch.setattr(spanner_native, "AsyncSpannerClient", make_sp_client)
    config: BigQueryConfig | SpannerConfig
    provider: ToolProvider
    if engine == "bigquery":
        bq_cfg = BigQueryConfig(project_id="analytics-proj", dataset_id="warehouse")
        config = bq_cfg
        provider = BigQueryToolProvider(
            config="analytics" if target_kind == "alias" else bq_cfg,
            registry=registry,
        )
    else:
        sp_cfg = SpannerConfig(project_id="core-proj", instance_id="prod-inst", database_id="orders-db")
        config = sp_cfg
        provider = SpannerToolProvider(
            config="analytics" if target_kind == "alias" else sp_cfg,
            registry=registry,
        )
    assert isinstance(provider, ToolProvider)
    assert provider.operations()
    tools = build_tools(provider)
    with pytest.raises(PermissionDeniedError):
        await tools[f"{engine}_query"].invoke({"sql": "DELETE FROM orders"})
    with pytest.raises(vertebra_agent.ToolArgumentError):
        await tools[f"{engine}_query"].invoke({"sql": 42})
    assert constructors == []
    assert resolutions == []
    assert bq_client.requests == []
    assert sp_client.queries == []
    registry.register("analytics", config)
    result = await tools[f"{engine}_query"].invoke({"sql": "SELECT 1"})
    assert result["row_count"] == 1
    assert result["rows"] == ([{"val": 1}] if engine == "bigquery" else [{"1": 1}])
    assert len(constructors) == 1
    assert resolutions == ["analytics" if target_kind == "alias" else config]


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_agent_tools_dispatch_and_snapshot_scope(asynchronous: bool) -> None:
    """Sync calls leave the event loop and Spanner schema reads stay in bounded snapshots."""
    bq_client = BigQueryToolClient()
    sp_client = _SpannerToolClient()
    bq_config = BigQueryConfig(project_id="analytics-proj", dataset_id="warehouse")
    sp_config = SpannerConfig(project_id="core-proj", instance_id="prod-inst", database_id="orders-db")
    bq_driver = (
        AsyncBigQueryDriver(bq_config, client=AsyncBigQueryToolClient(bq_client))
        if asynchronous
        else SyncBigQueryDriver(bq_config, client=bq_client)
    )
    sp_driver = (
        AsyncSpannerDriver(sp_config, client=_AsyncSpannerToolClient(sp_client))
        if asynchronous
        else SyncSpannerDriver(sp_config, client=sp_client)
    )
    bq_tools = build_tools(BigQueryToolProvider(bq_driver))
    sp_tools = build_tools(SpannerToolProvider(sp_driver, read_only_staleness_seconds=2.5))
    await bq_tools["bigquery_query"].invoke({"sql": "SELECT 1"})
    await sp_tools["spanner_query"].invoke({"sql": "SELECT 1", "staleness_seconds": 1.25})
    result = await sp_tools["spanner_schema_inspect"].invoke({"table_name": "orders"})
    assert result == {"table_name": "orders", "tables": [], "columns": []}
    assert len(sp_client.queries) == 3
    assert sp_client.queries[0][2:4] == ("exact_staleness", 1250)
    tables_query, cols_query = sp_client.queries[1:]
    assert "FROM information_schema.tables" in tables_query[0]
    assert "WHERE table_name = @table_name" in tables_query[0]
    assert "orders" not in tables_query[0]
    assert tables_query[1] is not None and "orders" in tables_query[1]
    assert tables_query[2:4] == ("exact_staleness", 2500)
    assert (tables_query[4] == threading.get_ident()) is asynchronous
    assert "FROM information_schema.columns" in cols_query[0]
    assert "WHERE table_name = @table_name" in cols_query[0]
    assert "orders" not in cols_query[0]
    assert cols_query[1] is not None and "orders" in cols_query[1]
    assert cols_query[2:4] == ("exact_staleness", 2500)
    assert (cols_query[4] == threading.get_ident()) is asynchronous
    assert all((request[2] == threading.get_ident()) is asynchronous for request in bq_client.requests)


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_spanner_schema_inspect_spangres_dialect_uses_positional_binds(asynchronous: bool) -> None:
    """Spanner schema inspection under dialect='spangres' filters table_schema='public' and binds $1."""
    sp_client = _SpannerToolClient()
    sp_config = SpannerConfig(
        project_id="core-proj",
        instance_id="prod-inst",
        database_id="orders-db",
        dialect="spangres",
    )
    sp_driver = (
        AsyncSpannerDriver(sp_config, client=_AsyncSpannerToolClient(sp_client))
        if asynchronous
        else SyncSpannerDriver(sp_config, client=sp_client)
    )
    sp_tools = build_tools(SpannerToolProvider(sp_driver, read_only_staleness_seconds=1.5))

    filtered = await sp_tools["spanner_schema_inspect"].invoke({"table_name": "orders"})
    assert filtered["table_name"] == "orders"
    tables_q, cols_q = sp_client.queries
    assert "WHERE table_schema = 'public' AND table_name = $1" in tables_q[0]
    assert "@table_name" not in tables_q[0]
    assert tables_q[1] is not None and '"orders"' in tables_q[1]
    assert "WHERE table_schema = 'public' AND table_name = $1" in cols_q[0]
    assert "@table_name" not in cols_q[0]

    sp_client.queries.clear()
    unfiltered = await sp_tools["spanner_schema_inspect"].invoke({})
    assert unfiltered["table_name"] is None
    all_tables_q, all_cols_q = sp_client.queries
    assert "WHERE table_schema = 'public'" in all_tables_q[0]
    assert "$1" not in all_tables_q[0]
    assert all_tables_q[1] is None
    assert "WHERE table_schema = 'public'" in all_cols_q[0]
    assert all_cols_q[1] is None


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_spanner_tools_confirm_ddl_and_dml(asynchronous: bool) -> None:
    """Confirmed Spanner operations change the wire-port database through the real adapter."""
    client = _SpannerToolClient()
    config = SpannerConfig(project_id="core-proj", instance_id="prod-inst", database_id="orders-db")
    driver = (
        AsyncSpannerDriver(config, client=_AsyncSpannerToolClient(client))
        if asynchronous
        else SyncSpannerDriver(config, client=client)
    )
    gate = AsyncConfirmationGate()
    tools = build_tools(SpannerToolProvider(driver), confirmation_gate=gate)

    ddl_sql = "CREATE TABLE orders (id INT64 NOT NULL, status STRING(32)) PRIMARY KEY (id)"
    with pytest.raises(PermissionDeniedError, match="ConfirmationGate") as ddl_exc:
        await tools["spanner_query"].invoke({"sql": ddl_sql})
    ddl_token = str(ddl_exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(ddl_token)
    ddl_result = await tools["spanner_query"].invoke({"sql": ddl_sql, "confirmation_token": ddl_token})
    assert ddl_result["mode"] == "ddl"
    assert ddl_result["operation"] == "operations/ddl-1"

    dml_sql = "INSERT INTO orders (id, status) VALUES (1, 'PAID')"
    with pytest.raises(PermissionDeniedError, match="ConfirmationGate") as dml_exc:
        await tools["spanner_query"].invoke({"sql": dml_sql})
    dml_token = str(dml_exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(dml_token)
    dml_result = await tools["spanner_query"].invoke({"sql": dml_sql, "confirmation_token": dml_token})
    assert dml_result["mode"] == "dml"
    assert dml_result["affected_rows"] == 1

    result = await tools["spanner_query"].invoke({"sql": "SELECT id, status FROM orders"})
    assert result["rows"] == [{"id": 1, "status": "PAID"}]


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
async def test_provider_approved_read_cte_retains_native_query_routing(
    asynchronous: bool,
    engine: str,
) -> None:
    """Ambiguous CTE SQL requires approval and keeps the native row-returning path."""
    if engine == "bigquery":
        bq_client = BigQueryToolClient()
        bq_config = BigQueryConfig(project_id="analytics-proj")
        bq_driver = (
            AsyncBigQueryDriver(bq_config, client=AsyncBigQueryToolClient(bq_client))
            if asynchronous
            else SyncBigQueryDriver(bq_config, client=bq_client)
        )
        provider: BigQueryToolProvider | SpannerToolProvider = BigQueryToolProvider(
            bq_driver, enforce_dry_run_limit=False
        )
        name = "bigquery_query"
        client_calls: list[Any] = bq_client.requests
    else:
        sp_client = _SpannerToolClient()
        sp_config = SpannerConfig(project_id="core-proj", instance_id="prod-inst", database_id="orders-db")
        sp_driver = (
            AsyncSpannerDriver(sp_config, client=_AsyncSpannerToolClient(sp_client))
            if asynchronous
            else SyncSpannerDriver(sp_config, client=sp_client)
        )
        provider = SpannerToolProvider(sp_driver)
        name = "spanner_query"
        client_calls = sp_client.queries

    gate = AsyncConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)[name]
    sql = "WITH record AS (SELECT 1 AS val) SELECT val FROM record"
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": sql})
    assert client_calls == []
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(token)
    result = await tool.invoke({"sql": sql, "confirmation_token": token})
    assert result["mode"] in {"query", "read_only_snapshot"}
    assert "rows" in result
    assert len(client_calls) == 1
