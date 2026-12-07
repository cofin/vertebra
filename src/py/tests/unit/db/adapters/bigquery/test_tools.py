"""Unit tests for BigQueryToolProvider billing cap enforcement and validation."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from tests.unit.db.adapters.bigquery._doubles import AsyncBigQueryToolClient, BigQueryToolClient, MockBigQueryRestServer
from vertebra.agent import ConfirmationGate, PermissionDeniedError, build_tools
from vertebra.agent.core import Tool
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.db import DatabaseRegistry
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    BigQueryToolProvider,
    SyncBigQueryDriver,
)
from vertebra.db.driver import DatabaseError
from vertebra.typing import ToolPolicyError


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    ("provider_cap", "caller_cap", "expected"),
    [(1000, None, 700), (500, 900, 500), (500, 200, 200)],
)
async def test_bigquery_tool_provider_enforces_native_request_billing_caps(
    asynchronous: bool,
    provider_cap: int,
    caller_cap: int | None,
    expected: int,
) -> None:
    """Driver overrides and provider ceilings reach actual BigQuery REST requests."""
    server = MockBigQueryRestServer()
    config = BigQueryConfig(
        project_id="test-proj",
        dataset_id="analytics",
        rest_endpoint=f"http://{server.host_port}",
        maximum_bytes_billed=700,
    )
    driver: Any = AsyncBigQueryDriver(config) if asynchronous else SyncBigQueryDriver(config)
    try:
        if asynchronous:
            await driver.select("SELECT id, name, score FROM metrics", maximum_bytes_billed=300)
        else:
            driver.select("SELECT id, name, score FROM metrics", maximum_bytes_billed=300)
        assert server.requests[-1]["body"]["maximumBytesBilled"] == "300"
        if asynchronous:
            await driver.select("SELECT id, name, score FROM metrics")
        else:
            driver.select("SELECT id, name, score FROM metrics")
        assert server.requests[-1]["body"]["maximumBytesBilled"] == "700"

        gate = ConfirmationGate()
        tool = build_tools(
            BigQueryToolProvider(driver, maximum_bytes_billed=provider_cap, enforce_dry_run_limit=False),
            confirmation_gate=gate,
        )["bigquery_query"]
        await tool.invoke({"sql": "SELECT id, name, score FROM metrics", "max_bytes_billed": caller_cap})
        assert server.requests[-1]["body"]["maximumBytesBilled"] == str(expected)
        sql = "INSERT INTO metrics (id, name, score) VALUES (3, 'gamma', 7.0)"
        with pytest.raises(PermissionDeniedError) as exc:
            await tool.invoke({"sql": sql, "max_bytes_billed": caller_cap})
        token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
        gate.approve(token)
        result = await tool.invoke({"sql": sql, "max_bytes_billed": caller_cap, "confirmation_token": token})
        assert result["affected_rows"] == 1
        assert server.requests[-1]["body"]["maximumBytesBilled"] == str(expected)

        guarded = build_tools(BigQueryToolProvider(driver, maximum_bytes_billed=1000))["bigquery_query"]
        before = len(server.requests)
        with pytest.raises(PermissionDeniedError, match="exceeds"):
            await guarded.invoke({"sql": "SELECT id FROM metrics"})
        assert len(server.requests) == before + 1
        assert server.requests[-1]["body"]["configuration"]["dryRun"] is True
    finally:
        if asynchronous:
            await driver.close()
        else:
            driver.close()
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("caller_cap", [0, -1])
async def test_bigquery_tool_provider_rejects_non_positive_caller_caps(
    asynchronous: bool,
    caller_cap: int,
) -> None:
    """Non-positive caller max_bytes_billed values fail policy before making a REST request."""
    server = MockBigQueryRestServer()
    config = BigQueryConfig(
        project_id="test-proj", rest_endpoint=f"http://{server.host_port}", maximum_bytes_billed=700
    )
    driver: Any = AsyncBigQueryDriver(config) if asynchronous else SyncBigQueryDriver(config)
    try:
        tool = build_tools(BigQueryToolProvider(driver, maximum_bytes_billed=500, enforce_dry_run_limit=False))[
            "bigquery_query"
        ]
        with pytest.raises(PermissionDeniedError, match="positive"):
            await tool.invoke({"sql": "SELECT 1", "max_bytes_billed": caller_cap})
        assert server.requests == []
    finally:
        if asynchronous:
            await driver.close()
        else:
            driver.close()
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(("provider_cap", "native_cap"), [(0, 700), (1000, 0), (1000, -1)])
async def test_bigquery_tool_provider_rejects_non_positive_configured_caps(
    asynchronous: bool,
    provider_cap: int,
    native_cap: int,
) -> None:
    """Non-positive provider or driver maximum_bytes_billed values fail before issuing any RPC."""
    server = MockBigQueryRestServer()
    config = BigQueryConfig(
        project_id="test-proj",
        rest_endpoint=f"http://{server.host_port}",
        maximum_bytes_billed=native_cap,
    )
    driver: Any = AsyncBigQueryDriver(config) if asynchronous else SyncBigQueryDriver(config)
    try:
        tool = build_tools(
            BigQueryToolProvider(driver, maximum_bytes_billed=provider_cap, enforce_dry_run_limit=False)
        )["bigquery_query"]
        with pytest.raises(PermissionDeniedError, match="positive"):
            await tool.invoke({"sql": "SELECT 1"})
        assert server.requests == []
    finally:
        if asynchronous:
            await driver.close()
        else:
            driver.close()
        server.close()


@pytest.fixture
def gcp_database_tools() -> dict[str, Any]:
    """Governed BigQuery database tools backed by the stub BigQuery tool client."""
    bq_driver = SyncBigQueryDriver(
        BigQueryConfig(
            project_id="analytics-proj",
            dataset_id="warehouse",
            rest_endpoint="http://localhost:9050",
            maximum_bytes_billed=1_000,
        ),
        client=BigQueryToolClient(),
    )
    return build_tools(BigQueryToolProvider(bq_driver, maximum_bytes_billed=1_000))


@pytest.mark.anyio
@pytest.mark.parametrize(
    "table_name",
    [
        "warehouse.invoices_obj LIMIT 1; DROP TABLE x",
        "warehouse.`obj",
        "warehouse.`obj; DROP TABLE x`",
        "1warehouse.obj",
        "bad-dataset.invoices_obj",
    ],
)
async def test_bigquery_object_table_inspect_rejects_invalid_table_name(
    gcp_database_tools: dict[str, Any],
    table_name: str,
) -> None:
    """bigquery_object_table_inspect rejects table names that are not valid BigQuery qualified identifiers."""
    with pytest.raises(ValueError, match="table_name"):
        await gcp_database_tools["bigquery_object_table_inspect"].invoke({"table_name": table_name})


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("table_name", "expected_quoted", "expected_uris"),
    [
        (
            "analytics-proj.warehouse.invoices_obj",
            "`analytics-proj`.`warehouse`.`invoices_obj`",
            ["gs://analytics-proj/warehouse/invoices_obj/*"],
        ),
        (
            "warehouse.invoices-obj",
            "`warehouse`.`invoices-obj`",
            ["gs://warehouse/invoices-obj/*"],
        ),
        (
            "warehouse.`obj`",
            "`warehouse`.`obj`",
            ["gs://warehouse/obj/*"],
        ),
        (
            "google.com:corp-proj.warehouse.invoices-obj",
            "`google.com:corp-proj`.`warehouse`.`invoices-obj`",
            ["gs://google.com:corp-proj/warehouse/invoices-obj/*"],
        ),
        (
            "projects/analytics-proj/datasets/warehouse/tables/invoices-obj",
            "`analytics-proj`.`warehouse`.`invoices-obj`",
            ["gs://analytics-proj/warehouse/invoices-obj/*"],
        ),
    ],
)
async def test_bigquery_object_table_inspect_accepts_hyphenated_project_and_table_names(
    gcp_database_tools: dict[str, Any],
    table_name: str,
    expected_quoted: str,
    expected_uris: list[str],
) -> None:
    """Supported BigQuery table identifiers are normalized and backtick-quoted in Object Table SQL and DDL."""
    result = await gcp_database_tools["bigquery_object_table_inspect"].invoke({"table_name": table_name})
    assert result["row_count"] == 1
    assert result["uris"] == expected_uris
    assert f"CREATE EXTERNAL TABLE IF NOT EXISTS {expected_quoted}" in result["ddl"]


@pytest.mark.anyio
async def test_bigquery_object_table_inspect_rejects_invalid_connection_id(
    gcp_database_tools: dict[str, Any],
) -> None:
    """bigquery_object_table_inspect rejects connection identifiers containing backticks or SQL syntax."""
    with pytest.raises(ValueError, match="connection_id"):
        await gcp_database_tools["bigquery_object_table_inspect"].invoke(
            {
                "table_name": "warehouse.invoices_obj",
                "connection_id": "us.gcs-conn`; DROP TABLE x",
            }
        )


@pytest.mark.anyio
async def test_agent_tools_register_single_engine_without_default_config() -> None:
    """Single-engine tools register on a real MCP registry without resolving the other driver."""
    registry = ToolRegistry()
    driver = SyncBigQueryDriver(BigQueryConfig(project_id="analytics-proj"), client=BigQueryToolClient())
    tools = build_tools(BigQueryToolProvider(driver, registry=DatabaseRegistry()))
    dry_run_tool, query_tool, inspect_tool = tools.values()
    registry.register_tool(dry_run_tool)
    registry.register_tool(query_tool)
    registry.register_tool(inspect_tool)
    assert all(isinstance(tool, Tool) for tool in tools.values())
    assert {tool.name for tool in registry.list_tools()} == set(tools)
    assert (await tools["bigquery_query"].invoke({"sql": "SELECT 1"}))["rows"] == [{"val": 1}]


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_agent_tool_guards_and_driver_errors(asynchronous: bool) -> None:
    """Governance blocks wire execution and adapter failures reach the tool caller."""
    client = BigQueryToolClient()
    config = BigQueryConfig(project_id="analytics-proj")
    driver = (
        AsyncBigQueryDriver(config, client=AsyncBigQueryToolClient(client))
        if asynchronous
        else SyncBigQueryDriver(config, client=client)
    )
    gate = ConfirmationGate()
    tools = build_tools(BigQueryToolProvider(driver, maximum_bytes_billed=1_000), confirmation_gate=gate)
    with pytest.raises(PermissionDeniedError, match="exceeds maximum_bytes_billed"):
        await tools["bigquery_query"].invoke({"sql": "SELECT * FROM LARGE_SCAN"})
    assert [request[0] for request in client.requests] == ["dry_run"]
    with pytest.raises(PermissionDeniedError, match="ConfirmationGate") as exc:
        await tools["bigquery_query"].invoke({"sql": "DELETE FROM orders"})
    assert [request[0] for request in client.requests] == ["dry_run"]
    gate.approve(str(exc.value).split("ticket=", 1)[1].rstrip(")"))
    result = await tools["bigquery_query"].invoke(
        {"sql": "DELETE FROM orders", "confirmation_token": str(exc.value).split("ticket=", 1)[1].rstrip(")")}
    )
    assert result["affected_rows"] == 3
    with pytest.raises(RuntimeError, match="BigQuery query failed"):
        await tools["bigquery_query"].invoke({"sql": "SELECT * FROM FAIL_QUERY"})
    client.requests.clear()
    tools = build_tools(BigQueryToolProvider(driver, enforce_dry_run_limit=False))
    result = await tools["bigquery_query"].invoke({"sql": "SELECT 1"})
    assert result["estimated_bytes_processed"] == 0
    assert [request[0] for request in client.requests] == ["query"]


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "failure_factory",
    [
        lambda: DatabaseError("database"),
        lambda: PermissionError("wire permission"),
        lambda: RuntimeError("wire"),
        asyncio.CancelledError,
        lambda: ToolPolicyError("explicit policy"),
    ],
    ids=["database-error", "permission-error", "runtime-error", "cancelled-error", "tool-policy-error"],
)
async def test_native_provider_preserves_driver_exception_identity(
    asynchronous: bool,
    failure_factory: Any,
) -> None:
    """Only explicit adapter policy refusals translate across the generic consumer."""

    class FailingClient(BigQueryToolClient):
        def __init__(self, failure: BaseException) -> None:
            super().__init__()
            self.failure = failure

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
            raise self.failure

    failure = failure_factory()
    client = FailingClient(failure)
    config = BigQueryConfig(project_id="analytics-proj")
    driver = (
        AsyncBigQueryDriver(config, client=AsyncBigQueryToolClient(client))
        if asynchronous
        else SyncBigQueryDriver(config, client=client)
    )
    tool = build_tools(BigQueryToolProvider(driver, enforce_dry_run_limit=False))["bigquery_query"]
    expected = PermissionDeniedError if isinstance(failure, ToolPolicyError) else type(failure)
    with pytest.raises(expected) as exc:
        await tool.invoke({"sql": "SELECT 1"})
    if isinstance(failure, ToolPolicyError):
        assert exc.value.__cause__ is failure
    else:
        assert exc.value is failure
