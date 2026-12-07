"""Unit tests for BigQueryToolProvider billing cap enforcement and validation."""

from __future__ import annotations

from typing import Any

import pytest

from tests.unit.db.adapters.bigquery._doubles import MockBigQueryRestServer
from vertebra.agent import ConfirmationGate, PermissionDeniedError, build_tools
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    BigQueryToolProvider,
    SyncBigQueryDriver,
)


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
