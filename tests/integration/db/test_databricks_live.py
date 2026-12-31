"""Opt-in live Databricks SQL Warehouse and HiveServer2 Thrift cluster integration tests."""

import os

import pytest
from sqlalchemy import create_engine, inspect, text

from vertebra.db import ArrowCursor
from vertebra.db.adapters.databricks import (
    AsyncDatabricksDriver,
    DatabricksConfig,
    SyncDatabricksDriver,
)
from vertebra.extensions.sqlalchemy.dialects import register_sqlalchemy_dialects

pytestmark = [pytest.mark.driver_engine("databricks"), pytest.mark.live_cloud]

_WAREHOUSE_DSN_ENV = "VERTEBRA_CONFORMANCE_DATABRICKS_DSN"
_CLUSTER_DSN_ENV = "VERTEBRA_CONFORMANCE_DATABRICKS_CLUSTER_DSN"


def _require_warehouse_config() -> DatabricksConfig:
    """Return a live Databricks SQL Warehouse configuration or skip when unset."""
    dsn = os.environ.get(_WAREHOUSE_DSN_ENV, "").strip()
    if not dsn:
        pytest.skip(f"Databricks live tests require {_WAREHOUSE_DSN_ENV}")
    pytest.importorskip("vertebra.db.adapters.databricks._native")
    return DatabricksConfig.from_url(dsn)


def _require_cluster_config() -> DatabricksConfig:
    """Return a live Databricks Thrift cluster configuration or skip when unset."""
    dsn = os.environ.get(_CLUSTER_DSN_ENV, "").strip()
    if not dsn:
        pytest.skip(f"Databricks live cluster tests require {_CLUSTER_DSN_ENV}")
    pytest.importorskip("vertebra.db.adapters.databricks._native")
    return DatabricksConfig.from_url(dsn, protocol="thrift")


def test_databricks_live_select_one_and_cancel() -> None:
    """Verify synchronous ``SELECT 1`` execution and ``cancel()`` against a live SQL warehouse."""
    config = _require_warehouse_config()
    with SyncDatabricksDriver(config) as driver:
        assert driver.select_value("SELECT 1") == 1
        driver.cancel()


@pytest.mark.parametrize(
    ("sql", "expected_rows"),
    [
        ("SELECT 1 AS value, 'ok' AS label", 1),
        ("SELECT 1 AS value, 'ok' AS label WHERE 1 = 0", 0),
    ],
    ids=["non_empty", "empty_where_false"],
)
def test_databricks_live_select_to_arrow(sql: str, expected_rows: int) -> None:
    """Verify synchronous ``select_to_arrow`` handles both non-empty and empty result sets."""
    config = _require_warehouse_config()
    with SyncDatabricksDriver(config) as driver, driver.select_to_arrow(sql) as cursor:
        assert isinstance(cursor, ArrowCursor)
        assert cursor.row_count == expected_rows


async def test_databricks_live_async_cursor_and_cancel() -> None:
    """Verify asynchronous cursor round trip, ``SELECT 1``, and ``cancel()`` on a live warehouse."""
    config = _require_warehouse_config()
    async with AsyncDatabricksDriver(config) as driver:
        assert await driver.select_value("SELECT 1") == 1
        cursor = await driver.cursor()
        try:
            await cursor.execute("SELECT 1 AS value, 'async-ok' AS label")
            assert cursor.description is not None
            assert [col[0] for col in cursor.description] == ["value", "label"]
            row = await cursor.fetchone()
            assert row == (1, "async-ok")
            assert await cursor.fetchone() is None
            await cursor.cancel()
        finally:
            await cursor.close()
        await driver.cancel()


def test_databricks_live_cluster_thrift_parameterized_query() -> None:
    """Verify parameterized HiveServer2 Thrift execution against a live Databricks cluster."""
    config = _require_cluster_config()
    with SyncDatabricksDriver(config) as driver:
        row = driver.select_one(
            "SELECT ? AS id, ? AS label",
            parameters=(42, "thrift-ok"),
        )
        assert row["id"] == 42
        assert row["label"] == "thrift-ok"


def test_databricks_live_warehouse_roundtrip() -> None:
    """Verify live Databricks SQL Warehouse SQLAlchemy execution and Unity Catalog reflection when opted in."""
    if os.environ.get("VERTEBRA_LIVE_DATABRICKS") != "1":
        pytest.skip("Live Databricks SQLAlchemy verification requires VERTEBRA_LIVE_DATABRICKS=1")
    pytest.importorskip("vertebra.db.adapters.databricks._native")
    register_sqlalchemy_dialects()
    dsn = os.environ.get(
        "VERTEBRA_DATABRICKS_URL",
        "databricks+vertebra://token:test-token-placeholder@127.0.0.1:443/main/default",
    )
    engine = create_engine(dsn)
    try:
        with engine.connect() as conn:
            assert conn.scalar(text("SELECT 1")) == 1
            assert conn.connection.dbapi_connection is not None
            assert engine.dialect.do_ping(conn.connection.dbapi_connection) is True
            inspector = inspect(engine)
            assert isinstance(inspector.get_schema_names(), list)
    finally:
        engine.dispose()
