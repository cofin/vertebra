"""Unit tests for Vertebra SQLSpec Databricks events, Litestar, reconcile, and lazy exports."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlspec.migrations.schema import DropStatement, SchemaTarget

import vertebra.extensions.sqlspec.adapters.databricks as databricks_pkg
from vertebra.db.adapters.databricks.auth import DatabricksTokenProvider
from vertebra.extensions.sqlspec.adapters.databricks import (
    DatabricksAsyncConfig,
    DatabricksEventQueueStore,
    DatabricksLitestarStore,
    DatabricksSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.databricks import reconcile as databricks_reconcile
from vertebra.typing import ImproperConfigurationError


class _MissingTableError(Exception):
    """Test error mimicking Databricks ``TABLE_OR_VIEW_NOT_FOUND``."""

    def __init__(self, message: str = "TABLE_OR_VIEW_NOT_FOUND: table cannot be found") -> None:
        super().__init__(message)
        self.error_class = "TABLE_OR_VIEW_NOT_FOUND"


class _ScriptedResult:
    """Minimal driver execution result exposing ``rows_affected``."""

    def __init__(self, rows_affected: int | None = 1) -> None:
        self.rows_affected = rows_affected


class _ScriptedSyncDriver:
    """Scripted synchronous driver double recording SQL/params and returning queued rows."""

    def __init__(
        self,
        *,
        one_results: Sequence[Any] = (),
        many_results: Sequence[list[Any]] = (),
        execute_results: Sequence[int | None] = (),
        fail_with: Exception | None = None,
    ) -> None:
        self._one_queue = list(one_results)
        self._many_queue = list(many_results)
        self._exec_queue = list(execute_results)
        self._fail_with = fail_with
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.selected: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, *params: Any) -> _ScriptedResult:
        if self._fail_with is not None:
            raise self._fail_with
        self.executed.append((sql, params))
        affected = self._exec_queue.pop(0) if self._exec_queue else 1
        return _ScriptedResult(rows_affected=affected)

    def execute_script(self, sql: str) -> _ScriptedResult:
        return self.execute(sql)

    def select_one_or_none(self, sql: str, *params: Any) -> Any:
        if self._fail_with is not None:
            raise self._fail_with
        self.selected.append((sql, params))
        return self._one_queue.pop(0) if self._one_queue else None

    def select(self, sql: str, *params: Any) -> list[Any]:
        if self._fail_with is not None:
            raise self._fail_with
        self.selected.append((sql, params))
        return self._many_queue.pop(0) if self._many_queue else []

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None


class _ScriptedAsyncDriver:
    """Scripted asynchronous driver double recording SQL/params and returning queued rows."""

    def __init__(
        self,
        *,
        one_results: Sequence[Any] = (),
        many_results: Sequence[list[Any]] = (),
        execute_results: Sequence[int | None] = (),
        fail_with: Exception | None = None,
    ) -> None:
        self._sync = _ScriptedSyncDriver(
            one_results=one_results,
            many_results=many_results,
            execute_results=execute_results,
            fail_with=fail_with,
        )

    @property
    def executed(self) -> list[tuple[str, tuple[Any, ...]]]:
        return self._sync.executed

    @property
    def selected(self) -> list[tuple[str, tuple[Any, ...]]]:
        return self._sync.selected

    async def execute(self, sql: str, *params: Any) -> _ScriptedResult:
        return self._sync.execute(sql, *params)

    async def execute_script(self, sql: str) -> _ScriptedResult:
        return self._sync.execute_script(sql)

    async def select_one_or_none(self, sql: str, *params: Any) -> Any:
        return self._sync.select_one_or_none(sql, *params)

    async def select(self, sql: str, *params: Any) -> list[Any]:
        return self._sync.select(sql, *params)

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _SyncSessionCM:
    """Context manager yielding a scripted sync driver."""

    def __init__(self, driver: _ScriptedSyncDriver) -> None:
        self._driver = driver

    def __enter__(self) -> _ScriptedSyncDriver:
        return self._driver

    def __exit__(self, *args: object) -> None:
        _ = args


class _AsyncSessionCM:
    """Async context manager yielding a scripted async driver."""

    def __init__(self, driver: _ScriptedAsyncDriver) -> None:
        self._driver = driver

    async def __aenter__(self) -> _ScriptedAsyncDriver:
        return self._driver

    async def __aexit__(self, *args: object) -> None:
        _ = args


class _ScriptedSyncConfig(DatabricksSyncConfig):
    """DatabricksSyncConfig subclass yielding a scripted sync driver per session."""

    def __init__(self, driver: _ScriptedSyncDriver, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._scripted_driver = driver

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = args, kwargs
        return _SyncSessionCM(self._scripted_driver)


class _ScriptedAsyncConfig(DatabricksAsyncConfig):
    """DatabricksAsyncConfig subclass yielding a scripted async driver per session."""

    def __init__(self, driver: _ScriptedAsyncDriver, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._scripted_driver = driver

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = args, kwargs
        return _AsyncSessionCM(self._scripted_driver)


def _make_sync_config(
    driver: _ScriptedSyncDriver,
    *,
    catalog: str | None = "main",
    schema: str | None = "analytics",
    extension_config: dict[str, Any] | None = None,
) -> DatabricksSyncConfig:
    return _ScriptedSyncConfig(
        driver,
        host="adb-123.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="test-token-placeholder",
        catalog=catalog,
        schema=schema,
        driver_features={},
        extension_config=extension_config,
    )


def _make_async_config(
    driver: _ScriptedAsyncDriver,
    *,
    catalog: str | None = "main",
    schema: str | None = "analytics",
    extension_config: dict[str, Any] | None = None,
) -> DatabricksAsyncConfig:
    return _ScriptedAsyncConfig(
        driver,
        host="adb-123.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="test-token-placeholder",
        catalog=catalog,
        schema=schema,
        driver_features={},
        extension_config=extension_config,
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("catalog", "schema", "queue_table", "expected_ref", "expected_schema"),
    [
        ("main", "analytics", "events_q", "`main`.`analytics`.`events_q`", "main.analytics"),
        (None, "analytics", "events_q", "`analytics`.`events_q`", "analytics"),
        (None, None, "events_q", "`events_q`", None),
        ("main", "analytics", "prod.analytics.events_q", "`prod`.`analytics`.`events_q`", "prod.analytics"),
    ],
)
async def test_databricks_event_queue_store_delta_ddl_and_drops(
    catalog: str | None,
    schema: str | None,
    queue_table: str,
    expected_ref: str,
    expected_schema: str | None,
) -> None:
    """DatabricksEventQueueStore generates Delta Lake DDL without secondary indexes and supports 1-3 part names."""
    driver = _ScriptedSyncDriver()
    cfg = _make_sync_config(
        driver,
        catalog=catalog,
        schema=schema,
        extension_config={"events": {"queue_table": queue_table}},
    )
    store = DatabricksEventQueueStore(cfg)

    assert store.adapter_name == "vertebra_databricks"
    assert store.dialect == "databricks"
    assert store._column_types() == ("STRING", "STRING", "TIMESTAMP")
    assert store._string_type(64) == "STRING"
    assert store._integer_type() == "INT"
    assert store._timestamp_default() == "CURRENT_TIMESTAMP()"
    assert store._index_ddl() is None
    assert store.companion_index_statement() is None
    assert store.get_companion_indexes() == []

    table_ddl = store._table_ddl()
    stmts = store.create_statements()
    assert len(stmts) == 1
    assert stmts == [table_ddl]
    assert f"CREATE TABLE IF NOT EXISTS {expected_ref} (" in table_ddl
    assert "CREATE INDEX" not in table_ddl
    assert "attempts INT NOT NULL DEFAULT 0" in table_ddl
    assert "acknowledged_at TIMESTAMP" in table_ddl
    assert "acknowledged_at TIMESTAMP" in stmts[0]

    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert isinstance(targets[0], SchemaTarget)
    assert targets[0].table_name == "events_q"
    assert targets[0].schema == expected_schema

    drops = store.downgrade_drops()
    assert drops == [DropStatement(f"DROP TABLE IF EXISTS {expected_ref}")]

    store.reconcile_companion_objects_sync(driver)
    await store.reconcile_companion_objects_async(driver)
    assert driver.executed == []


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (b"raw-bytes", b"raw-bytes"),
        (bytearray(b"buf"), b"buf"),
        (memoryview(b"view"), b"view"),
        ("68656c6c6f", b"hello"),
        ("0x776f726c64", b"world"),
        ("not-hex-payload", b"not-hex-payload"),
        (None, b""),
    ],
)
def test_databricks_litestar_store_decode_binary(raw_value: Any, expected: bytes) -> None:
    """DatabricksLitestarStore decodes raw bytes and hex-encoded Databricks BINARY values."""
    cfg = _make_sync_config(_ScriptedSyncDriver())
    store = DatabricksLitestarStore(cfg)
    assert store._decode_binary(raw_value) == expected
    assert store._coerce_bytes(raw_value) == expected


@pytest.mark.anyio
async def test_databricks_litestar_store_crud_and_expiry() -> None:
    """DatabricksLitestarStore executes Delta MERGE INTO, hex decoding, expiry checks, and missing-table handling."""
    future_iso = (datetime.now(UTC) + timedelta(minutes=10)).isoformat()
    past_iso = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    driver = _ScriptedAsyncDriver(
        one_results=[
            {"data": b"hello-session".hex(), "expires_at": future_iso},
            {"expires_at": future_iso},
            {"expires_at": future_iso},
            {"data": b"stale".hex(), "expires_at": past_iso},
        ],
        execute_results=[1, 1, 1, 1, 2, 1],
    )
    cfg = _make_async_config(
        driver,
        extension_config={"litestar": {"session_table": "kv_sessions"}},
    )
    store = DatabricksLitestarStore(cfg)

    assert store.adapter_name == "vertebra_databricks"
    assert store.get_companion_indexes() == []
    ddl = store._table_ddl()
    assert "CREATE TABLE IF NOT EXISTS `main`.`analytics`.`kv_sessions` (" in ddl
    assert (
        "session_id STRING NOT NULL, data BINARY NOT NULL, expires_at TIMESTAMP, PRIMARY KEY (session_id) NOT ENFORCED"
        in ddl
    )
    assert store.downgrade_drops() == [DropStatement("DROP TABLE IF EXISTS `main`.`analytics`.`kv_sessions`")]
    litestar_targets = store.get_schema_targets()
    assert len(litestar_targets) == 1
    assert litestar_targets[0].schema == "main.analytics"
    assert litestar_targets[0].table_name == "kv_sessions"

    await store.create_table()
    await store.set("sid-1", b"hello-session", expires_in=timedelta(minutes=10))
    assert "MERGE INTO `main`.`analytics`.`kv_sessions` t" in driver.executed[-1][0]
    assert "UNHEX(?)" in driver.executed[-1][0]
    assert "CAST(? AS TIMESTAMP) AS expires_at" in driver.executed[-1][0]
    assert driver.executed[-1][1][0] == "sid-1"
    assert driver.executed[-1][1][1] == b"hello-session".hex()
    assert isinstance(driver.executed[-1][1][2], datetime)
    assert driver.executed[-1][1][2].tzinfo == UTC

    payload = await store.get("sid-1", renew_for=timedelta(minutes=15))
    assert payload == b"hello-session"
    assert "UPDATE `main`.`analytics`.`kv_sessions` SET expires_at = ? WHERE session_id = ?" in driver.executed[-1][0]
    assert isinstance(driver.executed[-1][1][0], datetime)

    assert await store.exists("sid-1") is True
    ttl = await store.expires_in("sid-1")
    assert ttl is not None and ttl > 0

    assert await store.get("sid-expired") is None
    assert "DELETE FROM `main`.`analytics`.`kv_sessions` WHERE session_id = ?" in driver.executed[-1][0]

    assert await store.delete_expired() == 2
    assert isinstance(driver.executed[-1][1][0], datetime)
    await store.delete("sid-1")
    await store.delete_all()

    missing_driver = _ScriptedAsyncDriver(fail_with=_MissingTableError())
    missing_store = DatabricksLitestarStore(_make_async_config(missing_driver))
    assert await missing_store.get("sid-1") is None
    assert await missing_store.exists("sid-1") is False
    assert await missing_store.expires_in("sid-1") is None
    assert await missing_store.delete_expired() == 0


@pytest.mark.parametrize(
    ("invalid_name", "expected_exc"),
    [
        ("a.b.c.d", ImproperConfigurationError),
        ("bad; DROP TABLE x", ValueError),
        ("123bad", ValueError),
        ("a" * 64, ValueError),
        ("main.123bad.tbl", ValueError),
        ("tbl\x00x", ValueError),
    ],
)
def test_databricks_litestar_store_rejects_invalid_table_names(
    invalid_name: str,
    expected_exc: type[Exception],
) -> None:
    """DatabricksLitestarStore._ensure_table_name rejects malformed or over-length identifiers."""
    with pytest.raises(expected_exc):
        DatabricksLitestarStore._ensure_table_name(invalid_name)


def test_databricks_reconcile_exports() -> None:
    """Databricks reconciler exposes reconcile, downgrade, and down entrypoints."""
    assert callable(databricks_reconcile.reconcile)
    assert callable(databricks_reconcile.downgrade)
    assert databricks_reconcile.down is databricks_reconcile.downgrade


def test_databricks_package_lazy_exports_and_config_store_bindings() -> None:
    """adapters.databricks exports all declared symbols lazily and rejects unknown attributes."""
    exported = set(databricks_pkg.__all__)
    assert set(dir(databricks_pkg)) >= exported
    for name in databricks_pkg.__all__:
        assert getattr(databricks_pkg, name) is not None

    assert databricks_pkg.DatabricksTokenProvider is DatabricksTokenProvider
    assert DatabricksSyncConfig.events_store_class is DatabricksEventQueueStore
    assert DatabricksSyncConfig.litestar_store_class is DatabricksLitestarStore
    assert DatabricksAsyncConfig.events_store_class is DatabricksEventQueueStore
    assert DatabricksAsyncConfig.litestar_store_class is DatabricksLitestarStore

    missing_name = "NonExistentDatabricksSymbol"
    with pytest.raises(AttributeError):
        _ = getattr(databricks_pkg, missing_name)


def test_databricks_events_table_ddl_enables_column_defaults_feature() -> None:
    """DatabricksEventQueueStore._table_ddl must enable delta.feature.allowColumnDefaults for DEFAULT clauses."""
    store = DatabricksEventQueueStore(_make_sync_config(_ScriptedSyncDriver()))
    ddl = store._table_ddl()
    assert "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')" in ddl
