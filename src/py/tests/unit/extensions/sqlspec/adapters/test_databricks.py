"""Unit tests for Vertebra SQLSpec Databricks adapter."""

from datetime import UTC, datetime, timedelta, timezone
from typing import Any, cast

import msgspec
import pytest
from sqlspec.core import ParameterStyle
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DialectNotSupportedError,
    IntegrityError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
)

from tests.unit.extensions.sqlspec._doubles import FakeAsyncPool, FakeSyncPool
from tests.unit.extensions.sqlspec.adapters._doubles import (
    RecordingAsyncConn,
    RecordingSyncConn,
)
from vertebra.db.adapters.databricks import DatabricksConfig
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import (
    ConnectionFailure,
    NotSupportedError,
    QueryCancelledError,
    SerializationFailure,
)
from vertebra.extensions.sqlspec.adapters.databricks._typing import (
    DatabricksAsyncConnectionContext,
    DatabricksAsyncSessionContext,
    DatabricksConnectionParams,
    DatabricksDriverFeatures,
    DatabricksPoolParams,
    DatabricksSyncConnectionContext,
    DatabricksSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.databricks.config import (
    DatabricksAsyncConfig,
    DatabricksSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.databricks.core import (
    build_connection_config,
    build_statement_config,
    databricks_ensure_utc,
    databricks_row_value,
    default_statement_config,
    driver_profile,
    is_databricks_table_missing,
    map_databricks_exception,
    qualify_databricks_table,
    quote_databricks_identifier,
    split_databricks_table_name,
)
from vertebra.extensions.sqlspec.adapters.databricks.data_dictionary import (
    DatabricksAsyncDataDictionary,
    DatabricksSyncDataDictionary,
    _format_qualified_table,
)
from vertebra.extensions.sqlspec.adapters.databricks.driver import (
    DatabricksAsyncDriver,
    DatabricksSyncDriver,
)
from vertebra.typing import ImproperConfigurationError


class _ItemRecord(msgspec.Struct):
    """Typed record used to verify Databricks SQLSpec schema decoding."""

    id: int
    name: str


class _ErrorWithMeta(Exception):
    """Test exception carrying optional Databricks error class and HTTP status."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_class: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_class = error_class


class _DatabricksSyncConnDouble(RecordingSyncConn):
    """Recording sync double supporting native Arrow and optional REST begin rejection."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        stateless_rest: bool = False,
        fail_execute: Exception | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.stateless_rest = stateless_rest
        self.fail_execute = fail_execute
        self.arrow_calls: list[tuple[str, Any]] = []

    def begin(self) -> None:
        if self.stateless_rest:
            msg = "Databricks transactions are not supported in stateless REST mode"
            raise NotSupportedError(msg)
        super().begin()

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        if self.fail_execute is not None:
            raise self.fail_execute
        return super().execute_with_description(sql, parameters, **kwargs)

    def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        _ = kwargs
        self.arrow_calls.append((sql, parameters))
        cols = self.columns or (list(self.rows[0].keys()) if self.rows else ["id", "name"])
        tuple_rows = [tuple(row[col] for col in cols) for row in self.rows]
        return ArrowCursor.from_rows(tuple_rows, columns=cols, threshold_rows=1)


class _DatabricksAsyncConnDouble(RecordingAsyncConn):
    """Recording async double supporting native Arrow and optional REST begin rejection."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        stateless_rest: bool = False,
        fail_execute: Exception | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.stateless_rest = stateless_rest
        self.fail_execute = fail_execute
        self.arrow_calls: list[tuple[str, Any]] = []

    async def begin(self) -> None:
        if self.stateless_rest:
            msg = "Databricks transactions are not supported in stateless REST mode"
            raise NotSupportedError(msg)
        await super().begin()

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        if self.fail_execute is not None:
            raise self.fail_execute
        return await super().execute_with_description(sql, parameters, **kwargs)

    async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        _ = kwargs
        self.arrow_calls.append((sql, parameters))
        cols = self.columns or (list(self.rows[0].keys()) if self.rows else ["id", "name"])
        tuple_rows = [tuple(row[col] for col in cols) for row in self.rows]
        return ArrowCursor.from_rows(tuple_rows, columns=cols, threshold_rows=1)


class _FakeSyncDataDictionaryDriver:
    """Minimal sync driver double for `DatabricksSyncDataDictionary` queries."""

    def __init__(self, responses: dict[str, Any], *, version: str | None = "15.4.0") -> None:
        self.responses = responses
        self.version = version
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def select_value_or_none(self, sql: Any, **kwargs: Any) -> Any:
        self.calls.append((str(sql), kwargs))
        return self.version

    def select_one_or_none(self, sql: Any, **kwargs: Any) -> dict[str, Any] | None:
        self.calls.append((str(sql), kwargs))
        return {"catalog_name": "main", "schema_name": "analytics"}

    def select(self, sql: Any, **kwargs: Any) -> list[Any]:
        text = str(sql)
        self.calls.append((text, kwargs))
        for key, value in self.responses.items():
            if key in text:
                if isinstance(value, Exception):
                    raise value
                return list(value)
        return []


class _FakeAsyncDataDictionaryDriver:
    """Minimal async driver double for `DatabricksAsyncDataDictionary` queries."""

    def __init__(self, responses: dict[str, Any], *, version: str | None = "15.4.0") -> None:
        self.responses = responses
        self.version = version
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def select_value_or_none(self, sql: Any, **kwargs: Any) -> Any:
        self.calls.append((str(sql), kwargs))
        return self.version

    async def select_one_or_none(self, sql: Any, **kwargs: Any) -> dict[str, Any] | None:
        self.calls.append((str(sql), kwargs))
        return {"catalog_name": "main", "schema_name": "analytics"}

    async def select(self, sql: Any, **kwargs: Any) -> list[Any]:
        text = str(sql)
        self.calls.append((text, kwargs))
        for key, value in self.responses.items():
            if key in text:
                if isinstance(value, Exception):
                    raise value
                return list(value)
        return []


def test_databricks_driver_profile_and_statement_config_isolation() -> None:
    """Verify Databricks parameter profile, QMARK execution style, and isolated JSON codecs."""
    profile = driver_profile()
    assert profile.name == "vertebra_databricks"
    assert profile.default_style == ParameterStyle.QMARK
    assert profile.default_execution_style == ParameterStyle.QMARK
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == frozenset(
        {
            ParameterStyle.QMARK,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_PYFORMAT,
        }
    )
    assert profile.default_dialect == "databricks"
    assert profile.has_native_list_expansion is False

    default_cfg = default_statement_config()

    def custom_ser(value: Any) -> str:
        return f"custom:{value}"

    def custom_deser(raw: str) -> Any:
        return {"wrapped": raw}

    custom_cfg = build_statement_config(json_serializer=custom_ser, json_deserializer=custom_deser)
    default_again = default_statement_config()

    assert default_cfg is not default_again
    assert default_cfg.dialect == "databricks"
    assert custom_cfg.dialect == "databricks"
    assert custom_cfg.parameter_config.json_serializer is custom_ser
    assert custom_cfg.parameter_config.json_deserializer is custom_deser
    assert default_again.parameter_config.json_serializer is not custom_ser


def test_databricks_build_connection_config_urls_aliases_and_errors() -> None:
    """Verify `build_connection_config` normalizes URLs, aliases, extra maps, brokers, and rejects unknowns."""
    broker_sentinel = object()
    from_url_cfg = build_connection_config(
        connection_config={
            "url": "databricks://test-token-placeholder@adb-123.azuredatabricks.net/main/analytics?warehouse_id=wh1",
            "dsn": "databricks://ignored@other.example.com/x/y",
            "share_pool": True,
            "min_size": 1,
            "max_size": 4,
            "driver": "databricks",
        },
        driver_features={"enable_events": True},
        broker=broker_sentinel,
        overrides={"schema": "reporting"},
    )
    assert from_url_cfg.host == "https://adb-123.azuredatabricks.net"
    assert from_url_cfg.token == "test-token-placeholder"
    assert from_url_cfg.warehouse_id == "wh1"
    assert from_url_cfg.catalog == "main"
    assert from_url_cfg.schema == "reporting"
    assert from_url_cfg.broker is broker_sentinel

    def token_fn() -> str:
        return "test-token-placeholder"

    alias_cfg = build_connection_config(
        connection_config={
            "server_hostname": "ws.cloud.databricks.com",
            "access_token": "test-token-placeholder",
            "credentials_provider": token_fn,
            "extra": {"warehouse_id": "wh2", "catalog": "prod"},
        }
    )
    assert alias_cfg.host == "ws.cloud.databricks.com"
    assert alias_cfg.token == "test-token-placeholder"
    assert alias_cfg.token_provider is token_fn
    assert alias_cfg.warehouse_id == "wh2"
    assert alias_cfg.catalog == "prod"

    pem_bytes = b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"
    str_pem_cfg = build_connection_config(
        connection_config={
            "host": "ws.cloud.databricks.com",
            "warehouse_id": "wh2",
            "ca_pem": pem_bytes.decode("utf-8"),
        }
    )
    assert str_pem_cfg.ca_pem == pem_bytes

    with pytest.raises(ImproperConfigurationError, match="extra"):
        build_connection_config(connection_config={"extra": "not-a-mapping"})

    with pytest.raises(ImproperConfigurationError, match="Unsupported Databricks pool/connection parameter"):
        build_connection_config(connection_config={"host": "ws.example.com", "bogus_opt": 1})


@pytest.mark.parametrize(
    ("raw_name", "expected"),
    [
        ("events", (None, None, "events")),
        ("analytics.events", (None, "analytics", "events")),
        ("main.analytics.events", ("main", "analytics", "events")),
        ("`main`.`analytics`.`events`", ("main", "analytics", "events")),
        ("`my..table`", (None, None, "my..table")),
        ("`main`.`my..table`", (None, "main", "my..table")),
    ],
)
def test_databricks_split_table_name_valid(raw_name: str, expected: tuple[str | None, str | None, str]) -> None:
    """Verify 1-, 2-, and 3-part Unity Catalog table name splitting."""
    assert split_databricks_table_name(raw_name) == expected


@pytest.mark.parametrize(
    "bad_name",
    [
        "",
        "   ",
        "a.b.c.d",
        "main..events",
        ".events",
        "events.",
        "main. .events",
        "` `.events",
        "main\x00events",
        "main\nevents",
        "main\x1fevents",
        "main\x7fevents",
    ],
)
def test_databricks_split_table_name_rejects_invalid(bad_name: str) -> None:
    """Verify empty, malformed, control-char, or >3-segment table identifiers raise `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError):
        split_databricks_table_name(bad_name)


@pytest.mark.parametrize(
    "bad_ident", ["", "   ", "main..events", ".events", "events.", "bad\x00id", "bad\nid", "a\x7fb"]
)
def test_databricks_quote_identifier_rejects_invalid(bad_ident: str) -> None:
    """Verify `quote_databricks_identifier` rejects empty segments and ASCII control characters."""
    with pytest.raises(ImproperConfigurationError):
        quote_databricks_identifier(bad_ident)


def test_databricks_identifier_value_and_storage_helpers() -> None:
    """Verify quoting, table qualification, UTC coercion, row extraction, and missing table checks."""
    assert quote_databricks_identifier("main.analytics.my`tbl") == "`main`.`analytics`.`my``tbl`"

    cfg = DatabricksConfig(host="ws.example.com", warehouse_id="wh1", catalog="main", schema="analytics")
    assert qualify_databricks_table(cfg, "orders") == "`main`.`analytics`.`orders`"
    assert qualify_databricks_table(cfg, "sales.orders") == "`main`.`sales`.`orders`"
    assert qualify_databricks_table(cfg, "raw.sales.orders") == "`raw`.`sales`.`orders`"
    assert qualify_databricks_table({"schema": "s1"}, "orders") == "`s1`.`orders`"
    assert qualify_databricks_table(None, "orders") == "`orders`"

    naive = datetime(2026, 1, 2, 3, 4, 5)
    assert databricks_ensure_utc(naive) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    offset_dt = datetime(2026, 1, 2, 5, 4, 5, tzinfo=timezone(timedelta(hours=2)))
    assert databricks_ensure_utc(offset_dt) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert databricks_ensure_utc("2026-01-02T03:04:05Z") == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

    assert databricks_row_value({"ID": 9}, "id", 0) == 9
    assert databricks_row_value((10, 20), "second", 1) == 20
    assert databricks_row_value(_ItemRecord(id=5, name="x"), "name", 1) == "x"

    assert is_databricks_table_missing(RuntimeError("TABLE_OR_VIEW_NOT_FOUND: main.s.t")) is True
    assert is_databricks_table_missing(RuntimeError("Table cannot be found")) is True
    assert is_databricks_table_missing(RuntimeError("Relation does not exist")) is True
    assert is_databricks_table_missing(RuntimeError("permission denied")) is False


@pytest.mark.parametrize(
    ("exc", "expected_cls"),
    [
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("rest"), DialectNotSupportedError),
        (QueryCancelledError("cancelled"), OperationCancelledError),
        (SerializationFailure("conflict"), SerializationConflictError),
        (ConnectionFailure("reset"), DatabaseConnectionError),
        (_ErrorWithMeta("auth", status_code=401), PermissionDeniedError),
        (_ErrorWithMeta("forbidden", status_code=403), PermissionDeniedError),
        (_ErrorWithMeta("missing", status_code=404), NotFoundError),
        (_ErrorWithMeta("req timeout", status_code=408), QueryTimeoutError),
        (_ErrorWithMeta("gateway timeout", status_code=504), QueryTimeoutError),
        (_ErrorWithMeta("conflict", status_code=409), IntegrityError),
        (_ErrorWithMeta("throttled", status_code=429), OperationalError),
        (_ErrorWithMeta("bad syntax in query", status_code=400), SQLParsingError),
        (_ErrorWithMeta("mismatched input 'FROM'", status_code=400), SQLParsingError),
        (_ErrorWithMeta("unexpected token ';'", status_code=400), SQLParsingError),
        (_ErrorWithMeta("Databricks SQL error: invalid cast", status_code=400), DataError),
        (_ErrorWithMeta("invalid decimal value", status_code=400), DataError),
        (_ErrorWithMeta("bad", error_class="PARSE_SYNTAX_ERROR"), SQLParsingError),
        (_ErrorWithMeta("missing", error_class="TABLE_OR_VIEW_NOT_FOUND"), NotFoundError),
        (_ErrorWithMeta("missing", error_class="SCHEMA_NOT_FOUND"), NotFoundError),
        (_ErrorWithMeta("denied", error_class="PERMISSION_DENIED"), PermissionDeniedError),
        (_ErrorWithMeta("delta", error_class="DELTA_CONCURRENT_APPEND"), SerializationConflictError),
        (_ErrorWithMeta("check", error_class="CHECK_CONSTRAINT_VIOLATION"), CheckViolationError),
        (_ErrorWithMeta("null", error_class="NOT_NULL_CONSTRAINT_VIOLATION"), NotNullViolationError),
        (_ErrorWithMeta("expired", error_class="SESSION_EXPIRED"), DatabaseConnectionError),
        (_ErrorWithMeta("slow", error_class="TIMED_OUT"), QueryTimeoutError),
        (RuntimeError("unmapped error"), None),
    ],
)
def test_databricks_map_exception(exc: BaseException, expected_cls: type[Exception] | None) -> None:
    """Verify Databricks exception mapping across native errors, HTTP statuses, and SQL error classes."""
    mapped = map_databricks_exception(exc)
    if expected_cls is None:
        assert mapped is None
    else:
        assert isinstance(mapped, expected_cls)


@pytest.mark.anyio
async def test_databricks_data_dictionaries_sync_and_async() -> None:
    """Verify sync and async Databricks data dictionaries including metadata getters and SHOW/DESCRIBE fallback."""
    sync_dd = DatabricksSyncDataDictionary()
    async_dd = DatabricksAsyncDataDictionary()
    assert sync_dd.dialect == "databricks"
    assert async_dd.dialect == "databricks"
    assert sync_dd.list_available_features() == async_dd.list_available_features()
    assert len(async_dd.list_available_features()) > 0

    sync_driver = _FakeSyncDataDictionaryDriver(
        {
            "tables": [{"table_name": "orders", "table_schema": "analytics", "table_catalog": "main"}],
            "columns": [{"column_name": "id", "data_type": "BIGINT", "is_nullable": "NO"}],
        }
    )
    assert sync_dd.get_optimal_type(sync_driver, "json") == await async_dd.get_optimal_type(sync_driver, "json")
    assert sync_dd.get_indexes(sync_driver, "orders") == []

    async_driver = _FakeAsyncDataDictionaryDriver(
        {
            "information_schema.tables": [
                {"table_name": "orders", "schema_name": "analytics", "table_catalog": "main"}
            ],
            "information_schema.columns": [
                {"column_name": "id", "data_type": "BIGINT", "is_nullable": "NO", "table_name": "orders"}
            ],
            "table_constraints": [],
        }
    )
    version = await async_dd.get_version(async_driver)
    assert version is not None
    assert await async_dd.get_version(async_driver) == version
    assert isinstance(await async_dd.get_feature_flag(async_driver, "supports_json"), bool)
    assert await async_dd.get_indexes(async_driver, "orders") == []
    tables = await async_dd.get_tables(async_driver, schema="main.analytics")
    assert len(tables) == 1
    assert tables[0].get("table_name") == "orders"
    columns = await async_dd.get_columns(async_driver, table="orders", schema="main.analytics")
    assert len(columns) == 1
    assert columns[0].get("column_name") == "id"
    assert await async_dd.get_foreign_keys(async_driver, table="orders", schema="main.analytics") == []

    fallback_driver = _FakeAsyncDataDictionaryDriver(
        {
            "information_schema": PermissionDeniedError("system.information_schema denied"),
            "SHOW TABLES": [{"database": "legacy", "tableName": "events", "isTemporary": False}],
            "DESCRIBE TABLE": [{"col_name": "event_id", "data_type": "string", "comment": ""}],
        }
    )
    fallback_tables = await async_dd.get_tables(fallback_driver, schema="hive_metastore.legacy")
    assert len(fallback_tables) == 1
    assert fallback_tables[0].get("table_name") == "events"
    fallback_cols = await async_dd.get_columns(fallback_driver, table="events", schema="hive_metastore.legacy")
    assert len(fallback_cols) == 1
    assert fallback_cols[0].get("column_name") == "event_id"


@pytest.mark.parametrize(
    ("catalog_name", "schema_name", "table_name", "expected"),
    [
        ("main", "analytics", "orders", "`main`.`analytics`.`orders`"),
        (None, "analytics", "orders", "`analytics`.`orders`"),
        ("main", None, "orders", "`orders`"),
        (None, None, "orders", "`orders`"),
    ],
)
def test_databricks_format_qualified_table(
    catalog_name: str | None,
    schema_name: str | None,
    table_name: str,
    expected: str,
) -> None:
    """Verify `_format_qualified_table` omits `catalog_name` whenever `schema_name` is `None`."""
    assert _format_qualified_table(catalog_name, schema_name, table_name) == expected


@pytest.mark.anyio
async def test_databricks_connection_context_cleanup_rest_vs_thrift() -> None:
    """Verify contexts skip rollback on stateless REST connections and roll back open Thrift transactions."""
    rest_sync = _DatabricksSyncConnDouble(stateless_rest=True)
    sync_cfg = DatabricksSyncConfig(
        host="ws.example.com",
        warehouse_id="wh1",
        connection_instance=FakeSyncPool(rest_sync),
        driver_features={"reset_session_on_release": True},
    )
    with DatabricksSyncConnectionContext(sync_cfg) as conn:
        assert cast("Any", conn) is rest_sync
        assert conn.in_transaction is False
    assert rest_sync.tx_events == []
    assert rest_sync.calls == []

    thrift_sync = _DatabricksSyncConnDouble(stateless_rest=False)
    thrift_sync_cfg = DatabricksSyncConfig(
        host="ws.example.com",
        http_path="/sql/protocolv1/o/1/cluster",
        protocol="thrift",
        connection_instance=FakeSyncPool(thrift_sync),
    )
    with pytest.raises(RuntimeError, match="boom"), DatabricksSyncConnectionContext(thrift_sync_cfg) as conn:
        conn.begin()
        raise RuntimeError("boom")
    assert thrift_sync.tx_events == ["begin", "rollback"]

    rest_async = _DatabricksAsyncConnDouble(stateless_rest=True)
    async_cfg = DatabricksAsyncConfig(
        host="ws.example.com",
        warehouse_id="wh1",
        connection_instance=FakeAsyncPool(rest_async),
        driver_features={"reset_session_on_release": True},
    )
    async with DatabricksAsyncConnectionContext(async_cfg) as conn:
        assert cast("Any", conn) is rest_async
        assert conn.in_transaction is False
    assert rest_async.tx_events == []
    assert rest_async.calls == []

    thrift_async = _DatabricksAsyncConnDouble(stateless_rest=False)
    thrift_async_cfg = DatabricksAsyncConfig(
        host="ws.example.com",
        http_path="/sql/protocolv1/o/1/cluster",
        protocol="thrift",
        connection_instance=FakeAsyncPool(thrift_async),
    )
    with pytest.raises(RuntimeError, match="async boom"):
        async with DatabricksAsyncConnectionContext(thrift_async_cfg) as conn:
            await conn.begin()
            raise RuntimeError("async boom")
    assert thrift_async.tx_events == ["begin", "rollback"]


def test_databricks_sync_driver_queries_arrow_transactions_and_errors() -> None:
    """Verify `DatabricksSyncDriver` QMARK execution, typed records, Arrow results, and error mapping."""
    conn = _DatabricksSyncConnDouble(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
    driver = DatabricksSyncDriver(conn)

    assert driver.dialect == "databricks"
    assert driver.resolve_last_inserted_id(None) is None
    assert isinstance(driver.data_dictionary, DatabricksSyncDataDictionary)

    records = driver.select("SELECT id, name FROM items WHERE id = ?", 1, schema_type=_ItemRecord)
    assert records == [_ItemRecord(id=1, name="alpha")]

    arrow_result = driver.select_to_arrow("SELECT id, name FROM items WHERE id = ?", 1)
    assert arrow_result.rows_affected == 1
    assert arrow_result.to_dict() == [{"id": 1, "name": "alpha"}]
    assert len(conn.arrow_calls) == 1

    driver.begin()
    driver.commit()
    assert conn.tx_events == ["begin", "commit"]

    rest_driver = DatabricksSyncDriver(_DatabricksSyncConnDouble(stateless_rest=True))
    with pytest.raises(DialectNotSupportedError):
        rest_driver.begin()

    err_driver = DatabricksSyncDriver(
        _DatabricksSyncConnDouble(fail_execute=_ErrorWithMeta("missing", error_class="TABLE_OR_VIEW_NOT_FOUND"))
    )
    with pytest.raises(NotFoundError):
        err_driver.select("SELECT * FROM missing_tbl")


@pytest.mark.anyio
async def test_databricks_async_driver_queries_arrow_transactions_and_errors() -> None:
    """Verify `DatabricksAsyncDriver` QMARK execution, typed records, Arrow results, and error mapping."""
    conn = _DatabricksAsyncConnDouble(rows=[{"id": 2, "name": "beta"}], columns=["id", "name"])
    driver = DatabricksAsyncDriver(conn)

    assert driver.dialect == "databricks"
    assert driver.resolve_last_inserted_id(None) is None
    assert isinstance(driver.data_dictionary, DatabricksAsyncDataDictionary)

    records = await driver.select("SELECT id, name FROM items WHERE id = ?", 2, schema_type=_ItemRecord)
    assert records == [_ItemRecord(id=2, name="beta")]

    arrow_result = await driver.select_to_arrow("SELECT id, name FROM items WHERE id = ?", 2)
    assert arrow_result.rows_affected == 1
    assert arrow_result.to_dict() == [{"id": 2, "name": "beta"}]
    assert len(conn.arrow_calls) == 1

    await driver.begin()
    await driver.rollback()
    assert conn.tx_events == ["begin", "rollback"]

    rest_driver = DatabricksAsyncDriver(_DatabricksAsyncConnDouble(stateless_rest=True))
    with pytest.raises(DialectNotSupportedError):
        await rest_driver.begin()

    err_driver = DatabricksAsyncDriver(
        _DatabricksAsyncConnDouble(fail_execute=_ErrorWithMeta("denied", status_code=403))
    )
    with pytest.raises(PermissionDeniedError):
        await err_driver.select("SELECT * FROM secret_tbl")


@pytest.mark.anyio
async def test_databricks_configs_derive_pool_replicas_and_lifecycle() -> None:
    """Verify Databricks sync/async configs, replica parsing, `derive_pool`, and session/connection lifecycles."""
    parent_features: dict[str, Any] = {"reset_session_on_release": False}
    sync_cfg = DatabricksSyncConfig(
        "databricks://test-token-placeholder@ws1.cloud.databricks.com/main/analytics?warehouse_id=wh1",
        driver_features=parent_features,
    )
    assert sync_cfg.driver_config.host == "https://ws1.cloud.databricks.com"
    assert sync_cfg.driver_config.catalog == "main"
    assert sync_cfg.driver_config.schema == "analytics"
    assert sync_cfg.driver_config.token == "test-token-placeholder"

    derived = sync_cfg.derive_pool(
        warehouse_id="wh2",
        driver_features_overrides={"reset_session_on_release": True},
    )
    assert derived.driver_config.host == "https://ws1.cloud.databricks.com"
    assert derived.driver_config.warehouse_id == "wh2"
    assert derived.driver_config.catalog == "main"
    assert derived.driver_config.schema == "analytics"
    assert derived.driver_config.token == "test-token-placeholder"
    assert derived.driver_features["reset_session_on_release"] is True
    assert sync_cfg.driver_features["reset_session_on_release"] is False

    def alt_provider() -> str:
        return "test-token-placeholder"

    derived_token = sync_cfg.derive_pool(warehouse_id="wh3", access_token="override-token-placeholder")
    assert derived_token.driver_config.warehouse_id == "wh3"
    assert derived_token.driver_config.token == "override-token-placeholder"
    assert sync_cfg.driver_config.token == "test-token-placeholder"

    derived_provider = sync_cfg.derive_pool(warehouse_id="wh4", credentials_provider=alt_provider)
    assert derived_provider.driver_config.warehouse_id == "wh4"
    assert derived_provider.driver_config.token_provider is alt_provider
    assert sync_cfg.driver_config.token_provider is None

    pem_bytes = b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"
    rich_cfg = DatabricksSyncConfig(
        "databricks://test-token-placeholder@ws1.cloud.databricks.com/main/analytics?warehouse_id=wh1&protocol=thrift&disposition=inline",
        ca_pem=pem_bytes,
    )
    derived_url = rich_cfg.derive_pool(url="databricks://ws2.cloud.databricks.com?warehouse_id=wh2")
    assert derived_url.driver_config.host == "https://ws2.cloud.databricks.com"
    assert derived_url.driver_config.warehouse_id == "wh2"
    assert derived_url.driver_config.catalog == "main"
    assert derived_url.driver_config.schema == "analytics"
    assert derived_url.driver_config.token == "test-token-placeholder"
    assert derived_url.driver_config.protocol == "thrift"
    assert derived_url.driver_config.disposition == "inline"
    assert derived_url.driver_config.ca_pem == pem_bytes

    derived_url_override = rich_cfg.derive_pool(
        url="databricks://override-token-placeholder@ws3.cloud.databricks.com/other/sch?warehouse_id=wh3&protocol=rest"
    )
    assert derived_url_override.driver_config.token == "override-token-placeholder"
    assert derived_url_override.driver_config.catalog == "other"
    assert derived_url_override.driver_config.schema == "sch"
    assert derived_url_override.driver_config.protocol == "rest"
    assert derived_url_override.driver_config.disposition == "inline"
    assert derived_url_override.driver_config.ca_pem == pem_bytes

    explicit_cfg = DatabricksSyncConfig(
        DatabricksConfig(
            host="https://ws-obj.cloud.databricks.com",
            warehouse_id="wh-obj",
            catalog="obj_cat",
            schema="obj_sch",
            token="test-token-placeholder",
            ca_pem=pem_bytes,
        )
    )
    derived_obj = explicit_cfg.derive_pool(query_timeout_ms=9_000)
    assert derived_obj.driver_config.host == "https://ws-obj.cloud.databricks.com"
    assert derived_obj.driver_config.warehouse_id == "wh-obj"
    assert derived_obj.driver_config.catalog == "obj_cat"
    assert derived_obj.driver_config.schema == "obj_sch"
    assert derived_obj.driver_config.ca_pem == pem_bytes
    assert derived_obj.driver_config.query_timeout_ms == 9_000

    replica_cfg = DatabricksSyncConfig(
        host="ws1.cloud.databricks.com",
        warehouse_id="wh1",
        replicas=["databricks://test-token-placeholder@ws2.cloud.databricks.com/main/analytics?warehouse_id=wh2"],
    )
    assert replica_cfg.has_replicas is True
    default_group = replica_cfg.replica_groups["default"]
    assert len(default_group.configs) == 1
    assert default_group.configs[0].driver_config.host == "https://ws2.cloud.databricks.com"

    with pytest.raises(ImproperConfigurationError):
        DatabricksSyncConfig(host="ws1.cloud.databricks.com", warehouse_id="wh1", replicas=True)
    with pytest.raises(ImproperConfigurationError, match="empty"):
        DatabricksSyncConfig(host="ws1.cloud.databricks.com", warehouse_id="wh1", replicas=["   "])
    with pytest.raises(ImproperConfigurationError, match="databricks://"):
        DatabricksSyncConfig(
            host="ws1.cloud.databricks.com",
            warehouse_id="wh1",
            replicas=["https://ws2.cloud.databricks.com"],
        )

    ns = sync_cfg.get_signature_namespace()
    assert ns["DatabricksConnectionParams"] is DatabricksConnectionParams
    assert ns["DatabricksPoolParams"] is DatabricksPoolParams
    assert ns["DatabricksDriverFeatures"] is DatabricksDriverFeatures
    assert ns["DatabricksSyncDriver"] is DatabricksSyncDriver
    assert ns["DatabricksSyncConnectionContext"] is DatabricksSyncConnectionContext
    assert ns["DatabricksSyncSessionContext"] is DatabricksSyncSessionContext

    seen_hooks: list[Any] = []
    sync_conn = _DatabricksSyncConnDouble(rows=[{"id": 7, "name": "ok"}], columns=["id", "name"])
    live_sync_cfg = DatabricksSyncConfig(
        host="ws1.cloud.databricks.com",
        warehouse_id="wh1",
        connection_instance=FakeSyncPool(sync_conn),
        driver_features={"on_connection_create": seen_hooks.append},
    )
    with live_sync_cfg.provide_connection() as raw_conn:
        assert cast("Any", raw_conn) is sync_conn
    with live_sync_cfg.provide_session() as session:
        assert isinstance(session, DatabricksSyncDriver)
        assert session.select("SELECT id, name FROM t") == [{"id": 7, "name": "ok"}]
    assert seen_hooks == [sync_conn]

    async_conn = _DatabricksAsyncConnDouble(rows=[{"id": 8, "name": "async-ok"}], columns=["id", "name"])
    live_async_cfg = DatabricksAsyncConfig(
        host="ws1.cloud.databricks.com",
        warehouse_id="wh1",
        connection_instance=FakeAsyncPool(async_conn),
    )
    async_ns = live_async_cfg.get_signature_namespace()
    assert async_ns["DatabricksAsyncDriver"] is DatabricksAsyncDriver
    assert async_ns["DatabricksAsyncConnectionContext"] is DatabricksAsyncConnectionContext
    assert async_ns["DatabricksAsyncSessionContext"] is DatabricksAsyncSessionContext
    async with live_async_cfg.provide_connection() as raw_async_conn:
        assert cast("Any", raw_async_conn) is async_conn
    async with live_async_cfg.provide_session() as async_session:
        assert isinstance(async_session, DatabricksAsyncDriver)
        assert await async_session.select("SELECT id, name FROM t") == [{"id": 8, "name": "async-ok"}]
