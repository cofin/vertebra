"""Unit tests for the Vertebra Apache DataFusion SQLSpec adapter."""

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import msgspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlspec import SQL
from sqlspec.core import ParameterStyle
from sqlspec.data_dictionary import VersionInfo
from sqlspec.exceptions import (
    DatabaseConnectionError,
    DataError,
    DialectNotSupportedError,
    NotFoundError,
    OperationCancelledError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
)

from tests.unit.extensions.sqlspec.adapters._doubles import RecordingAsyncConn, RecordingSyncConn
from vertebra.db.adapters.datafusion.config import DataFusionConfig, TableRegistration
from vertebra.db.adapters.datafusion.driver import DataFusionEngine
from vertebra.db.driver import ConnectionFailure, NotSupportedError, QueryCancelledError, SerializationFailure
from vertebra.extensions.sqlspec.adapters.datafusion._typing import (
    DataFusionAsyncConnectionContext,
    DataFusionAsyncSessionContext,
    DataFusionConnectionParams,
    DataFusionDriverFeatures,
    DataFusionPoolParams,
    DataFusionSyncConnectionContext,
    DataFusionSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.datafusion.config import (
    DataFusionAsyncConfig,
    DataFusionSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    build_connection_config,
    build_statement_config,
    coerce_table_registrations,
    datafusion_ensure_utc,
    datafusion_row_value,
    default_statement_config,
    driver_profile,
    enable_information_schema,
    escape_sql_literal,
    is_datafusion_table_missing,
    map_datafusion_exception,
    quote_datafusion_identifier,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.adapters.datafusion.data_dictionary import (
    DATAFUSION_CONFIG,
    DataFusionAsyncDataDictionary,
    DataFusionSyncDataDictionary,
)
from vertebra.extensions.sqlspec.adapters.datafusion.driver import (
    DataFusionAsyncDriver,
    DataFusionSyncDriver,
)
from vertebra.storage import MemoryConfig, SyncObjectStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json

_REQUIRES_DATAFUSION = pytest.mark.skipif(
    import_optional("datafusion") is None,
    reason="optional 'datafusion' package not installed",
)


class _MetricRow(msgspec.Struct):
    """Typed projection model for `to_schema()` verification."""

    id: int
    label: str


def _write_sample_sources(tmp_path: Path) -> tuple[Path, Path, Path]:
    """Write matching Parquet, CSV, and NDJSON files under `tmp_path`."""
    parquet_path = tmp_path / "metrics.parquet"
    pq.write_table(
        pa.table({"id": [1, 2, 3], "label": ["alpha", "beta", "gamma"]}),
        parquet_path,
    )
    csv_path = tmp_path / "items.csv"
    csv_path.write_text("id,label\n10,ten\n20,twenty\n", encoding="utf-8")
    ndjson_path = tmp_path / "events.ndjson"
    ndjson_path.write_text(
        '{"id": 100, "label": "click"}\n{"id": 200, "label": "view"}\n',
        encoding="utf-8",
    )
    return parquet_path, csv_path, ndjson_path


def test_datafusion_driver_profile_and_statement_config() -> None:
    """Verify NUMERIC/$1 profile, postgres SQLGlot AST parsing, and codec isolation."""
    profile = driver_profile()
    assert profile.name == "vertebra_datafusion"
    assert profile.default_style is ParameterStyle.NUMERIC
    assert profile.default_execution_style is ParameterStyle.NUMERIC
    assert profile.supported_execution_styles == frozenset({ParameterStyle.NUMERIC})
    assert profile.default_dialect == "postgres"

    default_cfg = default_statement_config()
    assert default_cfg.dialect == "postgres"
    assert default_cfg.parameter_config.default_parameter_style is ParameterStyle.NUMERIC
    assert default_cfg.parameter_config.json_serializer is encode_json
    assert default_cfg.parameter_config.json_deserializer is decode_json
    assert default_cfg.parameter_config is not default_statement_config().parameter_config

    stmt = SQL("SELECT id FROM metrics WHERE id = ?", 7, statement_config=default_cfg)
    compiled_sql, compiled_params = stmt.compile()
    assert "$1" in compiled_sql
    assert compiled_params == [7]
    assert stmt.returns_rows() is True

    custom_cfg = build_statement_config(json_serializer=repr, json_deserializer=lambda text: {"raw": text})
    assert custom_cfg.parameter_config.json_serializer is repr
    custom_deser = custom_cfg.parameter_config.json_deserializer
    assert custom_deser is not None
    assert custom_deser("ok") == {"raw": "ok"}
    assert default_statement_config().parameter_config.json_serializer is encode_json


def test_datafusion_build_connection_config() -> None:
    """Verify URL/DSN handling, overrides, ignored pool/broker keys, and invalid key rejection."""
    default_cfg = build_connection_config()
    assert default_cfg == DataFusionConfig()

    from_url = build_connection_config(
        connection_config={
            "url": "datafusion://in_process?target_partitions=2&memory_limit_mb=256",
            "dsn": "datafusion://in_process?target_partitions=8",
            "share_pool": True,
            "min_size": 1,
            "max_size": 4,
            "driver": "datafusion",
        },
        driver_features={"enable_events": True},
        broker=object(),
        overrides={"memory_limit_mb": 1024, "target_partitions": None},
    )
    assert from_url.mode == "in_process"
    assert from_url.target_partitions == 2
    assert from_url.memory_limit_mb == 1024

    from_extra = build_connection_config(
        connection_config={"extra": {"target_partitions": 6, "memory_limit_mb": 768}},
    )
    assert from_extra.target_partitions == 6
    assert from_extra.memory_limit_mb == 768

    with pytest.raises(ImproperConfigurationError, match="Unsupported DataFusion pool/connection parameter"):
        build_connection_config(connection_config={"unknown_flag": True})

    with pytest.raises(ImproperConfigurationError, match="must be a mapping"):
        build_connection_config(connection_config={"extra": ["not", "a", "mapping"]})

    with pytest.raises(ImproperConfigurationError, match="pgwire_fdw"):
        build_connection_config(connection_config={"mode": "pgwire_fdw"})

    with pytest.raises(ImproperConfigurationError, match="host:port"):
        build_connection_config(connection_config={"url": "datafusion://localhost:50051"})


def test_datafusion_coerce_table_registrations_and_helpers(tmp_path: Path) -> None:
    """Verify table registration coercion across formats plus identifier and value helpers."""
    parquet_path, csv_path, ndjson_path = _write_sample_sources(tmp_path)

    from_mapping = coerce_table_registrations(
        {
            "metrics": str(parquet_path),
            "items": {"uri": str(csv_path), "format": "csv"},
            "events": TableRegistration(name="ignored_alias", uri=str(ndjson_path), format="ndjson"),
            "mem": TableRegistration(name="mem", uri="arrow://mem", format="arrow"),
            "remote": "s3://analytics-bucket/data/sales.parquet",
        }
    )
    by_name = {reg.name: reg for reg in from_mapping}
    assert by_name["metrics"].format == "parquet"
    assert by_name["items"].format == "csv"
    assert by_name["events"].format == "ndjson"
    assert by_name["mem"].format == "arrow"
    assert by_name["remote"].uri == "s3://analytics-bucket/data/sales.parquet"

    from_seq = coerce_table_registrations(
        [
            TableRegistration(name="t1", uri=str(parquet_path), format="parquet"),
            {"name": "t2", "uri": str(csv_path)},
        ]
    )
    assert [(reg.name, reg.format) for reg in from_seq] == [("t1", "parquet"), ("t2", "csv")]
    assert coerce_table_registrations(None) == ()

    with pytest.raises(ImproperConfigurationError):
        coerce_table_registrations({"bad": {"uri": ""}})

    assert quote_datafusion_identifier("public.metrics") == '"public"."metrics"'
    assert split_schema_and_table("metrics") == ("public", "metrics")
    assert split_schema_and_table("analytics.metrics") == ("analytics", "metrics")
    with pytest.raises(ImproperConfigurationError, match="must not be empty"):
        split_schema_and_table("   ")
    with pytest.raises(ImproperConfigurationError, match="at most two parts"):
        split_schema_and_table("catalog.analytics.metrics")
    assert escape_sql_literal("o'hare") == "o''hare"

    naive_dt = datetime(2026, 5, 1, 12, 0, 0)
    assert datafusion_ensure_utc(naive_dt) == naive_dt.replace(tzinfo=UTC)
    offset_dt = datetime(2026, 5, 1, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    assert datafusion_ensure_utc(offset_dt) == datetime(2026, 5, 1, 12, 0, 0, tzinfo=UTC)
    assert datafusion_ensure_utc("2026-05-01T12:00:00Z") == datetime(2026, 5, 1, 12, 0, 0, tzinfo=UTC)

    assert datafusion_row_value({"Table_Name": "metrics"}, "table_name", 0) == "metrics"
    assert datafusion_row_value(("public", "metrics"), "table_name", 1) == "metrics"


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("cancelled"), OperationCancelledError),
        (SerializationFailure("conflict"), SerializationConflictError),
        (ConnectionFailure("conn lost"), DatabaseConnectionError),
        (Exception("Error during planning: table 'datafusion.public.missing' not found"), NotFoundError),
        (Exception("Schema 'custom' does not exist"), NotFoundError),
        (Exception("SQL parser error: Expected an expression"), SQLParsingError),
        (Exception("Schema error: No field named foo"), SQLParsingError),
        (Exception("Arrow error: Cannot cast Utf8 to Int64"), DataError),
        (Exception("Table 'metrics' already exists"), UniqueViolationError),
        (Exception("This feature is not implemented: ROLLUP"), DialectNotSupportedError),
        (Exception("Execution cancelled by user"), OperationCancelledError),
        (RuntimeError("unrelated failure"), None),
    ],
)
def test_datafusion_exception_mapping(exc: BaseException, expected: type[Exception] | None) -> None:
    """Verify native DataFusion and Vertebra exceptions map onto the SQLSpec hierarchy."""
    mapped = map_datafusion_exception(exc)
    if expected is None:
        assert mapped is None
    else:
        assert isinstance(mapped, expected)
        assert mapped.__cause__ is exc


def test_datafusion_is_table_missing() -> None:
    """Verify table-missing detection across DataFusion planning and schema error messages."""
    assert is_datafusion_table_missing(Exception("Error during planning: table 'datafusion.public.t' not found"))
    assert is_datafusion_table_missing(Exception("schema 's' does not exist"))
    assert not is_datafusion_table_missing(Exception("SQL parser error"))


@_REQUIRES_DATAFUSION
def test_datafusion_enable_information_schema_live() -> None:
    """Verify `enable_information_schema` exposes registered tables on a live engine."""
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("metrics", pa.table({"id": [1], "label": ["ok"]}))
    enable_information_schema(engine)
    rows = engine.execute_dicts(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'",
    )
    assert any(row["table_name"] == "metrics" for row in rows)


@pytest.mark.anyio
async def test_datafusion_data_dictionary_metadata_offline() -> None:
    """Verify sync and async DataFusion data dictionary metadata without the optional `datafusion` package."""
    sync_driver = DataFusionSyncDriver(RecordingSyncConn())
    dd = sync_driver.data_dictionary
    assert isinstance(dd, DataFusionSyncDataDictionary)
    assert dd.get_dialect_config() is DATAFUSION_CONFIG
    assert dd.resolve_schema(None) == "public"
    assert dd.resolve_ddl_dialect(sync_driver) == "postgres"
    assert dd.list_available_features() == sorted(DATAFUSION_CONFIG.feature_flags.keys())
    assert dd.get_feature_flag(sync_driver, "supports_arrow") is True
    assert dd.get_feature_flag(sync_driver, "supports_transactions") is False
    assert dd.get_optimal_type(sync_driver, "integer") == "BIGINT"
    assert dd.get_optimal_type(sync_driver, "unknown") == "VARCHAR"

    async_driver = DataFusionAsyncDriver(RecordingAsyncConn())
    add = async_driver.data_dictionary
    assert isinstance(add, DataFusionAsyncDataDictionary)
    assert add.get_dialect_config() is DATAFUSION_CONFIG
    assert add.resolve_schema(None) == "public"
    assert add.resolve_ddl_dialect(async_driver) == "postgres"
    assert add.list_available_features() == sorted(DATAFUSION_CONFIG.feature_flags.keys())
    assert await add.get_feature_flag(async_driver, "supports_cte") is True
    assert await add.get_feature_flag(async_driver, "supports_indexes") is False
    assert await add.get_optimal_type(async_driver, "blob") == "BYTEA"


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_data_dictionary_live(mode: str) -> None:
    """Verify sync and async DataFusion data dictionaries against a live in-process engine."""
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("orders", pa.table({"id": [1, 2], "label": ["a", "b"]}))
    enable_information_schema(engine)

    if mode == "sync":
        driver = DataFusionSyncDriver(engine)
        dd = driver.data_dictionary
        assert isinstance(dd, DataFusionSyncDataDictionary)
        assert dd.get_dialect_config() is DATAFUSION_CONFIG
        assert dd.resolve_schema(None) == "public"
        assert dd.resolve_ddl_dialect(driver) == "postgres"
        assert dd.list_available_features() == sorted(DATAFUSION_CONFIG.feature_flags.keys())
        assert dd.get_feature_flag(driver, "supports_arrow") is True
        assert dd.get_feature_flag(driver, "supports_transactions") is False
        assert dd.get_optimal_type(driver, "integer") == "BIGINT"
        assert dd.get_optimal_type(driver, "unknown") == "VARCHAR"

        version = dd.get_version(driver)
        assert isinstance(version, VersionInfo)
        assert version.major >= 40

        tables = dd.get_tables(driver)
        assert any(t.get("table_name") == "orders" and t.get("table_schema") == "public" for t in tables)

        cols = dd.get_columns(driver, table="orders")
        assert [c.get("column_name") for c in cols] == ["id", "label"]
        assert [c.get("ordinal_position") for c in cols] == [0, 1]
        assert cols[0].get("data_type") == "Int64"
        assert dd.get_indexes(driver, table="orders") == []
        assert dd.get_foreign_keys(driver, table="orders") == []
    else:
        adriver = DataFusionAsyncDriver(engine)
        add = adriver.data_dictionary
        assert isinstance(add, DataFusionAsyncDataDictionary)
        assert add.get_dialect_config() is DATAFUSION_CONFIG
        assert add.resolve_schema(None) == "public"
        assert add.resolve_ddl_dialect(adriver) == "postgres"
        assert add.list_available_features() == sorted(DATAFUSION_CONFIG.feature_flags.keys())
        assert await add.get_feature_flag(adriver, "supports_cte") is True
        assert await add.get_feature_flag(adriver, "supports_indexes") is False
        assert await add.get_optimal_type(adriver, "blob") == "BYTEA"

        version = await add.get_version(adriver)
        assert isinstance(version, VersionInfo)
        assert version.major >= 40

        tables = await add.get_tables(adriver)
        assert any(t.get("table_name") == "orders" for t in tables)

        cols = await add.get_columns(adriver, table="orders")
        assert [c.get("column_name") for c in cols] == ["id", "label"]
        assert [c.get("ordinal_position") for c in cols] == [0, 1]
        assert await add.get_indexes(adriver, table="orders") == []
        assert await add.get_foreign_keys(adriver, table="orders") == []


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_driver_live_queries_ddl_dml_arrow_and_transactions(mode: str, tmp_path: Path) -> None:
    """Verify live DataFusion sync/async SQL execution, Arrow output, DDL/DML counts, and tx errors."""
    parquet_path, csv_path, ndjson_path = _write_sample_sources(tmp_path)
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("mem_metrics", pa.table({"id": [1, 2], "label": ["one", "two"]}))
    engine.register_table(TableRegistration(name="pq_metrics", uri=str(parquet_path), format="parquet"))
    engine.register_table(TableRegistration(name="csv_items", uri=str(csv_path), format="csv"))
    engine.register_table(TableRegistration(name="json_events", uri=str(ndjson_path), format="ndjson"))
    enable_information_schema(engine)

    if mode == "sync":
        driver = DataFusionSyncDriver(engine)
        assert driver.dialect == "datafusion"
        assert driver._native_projections_enabled is False

        assert driver.select("SELECT id, label FROM mem_metrics WHERE id = $1", 2) == [{"id": 2, "label": "two"}]
        assert driver.select_one("SELECT id, label FROM pq_metrics WHERE id = ?", 3) == {"id": 3, "label": "gamma"}
        assert driver.select_one("SELECT id, label FROM csv_items WHERE id = ?", 10) == {"id": 10, "label": "ten"}
        assert driver.select_one("SELECT id, label FROM json_events WHERE id = ?", 200) == {
            "id": 200,
            "label": "view",
        }

        projected = driver.select(
            "SELECT id, label FROM pq_metrics ORDER BY id",
            schema_type=_MetricRow,
        )
        assert projected == [_MetricRow(1, "alpha"), _MetricRow(2, "beta"), _MetricRow(3, "gamma")]

        arrow_res = driver.select_to_arrow("SELECT id, label FROM pq_metrics WHERE id >= ?", 2)
        assert isinstance(arrow_res.data, pa.Table)
        assert arrow_res.rows_affected == 2
        assert arrow_res.data.to_pylist() == [{"id": 2, "label": "beta"}, {"id": 3, "label": "gamma"}]

        create_res = driver.execute("CREATE TABLE scratch (id BIGINT, label VARCHAR)")
        assert create_res.rows_affected == 0
        insert_res = driver.execute("INSERT INTO scratch VALUES (1, $1), (2, $2)", "a", "b")
        assert insert_res.rows_affected == 2
        count_row = driver.select_one("SELECT count(*) AS count FROM scratch")
        assert count_row == {"count": 2}

        with pytest.raises(NotFoundError):
            driver.select("SELECT * FROM does_not_exist_table")
    else:
        adriver = DataFusionAsyncDriver(engine)
        assert adriver.dialect == "datafusion"
        assert adriver._native_projections_enabled is False

        assert await adriver.select("SELECT id, label FROM mem_metrics WHERE id = $1", 1) == [{"id": 1, "label": "one"}]
        assert await adriver.select_one("SELECT id, label FROM pq_metrics WHERE id = ?", 2) == {
            "id": 2,
            "label": "beta",
        }
        assert await adriver.select_one("SELECT id, label FROM csv_items WHERE id = ?", 20) == {
            "id": 20,
            "label": "twenty",
        }
        assert await adriver.select_one("SELECT id, label FROM json_events WHERE id = ?", 100) == {
            "id": 100,
            "label": "click",
        }

        projected = await adriver.select(
            "SELECT id, label FROM pq_metrics ORDER BY id",
            schema_type=_MetricRow,
        )
        assert projected == [_MetricRow(1, "alpha"), _MetricRow(2, "beta"), _MetricRow(3, "gamma")]

        arrow_res = await adriver.select_to_arrow("SELECT id, label FROM pq_metrics WHERE id = $1", 3)
        assert isinstance(arrow_res.data, pa.Table)
        assert arrow_res.rows_affected == 1
        assert arrow_res.data.to_pylist() == [{"id": 3, "label": "gamma"}]

        create_res = await adriver.execute("CREATE TABLE async_scratch (id BIGINT, label VARCHAR)")
        assert create_res.rows_affected == 0
        insert_res = await adriver.execute("INSERT INTO async_scratch VALUES (1, $1)", "x")
        assert insert_res.rows_affected == 1
        assert await adriver.select_one("SELECT count(*) AS count FROM async_scratch") == {"count": 1}

        with pytest.raises(NotFoundError):
            await adriver.select("SELECT * FROM async_missing_table")


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("method_name", "args", "match"),
    [
        ("begin", (), "does not support transactions"),
        ("commit", (), "does not support transactions"),
        ("rollback", (), "does not support transactions"),
        ("create_savepoint", ("sp1",), "does not support transactions or savepoints"),
        ("release_savepoint", ("sp1",), "does not support transactions or savepoints"),
        ("rollback_to_savepoint", ("sp1",), "does not support transactions or savepoints"),
    ],
)
async def test_datafusion_driver_rejects_transactions_and_savepoints(
    mode: str,
    method_name: str,
    args: tuple[str, ...],
    match: str,
) -> None:
    """Verify DataFusion sync and async drivers reject transaction and savepoint methods."""
    engine = DataFusionEngine(DataFusionConfig())
    if mode == "sync":
        driver = DataFusionSyncDriver(engine)
        with pytest.raises(DialectNotSupportedError, match=match):
            getattr(driver, method_name)(*args)
    else:
        adriver = DataFusionAsyncDriver(engine)
        with pytest.raises(DialectNotSupportedError, match=match):
            await getattr(adriver, method_name)(*args)


@pytest.mark.anyio
async def test_datafusion_driver_delegates_to_recording_doubles() -> None:
    """Verify sync and async drivers delegate `.cursor()`, `select_to_arrow()`, and tx hooks on doubles."""
    sync_conn = RecordingSyncConn(rows=[{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}])
    sync_driver = DataFusionSyncDriver(sync_conn)
    sync_driver.begin()
    sync_driver.commit()
    sync_driver.rollback()
    assert sync_conn.tx_events == ["begin", "commit", "rollback"]
    sync_arrow = sync_driver.select_to_arrow("SELECT id, label FROM items")
    assert sync_arrow.rows_affected == 2
    assert isinstance(sync_arrow.data, pa.Table)
    assert sync_arrow.data.to_pylist() == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]

    async_conn = RecordingAsyncConn(rows=[{"id": 3, "label": "gamma"}])
    async_driver = DataFusionAsyncDriver(async_conn)
    await async_driver.begin()
    await async_driver.commit()
    await async_driver.rollback()
    assert async_conn.tx_events == ["begin", "commit", "rollback"]
    async_arrow = await async_driver.select_to_arrow("SELECT id, label FROM items")
    assert async_arrow.rows_affected == 1
    assert isinstance(async_arrow.data, pa.Table)
    assert async_arrow.data.to_pylist() == [{"id": 3, "label": "gamma"}]


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_cursor_fetchone_fetchmany_and_fetchall(mode: str) -> None:
    """Verify sync and async DataFusion cursors track row index across fetchone, fetchmany, fetchall, and re-execute."""
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("nums", pa.table({"id": [1, 2, 3, 4, 5]}))

    if mode == "sync":
        driver = DataFusionSyncDriver(engine)
        with driver.with_cursor(engine) as cursor:
            cursor.execute("SELECT id FROM nums ORDER BY id")
            assert cursor.fetchone() == (1,)
            assert cursor.fetchmany(2) == [(2,), (3,)]
            assert cursor.fetchmany(0) == []
            assert cursor.fetchall() == [(4,), (5,)]
            assert cursor.fetchone() is None
            assert cursor.fetchmany(2) == []
            cursor.execute("SELECT id FROM nums WHERE id <= 2 ORDER BY id")
            assert cursor.fetchone() == (1,)
            assert cursor.fetchall() == [(2,)]
    else:
        adriver = DataFusionAsyncDriver(engine)
        async with adriver.with_cursor(engine) as cursor:
            await cursor.execute("SELECT id FROM nums ORDER BY id")
            assert await cursor.fetchone() == (1,)
            assert await cursor.fetchmany(2) == [(2,), (3,)]
            assert await cursor.fetchmany(0) == []
            assert await cursor.fetchall() == [(4,), (5,)]
            assert await cursor.fetchone() is None
            assert await cursor.fetchmany(2) == []
            await cursor.execute("SELECT id FROM nums WHERE id <= 2 ORDER BY id")
            assert await cursor.fetchone() == (1,)
            assert await cursor.fetchall() == [(2,)]


def test_datafusion_derive_pool_url_preserves_new_url_query_params() -> None:
    """Verify `derive_pool(url=...)` uses the new URL's query params instead of parent settings."""
    parent = DataFusionSyncConfig(connection_config={"target_partitions": 2, "memory_limit_mb": 256})
    try:
        derived_url = parent.derive_pool(url="datafusion://in_process?target_partitions=6&memory_limit_mb=512")
        try:
            assert derived_url.driver_config.target_partitions == 6
            assert derived_url.driver_config.memory_limit_mb == 512
        finally:
            derived_url.close()

        derived_override = parent.derive_pool(
            dsn="datafusion://in_process?target_partitions=6&memory_limit_mb=512",
            memory_limit_mb=1024,
        )
        try:
            assert derived_override.driver_config.target_partitions == 6
            assert derived_override.driver_config.memory_limit_mb == 1024
        finally:
            derived_override.close()
    finally:
        parent.close()


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_config_registers_files_arrow_and_object_stores(mode: str, tmp_path: Path) -> None:
    """Verify sync and async configs register local files, Arrow tables, and object stores on sessions."""
    parquet_path, csv_path, ndjson_path = _write_sample_sources(tmp_path)
    mem_store = SyncObjectStore(MemoryConfig())
    sink = pa.BufferOutputStream()
    pq.write_table(pa.table({"id": [9], "label": ["from_store"]}), sink)
    mem_store.put("datasets/remote.parquet", sink.getvalue().to_pybytes())

    hook_calls: list[Any] = []
    connection_config: dict[str, Any] = {
        "target_partitions": 2,
        "memory_limit_mb": 256,
        "object_stores": {"s3://test-bucket": mem_store},
        "arrow_tables": {"arrow_ds": pa.table({"id": [42], "label": ["arrow_val"]})},
        "tables": {
            "pq_ds": str(parquet_path),
            "csv_ds": str(csv_path),
            "ndjson_ds": str(ndjson_path),
            "store_ds": "s3://test-bucket/datasets/remote.parquet",
        },
    }

    if mode == "sync":
        cfg = DataFusionSyncConfig(
            connection_config=connection_config,
            driver_features={"on_connection_create": hook_calls.append},
        )
        try:
            assert cfg.dialect == "datafusion"
            assert cfg.supports_transactions is False
            namespace = cfg.get_signature_namespace()
            assert namespace["DataFusionConnectionParams"] is DataFusionConnectionParams
            assert namespace["DataFusionPoolParams"] is DataFusionPoolParams
            assert namespace["DataFusionDriverFeatures"] is DataFusionDriverFeatures
            assert namespace["DataFusionSyncConnectionContext"] is DataFusionSyncConnectionContext
            assert namespace["DataFusionSyncSessionContext"] is DataFusionSyncSessionContext

            with cfg.provide_session() as session:
                assert session.select_one("SELECT id, label FROM pq_ds WHERE id = ?", 1) == {
                    "id": 1,
                    "label": "alpha",
                }
                assert session.select_one("SELECT id, label FROM csv_ds WHERE id = ?", 10) == {
                    "id": 10,
                    "label": "ten",
                }
                assert session.select_one("SELECT id, label FROM ndjson_ds WHERE id = ?", 100) == {
                    "id": 100,
                    "label": "click",
                }
                assert session.select_one("SELECT id, label FROM arrow_ds WHERE id = $1", 42) == {
                    "id": 42,
                    "label": "arrow_val",
                }
                assert session.select_one("SELECT id, label FROM store_ds WHERE id = $1", 9) == {
                    "id": 9,
                    "label": "from_store",
                }
                table_names = {t.get("table_name") for t in session.data_dictionary.get_tables(session)}
                assert {"pq_ds", "csv_ds", "ndjson_ds", "arrow_ds", "store_ds"}.issubset(table_names)

            assert len(hook_calls) == 1
            assert isinstance(hook_calls[0], DataFusionEngine)

            derived = cfg.derive_pool(target_partitions=4)
            assert derived.driver_config.target_partitions == 4
            assert cfg.driver_config.target_partitions == 2
            derived.close()
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(
            connection_config=connection_config,
            driver_features={"on_connection_create": hook_calls.append},
        )
        try:
            assert acfg.dialect == "datafusion"
            assert acfg.supports_transactions is False
            namespace = acfg.get_signature_namespace()
            assert namespace["DataFusionConnectionParams"] is DataFusionConnectionParams
            assert namespace["DataFusionPoolParams"] is DataFusionPoolParams
            assert namespace["DataFusionDriverFeatures"] is DataFusionDriverFeatures
            assert namespace["DataFusionAsyncConnectionContext"] is DataFusionAsyncConnectionContext
            assert namespace["DataFusionAsyncSessionContext"] is DataFusionAsyncSessionContext

            async with acfg.provide_session() as session:
                assert await session.select_one("SELECT id, label FROM pq_ds WHERE id = ?", 2) == {
                    "id": 2,
                    "label": "beta",
                }
                assert await session.select_one("SELECT id, label FROM arrow_ds WHERE id = $1", 42) == {
                    "id": 42,
                    "label": "arrow_val",
                }
                assert await session.select_one("SELECT id, label FROM store_ds WHERE id = $1", 9) == {
                    "id": 9,
                    "label": "from_store",
                }
                table_names = {t.get("table_name") for t in await session.data_dictionary.get_tables(session)}
                assert {"pq_ds", "csv_ds", "ndjson_ds", "arrow_ds", "store_ds"}.issubset(table_names)

            assert len(hook_calls) == 1
            assert isinstance(hook_calls[0], DataFusionEngine)

            driver = acfg.create_driver()
            assert isinstance(driver, DataFusionAsyncDriver)
        finally:
            await acfg.close()


def test_datafusion_config_rejects_pgwire_and_replicas() -> None:
    """Verify DataFusion configs reject unsupported `mode='pgwire_fdw'` and `replicas=True`."""
    with pytest.raises(ImproperConfigurationError, match="pgwire_fdw"):
        DataFusionSyncConfig(connection_config={"mode": "pgwire_fdw"})

    with pytest.raises(ImproperConfigurationError, match="read replicas"):
        DataFusionSyncConfig(replicas=True)

    with pytest.raises(ImproperConfigurationError, match="read replicas"):
        DataFusionAsyncConfig(replicas=True)
