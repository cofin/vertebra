"""End-to-end federation, bind-compilation, and Arrow IPC streaming tests for ApexFederatedQuery."""

import re
import sys
import types
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq
import pytest

from vertebra.db import ArrowCursor
from vertebra.db.adapters.datafusion import DataFusionConfig, DataFusionEngine
from vertebra.db.adapters.duckdb import DuckDBConfig, SyncDuckDBDriver
from vertebra.db.driver import AsyncDatabaseDriver
from vertebra.extensions.ords import ApexFederatedQuery, ApexFederatedSource, ApexSessionContext
from vertebra.typing import ImproperConfigurationError, MissingDependencyError, reset_dependency_cache
from vertebra.utils.module_loader import import_optional

datafusion = import_optional("datafusion")


def _extract_projected_columns(sql: str, schema: pa.Schema) -> list[str]:
    """Parse projected column names from a generated relational pushdown SELECT statement."""
    upper = sql.upper()
    select_end = upper.find(" FROM ")
    select_clause = sql[len("SELECT ") : select_end].strip()
    if select_clause == "*":
        return list(schema.names)
    cols: list[str] = []
    for raw in select_clause.split(","):
        cleaned = raw.strip().strip('"').strip("`")
        if cleaned in schema.names:
            cols.append(cleaned)
    return cols or list(schema.names)


def _filter_table_for_pushdown(
    table: pa.Table,
    sql: str,
    parameters: Sequence[Any] | Mapping[str, Any] | None,
) -> pa.Table:
    """Apply simple equality predicates pushed into the test double's SQL WHERE clause."""
    upper = sql.upper()
    where_idx = upper.find(" WHERE ")
    if where_idx == -1 or parameters is None:
        return table
    where_clause = sql[where_idx + len(" WHERE ") :].strip()
    if where_clause == "1 = 0":
        return table.slice(0, 0)
    params_list = list(parameters.values()) if isinstance(parameters, Mapping) else list(parameters)
    filtered = table
    param_idx = 0
    for part in where_clause.split(" AND "):
        token = part.strip().strip("()")
        if " = " not in token or param_idx >= len(params_list):
            continue
        col_raw, _ = token.split(" = ", 1)
        col_name = col_raw.strip().strip('"').strip("`")
        expected = params_list[param_idx]
        param_idx += 1
        if col_name in filtered.column_names:
            rows = [row for row in filtered.to_pylist() if row[col_name] == expected]
            filtered = pa.Table.from_pylist(rows, schema=filtered.schema)
    return filtered


class _RecordingRelationalSyncDriver:
    """Instrumented synchronous relational driver double tracking pushdown SQL and batch streaming."""

    def __init__(
        self,
        schema: pa.Schema,
        rows: Sequence[dict[str, Any]],
        *,
        dialect: str = "oracle",
    ) -> None:
        self.dialect = dialect
        self._schema = schema
        self._table = pa.Table.from_pylist(list(rows), schema=schema)
        self.queries: list[tuple[str, Any]] = []

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 8192,
    ) -> Iterator[pa.RecordBatch]:
        """Record the pushdown SQL query and yield filtered, projected Arrow batches."""
        _ = batch_size
        self.queries.append((sql, parameters))
        filtered = _filter_table_for_pushdown(self._table, sql, parameters)
        cols = _extract_projected_columns(sql, self._schema)
        projected = filtered.select(cols)
        yield from projected.to_batches()

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> ArrowCursor:
        """Serve schema introspection queries with zero-row Arrow IPC streams."""
        self.queries.append((sql, parameters))
        if "WHERE 1 = 0" in sql:
            empty = pa.Table.from_pydict({f.name: pa.array([], type=f.type) for f in self._schema})
            sink = pa.BufferOutputStream()
            with pa_ipc.new_stream(sink, self._schema) as writer:
                writer.write_table(empty)
            return ArrowCursor(sink.getvalue().to_pybytes(), columns=self._schema.names, row_count=0)
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, self._schema) as writer:
            writer.write_table(self._table)
        return ArrowCursor(sink.getvalue().to_pybytes(), columns=self._schema.names, row_count=self._table.num_rows)


class _RecordingRelationalAsyncDriver(AsyncDatabaseDriver[Any]):
    """Instrumented async relational driver double verifying non-blocking async APEX federation."""

    def __init__(
        self,
        schema: pa.Schema,
        rows: Sequence[dict[str, Any]],
        *,
        dialect: str = "postgres",
    ) -> None:
        self.dialect = dialect
        self._schema = schema
        self._table = pa.Table.from_pylist(list(rows), schema=schema)
        self.queries: list[tuple[str, Any]] = []

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = 256,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Serve async schema introspection queries."""
        _ = (threshold_rows, kwargs)
        self.queries.append((sql, parameters))
        if "WHERE 1 = 0" in sql:
            empty = pa.Table.from_pydict({f.name: pa.array([], type=f.type) for f in self._schema})
            sink = pa.BufferOutputStream()
            with pa_ipc.new_stream(sink, self._schema) as writer:
                writer.write_table(empty)
            return ArrowCursor(sink.getvalue().to_pybytes(), columns=self._schema.names, row_count=0)
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, self._schema) as writer:
            writer.write_table(self._table)
        return ArrowCursor(sink.getvalue().to_pybytes(), columns=self._schema.names, row_count=self._table.num_rows)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 8192,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """Yield filtered, projected Arrow batches asynchronously."""
        _ = (batch_size, kwargs)
        self.queries.append((sql, parameters))
        filtered = _filter_table_for_pushdown(self._table, sql, parameters)
        cols = _extract_projected_columns(sql, self._schema)
        projected = filtered.select(cols)
        for batch in projected.to_batches():
            yield batch


def _write_partitioned_shipments(root: Path) -> Path:
    """Create a Hive-partitioned Parquet directory across two years and warehouses."""
    partitions = [
        (2025, "WH_WEST", [{"order_id": 1001, "tracking_no": "TRK-W-1001", "carrier": "UPS"}]),
        (2025, "WH_EAST", [{"order_id": 1002, "tracking_no": "TRK-E-1002", "carrier": "FEDEX"}]),
        (2026, "WH_WEST", [{"order_id": 1003, "tracking_no": "TRK-W-1003", "carrier": "DHL"}]),
    ]
    base = root / "shipments_partitioned"
    for year, warehouse, rows in partitions:
        part_dir = base / f"year={year}" / f"warehouse={warehouse}"
        part_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), part_dir / "part-0.parquet")
    return base


def _decode_ipc_stream(payload: bytes) -> list[dict[str, Any]]:
    """Deserialize Arrow IPC stream bytes into Python row dictionaries."""
    with pa_ipc.open_stream(pa.BufferReader(payload)) as reader:
        return list(reader.read_all().to_pylist())


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
async def test_apex_federated_join_relational_pushdown_and_partitioned_parquet(tmp_path: Path) -> None:
    """Verify end-to-end relational pushdown + partitioned Parquet join across sync and async execution APIs."""
    shipments_dir = _write_partitioned_shipments(tmp_path)
    orders_schema = pa.schema(
        [
            pa.field("order_id", pa.int64()),
            pa.field("app_id", pa.int64()),
            pa.field("page_id", pa.int64()),
            pa.field("session_id", pa.int64()),
            pa.field("owner_user", pa.string()),
            pa.field("status", pa.string()),
        ]
    )
    orders_rows = [
        {
            "order_id": 1001,
            "app_id": 105,
            "page_id": 12,
            "session_id": 987654321,
            "owner_user": "CODY.FINCHER",
            "status": "OPEN",
        },
        {
            "order_id": 1002,
            "app_id": 105,
            "page_id": 12,
            "session_id": 987654321,
            "owner_user": "CODY.FINCHER",
            "status": "OPEN",
        },
        {
            "order_id": 1003,
            "app_id": 105,
            "page_id": 12,
            "session_id": 987654321,
            "owner_user": "OTHER.USER",
            "status": "OPEN",
        },
    ]
    oracle_driver = _RecordingRelationalSyncDriver(orders_schema, orders_rows, dialect="oracle")

    with ApexFederatedQuery(DataFusionEngine(DataFusionConfig(target_partitions=2))) as federated:
        federated.register_source(
            ApexFederatedSource(
                alias="APEX_ORDERS",
                uri="oracle://prod/orders_dv",
                format="oracle",
                source_table="ORDERS_DV",
            ),
            driver=oracle_driver,
            schema=orders_schema,
        )
        federated.register_source(
            ApexFederatedSource(
                alias="ARCHIVE_SHIPMENTS",
                uri=str(shipments_dir),
                format="parquet",
                table_partition_cols=(("year", "int32"), ("warehouse", "utf8")),
            )
        )

        ctx = ApexSessionContext(
            app_id=105,
            page_id=12,
            session_id=987654321,
            app_user="CODY.FINCHER",
            page_items={
                "P12_WAREHOUSE_ID": "WH_WEST",
                "P12_STATUS": "OPEN",
                "P1_SECRET_API_TOKEN": "SUPER_SECRET_SHOULD_NOT_LEAK",
            },
        )
        sql = (
            "SELECT o.order_id, s.tracking_no, s.year, :APP_USER AS active_user, "
            ":APP_ID AS bound_app, :APP_PAGE_ID AS bound_page, :APP_SESSION AS bound_session "
            "FROM APEX_ORDERS o "
            "JOIN ARCHIVE_SHIPMENTS s ON o.order_id = s.order_id "
            "WHERE o.app_id = :APP_ID "
            "AND o.page_id = :APP_PAGE_ID "
            "AND o.session_id = :APP_SESSION "
            "AND o.owner_user = :APP_USER "
            "AND o.status = :P12_STATUS "
            "AND s.warehouse = :P12_WAREHOUSE_ID "
            "AND s.year = 2025 "
            "ORDER BY o.order_id"
        )

        plan = federated.build_federated_plan(ctx, sql)
        assert plan["logical_plan"]
        assert plan["physical_plan"]
        assert plan["plan"]
        assert "DatasetExec" in plan["physical_plan"]
        assert "year=2025" in plan["physical_plan"]
        assert "year=2026" not in plan["physical_plan"]
        assert plan["referenced_tables"] == ["APEX_ORDERS", "ARCHIVE_SHIPMENTS"]
        assert plan["apex_session"] == {
            "app_id": 105,
            "page_id": 12,
            "session_id": 987654321,
            "app_user": "CODY.FINCHER",
        }
        assert plan["session_binds"] == {
            "APP_USER": "CODY.FINCHER",
            "APP_ID": 105,
            "APP_PAGE_ID": 12,
            "APP_SESSION": 987654321,
            "P12_STATUS": "OPEN",
            "P12_WAREHOUSE_ID": "WH_WEST",
        }
        assert "P1_SECRET_API_TOKEN" not in plan["session_binds"]
        assert oracle_driver.queries == []

        expected_rows = [
            {
                "order_id": 1001,
                "tracking_no": "TRK-W-1001",
                "year": 2025,
                "active_user": "CODY.FINCHER",
                "bound_app": 105,
                "bound_page": 12,
                "bound_session": 987654321,
            }
        ]

        arrow_table = federated.execute_arrow(ctx, sql)
        assert arrow_table.to_pylist() == expected_rows
        assert len(oracle_driver.queries) == 1
        pushed_sql, pushed_params = oracle_driver.queries[0]
        expected_predicate_values: dict[str, Any] = {
            "app_id": 105,
            "page_id": 12,
            "session_id": 987654321,
            "owner_user": "CODY.FINCHER",
            "status": "OPEN",
        }
        pred_matches = re.findall(r'"([a-z_]+)"\s*=\s*:(\d+)', pushed_sql)
        assert len(pred_matches) == 5
        assert [int(slot) for _, slot in pred_matches] == [1, 2, 3, 4, 5]
        assert tuple(expected_predicate_values[col] for col, _ in pred_matches) == tuple(pushed_params)

        ipc_bytes = federated.stream_arrow_ipc(ctx, sql)
        assert _decode_ipc_stream(ipc_bytes) == expected_rows

        async_table = await federated.aexecute_arrow(ctx, sql)
        assert async_table.to_pylist() == expected_rows

        async_ipc = await federated.astream_arrow_ipc(ctx, sql)
        assert _decode_ipc_stream(async_ipc) == expected_rows


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_apex_federated_live_duckdb_join_with_partitioned_parquet(tmp_path: Path) -> None:
    """Verify ApexFederatedQuery joins a live SyncDuckDBDriver table with partitioned Parquet using ::TEXT casts."""
    shipments_dir = _write_partitioned_shipments(tmp_path)
    duck_driver = SyncDuckDBDriver(DuckDBConfig(database=":memory:"))
    duck_driver.connect()
    try:
        duck_driver.execute("CREATE TABLE orders (order_id BIGINT, owner_user VARCHAR)")
        duck_driver.execute("INSERT INTO orders VALUES (1001, 'ALICE'), (1002, 'BOB')")

        with ApexFederatedQuery() as federated:
            federated.register_source(
                ApexFederatedSource(
                    alias="DUCK_ORDERS",
                    uri="duckdb:///:memory:",
                    format="duckdb",
                    source_table="orders",
                ),
                driver=duck_driver,
            )
            federated.register_source(
                ApexFederatedSource(
                    alias="PARQUET_SHIPMENTS",
                    uri=str(shipments_dir),
                    format="parquet",
                    table_partition_cols=(("year", "int32"), ("warehouse", "utf8")),
                )
            )
            ctx = ApexSessionContext(
                app_id=200,
                page_id=5,
                session_id=777,
                app_user="ALICE",
                page_items={"P5_ORDER_ID_TEXT": "1001"},
            )
            sql = (
                "SELECT o.order_id, s.tracking_no "
                "FROM DUCK_ORDERS o "
                "JOIN PARQUET_SHIPMENTS s ON o.order_id = s.order_id "
                "WHERE o.owner_user = :APP_USER AND o.order_id::TEXT = :P5_ORDER_ID_TEXT"
            )
            rows = federated.execute_arrow(ctx, sql).to_pylist()
            assert rows == [{"order_id": 1001, "tracking_no": "TRK-W-1001"}]
    finally:
        duck_driver.close()


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
async def test_apex_federated_async_driver_execution() -> None:
    """Verify ApexFederatedQuery executes cleanly over an AsyncDatabaseDriver without event-loop deadlocks."""
    async_schema = pa.schema([pa.field("order_id", pa.int64()), pa.field("owner_user", pa.string())])
    async_driver = _RecordingRelationalAsyncDriver(
        async_schema,
        [{"order_id": 1001, "owner_user": "ALICE"}, {"order_id": 1002, "owner_user": "BOB"}],
        dialect="postgres",
    )
    with ApexFederatedQuery() as async_fed:
        async_fed.register_source(
            ApexFederatedSource(
                alias="PG_ORDERS",
                uri="postgres://localhost/app",
                format="postgres",
                source_table="pg_orders",
            ),
            driver=async_driver,
        )
        ctx = ApexSessionContext(
            app_id=200,
            page_id=5,
            session_id=777,
            app_user="ALICE",
            page_items={"P5_UNUSED_SECRET": "DO_NOT_LEAK"},
        )
        plan = await async_fed.abuild_federated_plan(ctx, "SELECT order_id FROM PG_ORDERS WHERE owner_user = :APP_USER")
        assert plan["logical_plan"]
        assert plan["physical_plan"]
        assert plan["referenced_tables"] == ["PG_ORDERS"]
        assert plan["session_binds"] == {"APP_USER": "ALICE"}
        assert "P5_UNUSED_SECRET" not in plan["session_binds"]
        assert "APP_ID" not in plan["session_binds"]

        res = await async_fed.aexecute_arrow(ctx, "SELECT order_id FROM PG_ORDERS WHERE owner_user = :APP_USER")
        assert res.to_pylist() == [{"order_id": 1001}]
        pushed_queries = [q for q in async_driver.queries if "WHERE 1 = 0" not in q[0]]
        assert len(pushed_queries) == 1
        assert pushed_queries[0][1] == ("ALICE",)

        ipc = await async_fed.astream_arrow_ipc(ctx, "SELECT order_id FROM PG_ORDERS WHERE owner_user = :APP_USER")
        assert _decode_ipc_stream(ipc) == [{"order_id": 1001}]


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_apex_bind_precedence_and_referenced_only_session_binds() -> None:
    """Verify page_items cannot spoof APP_* binds, SQL injection stays parameterized, and unreferenced binds stay hidden."""
    engine = DataFusionEngine()
    engine.register_arrow_table(
        "ORDERS",
        pa.Table.from_pylist(
            [
                {"id": 1, "app_id": 105, "page_id": 12, "session_id": 555, "owner": "REAL.USER", "note": "ok"},
                {"id": 2, "app_id": 999, "page_id": 99, "session_id": 111, "owner": "SPOOFED", "note": "secret"},
            ]
        ),
    )
    federated = ApexFederatedQuery(engine)
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=555,
        app_user="REAL.USER",
        page_items={
            "APP_USER": "SPOOFED",
            "app_user": "SPOOFED_LOWER",
            "APP_ID": "999",
            "APP_PAGE_ID": "99",
            "APP_SESSION": "111",
            "P12_NOTE": "' OR '1'='1",
            "P1_SECRET_API_TOKEN": "TOP_SECRET_TOKEN",
        },
    )
    plan = federated.build_federated_plan(
        ctx,
        "SELECT id FROM ORDERS WHERE owner = :APP_USER AND owner = :app_user AND app_id = :APP_ID",
    )
    assert plan["session_binds"] == {"APP_USER": "REAL.USER", "APP_ID": 105}
    assert "P1_SECRET_API_TOKEN" not in plan["session_binds"]
    assert "APP_PAGE_ID" not in plan["session_binds"]
    assert "APP_SESSION" not in plan["session_binds"]
    assert "app_user" not in plan["session_binds"]

    rows = federated.execute_arrow(
        ctx,
        "SELECT id, :APP_USER AS u, :app_user AS u2, :APP_ID AS aid, :APP_PAGE_ID AS pid, :APP_SESSION AS sid "
        "FROM ORDERS WHERE owner = :APP_USER AND app_id = :APP_ID AND page_id = :APP_PAGE_ID AND session_id = :APP_SESSION",
    ).to_pylist()
    assert rows == [
        {
            "id": 1,
            "u": "REAL.USER",
            "u2": "REAL.USER",
            "aid": 105,
            "pid": 12,
            "sid": 555,
        }
    ]

    injected_rows = federated.execute_arrow(
        ctx,
        "SELECT id FROM ORDERS WHERE note = :P12_NOTE",
    ).to_pylist()
    assert injected_rows == []


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_apex_bind_lexer_literals_dollar_quotes_special_items_and_fail_closed() -> None:
    """Verify SQL lexing for strings, dollar quotes, $/ # binds, case-insensitive lookup, referenced_tables, and fail-closed errors."""
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987,
        app_user="ALICE",
        page_items={
            "P12_ID": "42",
            "P12_COST$USD": "99.50",
            "P12_ORDER#": "ORD-77",
            "P12_UPPER": "WEST",
        },
    )
    engine = DataFusionEngine()
    engine.register_arrow_table(
        "ITEMS$1",
        pa.Table.from_pydict(
            {
                "id": pa.array([42], type=pa.int64()),
                "col:name": pa.array(["quoted-val"], type=pa.string()),
                "owner": pa.array(["ALICE"], type=pa.string()),
                "cost": pa.array(["99.50"], type=pa.string()),
                "order_code": pa.array(["ORD-77"], type=pa.string()),
                "region": pa.array(["WEST"], type=pa.string()),
            }
        ),
    )
    federated = ApexFederatedQuery(engine)

    complex_sql = (
        "-- line comment with :MISSING_LINE\n"
        "/* block comment /* nested :MISSING_NESTED */ outer :MISSING_BLOCK */\n"
        'SELECT "col:name" AS quoted_col, '
        "':APP_USER' AS literal_bind, "
        "'O''Brien :MISSING_STR' AS escaped_quote, "
        "'' AS empty_str, "
        "$$:APP_USER$$ AS dollar_plain, "
        "$tag$don't :MISSING$tag$ AS dollar_tagged, "
        "$$a'b$$ AS dollar_before, "
        ":APP_USER AS bound_between, "
        "$$c'd$$ AS dollar_after, "
        ":APP_ID::TEXT AS cast_app_id, "
        "id::TEXT AS cast_id, "
        ":P12_COST$USD AS dollar_item, "
        ":P12_ORDER# AS hash_item, "
        ":p12_upper AS ci_item "
        "FROM ITEMS$1 "
        "WHERE owner = :APP_USER AND id::TEXT = :P12_ID "
        "AND cost = :P12_COST$USD AND order_code = :P12_ORDER# AND region = :p12_upper"
    )
    compiled_sql, param_values = ApexFederatedQuery._compile_apex_binds(ctx, complex_sql)
    assert "':APP_USER'" in compiled_sql
    assert "'O''Brien :MISSING_STR'" in compiled_sql
    assert '"col:name"' in compiled_sql
    assert "$$:APP_USER$$" in compiled_sql
    assert "$tag$don't :MISSING$tag$" in compiled_sql
    assert "$$a'b$$ AS dollar_before, $APP_USER AS bound_between, $$c'd$$ AS dollar_after" in compiled_sql
    assert "-- line comment with :MISSING_LINE\n" in compiled_sql
    assert "/* block comment /* nested :MISSING_NESTED */ outer :MISSING_BLOCK */" in compiled_sql
    assert "$APP_ID::TEXT" in compiled_sql
    assert "id::TEXT = $P12_ID" in compiled_sql
    assert "$__vtb_bind_0" in compiled_sql
    assert "$__vtb_bind_1" in compiled_sql
    assert param_values["__vtb_bind_0"] == "99.50"
    assert param_values["__vtb_bind_1"] == "ORD-77"
    assert param_values["P12_UPPER"] == "WEST"

    plan = federated.build_federated_plan(ctx, complex_sql)
    assert plan["referenced_tables"] == ["ITEMS$1"]
    assert plan["session_binds"] == {
        "APP_USER": "ALICE",
        "APP_ID": 105,
        "P12_COST$USD": "99.50",
        "P12_ORDER#": "ORD-77",
        "P12_UPPER": "WEST",
        "P12_ID": "42",
    }

    rows = federated.execute_arrow(ctx, complex_sql).to_pylist()
    assert rows == [
        {
            "quoted_col": "quoted-val",
            "literal_bind": ":APP_USER",
            "escaped_quote": "O'Brien :MISSING_STR",
            "empty_str": "",
            "dollar_plain": ":APP_USER",
            "dollar_tagged": "don't :MISSING",
            "dollar_before": "a'b",
            "bound_between": "ALICE",
            "dollar_after": "c'd",
            "cast_app_id": "105",
            "cast_id": "42",
            "dollar_item": "99.50",
            "hash_item": "ORD-77",
            "ci_item": "WEST",
        }
    ]

    literal_only_plan = federated.build_federated_plan(ctx, "SELECT 'ITEMS$1' AS lbl")
    assert literal_only_plan["referenced_tables"] == []

    esc_sql, esc_binds = ApexFederatedQuery._compile_apex_binds(
        ctx,
        r"SELECT E'escaped\' :MISSING_ESC' AS s, :APP_USER AS u",
    )
    assert r"E'escaped\' :MISSING_ESC'" in esc_sql
    assert esc_binds == {"APP_USER": "ALICE"}

    unicode_sql, unicode_binds = ApexFederatedQuery._compile_apex_binds(
        ctx,
        r"SELECT cafée'plain\' AND :APP_USER",
    )
    assert unicode_sql == r"SELECT cafée'plain\' AND $APP_USER"
    assert unicode_binds == {"APP_USER": "ALICE"}

    engine.register_arrow_table(
        "V$SQL$PLAN",
        pa.Table.from_pydict(
            {
                "a$b$c": pa.array([10], type=pa.int64()),
                "x$b$y": pa.array([20], type=pa.int64()),
            }
        ),
    )
    dollar_ident_sql = "SELECT a$b$c, :APP_USER AS u, x$b$y FROM V$SQL$PLAN"
    compiled_ident_sql, ident_binds = ApexFederatedQuery._compile_apex_binds(ctx, dollar_ident_sql)
    assert compiled_ident_sql == "SELECT a$b$c, $APP_USER AS u, x$b$y FROM V$SQL$PLAN"
    assert ident_binds == {"APP_USER": "ALICE"}
    dollar_ident_plan = federated.build_federated_plan(ctx, dollar_ident_sql)
    assert dollar_ident_plan["referenced_tables"] == ["V$SQL$PLAN"]
    assert federated.execute_arrow(ctx, dollar_ident_sql).to_pylist() == [{"a$b$c": 10, "u": "ALICE", "x$b$y": 20}]

    ambiguous_ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987,
        app_user="ALICE",
        page_items={"p12_dup": "lower", "P12_DUP": "upper"},
    )
    with pytest.raises(KeyError, match="Ambiguous"):
        ApexFederatedQuery._compile_apex_binds(ambiguous_ctx, "SELECT :P12_Dup")

    with pytest.raises(KeyError, match="MISSING"):
        federated.execute_arrow(ctx, "SELECT id FROM ITEMS$1 WHERE owner = :MISSING")
    with pytest.raises(KeyError, match="MISSING"):
        federated.build_federated_plan(ctx, "SELECT id FROM ITEMS$1 WHERE owner = :MISSING")

    for bad_sql in (
        "",
        "   ",
        "SELECT 'unterminated :APP_USER",
        'SELECT "unterminated :APP_USER',
        "SELECT /* unterminated :APP_USER",
        "SELECT /* outer /* inner */ still open",
        "SELECT $$unterminated :APP_USER",
        "SELECT $tag$unterminated :APP_USER",
    ):
        with pytest.raises(ValueError):
            ApexFederatedQuery._compile_apex_binds(ctx, bad_sql)


def test_apex_federated_source_redacts_secrets_and_validates_register_args(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify secret/presigned/malformed-port/userinfo-only redaction and full format registration coverage."""
    source = ApexFederatedSource(
        alias="SECURE_SRC",
        uri=(
            "postgres://svc:top_secret_pw@db.internal:5432/app"
            "?token=tok_abc&api_key=k_999&X-Amz-Signature=amz_sig"
            "&X-Amz-Security-Token=amz_tok&X-Amz-Credential=amz_cred"
            "&X-Goog-Signature=gcp_sig&X-Goog-Credential=gcp_cred"
            "&session_token=sess_1&bearer_token=bear_1&client_secret=csec_1"
            "&access_key=akey_1&secret_key=skey_1&apikey=ak_2&auth=auth_1"
        ),
        format="postgres",
        source_table="orders",
        storage_options={"secret_access_key": "AWS_SECRET_VAL", "region": "us-west-2"},
        catalog_uri="https://user:cat_pw@catalog.internal/v1?sig=sig_xyz",
    )
    rendered = repr(source)
    for leaked in (
        "top_secret_pw",
        "tok_abc",
        "k_999",
        "amz_sig",
        "amz_tok",
        "amz_cred",
        "gcp_sig",
        "gcp_cred",
        "sess_1",
        "bear_1",
        "csec_1",
        "akey_1",
        "skey_1",
        "ak_2",
        "auth_1",
        "AWS_SECRET_VAL",
        "cat_pw",
        "sig_xyz",
    ):
        assert leaked not in rendered
    assert "storage_option_keys=['region', 'secret_access_key']" in rendered

    malformed_port_src = ApexFederatedSource(
        alias="BAD_PORT",
        uri="postgres://svc:port_secret@db.internal:badport/app",
        format="postgres",
    )
    malformed_repr = repr(malformed_port_src)
    assert "port_secret" not in malformed_repr
    assert "svc:[REDACTED]@db.internal:badport" in malformed_repr

    userinfo_only_src = ApexFederatedSource(
        alias="USERINFO_ONLY",
        uri="https://bearer_only_secret@cdn.example.com/archive.parquet",
        format="parquet",
    )
    userinfo_repr = repr(userinfo_only_src)
    assert "bearer_only_secret" not in userinfo_repr
    assert "[REDACTED]@cdn.example.com" in userinfo_repr

    federated = ApexFederatedQuery()
    with pytest.raises(ImproperConfigurationError, match="driver is only supported"):
        federated.register_source(
            ApexFederatedSource(alias="PQ_SRC", uri="file:///tmp/a.parquet", format="parquet"),
            driver=object(),
        )
    with pytest.raises(ImproperConfigurationError, match="schema override is only supported"):
        federated.register_source(
            ApexFederatedSource(alias="PQ_SRC", uri="file:///tmp/a.parquet", format="parquet"),
            schema=pa.schema([pa.field("id", pa.int64())]),
        )
    with pytest.raises(ImproperConfigurationError, match="does not match relational format"):
        federated.register_source(
            ApexFederatedSource(alias="BAD_REL", uri="file:///tmp/a.parquet", format="postgres", source_table="orders")
        )
    with pytest.raises(ImproperConfigurationError, match="does not match relational format"):
        federated.register_source(
            ApexFederatedSource(alias="BAD_REL", uri="file:///tmp/a.parquet", format="postgres", source_table="orders"),
            schema=pa.schema([pa.field("id", pa.int64())]),
        )

    csv_path = tmp_path / "metrics.csv"
    csv_path.write_text("id,kind\n1,csv_row\n", encoding="utf-8")
    ndjson_path = tmp_path / "events.ndjson"
    ndjson_path.write_text('{"id": 2, "kind": "ndjson_row"}\n', encoding="utf-8")
    federated.register_source(ApexFederatedSource(alias="CSV_TBL", uri=str(csv_path), format="csv"))
    federated.register_source(ApexFederatedSource(alias="NDJSON_TBL", uri=str(ndjson_path), format="ndjson"))
    federated.engine.register_arrow_table("ARROW_TBL", pa.Table.from_pylist([{"id": 3, "kind": "arrow_row"}]))
    federated.register_source(ApexFederatedSource(alias="ARROW_TBL", uri="arrow://ARROW_TBL", format="arrow"))
    if datafusion is not None:
        ctx = ApexSessionContext(app_id=1, page_id=1, session_id=1, app_user="ALICE")
        assert federated.execute_arrow(ctx, "SELECT id, kind FROM CSV_TBL").to_pylist() == [
            {"id": 1, "kind": "csv_row"}
        ]
        assert federated.execute_arrow(ctx, "SELECT id, kind FROM NDJSON_TBL").to_pylist() == [
            {"id": 2, "kind": "ndjson_row"}
        ]
        assert federated.execute_arrow(ctx, "SELECT id, kind FROM ARROW_TBL").to_pylist() == [
            {"id": 3, "kind": "arrow_row"}
        ]

    monkeypatch.setitem(sys.modules, "vertebra.db.lake._native", None)
    reset_dependency_cache("vertebra.db.lake._native")
    try:
        for lake_fmt in ("iceberg", "ducklake"):
            with pytest.raises(MissingDependencyError) as exc_info:
                federated.register_source(
                    ApexFederatedSource(
                        alias=f"LAKE_{lake_fmt.upper()}",
                        uri=f"{lake_fmt}://warehouse/events",
                        format=lake_fmt,
                        snapshot_id=7,
                    )
                )
            assert exc_info.value.install_package == "vertebra-core[lake]"
    finally:
        reset_dependency_cache("vertebra.db.lake._native")

    lake_schema = pa.schema([pa.field("id", pa.int64())])

    class _FakeLakeTable:
        def __init__(self, fmt: str) -> None:
            self.format = fmt
            self.uri = f"{fmt}://warehouse/events"

        @property
        def schema(self) -> pa.Schema:
            return lake_schema

        def to_arrow_table(self) -> pa.Table:
            return pa.Table.from_pylist([{"id": 9}], schema=lake_schema)

    class _FakeCatalog:
        def __init__(self, cfg: Any) -> None:
            self.cfg = cfg
            self.closed = False

        def load_table(self, _name: str) -> Any:
            fmt = "ducklake" if "data_path" in self.cfg else "iceberg"
            return _FakeLakeTable(fmt)

        def close(self) -> None:
            self.closed = True

    fake_native: Any = types.ModuleType("vertebra.db.lake._native")
    fake_lake: Any = types.ModuleType("vertebra.db.lake")
    fake_lake.IcebergCatalogConfig = lambda **kw: kw
    fake_lake.DuckLakeCatalogConfig = lambda **kw: kw
    fake_lake.SyncLakeCatalog = _FakeCatalog
    monkeypatch.setitem(sys.modules, "vertebra.db.lake._native", fake_native)
    monkeypatch.setitem(sys.modules, "vertebra.db.lake", fake_lake)
    reset_dependency_cache("vertebra.db.lake._native")
    reset_dependency_cache("vertebra.db.lake")
    try:
        with ApexFederatedQuery() as lake_fed:
            ice_reg = lake_fed.register_source(
                ApexFederatedSource(
                    alias="LAKE_ICE",
                    uri="iceberg://warehouse/events",
                    format="iceberg",
                    source_table="events",
                )
            )
            dl_reg = lake_fed.register_source(
                ApexFederatedSource(
                    alias="LAKE_DUCK",
                    uri="ducklake://warehouse/events",
                    format="ducklake",
                    source_table="events",
                )
            )
            assert ice_reg.format == "iceberg"
            assert dl_reg.format == "ducklake"
            if datafusion is not None:
                ctx = ApexSessionContext(app_id=1, page_id=1, session_id=1, app_user="ALICE")
                assert lake_fed.execute_arrow(ctx, "SELECT id FROM LAKE_ICE").to_pylist() == [{"id": 9}]
                assert lake_fed.execute_arrow(ctx, "SELECT id FROM LAKE_DUCK").to_pylist() == [{"id": 9}]
    finally:
        reset_dependency_cache("vertebra.db.lake._native")
        reset_dependency_cache("vertebra.db.lake")
