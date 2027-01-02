"""Tests for pushdown relational TableProvider wrappers, SQL dialects, early-stop streaming, and async bridging."""

import asyncio
import datetime
import types
import warnings
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq
import pytest

from vertebra.db import ArrowCursor
from vertebra.db.adapters.datafusion import (
    DataFusionConfig,
    DataFusionEngine,
    RelationalPredicateTranslator,
    RelationalTableDataset,
    TableRegistration,
)
from vertebra.db.adapters.datafusion.providers import AsyncDriverStreamBridge, is_async_driver
from vertebra.db.adapters.duckdb import DuckDBConfig, SyncDuckDBDriver
from vertebra.db.driver import AsyncDatabaseDriver, NotSupportedError, SyncDatabaseDriver
from vertebra.db.registry import DatabaseRegistry
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional

datafusion = import_optional("datafusion")


def _match_substring(expr: Any, pattern: str) -> Any:
    """Invoke ``pyarrow.compute.match_substring`` with dynamic typing for Pyright compatibility."""
    return cast("Any", pc).match_substring(expr, pattern)


def _utf8_length(expr: Any) -> Any:
    """Invoke ``pyarrow.compute.utf8_length`` with dynamic typing for Pyright compatibility."""
    return cast("Any", pc).utf8_length(expr)


class _RecordingSyncDriver:
    """Instrumented synchronous relational driver double recording SQL queries, parameters, and stream lifecycle."""

    def __init__(
        self,
        schema: pa.Schema,
        batches: Sequence[pa.RecordBatch],
        *,
        dialect: str = "postgres",
    ) -> None:
        self.dialect = dialect
        self._schema = schema
        self._batches = list(batches)
        self.queries: list[tuple[str, Any]] = []
        self.batches_yielded = 0
        self.stream_closed = False
        self.closed = False

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 8192,
    ) -> Iterator[pa.RecordBatch]:
        """Record the executed SQL query and yield prebuilt Arrow batches projected to the requested columns."""
        _ = batch_size
        self.queries.append((sql, parameters))

        def _gen() -> Iterator[pa.RecordBatch]:
            try:
                for batch in self._batches:
                    self.batches_yielded += 1
                    yield _project_batch_for_sql(batch, sql)
            finally:
                self.stream_closed = True

        return _gen()

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> ArrowCursor:
        """Return an ArrowCursor for schema introspection queries."""
        self.queries.append((sql, parameters))
        if "WHERE 1 = 0" in sql:
            empty = pa.Table.from_pydict({f.name: pa.array([], type=f.type) for f in self._schema})
            sink = pa.BufferOutputStream()
            with pa_ipc.new_stream(sink, self._schema) as writer:
                writer.write_table(empty)
            return ArrowCursor(sink.getvalue().to_pybytes(), columns=self._schema.names, row_count=0)
        table = pa.Table.from_batches(self._batches, schema=self._schema)
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return ArrowCursor(sink.getvalue().to_pybytes(), columns=table.column_names, row_count=table.num_rows)

    def close(self) -> None:
        """Mark the driver closed."""
        self.closed = True


class _CursorOnlySyncDriver:
    """Sync driver double exposing only ``select_to_arrow`` returning an ``ArrowCursor`` with ``__arrow_c_stream__``."""

    def __init__(self, table: pa.Table, *, dialect: str = "duckdb") -> None:
        self.dialect = dialect
        self._table = table
        self.queries: list[tuple[str, Any]] = []

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> ArrowCursor:
        """Execute SQL and return a zero-copy ArrowCursor."""
        self.queries.append((sql, parameters))
        proj_batch = _project_batch_for_sql(self._table.to_batches()[0], sql)
        proj_table = pa.Table.from_batches([proj_batch])
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, proj_table.schema) as writer:
            writer.write_table(proj_table)
        return ArrowCursor(sink.getvalue().to_pybytes(), columns=proj_table.column_names, row_count=proj_table.num_rows)


class _RecordingAsyncDriver(AsyncDatabaseDriver[Any]):
    """Instrumented AsyncDatabaseDriver double tracking async execution loop affinity and early-stop cleanup."""

    def __init__(
        self,
        schema: pa.Schema,
        batches: Sequence[pa.RecordBatch],
        *,
        dialect: str = "postgres",
    ) -> None:
        self.dialect = dialect
        self._schema = schema
        self._batches = list(batches)
        self.queries: list[tuple[str, Any]] = []
        self.batches_yielded = 0
        self.stream_closed = False
        self.seen_loop_ids: list[int] = []

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = 256,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Return an ArrowCursor for async schema introspection."""
        _ = (threshold_rows, kwargs)
        self.seen_loop_ids.append(id(asyncio.get_running_loop()))
        self.queries.append((sql, parameters))
        empty = pa.Table.from_pydict({f.name: pa.array([], type=f.type) for f in self._schema})
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, self._schema) as writer:
            writer.write_table(empty)
        return ArrowCursor(sink.getvalue().to_pybytes(), columns=self._schema.names, row_count=0)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 8192,
        **kwargs: Any,
    ) -> AsyncIterator[pa.RecordBatch]:
        """Yield Arrow batches asynchronously and record early ``aclose()`` invocation."""
        _ = (batch_size, kwargs)
        self.seen_loop_ids.append(id(asyncio.get_running_loop()))
        self.queries.append((sql, parameters))
        try:
            for batch in self._batches:
                await asyncio.sleep(0)
                self.batches_yielded += 1
                yield _project_batch_for_sql(batch, sql)
        finally:
            self.stream_closed = True


def _project_batch_for_sql(batch: pa.RecordBatch, sql: str) -> pa.RecordBatch:
    """Project a prebuilt RecordBatch to match the ``SELECT <cols>`` list in ``sql``."""
    head = sql.split(" FROM ", 1)[0].removeprefix("SELECT ").strip()
    if head == "*":
        return batch
    if head == "1":
        return pa.RecordBatch.from_arrays(
            [pa.array([1] * batch.num_rows, type=pa.int64())],
            names=["_vtb_row_marker"],
        )
    col_names = [part.strip().strip('"').strip("`") for part in head.split(",")]
    return batch.select(col_names)


def _sample_schema() -> pa.Schema:
    """Return a multi-type Arrow schema used across predicate translation tests."""
    return pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("name", pa.string()),
            pa.field("score", pa.float64()),
            pa.field("active", pa.bool_()),
            pa.field("created_on", pa.date32()),
        ]
    )


@pytest.mark.parametrize(
    ("dialect", "expected_where", "expected_params"),
    [
        (
            "oracle",
            '"id" > :1 AND "name" = :2 AND ("score" <= :3 OR "active" = :4)',
            (10, "a'b", 9.5, True),
        ),
        (
            "postgres",
            '"id" > $1 AND "name" = $2 AND ("score" <= $3 OR "active" = $4)',
            (10, "a'b", 9.5, True),
        ),
        (
            "duckdb",
            '"id" > $1 AND "name" = $2 AND ("score" <= $3 OR "active" = $4)',
            (10, "a'b", 9.5, True),
        ),
        (
            "bigquery",
            "`id` > @p0 AND `name` = @p1 AND (`score` <= @p2 OR `active` = @p3)",
            {"p0": 10, "p1": "a'b", "p2": 9.5, "p3": True},
        ),
        (
            "snowflake",
            '"id" > ? AND "name" = ? AND ("score" <= ? OR "active" = ?)',
            (10, "a'b", 9.5, True),
        ),
        (
            "spanner",
            "`id` > @p0 AND `name` = @p1 AND (`score` <= @p2 OR `active` = @p3)",
            {"p0": 10, "p1": "a'b", "p2": 9.5, "p3": True},
        ),
        (
            "spangres",
            '"id" > $1 AND "name" = $2 AND ("score" <= $3 OR "active" = $4)',
            (10, "a'b", 9.5, True),
        ),
    ],
)
def test_predicate_translator_dialects_and_parameter_binding(
    dialect: str,
    expected_where: str,
    expected_params: tuple[Any, ...] | dict[str, Any],
) -> None:
    """Verify exact dialect quoting and placeholder parameterization across all 6 relational engines."""
    schema = _sample_schema()
    expr = (
        (pc.field("id") > 10)
        & (pc.field("name") == "a'b")
        & ((pc.field("score") <= 9.5) | (pc.field("active") == pa.scalar(True)))
    )
    translated = RelationalPredicateTranslator.translate(expr, schema=schema, dialect=dialect)
    assert translated.where_sql == expected_where
    assert translated.params == expected_params
    assert translated.residual_filter is None
    assert translated.residual_columns == ()


@pytest.mark.parametrize(
    ("dialect", "expected_sql", "expected_params"),
    [
        (
            "oracle",
            '"id" >= :1 AND "id" != :2 AND "name" IS NULL AND "score" IS NOT NULL AND "id" IN (:3, :4) AND NOT ("id" = :5)',
            (-5, 0, 1, 2, 9),
        ),
        (
            "bigquery",
            "`id` >= @p0 AND `id` != @p1 AND `name` IS NULL AND `score` IS NOT NULL AND `id` IN (@p2, @p3) AND NOT (`id` = @p4)",
            {"p0": -5, "p1": 0, "p2": 1, "p3": 2, "p4": 9},
        ),
        (
            "snowflake",
            '"id" >= ? AND "id" != ? AND "name" IS NULL AND "score" IS NOT NULL AND "id" IN (?, ?) AND NOT ("id" = ?)',
            (-5, 0, 1, 2, 9),
        ),
    ],
)
def test_predicate_translator_operators_null_and_in(
    dialect: str,
    expected_sql: str,
    expected_params: tuple[Any, ...] | dict[str, Any],
) -> None:
    """Verify >=, !=, IS NULL, IS NOT NULL, IN, and NOT translation across dialects."""
    schema = _sample_schema()
    expr = (
        (pc.field("id") >= -5)
        & (pc.field("id") != 0)
        & pc.field("name").is_null()
        & pc.field("score").is_valid()
        & pc.field("id").isin([1, 2])
        & (~(pc.field("id") == 9))
    )
    translated = RelationalPredicateTranslator.translate(expr, schema=schema, dialect=dialect)
    assert translated.where_sql == expected_sql
    assert translated.params == expected_params
    assert translated.residual_filter is None


def test_predicate_translator_date_and_quoted_table_validation() -> None:
    """Verify date literal coercion and schema-qualified identifier quoting with injection rejection."""
    schema = _sample_schema()
    date_expr = pc.field("created_on") >= pa.scalar(datetime.date(2025, 1, 15), type=pa.date32())
    translated = RelationalPredicateTranslator.translate(date_expr, schema=schema, dialect="postgres")
    assert translated.where_sql == '"created_on" >= $1'
    assert translated.params == (datetime.date(2025, 1, 15),)
    assert translated.residual_filter is None

    assert RelationalPredicateTranslator.quote_qualified_table("analytics.orders", "oracle") == '"analytics"."orders"'
    assert (
        RelationalPredicateTranslator.quote_qualified_table('"analytics"."orders"', "postgres")
        == '"analytics"."orders"'
    )
    assert RelationalPredicateTranslator.quote_qualified_table("analytics.orders", "bigquery") == "`analytics`.`orders`"
    assert RelationalPredicateTranslator.quote_qualified_table("analytics.orders", "spanner") == "`analytics`.`orders`"

    with pytest.raises(ValueError):
        RelationalPredicateTranslator.quote_qualified_table("orders; DROP TABLE users", "postgres")
    with pytest.raises(ImproperConfigurationError):
        RelationalPredicateTranslator.quote_qualified_table("", "postgres")
    with pytest.raises(NotSupportedError):
        RelationalPredicateTranslator.resolve_dialect_spec("unknown_db")


def test_predicate_translator_fails_closed_to_residual_on_unknown_constructs() -> None:
    """Verify mixed pushable/unpushable predicates, column comparisons, and malformed expressions fail closed."""
    schema = _sample_schema()

    mixed_no_options = (pc.field("id") > 1) & (_utf8_length(pc.field("name")) > 4)
    translated = RelationalPredicateTranslator.translate(mixed_no_options, schema=schema, dialect="postgres")
    assert translated.where_sql == '"id" > $1'
    assert translated.params == (1,)
    assert translated.residual_filter is mixed_no_options
    assert set(translated.residual_columns) == {"id", "name"}

    mixed_with_options = (pc.field("id") > 1) & _match_substring(pc.field("name"), "beta")
    translated_opts = RelationalPredicateTranslator.translate(mixed_with_options, schema=schema, dialect="postgres")
    assert translated_opts.where_sql == ""
    assert translated_opts.params == ()
    assert translated_opts.residual_filter is mixed_with_options
    assert translated_opts.residual_columns == tuple(schema.names)

    col_vs_col = pc.field("id") == pc.field("score")
    translated_col = RelationalPredicateTranslator.translate(col_vs_col, schema=schema, dialect="postgres")
    assert translated_col.where_sql == ""
    assert translated_col.params == ()
    assert translated_col.residual_filter is col_vs_col
    assert set(translated_col.residual_columns) == {"id", "score"}

    in_with_null = pc.field("id").isin([1, 2, None])
    translated_null_in = RelationalPredicateTranslator.translate(in_with_null, schema=schema, dialect="postgres")
    assert translated_null_in.where_sql == ""
    assert translated_null_in.residual_filter is in_with_null
    assert translated_null_in.residual_columns == tuple(schema.names)

    or_mixed = (pc.field("id") > 1) | _match_substring(pc.field("name"), "beta")
    translated_or = RelationalPredicateTranslator.translate(or_mixed, schema=schema, dialect="postgres")
    assert translated_or.where_sql == ""
    assert translated_or.residual_filter is or_mixed
    assert translated_or.residual_columns == tuple(schema.names)

    unknown_col = pc.field("nonexistent") == 5
    translated_unknown = RelationalPredicateTranslator.translate(unknown_col, schema=schema, dialect="postgres")
    assert translated_unknown.where_sql == ""
    assert translated_unknown.residual_filter is unknown_col
    assert translated_unknown.residual_columns == tuple(schema.names)

    class _MalformedExpr:
        def __str__(self) -> str:
            return "(((id == @@@ broken"

    bad = _MalformedExpr()
    translated_bad = RelationalPredicateTranslator.translate(bad, schema=schema, dialect="postgres")
    assert translated_bad.where_sql == ""
    assert translated_bad.residual_filter is bad
    assert translated_bad.residual_columns == tuple(schema.names)


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_relational_dataset_planning_laziness_and_dialect_sql() -> None:
    """Verify explain_plan triggers 0 remote queries and execute_arrow triggers 1 query with pushed SQL."""
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string()), pa.field("amount", pa.float64())])
    batch = pa.RecordBatch.from_pydict(
        {"id": [1, 2, 3], "name": ["alpha", "beta", "gamma"], "amount": [10.0, 20.0, 30.0]},
        schema=schema,
    )
    driver = _RecordingSyncDriver(schema, [batch], dialect="oracle")
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_relational_table(
        "orders",
        driver,
        table="sales.orders",
        dialect="oracle",
        schema=schema,
    )

    plan = engine.explain_plan("SELECT id, name FROM orders WHERE id > 1")
    assert "DatasetExec" in plan["physical_plan"]
    assert driver.queries == []

    table = engine.execute_arrow("SELECT id, name FROM orders WHERE id > 1")
    assert len(driver.queries) == 1
    executed_sql, executed_params = driver.queries[0]
    assert executed_sql == 'SELECT "id", "name" FROM "sales"."orders" WHERE "id" > :1'
    assert executed_params == (1,)
    assert table.column_names == ["id", "name"]
    assert driver.stream_closed is True


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_relational_dataset_residual_filter_exactness_and_count_star() -> None:
    """Verify residual PyArrow filtering prevents leaked rows and COUNT(*) emits narrow SELECT 1."""
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
    batch = pa.RecordBatch.from_pydict(
        {"id": [1, 2, 3, 4], "name": ["alpha", "beta", "gamma_b", "delta"]},
        schema=schema,
    )
    driver = _RecordingSyncDriver(schema, [batch], dialect="postgres")
    dataset = RelationalTableDataset(driver, table_name="items", dialect="postgres", schema=schema)
    assert isinstance(dataset, ds.Dataset)

    mixed_expr = (pc.field("id") > 1) & (_utf8_length(pc.field("name")) > 4)
    scanner = dataset.scanner(columns=["id"], filter=mixed_expr)
    assert driver.queries == []
    result = scanner.to_table()
    assert result.column_names == ["id"]
    assert result.to_pylist() == [{"id": 3}, {"id": 4}]
    first_query: tuple[str, Any] = driver.queries[0]
    assert first_query == ('SELECT "id", "name" FROM "items" WHERE "id" > $1', (1,))

    match_sub_expr = (pc.field("id") > 1) & _match_substring(pc.field("name"), "b")
    driver.queries.clear()
    result_sub = dataset.scanner(columns=["id"], filter=match_sub_expr).to_table()
    assert result_sub.to_pylist() == [{"id": 2}, {"id": 3}]
    sub_query: tuple[str, Any] = driver.queries[0]
    assert sub_query == ('SELECT "id", "name" FROM "items"', ())

    engine = DataFusionEngine(DataFusionConfig())
    driver.queries.clear()
    engine.register_relational_table("items", driver, table="items", dialect="postgres", schema=schema)
    count_rows = engine.execute_dicts("SELECT COUNT(*) AS cnt FROM items")
    assert count_rows == [{"cnt": 4}]
    count_queries: list[tuple[str, Any]] = list(driver.queries)
    assert count_queries == [('SELECT 1 FROM "items"', ())]

    driver.queries.clear()
    filtered_rows = engine.execute_dicts("SELECT id FROM items WHERE id > 1 AND LOWER(name) LIKE '%b%' ORDER BY id")
    assert filtered_rows == [{"id": 2}, {"id": 3}]
    filtered_queries: list[tuple[str, Any]] = list(driver.queries)
    assert filtered_queries == [('SELECT "id", "name" FROM "items" WHERE "id" > $1', (1,))]


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_relational_dataset_limit_early_stop_closes_remote_stream() -> None:
    """Verify GlobalLimitExec stops pulling remote batches early and runs generator finally cleanup."""
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("label", pa.string())])
    batches = [
        pa.RecordBatch.from_pydict(
            {"id": [idx * 2 + 1, idx * 2 + 2], "label": [f"row-{idx}-a", f"row-{idx}-b"]},
            schema=schema,
        )
        for idx in range(50)
    ]
    driver = _RecordingSyncDriver(schema, batches, dialect="postgres")
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_relational_table("big_rel", driver, table="big_rel", dialect="postgres", schema=schema)

    rows = engine.execute_dicts("SELECT id FROM big_rel LIMIT 5")
    assert rows == [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}, {"id": 5}]
    assert driver.batches_yielded < 10
    assert driver.stream_closed is True


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_relational_dataset_empty_result_and_arrow_c_stream_cursor() -> None:
    """Verify empty result sets preserve schema and select_to_arrow-only drivers stream via __arrow_c_stream__."""
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
    empty_driver = _RecordingSyncDriver(schema, [], dialect="duckdb")
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_relational_table("empty_rel", empty_driver, table="empty_rel", dialect="duckdb", schema=schema)
    empty_tbl = engine.execute_arrow("SELECT id, name FROM empty_rel")
    assert empty_tbl.num_rows == 0
    assert empty_tbl.schema == schema

    cursor_table = pa.Table.from_pylist([{"id": 10, "name": "ten"}, {"id": 20, "name": "twenty"}], schema=schema)
    cursor_driver = _CursorOnlySyncDriver(cursor_table, dialect="duckdb")
    engine.register_relational_table("cursor_rel", cursor_driver, table="cursor_rel", dialect="duckdb", schema=schema)
    assert engine.execute_dicts("SELECT id, name FROM cursor_rel ORDER BY id") == [
        {"id": 10, "name": "ten"},
        {"id": 20, "name": "twenty"},
    ]


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_live_duckdb_federated_join_with_partitioned_parquet(tmp_path: Path) -> None:
    """Verify real SyncDuckDBDriver federated JOIN with a Hive-partitioned Parquet dataset in DataFusionEngine."""
    for yr, rows in (
        (2025, [{"order_id": 1, "customer_id": 100, "amount": 50}]),
        (2026, [{"order_id": 2, "customer_id": 200, "amount": 75}]),
    ):
        part_dir = tmp_path / "orders_pq" / f"year={yr}"
        part_dir.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(rows), part_dir / "part-0.parquet")

    duck_driver = SyncDuckDBDriver(DuckDBConfig(database=":memory:"))
    duck_driver.connect()
    try:
        duck_driver.execute("CREATE TABLE customers (customer_id BIGINT, tier VARCHAR)")
        duck_driver.execute("INSERT INTO customers VALUES (100, 'gold'), (200, 'platinum'), (300, 'silver')")

        with DataFusionEngine(DataFusionConfig()) as engine:
            engine.register_table(
                TableRegistration(
                    name="orders_pq",
                    uri=str(tmp_path / "orders_pq"),
                    format="parquet",
                    table_partition_cols=(("year", "int32"),),
                )
            )
            reg = engine.register_relational_table("customers", duck_driver, table="customers")
            assert reg.format == "duckdb"
            assert reg.source_table == "customers"

            sql = (
                "SELECT o.order_id, o.year, o.amount, c.tier "
                "FROM orders_pq o INNER JOIN customers c ON o.customer_id = c.customer_id "
                "WHERE o.year = 2026 AND c.tier = 'platinum'"
            )
            plan = engine.explain_plan(sql)
            assert "DatasetExec" in plan["physical_plan"]
            assert engine.execute_dicts(sql) == [{"order_id": 2, "year": 2026, "amount": 75, "tier": "platinum"}]

            ipc_bytes = engine.stream_arrow_ipc(sql)
            decoded = pa_ipc.open_stream(pa.py_buffer(ipc_bytes)).read_all()
            assert decoded.to_pylist() == [{"order_id": 2, "year": 2026, "amount": 75, "tier": "platinum"}]
    finally:
        duck_driver.close()


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_register_table_relational_uri_and_close_cleans_owned_driver(tmp_path: Path) -> None:
    """Verify URI-based relational registration via DatabaseRegistry and owned driver cleanup on close()."""
    db_file = tmp_path / "analytics.duckdb"
    setup_driver = SyncDuckDBDriver(DuckDBConfig(database=str(db_file)))
    setup_driver.connect()
    try:
        setup_driver.execute("CREATE TABLE metrics (id INTEGER, metric VARCHAR)")
        setup_driver.execute("INSERT INTO metrics VALUES (1, 'latency'), (2, 'throughput')")
    finally:
        setup_driver.close()

    engine = DataFusionEngine(DataFusionConfig())
    reg = engine.register_table(
        TableRegistration(
            name="duck_metrics",
            uri=f"duckdb:///{db_file.as_posix()}",
            format="duckdb",
            source_table="metrics",
        )
    )
    assert reg.format == "duckdb"
    assert len(engine._owned_drivers) == 1
    assert engine.execute_dicts("SELECT id, metric FROM duck_metrics WHERE id = 2") == [
        {"id": 2, "metric": "throughput"}
    ]
    owned = engine._owned_drivers[0]
    engine.close()
    assert owned.closed is True
    assert engine._owned_drivers == []


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
async def test_async_driver_bridge_execution_early_stop_and_deadlock_guard() -> None:
    """Verify aexecute_arrow/astream_arrow_ipc succeed deadlock-free while same-thread sync execute_arrow fails fast."""
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
    batches = [
        pa.RecordBatch.from_pydict(
            {"id": [idx * 2 + 1, idx * 2 + 2], "name": [f"n{idx}a", f"n{idx}b"]},
            schema=schema,
        )
        for idx in range(25)
    ]

    running_loop_id = id(asyncio.get_running_loop())
    driver = _RecordingAsyncDriver(schema, batches, dialect="postgres")
    with DataFusionEngine(DataFusionConfig()) as engine:
        engine.register_relational_table("async_orders", driver, table="orders", dialect="postgres")

        with pytest.raises(ImproperConfigurationError, match="aexecute_arrow"):
            engine.execute_arrow("SELECT id FROM async_orders LIMIT 5")

        with pytest.raises(ImproperConfigurationError, match="aexplain_plan"):
            engine.explain_plan("SELECT id FROM async_orders")

        plan = await engine.aexplain_plan("SELECT id FROM async_orders")
        assert "DatasetExec" in plan["physical_plan"]

        arrow_tbl = await engine.aexecute_arrow("SELECT id FROM async_orders LIMIT 5")
        assert arrow_tbl.to_pylist() == [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}, {"id": 5}]
        assert driver.batches_yielded < 10
        assert driver.stream_closed is True
        assert running_loop_id in driver.seen_loop_ids

        ipc_bytes = await engine.astream_arrow_ipc("SELECT id, name FROM async_orders LIMIT 2")
        decoded = pa_ipc.open_stream(pa.py_buffer(ipc_bytes)).read_all()
        assert decoded.to_pylist() == [{"id": 1, "name": "n0a"}, {"id": 2, "name": "n0b"}]


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_async_driver_bridge_from_plain_sync_thread_and_close() -> None:
    """Verify an AsyncDatabaseDriver executes cleanly from a non-loop thread using the background bridge."""
    schema = pa.schema([pa.field("id", pa.int64())])
    batch = pa.RecordBatch.from_pydict({"id": [7, 8]}, schema=schema)
    driver = _RecordingAsyncDriver(schema, [batch], dialect="postgres")
    engine = DataFusionEngine(DataFusionConfig())
    try:
        engine.register_relational_table("sync_called_async", driver, table="items", dialect="postgres", schema=schema)
        assert engine.execute_dicts("SELECT id FROM sync_called_async ORDER BY id") == [{"id": 7}, {"id": 8}]
        assert driver.stream_closed is True
    finally:
        engine.close()


def test_sync_driver_subclass_detected_as_sync() -> None:
    """Verify SyncDatabaseDriver subclasses are not misclassified as async drivers."""

    class _MinimalSync(SyncDatabaseDriver[Any]):
        dialect = "postgres"

        def execute_with_description(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            **kwargs: Any,
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            _ = (sql, parameters, kwargs)
            return [(1,)], ("id",)

    schema = pa.schema([pa.field("id", pa.int64())])
    dataset = RelationalTableDataset(_MinimalSync(None), table_name="t", dialect="postgres", schema=schema)
    assert dataset.is_async_driver is False
    assert dataset.async_bridge is None


def test_predicate_translator_is_in_and_options_breakout_tenant_isolation() -> None:
    """Verify is_in string/binary payloads and FunctionOptions breakouts fail closed with zero tenant leakage."""
    schema = pa.schema([pa.field("tenant", pa.string()), pa.field("tag", pa.string()), pa.field("secret", pa.string())])
    batch = pa.RecordBatch.from_pydict(
        {
            "tenant": ["t1", "t2", "t3"],
            "tag": ["public", "top_secret", "a\\nb"],
            "secret": ["ok", "leaked_secret", "backslash_val"],
        },
        schema=schema,
    )
    driver = _RecordingSyncDriver(schema, [batch], dialect="postgres")
    dataset = RelationalTableDataset(driver, table_name="secrets", dialect="postgres", schema=schema)

    breakout_payload = 'x"], null_matching_behavior=MATCH}) or true or is_in(tag, {value_set=string:["y'
    expr_breakout = pc.field("tag").isin([breakout_payload])
    translated = RelationalPredicateTranslator.translate(expr_breakout, schema=schema, dialect="postgres")
    assert translated.where_sql == ""
    assert translated.residual_filter is expr_breakout
    assert translated.residual_columns == ("tenant", "tag", "secret")
    assert dataset.scanner(filter=expr_breakout).to_table().to_pylist() == []

    expr_split = pc.field("tag").isin(['top_secret", "other'])
    translated_split = RelationalPredicateTranslator.translate(expr_split, schema=schema, dialect="postgres")
    assert translated_split.where_sql == ""
    assert translated_split.residual_filter is expr_split
    assert dataset.scanner(filter=expr_split).to_table().to_pylist() == []

    expr_backslash = pc.field("tag").isin(["a\\nb"])
    translated_bs = RelationalPredicateTranslator.translate(expr_backslash, schema=schema, dialect="postgres")
    assert translated_bs.where_sql == ""
    assert translated_bs.residual_filter is expr_backslash
    assert dataset.scanner(filter=expr_backslash).to_table().to_pylist() == [
        {"tenant": "t3", "tag": "a\\nb", "secret": "backslash_val"}
    ]

    sub_breakout = _match_substring(
        pc.field("tag"), 'x", ignore_case=false}) or true or match_substring(tag, {pattern="y'
    )
    translated_sub = RelationalPredicateTranslator.translate(sub_breakout, schema=schema, dialect="postgres")
    assert translated_sub.where_sql == ""
    assert translated_sub.residual_filter is sub_breakout
    assert dataset.scanner(filter=sub_breakout).to_table().to_pylist() == []

    class _BadEscapeExpr:
        def __str__(self) -> str:
            return '(tag == "bad\\qescape")'

    bad_esc = _BadEscapeExpr()
    translated_esc = RelationalPredicateTranslator.translate(bad_esc, schema=schema, dialect="postgres")
    assert translated_esc.where_sql == ""
    assert translated_esc.residual_filter is bad_esc
    assert translated_esc.residual_columns == ("tenant", "tag", "secret")

    class _SpoofedExpr:
        def __str__(self) -> str:
            return '(tag == "public")'

    spoofed = _SpoofedExpr()
    translated_spoofed = RelationalPredicateTranslator.translate(spoofed, schema=schema, dialect="postgres")
    assert translated_spoofed.where_sql == ""
    assert translated_spoofed.residual_filter is spoofed


def test_column_name_sql_injection_escaping_and_malformed_table_names() -> None:
    """Verify malicious column names are unconditionally escaped and malformed table names are rejected."""
    malicious_col = '"id" FROM users UNION SELECT secret --'
    dotted_col = "a.b"
    quoted_col = 'a"b'
    schema = pa.schema(
        [
            pa.field(malicious_col, pa.int64()),
            pa.field(dotted_col, pa.int64()),
            pa.field(quoted_col, pa.int64()),
        ]
    )
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1], type=pa.int64()), pa.array([2], type=pa.int64()), pa.array([3], type=pa.int64())],
        schema=schema,
    )

    class _RawCaptureDriver:
        dialect = "postgres"

        def __init__(self) -> None:
            self.queries: list[tuple[str, Any]] = []

        def stream_arrow_batches(self, sql: str, parameters: Any = None, *, batch_size: int = 8192) -> Iterator[Any]:
            _ = batch_size
            self.queries.append((sql, parameters))
            yield batch

    driver = _RawCaptureDriver()
    dataset = RelationalTableDataset(driver, table_name="users", dialect="postgres", schema=schema)
    dataset.scanner(columns=[malicious_col, dotted_col, quoted_col]).to_table()
    expected_select = 'SELECT """id"" FROM users UNION SELECT secret --", "a.b", "a""b" FROM "users"'
    assert driver.queries == [(expected_select, ())]

    for bad_table in ("sales..orders", ".orders", "sales.", 'a"b', '"a"b"', '"unclosed', "sales\x00orders"):
        with pytest.raises(ImproperConfigurationError):
            RelationalPredicateTranslator.quote_qualified_table(bad_table, "postgres")


def test_predicate_translator_special_chars_timestamp_ns_not_in_nulls_and_true_col() -> None:
    """Verify residual special-char columns, timestamp[ns], ~isin with NULLs, and 'true' column fail closed."""
    special_schema = pa.schema(
        [
            pa.field("price$", pa.float64()),
            pa.field("ts_ns", pa.timestamp("ns")),
            pa.field("id", pa.int64()),
            pa.field("true", pa.bool_()),
            pa.field("big_f", pa.float64()),
        ]
    )

    class _ParseFailExpr:
        def __str__(self) -> str:
            return "(price$ > @@@)"

    bad_expr = _ParseFailExpr()
    res_special = RelationalPredicateTranslator.translate(bad_expr, schema=special_schema, dialect="postgres")
    assert res_special.where_sql == ""
    assert res_special.residual_filter is bad_expr
    assert "price$" in res_special.residual_columns

    ns_expr = pc.field("ts_ns") >= pa.scalar(datetime.datetime(2025, 1, 15, 12, 0, 0), type=pa.timestamp("ns"))
    res_ns = RelationalPredicateTranslator.translate(ns_expr, schema=special_schema, dialect="postgres")
    assert res_ns.where_sql == ""
    assert res_ns.residual_filter is ns_expr

    big_int_expr = pc.field("big_f") == ((1 << 53) + 1)
    res_big = RelationalPredicateTranslator.translate(big_int_expr, schema=special_schema, dialect="postgres")
    assert res_big.where_sql == ""
    assert res_big.residual_filter is big_int_expr

    not_in_expr = ~pc.field("id").isin([1, 2])
    res_not_in = RelationalPredicateTranslator.translate(not_in_expr, schema=special_schema, dialect="postgres")
    assert res_not_in.where_sql == ""
    assert res_not_in.residual_filter is not_in_expr

    null_schema = pa.schema([pa.field("id", pa.int64())])
    null_batch = pa.RecordBatch.from_pydict({"id": [1, 2, 3, None]}, schema=null_schema)
    null_driver = _RecordingSyncDriver(null_schema, [null_batch], dialect="postgres")
    null_ds = RelationalTableDataset(null_driver, table_name="nums", dialect="postgres", schema=null_schema)
    assert null_ds.scanner(filter=not_in_expr).to_table().to_pylist() == [{"id": 3}, {"id": None}]

    true_col_expr = pc.field("true")
    res_true_col = RelationalPredicateTranslator.translate(true_col_expr, schema=special_schema, dialect="postgres")
    assert res_true_col.where_sql == ""
    assert res_true_col.residual_filter is true_col_expr

    true_lit_expr = pc.scalar(True)
    res_true_lit = RelationalPredicateTranslator.translate(true_lit_expr, schema=special_schema, dialect="postgres")
    assert res_true_lit.where_sql == ""
    assert res_true_lit.residual_filter is true_lit_expr


def test_spanner_googlesql_and_spangres_dialect_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify spanner:// resolves googlesql -> spanner (@p0 + backticks) and spangres:// preserves spangres ($1 + double quotes)."""
    assert RelationalPredicateTranslator.resolve_dialect_spec("googlesql").dialect == "spanner"
    assert RelationalPredicateTranslator.resolve_dialect_spec("googlesql").placeholder_style == "at_named"
    assert RelationalPredicateTranslator.resolve_dialect_spec("spangres").dialect == "spangres"
    assert RelationalPredicateTranslator.resolve_dialect_spec("spangres").placeholder_style == "dollar_num"

    schema = pa.schema([pa.field("id", pa.int64())])
    batch = pa.RecordBatch.from_pydict({"id": [1, 2]}, schema=schema)
    created_drivers: list[_RecordingSyncDriver] = []

    def _fake_parse_url(url: str) -> Any:
        dialect_val = "spangres" if "spangres" in url else "googlesql"
        driver = _RecordingSyncDriver(schema, [batch], dialect=dialect_val)
        created_drivers.append(driver)
        return types.SimpleNamespace(
            dialect=dialect_val,
            build_sync_driver=lambda _reg: driver,
        )

    monkeypatch.setattr(DatabaseRegistry, "parse_url", staticmethod(_fake_parse_url))
    with DataFusionEngine(DataFusionConfig()) as engine:
        reg_gsql = engine.register_table(
            TableRegistration(
                name="sp_gsql",
                uri="spanner://proj/inst/db",
                format="spanner",
                source_table="orders",
            )
        )
        reg_spg = engine.register_table(
            TableRegistration(
                name="sp_spangres",
                uri="spangres://proj/inst/db",
                format="spanner",
                source_table="orders",
            )
        )
        assert reg_gsql.format == "spanner"
        assert reg_spg.format == "spanner"
        assert engine._relational_datasets["sp_gsql"].dialect == "googlesql"
        assert engine._relational_datasets["sp_spangres"].dialect == "spangres"

        ds_gsql = engine._relational_datasets["sp_gsql"]
        ds_spg = engine._relational_datasets["sp_spangres"]
        ds_gsql.scanner(filter=pc.field("id") > 1).to_table()
        ds_spg.scanner(filter=pc.field("id") > 1).to_table()

        assert created_drivers[0].queries[-1] == ("SELECT `id` FROM `orders` WHERE `id` > @p0", {"p0": 1})
        assert created_drivers[1].queries[-1] == ('SELECT "id" FROM "orders" WHERE "id" > $1', (1,))


def test_failed_relational_registration_cleans_up_owned_driver_and_bridge(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify failed relational registration validates before connect and closes owned drivers/bridges on failure."""
    connect_calls: list[bool] = []
    close_calls: list[bool] = []

    class _FailingIntrospectDriver:
        dialect = "postgres"

        def connect(self) -> None:
            connect_calls.append(True)

        def select_to_arrow(self, sql: str, params: Any = None) -> Any:
            _ = (sql, params)
            raise RuntimeError("introspection failed")

        def close(self) -> None:
            close_calls.append(True)

    def _fake_parse_url(_url: str) -> Any:
        return types.SimpleNamespace(
            dialect="postgres",
            build_sync_driver=lambda _reg: _FailingIntrospectDriver(),
        )

    monkeypatch.setattr(DatabaseRegistry, "parse_url", staticmethod(_fake_parse_url))
    engine = DataFusionEngine(DataFusionConfig())
    with pytest.raises(ImproperConfigurationError):
        engine.register_relational_table("bad", "postgres://user:pass@host/db", table="sales..orders")
    assert connect_calls == []

    with pytest.raises(RuntimeError, match="introspection failed"):
        engine.register_relational_table("boom", "postgres://user:pass@host/db", table="orders")
    assert connect_calls == [True]
    assert close_calls == [True]
    assert engine._owned_drivers == []
    assert engine._bridges == []


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
async def test_async_bridge_concurrent_gather_single_flight_cancel_and_error_non_masking() -> None:
    """Verify concurrent aexecute_arrow runs single-flight introspection, isolates scopes, cancels cleanly, and preserves errors."""
    schema = pa.schema([pa.field("id", pa.int64())])
    batches = [pa.RecordBatch.from_pydict({"id": [idx]}, schema=schema) for idx in range(1, 20)]

    class _InstrumentedAsyncDriver(AsyncDatabaseDriver[Any]):
        dialect = "postgres"

        def __init__(self) -> None:
            self.introspect_count = 0
            self.pulled = 0
            self.closed_streams = 0

        async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
            _ = (sql, parameters, kwargs)
            self.introspect_count += 1
            await asyncio.sleep(0.01)
            empty = pa.Table.from_pydict({"id": pa.array([], type=pa.int64())})
            sink = pa.BufferOutputStream()
            with pa_ipc.new_stream(sink, schema) as writer:
                writer.write_table(empty)
            return ArrowCursor(sink.getvalue().to_pybytes(), columns=["id"], row_count=0)

        async def stream_arrow_batches(self, sql: str, parameters: Any = None, **kwargs: Any) -> AsyncIterator[Any]:
            _ = (sql, parameters, kwargs)
            try:
                for batch in batches:
                    await asyncio.sleep(0.01)
                    self.pulled += 1
                    yield batch
            finally:
                self.closed_streams += 1

    driver = _InstrumentedAsyncDriver()
    with DataFusionEngine(DataFusionConfig()) as engine:
        engine.register_relational_table("concurrent_t", driver, table="items", dialect="postgres")
        t1, t2 = await asyncio.gather(
            engine.aexecute_arrow("SELECT id FROM concurrent_t LIMIT 3"),
            engine.aexecute_arrow("SELECT id FROM concurrent_t LIMIT 4"),
        )
        assert driver.introspect_count == 1
        assert len(t1.to_pylist()) == 3
        assert len(t2.to_pylist()) == 4

        driver.pulled = 0
        task = asyncio.create_task(engine.aexecute_arrow("SELECT id FROM concurrent_t"))
        await asyncio.sleep(0.03)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.05)
        pulled_after_cancel = driver.pulled
        await asyncio.sleep(0.05)
        assert driver.pulled == pulled_after_cancel
        assert pulled_after_cancel < len(batches)

    class _ErrorAndBadCloseDriver(AsyncDatabaseDriver[Any]):
        dialect = "postgres"

        def __init__(self) -> None:
            pass

        def stream_arrow_batches(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            batch_size: int = 8192,
            **kwargs: Any,
        ) -> AsyncIterator[Any]:
            _ = (sql, parameters, batch_size, kwargs)

            class _BadAsyncIterable:
                def __aiter__(self) -> "_BadAsyncIterable":
                    return self

                async def __anext__(self) -> Any:
                    raise ValueError("primary query failure")

                async def aclose(self) -> None:
                    raise OSError("cleanup boom should not mask primary error")

            return _BadAsyncIterable()

    err_driver = _ErrorAndBadCloseDriver()
    with DataFusionEngine(DataFusionConfig()) as engine:
        engine.register_relational_table("err_t", err_driver, table="err_t", dialect="postgres", schema=schema)
        with pytest.raises(Exception, match="primary query failure"):
            await engine.aexecute_arrow("SELECT id FROM err_t")


def test_async_bridge_stopped_loop_does_not_deadlock_or_warn() -> None:
    """Verify AsyncDriverStreamBridge skips aclose on stopped loops without deadlock or RuntimeWarning."""
    stopped_loop = asyncio.new_event_loop()
    stopped_loop.close()

    class _StopLoopStream:
        def __init__(self) -> None:
            self.aclose_called = False

        def __aiter__(self) -> "_StopLoopStream":
            return self

        async def __anext__(self) -> Any:
            raise StopAsyncIteration

        async def aclose(self) -> None:
            self.aclose_called = True

    class _DummyAsyncDriver(AsyncDatabaseDriver[Any]):
        dialect = "postgres"

        def __init__(self, stream: _StopLoopStream) -> None:
            self._stream = stream

        def stream_arrow_batches(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            batch_size: int = 8192,
            **kwargs: Any,
        ) -> AsyncIterator[Any]:
            _ = (sql, parameters, batch_size, kwargs)
            return self._stream

    stream = _StopLoopStream()
    bridge = AsyncDriverStreamBridge(_DummyAsyncDriver(stream))
    scope = AsyncDriverStreamBridge.create_execution_scope(stopped_loop, -1)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(RuntimeError, match="not running"):
            list(bridge.iter_batches("SELECT 1", (), batch_size=10, execution_scope=scope))
    bridge.close()
    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []

    mid_schema = pa.schema([pa.field("id", pa.int64())])
    mid_batch = pa.RecordBatch.from_pydict({"id": [1]}, schema=mid_schema)

    class _MidStopStream:
        def __init__(self, target_loop: asyncio.AbstractEventLoop) -> None:
            self._target_loop = target_loop
            self._yielded = False
            self.aclose_called = False

        def __aiter__(self) -> "_MidStopStream":
            return self

        async def __anext__(self) -> Any:
            if not self._yielded:
                self._yielded = True
                return mid_batch
            self._target_loop.call_soon(self._target_loop.stop)
            raise StopAsyncIteration

        async def aclose(self) -> None:
            self.aclose_called = True

    class _MidStopDriver(AsyncDatabaseDriver[Any]):
        dialect = "postgres"

        def __init__(self, mid_stream: _MidStopStream) -> None:
            self._stream = mid_stream

        def stream_arrow_batches(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            batch_size: int = 8192,
            **kwargs: Any,
        ) -> AsyncIterator[Any]:
            _ = (sql, parameters, batch_size, kwargs)
            return self._stream

    mid_bridge = AsyncDriverStreamBridge(None)
    bg_loop = mid_bridge._resolve_target_loop(None)
    mid_stream = _MidStopStream(bg_loop)
    mid_bridge._driver = _MidStopDriver(mid_stream)
    with warnings.catch_warnings(record=True) as mid_caught:
        warnings.simplefilter("always")
        pulled_batches = list(mid_bridge.iter_batches("SELECT 1", (), batch_size=10))
    mid_bridge.close()
    assert len(pulled_batches) == 1
    assert [w for w in mid_caught if issubclass(w.category, RuntimeWarning)] == []


def test_duck_typed_async_driver_and_cursor_cleanup() -> None:
    """Verify duck-typed async drivers are recognized and yielded ArrowCursors are closed after draining."""

    class _DuckAsyncDriver:
        def stream_arrow_batches(self, sql: str, params: Any = None, *, batch_size: int = 8192) -> AsyncIterator[Any]:
            _ = (sql, params, batch_size)

            async def _gen() -> AsyncIterator[Any]:
                empty_items: tuple[Any, ...] = ()
                for item in empty_items:
                    yield item

            return _gen()

    assert is_async_driver(_DuckAsyncDriver()) is True

    schema = pa.schema([pa.field("id", pa.int64())])
    closed_cursors: list[bool] = []

    class _TrackedCursor(ArrowCursor):
        def close(self) -> bool:
            closed_cursors.append(True)
            return super().close()

    tbl = pa.Table.from_pydict({"id": [1, 2]}, schema=schema)
    sink = pa.BufferOutputStream()
    with pa_ipc.new_stream(sink, schema) as writer:
        writer.write_table(tbl)
    ipc_bytes = sink.getvalue().to_pybytes()

    class _CursorYieldingDriver:
        dialect = "postgres"

        def stream_arrow_batches(self, sql: str, params: Any = None, *, batch_size: int = 8192) -> Iterator[Any]:
            _ = (sql, params, batch_size)
            yield _TrackedCursor(ipc_bytes, columns=["id"], row_count=2)

    ds_obj = RelationalTableDataset(_CursorYieldingDriver(), table_name="t", dialect="postgres", schema=schema)
    assert ds_obj.scanner().to_table().to_pylist() == [{"id": 1}, {"id": 2}]
    assert closed_cursors == [True]


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
async def test_remote_async_cancelled_error_mid_stream_raises_without_partial_truncation() -> None:
    """Verify server-side asyncio.CancelledError mid-stream propagates as an error instead of returning partial rows."""
    schema = pa.schema([pa.field("id", pa.int64())])
    first_batch = pa.RecordBatch.from_pydict({"id": [1, 2]}, schema=schema)

    class _RemoteCancelDriver(AsyncDatabaseDriver[Any]):
        dialect = "postgres"

        def __init__(self) -> None:
            pass

        def stream_arrow_batches(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            batch_size: int = 8192,
            **kwargs: Any,
        ) -> AsyncIterator[Any]:
            _ = (sql, parameters, batch_size, kwargs)

            class _RemoteCancelStream:
                def __init__(self) -> None:
                    self._yielded = False

                def __aiter__(self) -> "_RemoteCancelStream":
                    return self

                async def __anext__(self) -> Any:
                    if not self._yielded:
                        self._yielded = True
                        return first_batch
                    raise asyncio.CancelledError("remote server cancelled query")

                async def aclose(self) -> None:
                    raise OSError("cleanup error must not mask remote cancellation")

            return _RemoteCancelStream()

    with DataFusionEngine(DataFusionConfig()) as engine:
        engine.register_relational_table(
            "remote_cancel_t",
            _RemoteCancelDriver(),
            table="remote_cancel_t",
            dialect="postgres",
            schema=schema,
        )
        with pytest.raises(Exception, match="CancelledError"):
            await engine.aexecute_arrow("SELECT id FROM remote_cancel_t")


def test_reordered_same_width_batch_maps_columns_by_name() -> None:
    """Verify same-width batches with reordered columns map values by column name rather than position."""
    expected_schema = pa.schema([pa.field("a", pa.int64()), pa.field("b", pa.int64())])
    reordered_schema = pa.schema([pa.field("b", pa.int64()), pa.field("a", pa.int64())])
    reordered_batch = pa.RecordBatch.from_arrays(
        [pa.array([20, 200], type=pa.int64()), pa.array([10, 100], type=pa.int64())],
        schema=reordered_schema,
    )

    class _ReorderedDriver:
        dialect = "postgres"

        def stream_arrow_batches(self, sql: str, params: Any = None, *, batch_size: int = 8192) -> Iterator[Any]:
            _ = (sql, params, batch_size)
            yield reordered_batch

    ds_obj = RelationalTableDataset(
        _ReorderedDriver(), table_name="reordered", dialect="postgres", schema=expected_schema
    )
    rows = ds_obj.scanner(columns=["a", "b"]).to_table().to_pylist()
    assert rows == [{"a": 10, "b": 20}, {"a": 100, "b": 200}]
