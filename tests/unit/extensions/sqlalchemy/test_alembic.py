"""Unit tests for SQLAlchemy Alembic impls, column comparators, and DDL operations."""

import io
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any, cast

import pytest
from alembic.autogenerate import comparators, produce_migrations, render_python_code
from alembic.ddl import impl as alembic_ddl_impl
from alembic.ddl.impl import DefaultImpl
from alembic.operations import Operations
from alembic.operations.ops import AlterColumnOp, ModifyTableOps, UpgradeOps
from alembic.runtime.migration import MigrationContext as AlembicMigrationContext
from alembic.util import DispatchPriority, PriorityDispatchResult
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, insert, text
from sqlalchemy.schema import CreateTable
from sqlalchemy.types import UserDefinedType

from tests._support.sql_adapters.spanner import ClosableFakeSpannerClient
from vertebra.db.adapters.postgres import (
    PostgreSQLConfig,
)
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver
from vertebra.db.dbapi import (
    SyncDBAPIModule,
)
from vertebra.extensions.sqlalchemy import (
    CreateVectorIndexOp,
    CreateViewOp,
    DropVectorIndexOp,
    StructuredJSON,
    SyncMySQLDialect,
    SyncOracleDialect,
    SyncPostgreSQLDialect,
    SyncSQLiteDialect,
    Vector,
)
from vertebra.extensions.sqlalchemy.alembic import (
    BigQueryAlembicImpl,
    DatabricksAlembicImpl,
    DB2AlembicImpl,
    DuckDBAlembicImpl,
    SpangresAlembicImpl,
    SpannerAlembicImpl,
    SybaseAlembicImpl,
    compare_column_types,
    render_item,
)
from vertebra.extensions.sqlalchemy.alembic import hooks as alembic_hooks
from vertebra.extensions.sqlalchemy.dialects import (
    SyncBigQueryDialect,
    SyncDatabricksDialect,
    SyncDB2Dialect,
    SyncDuckDBDialect,
    SyncMSSQLDialect,
    SyncSpangresDialect,
    SyncSpannerDialect,
    SyncSybaseDialect,
)


@pytest.fixture(autouse=True)
def _isolate_third_party_duckdb_alembic_impl(monkeypatch: pytest.MonkeyPatch) -> None:
    """Undo advanced_alchemy.alembic.commands clobbering DuckDBAlembicImpl when imported after vertebra."""
    current = alembic_ddl_impl._impls.get("duckdb")
    if current is not None and current.__module__.startswith("advanced_alchemy."):
        monkeypatch.setitem(alembic_ddl_impl._impls, "duckdb", DuckDBAlembicImpl)


def test_sqlalchemy_dialects_dbapi_and_alembic_integration() -> None:
    """Verify +vertebra dialect registration, DBAPI cursor, and Alembic 1.18+ DefaultImpl integrations."""
    assert DefaultImpl.get_by_dialect(cast("Any", SyncPostgreSQLDialect)()).__name__ == "PostgresqlImpl"
    assert DefaultImpl.get_by_dialect(SyncSQLiteDialect()).__name__ == "SQLiteImpl"
    assert DefaultImpl.get_by_dialect(SyncOracleDialect()).__name__ == "OracleImpl"
    assert DefaultImpl.get_by_dialect(SyncMySQLDialect()).__name__ == "MySQLImpl"
    assert DefaultImpl.get_by_dialect(cast("Any", SyncMSSQLDialect)()).__name__ == "MSSQLImpl"

    dbapi = SyncDBAPIModule()
    conn = dbapi.connect("sqlite+vertebra:///:memory:")
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
    cur.execute("INSERT INTO t (id, val) VALUES (?, ?)", (10, "ten"))
    cur.execute("SELECT id, val FROM t")
    row = cur.fetchone()
    assert row == (10, "ten")
    assert type(row) is tuple
    conn.close()

    class DummyAutogenContext:
        __slots__ = ("imports",)

        def __init__(self) -> None:
            self.imports: set[str] = set()

    ctx = DummyAutogenContext()
    rendered_vec = render_item("type", Vector(1536), ctx)
    assert rendered_vec == "Vector(1536, storage_format='float32')"
    assert "from vertebra.extensions.sqlalchemy import Vector" in ctx.imports
    rendered_json = render_item("type", StructuredJSON(), ctx)
    assert rendered_json == "StructuredJSON()"
    assert "from vertebra.extensions.sqlalchemy import StructuredJSON" in ctx.imports

    view_op = CreateViewOp("active_users_v", "SELECT id FROM users WHERE active = 1", or_replace=True)
    assert (
        view_op.to_sql("postgresql+vertebra")
        == "CREATE OR REPLACE VIEW active_users_v AS SELECT id FROM users WHERE active = 1"
    )
    assert view_op.reverse().to_sql("postgresql+vertebra") == "DROP VIEW IF EXISTS active_users_v"

    pg_cfg = PostgreSQLConfig(
        dsn="postgresql://u:p@pgbouncer:6432/app",
        direct_dsn="postgresql://u:p@pg-primary:5432/app",
        pooler_mode="transaction",
    )
    assert pg_cfg.effective_direct_dsn == "postgresql://u:p@pg-primary:5432/app"

    vec_op = CreateVectorIndexOp(
        index_name="idx_items_vec",
        table_name="items",
        column_name="embedding",
        metric="cosine",
    )
    assert vec_op.to_sql("oracle+vertebra") == (
        "CREATE VECTOR INDEX idx_items_vec ON items (embedding) ORGANIZATION INMEMORY NEIGHBOR GRAPH DISTANCE COSINE"
    )
    assert vec_op.to_sql("postgresql+vertebra") == (
        "CREATE INDEX idx_items_vec ON items USING hnsw (embedding vector_cosine_ops)"
    )

    drop_op = vec_op.reverse()
    assert isinstance(drop_op, DropVectorIndexOp)
    assert drop_op.to_sql("oracle+vertebra") == "DROP INDEX idx_items_vec"
    assert drop_op.to_sql("postgresql+vertebra") == "DROP INDEX IF EXISTS idx_items_vec"

    engine = create_engine("sqlite+vertebra:///:memory:")
    with engine.begin() as sa_conn:
        sa_conn.execute(text("CREATE TABLE users (id INTEGER PRIMARY KEY, active INTEGER)"))
        mc = AlembicMigrationContext.configure(sa_conn)
        ops: Any = Operations(mc)
        ops.create_view("active_users_v", "SELECT id FROM users WHERE active = 1", or_replace=True)
        ops.drop_view("active_users_v")
    engine.dispose()


def test_alembic_column_comparator_real_produce_migrations() -> None:
    """Verify Alembic produce_migrations invokes 7-arg column comparator for matching and mismatched schemas."""
    engine = create_engine("sqlite+vertebra:///:memory:")
    base_meta = MetaData()
    Table(
        "docs",
        base_meta,
        Column("id", Integer, primary_key=True),
        Column("embedding", Vector(3)),
        Column("payload", StructuredJSON()),
    )
    with engine.begin() as conn:
        base_meta.create_all(conn)
        mc = AlembicMigrationContext.configure(conn)
        matching_diff = produce_migrations(mc, base_meta)
        assert matching_diff.upgrade_ops is not None
        assert matching_diff.upgrade_ops.is_empty()

        mismatched_meta = MetaData()
        Table(
            "docs",
            mismatched_meta,
            Column("id", Integer, primary_key=True),
            Column("embedding", Integer),
            Column("payload", Integer),
        )
        mismatch_diff = produce_migrations(mc, mismatched_meta)
        assert mismatch_diff.upgrade_ops is not None
        assert not mismatch_diff.upgrade_ops.is_empty()
        modify_ops = [op for op in mismatch_diff.upgrade_ops.ops if isinstance(op, ModifyTableOps)]
        assert modify_ops
    engine.dispose()


def test_alembic_operations_and_render_python_code() -> None:
    """Verify MigrateOperation subclasses execute via Operations and render op.* Python code."""
    engine = create_engine("sqlite+vertebra:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"))
        mc = AlembicMigrationContext.configure(conn)
        ops: Any = Operations(mc)
        ops.create_view("items_v", "SELECT id, name FROM items")
        rows = conn.execute(text("SELECT id, name FROM items_v")).fetchall()
        assert rows == []
        ops.drop_view("items_v")
    engine.dispose()

    upgrade_ops = UpgradeOps(
        [
            CreateViewOp("items_v", "SELECT id FROM items"),
            CreateVectorIndexOp("idx_items_vec", "items", "embedding", metric="cosine"),
            DropVectorIndexOp("idx_items_vec", "items"),
            CreateViewOp("items_v", "SELECT id FROM items").reverse(),
        ]
    )
    rendered = render_python_code(upgrade_ops)
    assert "op.create_view('items_v', 'SELECT id FROM items')" in rendered
    assert "op.create_vector_index('idx_items_vec', 'items', 'embedding', metric='cosine')" in rendered
    assert "op.drop_vector_index('idx_items_vec', 'items')" in rendered
    assert "op.drop_view('items_v')" in rendered


@pytest.mark.parametrize(
    ("dialect_cls", "expected_impl", "expected_transactional_ddl"),
    [
        (SyncDuckDBDialect, DuckDBAlembicImpl, True),
        (SyncBigQueryDialect, BigQueryAlembicImpl, False),
        (SyncSpannerDialect, SpannerAlembicImpl, False),
        (SyncSpangresDialect, SpangresAlembicImpl, False),
        (SyncDB2Dialect, DB2AlembicImpl, True),
        (SyncSybaseDialect, SybaseAlembicImpl, False),
        (SyncDatabricksDialect, DatabricksAlembicImpl, False),
    ],
)
def test_alembic_impl_dialect_resolution(
    dialect_cls: type[Any],
    expected_impl: type[DefaultImpl],
    expected_transactional_ddl: bool,
) -> None:
    """Verify DefaultImpl.get_by_dialect resolves custom Vertebra Alembic impls."""
    resolved = DefaultImpl.get_by_dialect(cast("Any", dialect_cls)())
    assert resolved is expected_impl
    assert resolved.transactional_ddl is expected_transactional_ddl


def test_alembic_duckdb_vector_reflection_comparison() -> None:
    """Verify Alembic column comparison handles reflected DuckDB FLOAT[N] and FLOAT[] vectors."""

    class _ReflectedDuckDBType(UserDefinedType[Any]):
        cache_ok = True

        def __init__(self, spec: str) -> None:
            self._spec = spec

        def get_col_spec(self, **kw: Any) -> str:
            _ = kw
            return self._spec

    class _AutogenContextStub:
        dialect = SyncDuckDBDialect()

    autogen_ctx = cast("Any", _AutogenContextStub())

    fixed_match_op = AlterColumnOp("docs", "embedding")
    fixed_match_res = compare_column_types(
        autogen_ctx,
        fixed_match_op,
        None,
        "docs",
        "embedding",
        Column("embedding", _ReflectedDuckDBType("FLOAT[3]")),
        Column("embedding", Vector(3)),
    )
    assert fixed_match_res is PriorityDispatchResult.STOP
    assert fixed_match_op.modify_type is None

    unbounded_match_op = AlterColumnOp("docs", "embedding")
    unbounded_match_res = compare_column_types(
        autogen_ctx,
        unbounded_match_op,
        None,
        "docs",
        "embedding",
        Column("embedding", _ReflectedDuckDBType("FLOAT[]")),
        Column("embedding", Vector()),
    )
    assert unbounded_match_res is PriorityDispatchResult.STOP
    assert unbounded_match_op.modify_type is None

    dim_mismatch_meta = Vector(4)
    dim_mismatch_op = AlterColumnOp("docs", "embedding")
    dim_mismatch_res = compare_column_types(
        autogen_ctx,
        dim_mismatch_op,
        None,
        "docs",
        "embedding",
        Column("embedding", _ReflectedDuckDBType("FLOAT[3]")),
        Column("embedding", dim_mismatch_meta),
    )
    assert dim_mismatch_res is PriorityDispatchResult.STOP
    assert dim_mismatch_op.modify_type is dim_mismatch_meta

    fixed_to_unbounded_meta = Vector()
    fixed_to_unbounded_op = AlterColumnOp("docs", "embedding")
    compare_column_types(
        autogen_ctx,
        fixed_to_unbounded_op,
        None,
        "docs",
        "embedding",
        Column("embedding", _ReflectedDuckDBType("FLOAT[3]")),
        Column("embedding", fixed_to_unbounded_meta),
    )
    assert fixed_to_unbounded_op.modify_type is fixed_to_unbounded_meta

    unbounded_to_fixed_meta = Vector(3)
    unbounded_to_fixed_op = AlterColumnOp("docs", "embedding")
    compare_column_types(
        autogen_ctx,
        unbounded_to_fixed_op,
        None,
        "docs",
        "embedding",
        Column("embedding", _ReflectedDuckDBType("FLOAT[]")),
        Column("embedding", unbounded_to_fixed_meta),
    )
    assert unbounded_to_fixed_op.modify_type is unbounded_to_fixed_meta

    non_vector_meta = Vector(3)
    non_vector_op = AlterColumnOp("docs", "embedding")
    compare_column_types(
        autogen_ctx,
        non_vector_op,
        None,
        "docs",
        "embedding",
        Column("embedding", Integer()),
        Column("embedding", non_vector_meta),
    )
    assert non_vector_op.modify_type is non_vector_meta
    assert SybaseAlembicImpl.transactional_ddl is False


def test_spanner_alembic_impl_batches_ddl_in_exec_and_offline_sql() -> None:
    """Verify SpannerAlembicImpl._exec batches online DDL until emit_commit/DML and emits offline SQL."""
    batched_calls: list[list[str]] = []
    executed_dml: list[Any] = []

    class _RecordingSpannerClient(ClosableFakeSpannerClient):
        def update_ddl(self, statements: Sequence[str] | str) -> str:
            stmt_list = [statements] if isinstance(statements, str) else list(statements)
            batched_calls.append(stmt_list)
            return super().update_ddl(stmt_list)

    sp_driver = SyncSpannerDriver(
        SpannerConfig(
            project_id="core-proj",
            instance_id="prod-inst",
            database_id="music-db",
            endpoint="http://localhost:9010",
        ),
        client=_RecordingSpannerClient(),
    )

    class _FakeSAConnection:
        def __init__(self, driver_obj: Any) -> None:
            self.connection = SimpleNamespace(dbapi_connection=SimpleNamespace(driver=driver_obj))

        def execution_options(self, **_kw: Any) -> "_FakeSAConnection":
            return self

        def execute(self, construct: Any, params: Any = None) -> None:
            executed_dml.append((str(construct), params))

    sp_dialect: Any = SyncSpannerDialect()
    fake_conn: Any = _FakeSAConnection(sp_driver)
    online_impl = SpannerAlembicImpl(sp_dialect, fake_conn, False, False, None, {})

    meta = MetaData()
    singers = Table("Singers", meta, Column("SingerId", Integer, primary_key=True))
    albums = Table("Albums", meta, Column("AlbumId", Integer, primary_key=True), Column("Title", String(64)))
    version_tbl = online_impl.version_table_impl(
        version_table="alembic_version",
        version_table_schema=None,
        version_table_pk=True,
    )

    online_impl._exec(CreateTable(singers))
    online_impl._exec(CreateTable(albums))
    assert len(online_impl._ddl_buffer) == 2
    assert batched_calls == []

    online_impl.emit_commit()
    assert not online_impl._ddl_buffer
    assert len(batched_calls) == 1
    assert len(batched_calls[0]) == 2
    assert "CREATE TABLE" in batched_calls[0][0]
    assert "Singers" in batched_calls[0][0]
    assert "Albums" in batched_calls[0][1]

    online_impl._exec(CreateTable(singers))
    assert len(online_impl._ddl_buffer) == 1
    online_impl._exec(insert(version_tbl).values(version_num="rev001"))
    assert not online_impl._ddl_buffer
    assert len(batched_calls) == 2
    assert len(executed_dml) == 1
    assert "alembic_version" in executed_dml[0][0]

    sql_buf = io.StringIO()
    offline_impl = SpannerAlembicImpl(sp_dialect, None, True, False, sql_buf, {})
    offline_impl._exec(CreateTable(singers))
    offline_impl.emit_commit()
    offline_sql = sql_buf.getvalue()
    assert not offline_impl._ddl_buffer
    assert "CREATE TABLE" in offline_sql
    assert "Singers" in offline_sql
    assert ";" in offline_sql
    assert "COMMIT;" in offline_sql


@pytest.mark.parametrize(
    ("inspected_spec", "expected_modified"),
    [
        ("VECTOR(3)", False),
        ("VECTOR(3, FLOAT32)", False),
        ("VECTOR(32)", True),
        ("VECTOR(13, FLOAT32)", True),
        ("VECTOR(*, FLOAT32)", True),
    ],
)
def test_alembic_vector_dim_boundary_and_hook_idempotency(
    inspected_spec: str,
    expected_modified: bool,
) -> None:
    """VECTOR dimension matching checks boundaries and register_alembic_hooks is idempotent."""

    class _ReflectedVectorType(UserDefinedType[Any]):
        cache_ok = True

        def __init__(self, spec: str) -> None:
            self._spec = spec

        def get_col_spec(self, **kw: Any) -> str:
            _ = kw
            return self._spec

    meta_type = Vector(3)
    op = AlterColumnOp("docs", "embedding")
    res = compare_column_types(
        cast("Any", SimpleNamespace(dialect=cast("Any", SyncPostgreSQLDialect)())),
        op,
        None,
        "docs",
        "embedding",
        Column("embedding", _ReflectedVectorType(inspected_spec)),
        Column("embedding", meta_type),
    )
    assert res is PriorityDispatchResult.STOP
    assert (op.modify_type is meta_type) is expected_modified

    col_key = ("column", "default", DispatchPriority.FIRST)
    tbl_key = ("table", "default", DispatchPriority.MEDIUM)
    alembic_hooks.register_alembic_hooks()
    alembic_hooks.register_alembic_hooks()
    col_matches = [entry for entry in comparators._registry[col_key] if entry == (compare_column_types, "types")]
    tbl_matches = [
        entry for entry in comparators._registry[tbl_key] if entry == (alembic_hooks.compare_table_options, None)
    ]
    assert len(col_matches) == 1
    assert len(tbl_matches) == 1
