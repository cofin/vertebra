"""Unit tests for SQLAlchemy Alembic impls, column comparators, and DDL operations."""

from __future__ import annotations

import importlib.util
from typing import Any, cast

import pytest
from alembic.autogenerate import produce_migrations, render_python_code
from alembic.ddl import impl as alembic_ddl_impl
from alembic.ddl.impl import DefaultImpl
from alembic.operations import Operations
from alembic.operations.ops import ModifyTableOps, UpgradeOps
from alembic.runtime.migration import MigrationContext as AlembicMigrationContext
from sqlalchemy import Column, Integer, MetaData, Table, create_engine, text

from vertebra.db.adapters.postgres import (
    PostgreSQLConfig,
)
from vertebra.db.dbapi import (
    SyncDBAPIModule,
)
from vertebra.extensions.sqlalchemy import (
    CreateVectorIndexOp,
    CreateViewOp,
    DropVectorIndexOp,
    MsgspecJSON,
    SyncMySQLDialect,
    SyncOracleDialect,
    SyncPostgreSQLDialect,
    SyncSQLiteDialect,
    Vector,
)
from vertebra.extensions.sqlalchemy.alembic import (
    BigQueryAlembicImpl,
    DuckDBAlembicImpl,
    SpangresAlembicImpl,
    SpannerAlembicImpl,
    render_item,
)
from vertebra.extensions.sqlalchemy.dialects import (
    SyncMSSQLDialect,
)

_HAS_DUCKDB_ENGINE = importlib.util.find_spec("duckdb_engine") is not None
_HAS_SQLALCHEMY_GCP = (
    importlib.util.find_spec("sqlalchemy_bigquery") is not None
    and importlib.util.find_spec("google.cloud.sqlalchemy_spanner") is not None
)
SyncDuckDBDialect: Any = None
if _HAS_DUCKDB_ENGINE:
    from vertebra.extensions.sqlalchemy.dialects import (
        SyncDuckDBDialect as _SyncDuckDBDialect,
    )

    SyncDuckDBDialect = _SyncDuckDBDialect

SyncBigQueryDialect: Any = None
SyncSpangresDialect: Any = None
SyncSpannerDialect: Any = None
if _HAS_SQLALCHEMY_GCP:
    from vertebra.extensions.sqlalchemy.dialects import (
        SyncBigQueryDialect as _SyncBigQueryDialect,
    )
    from vertebra.extensions.sqlalchemy.dialects import (
        SyncSpangresDialect as _SyncSpangresDialect,
    )
    from vertebra.extensions.sqlalchemy.dialects import (
        SyncSpannerDialect as _SyncSpannerDialect,
    )

    SyncBigQueryDialect = _SyncBigQueryDialect
    SyncSpangresDialect = _SyncSpangresDialect
    SyncSpannerDialect = _SyncSpannerDialect


@pytest.fixture(autouse=True)
def _isolate_third_party_duckdb_alembic_impl(monkeypatch: pytest.MonkeyPatch) -> None:
    """Undo advanced_alchemy.alembic.commands clobbering DuckDBAlembicImpl when imported after vertebra."""
    current = alembic_ddl_impl._impls.get("duckdb")
    if current is not None and current.__module__.startswith("advanced_alchemy."):
        monkeypatch.setitem(alembic_ddl_impl._impls, "duckdb", DuckDBAlembicImpl)


def test_sqlalchemy_dialects_dbapi_and_alembic_integration() -> None:
    """Verify +vtb dialect registration, DBAPI cursor, and Alembic 1.18+ DefaultImpl integrations."""
    assert DefaultImpl.get_by_dialect(cast(Any, SyncPostgreSQLDialect)()).__name__ == "PostgresqlImpl"
    assert DefaultImpl.get_by_dialect(SyncSQLiteDialect()).__name__ == "SQLiteImpl"
    assert DefaultImpl.get_by_dialect(SyncOracleDialect()).__name__ == "OracleImpl"
    assert DefaultImpl.get_by_dialect(SyncMySQLDialect()).__name__ == "MySQLImpl"
    assert DefaultImpl.get_by_dialect(cast(Any, SyncMSSQLDialect)()).__name__ == "MSSQLImpl"

    dbapi = SyncDBAPIModule()
    conn = dbapi.connect("sqlite+vtb:///:memory:")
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
    rendered_json = render_item("type", MsgspecJSON(), ctx)
    assert rendered_json == "MsgspecJSON()"
    assert "from vertebra.extensions.sqlalchemy import MsgspecJSON" in ctx.imports

    view_op = CreateViewOp("active_users_v", "SELECT id FROM users WHERE active = 1", or_replace=True)
    assert (
        view_op.to_sql("postgresql+vtb")
        == "CREATE OR REPLACE VIEW active_users_v AS SELECT id FROM users WHERE active = 1"
    )
    assert view_op.reverse().to_sql("postgresql+vtb") == "DROP VIEW IF EXISTS active_users_v"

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
    assert vec_op.to_sql("oracle+vtb") == (
        "CREATE VECTOR INDEX idx_items_vec ON items (embedding) ORGANIZATION INMEMORY NEIGHBOR GRAPH DISTANCE COSINE"
    )
    assert vec_op.to_sql("postgresql+vtb") == (
        "CREATE INDEX idx_items_vec ON items USING hnsw (embedding vector_cosine_ops)"
    )

    drop_op = vec_op.reverse()
    assert isinstance(drop_op, DropVectorIndexOp)
    assert drop_op.to_sql("oracle+vtb") == "DROP INDEX idx_items_vec"
    assert drop_op.to_sql("postgresql+vtb") == "DROP INDEX IF EXISTS idx_items_vec"

    engine = create_engine("sqlite+vtb:///:memory:")
    with engine.begin() as sa_conn:
        sa_conn.execute(text("CREATE TABLE users (id INTEGER PRIMARY KEY, active INTEGER)"))
        mc = AlembicMigrationContext.configure(sa_conn)
        ops: Any = Operations(mc)
        ops.create_view("active_users_v", "SELECT id FROM users WHERE active = 1", or_replace=True)
        ops.drop_view("active_users_v")
    engine.dispose()


def test_alembic_column_comparator_real_produce_migrations() -> None:
    """Verify Alembic produce_migrations invokes 7-arg column comparator for matching and mismatched schemas."""
    engine = create_engine("sqlite+vtb:///:memory:")
    base_meta = MetaData()
    Table(
        "docs",
        base_meta,
        Column("id", Integer, primary_key=True),
        Column("embedding", Vector(3)),
        Column("payload", MsgspecJSON()),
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
    engine = create_engine("sqlite+vtb:///:memory:")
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


def test_alembic_impl_dialect_resolution_by_name() -> None:
    """Verify DefaultImpl.get_by_dialect resolves custom __dialect__ impls."""
    if _HAS_DUCKDB_ENGINE:
        assert DefaultImpl.get_by_dialect(SyncDuckDBDialect()) is DuckDBAlembicImpl
    if _HAS_SQLALCHEMY_GCP:
        assert DefaultImpl.get_by_dialect(SyncBigQueryDialect()) is BigQueryAlembicImpl
        assert DefaultImpl.get_by_dialect(SyncSpannerDialect()) is SpannerAlembicImpl
        assert DefaultImpl.get_by_dialect(cast(Any, SyncSpangresDialect)()) is SpangresAlembicImpl


@pytest.mark.skipif(
    not (_HAS_DUCKDB_ENGINE and _HAS_SQLALCHEMY_GCP),
    reason="optional DuckDB/GCP SQLAlchemy dialects require Python < 3.14",
)
def test_sqlalchemy_dialects_alembic_bare_names() -> None:
    """Alembic DefaultImpl resolves custom DuckDB, BigQuery, Spanner, and Spangres dialects."""
    assert DefaultImpl.get_by_dialect(SyncDuckDBDialect()) is DuckDBAlembicImpl
    assert DefaultImpl.get_by_dialect(SyncBigQueryDialect()) is BigQueryAlembicImpl
    assert DefaultImpl.get_by_dialect(SyncSpannerDialect()) is SpannerAlembicImpl
    assert DefaultImpl.get_by_dialect(cast(Any, SyncSpangresDialect)()) is SpangresAlembicImpl
