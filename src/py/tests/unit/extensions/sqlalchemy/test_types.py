"""Unit tests for SQLAlchemy Vector, StructuredJSON, and Oracle JSONB column types."""

import array
import struct
import warnings
from datetime import timedelta
from typing import Any, cast

import pytest
from advanced_alchemy.types import ORA_JSONB, JsonB
from sqlalchemy import JSON as SAJSON
from sqlalchemy import Column, Integer, MetaData, Table, create_engine, insert, select
from sqlalchemy import Uuid as SAUuid
from sqlalchemy.dialects import oracle as sa_oracle
from sqlalchemy.dialects import postgresql as sa_postgresql
from sqlalchemy.dialects import sqlite as sa_sqlite
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import StaticPool
from sqlalchemy.schema import CreateTable
from sqlalchemy.types import UserDefinedType

import vertebra.db.adapters.oracle._native as _oracle_native
from tests._support.sql_adapters.oracle import StubAsyncOracleClient, StubSyncOracleClient
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    OracleConfig,
    SyncOracleDriver,
)
from vertebra.db.dbapi import (
    BFILE,
    BLOB,
    CLOB,
    FIXED_CHAR,
    NCLOB,
    AsyncDBAPIConnection,
    AsyncDBAPIModule,
    SyncDBAPIConnection,
    SyncDBAPIModule,
)
from vertebra.extensions.sqlalchemy import (
    HalfVector,
    OracleVector,
    PgVector,
    SpannerVector,
    SparseVector,
    StructuredJSON,
    SyncMySQLDialect,
    SyncOracleDialect,
    SyncPostgreSQLDialect,
    SyncSQLiteDialect,
    Vector,
)
from vertebra.extensions.sqlalchemy.async_adapter import (
    AsyncSQLAlchemyDBAPI,
)
from vertebra.extensions.sqlalchemy.dialects import (
    AsyncMSSQLDialect,
    AsyncMySQLDialect,
    AsyncOracleDialect,
    AsyncPostgreSQLDialect,
    AsyncSpangresDialect,
    SyncBigQueryDialect,
    SyncDuckDBDialect,
    SyncMSSQLDialect,
    SyncSpangresDialect,
    SyncSpannerDialect,
)
from vertebra.extensions.sqlalchemy.dialects.postgresql import _PGVectorCast
from vertebra.extensions.sqlalchemy.store import SQLAlchemyStore
from vertebra.extensions.sqlalchemy.types import _bind_vector_text


def test_vector_and_msgspec_json_types_across_dialects() -> None:
    """Verify Vector and StructuredJSON DDL compilation, bind processing, and Core distance expressions."""
    vec_type = Vector(768, precision="float32", column_name="embedding")
    assert vec_type.get_col_spec("postgresql+vertebra") == "VECTOR(768)"
    assert vec_type.get_col_spec("oracle+vertebra") == "VECTOR(768, FLOAT32)"
    assert vec_type.get_col_spec("mysql+vertebra") == "VECTOR(768)"
    assert vec_type.get_col_spec("duckdb+vertebra") == "FLOAT[768]"
    assert Vector().get_col_spec("duckdb+vertebra") == "FLOAT[]"
    assert vec_type.get_col_spec("sqlite+vertebra") == "BLOB"

    ora_bind = vec_type.process_bind_param([0.25, 0.5], "oracle+vertebra")
    assert isinstance(ora_bind, array.array)
    pg_bind = vec_type.process_bind_param([0.25, 0.5], "postgresql+vertebra")
    assert pg_bind == "[0.25,0.5]"
    assert vec_type.process_result_value(pg_bind, "postgresql+vertebra") == [0.25, 0.5]
    duck_bind = vec_type.process_bind_param([0.25, 0.5], "duckdb+vertebra")
    assert duck_bind == [0.25, 0.5]
    assert vec_type.process_result_value((0.25, 0.5), "duckdb+vertebra") == [0.25, 0.5]
    assert vec_type.process_result_value([0.25, 0.5], "duckdb+vertebra") == [0.25, 0.5]

    tbl = Table("items", MetaData(), Column("embedding", vec_type))
    ora_sql = str(
        select(tbl).where(tbl.c.embedding.cosine_distance([1.0, 0.0]) < 0.5).compile(dialect=SyncOracleDialect())
    )
    assert "VECTOR_DISTANCE(items.embedding," in ora_sql and "COSINE" in ora_sql
    pg_sql = str(
        select(tbl)
        .where(tbl.c.embedding.cosine_distance([1.0, 0.0]) < 0.5)
        .compile(dialect=cast("Any", SyncPostgreSQLDialect)())
    )
    assert "items.embedding <=>" in pg_sql
    mysql_sql = str(
        select(tbl).where(tbl.c.embedding.cosine_distance([1.0, 0.0]) < 0.5).compile(dialect=SyncMySQLDialect())
    )
    assert "DISTANCE_COSINE(items.embedding," in mysql_sql

    mjson = StructuredJSON()
    assert mjson.get_col_spec("postgresql+vertebra") == "JSONB"
    assert mjson.get_col_spec("sqlite+vertebra") == "JSONB"
    assert mjson.get_col_spec("oracle+vertebra") == "JSON"
    assert mjson.process_result_value(memoryview(b'\x01{"a":1}'), "postgresql+vertebra") == {"a": 1}


@pytest.mark.parametrize(
    ("dialect_cls", "expected_where_token", "expected_order_token"),
    [
        (SyncPostgreSQLDialect, "<=>", "<->"),
        (SyncSpangresDialect, "<=>", "<->"),
        (SyncOracleDialect, "VECTOR_DISTANCE", "VECTOR_DISTANCE"),
        (SyncMySQLDialect, "DISTANCE_COSINE", "DISTANCE_EUCLIDEAN"),
        (SyncSpannerDialect, "COSINE_DISTANCE", "EUCLIDEAN_DISTANCE"),
        (SyncBigQueryDialect, "COSINE_DISTANCE", "EUCLIDEAN_DISTANCE"),
        (SyncDuckDBDialect, "array_cosine_distance", "array_distance"),
    ],
)
def test_vector_comparator_compiles_in_select_where_and_order_by(
    dialect_cls: type[Any],
    expected_where_token: str,
    expected_order_token: str,
) -> None:
    """Verify Vector.Comparator expressions compile in where() and order_by() across all vector dialects."""
    for vector_type in (
        Vector(3),
        PgVector(3),
        HalfVector(3),
        SparseVector(3),
        OracleVector(3),
        SpannerVector(3),
    ):
        tbl = Table("docs", MetaData(), Column("id", Integer, primary_key=True), Column("embedding", vector_type))
        stmt = (
            select(tbl)
            .where(tbl.c.embedding.cosine_distance([0.1, 0.2, 0.3]) < 0.5)
            .order_by(tbl.c.embedding.l2_distance([0.1, 0.2, 0.3]))
        )
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            compiled = stmt.compile(dialect=dialect_cls())
        assert not [w for w in caught if issubclass(w.category, DeprecationWarning)]
        sql_text = str(compiled)
        assert expected_where_token in sql_text
        assert expected_order_token in sql_text
        assert compiled.params

    unsupported_tbl = Table("docs", MetaData(), Column("embedding", Vector(3)))
    unsupported_stmt = select(unsupported_tbl).order_by(unsupported_tbl.c.embedding.cosine_distance([0.1, 0.2, 0.3]))
    unsupported_dialects: tuple[Any, ...] = (SyncSQLiteDialect,)
    for unsupported_cls in unsupported_dialects:
        with pytest.raises(NotImplementedError):
            unsupported_stmt.compile(dialect=unsupported_cls())


@pytest.mark.parametrize(
    ("source_type", "target_cls", "expected_attrs", "expected_col_spec"),
    [
        (
            PgVector(1536, column_name="vec"),
            _PGVectorCast,
            {"dimensions": 1536, "column_name": "vec"},
            "VECTOR(1536)",
        ),
        (
            HalfVector(512, column_name="half_emb"),
            HalfVector,
            {"dimensions": 512, "column_name": "half_emb"},
            "HALFVEC(512)",
        ),
        (
            SparseVector(256, column_name="sparse_emb"),
            SparseVector,
            {"dimensions": 256, "column_name": "sparse_emb"},
            "SPARSEVEC(256)",
        ),
        (
            Vector(384, precision="float64", column_name="dense_emb", binary_format=True),
            Vector,
            {"dimensions": 384, "precision": "float64", "column_name": "dense_emb", "binary_format": True},
            "VECTOR(384)",
        ),
        (
            OracleVector(128, precision="float64", column_name="ora_emb", binary_format=True),
            OracleVector,
            {"dimensions": 128, "precision": "float64", "column_name": "ora_emb", "binary_format": True},
            "VECTOR(128, FLOAT64)",
        ),
        (
            SpannerVector(64, precision="float64", column_name="sp_emb"),
            SpannerVector,
            {"dimensions": 64, "precision": "float64", "column_name": "sp_emb"},
            "ARRAY<FLOAT64>(vector_length=>64)",
        ),
    ],
)
def test_slotted_vector_adapt_preserves_dimensions_and_attributes(
    source_type: Any,
    target_cls: type[Any],
    expected_attrs: dict[str, Any],
    expected_col_spec: str,
) -> None:
    """Verify adapt() on slotted vector types preserves dimensions and slotted metadata."""
    adapted = source_type.adapt(target_cls)
    assert isinstance(adapted, target_cls)
    for attr_name, attr_val in expected_attrs.items():
        assert getattr(adapted, attr_name) == attr_val
    assert adapted.get_col_spec() == expected_col_spec


def test_pgvector_type_descriptor_and_adapt_overrides() -> None:
    """Verify SyncPostgreSQLDialect.type_descriptor(PgVector) and adapt() kw overrides."""
    dialect: Any = cast("Any", SyncPostgreSQLDialect)()
    descriptor = dialect.type_descriptor(PgVector(768))
    assert isinstance(descriptor, _PGVectorCast)
    assert descriptor.dimensions == 768
    assert descriptor.get_col_spec() == "VECTOR(768)"

    overridden = PgVector(1536).adapt(_PGVectorCast, dimensions=768)
    assert overridden.dimensions == 768
    overridden_dim = PgVector(1536).adapt(_PGVectorCast, dim=256)
    assert overridden_dim.dimensions == 256

    cross_adapted = Vector(384, precision="float64", column_name="vec", binary_format=True).adapt(PgVector)
    assert isinstance(cross_adapted, PgVector)
    assert cross_adapted.dimensions == 384
    assert cross_adapted.column_name == "vec"

    generic_adapted = PgVector(1536).adapt(UserDefinedType)
    assert isinstance(generic_adapted, UserDefinedType)


def test_vector_duckdb_ddl_distance_and_live_execution() -> None:
    """Verify DuckDB Vector FLOAT[N]/FLOAT[] DDL, distance SQL compilation, and live in-memory queries."""
    meta = MetaData()
    tbl_dim = Table("docs_dim", meta, Column("embedding", Vector(768)))
    tbl_fixed = Table("docs_fixed", meta, Column("embedding", Vector(3)))
    tbl_unbounded = Table("docs_unbounded", meta, Column("embedding", Vector()))
    duck_dialect = SyncDuckDBDialect()

    assert "FLOAT[768]" in str(CreateTable(tbl_dim).compile(dialect=duck_dialect))
    assert "FLOAT[]" in str(CreateTable(tbl_unbounded).compile(dialect=duck_dialect))

    fixed_cos = str(
        select(tbl_fixed).order_by(tbl_fixed.c.embedding.cosine_distance([1.0, 0.0, 0.0])).compile(dialect=duck_dialect)
    )
    assert "array_cosine_distance(docs_fixed.embedding, CAST(" in fixed_cos
    assert "AS FLOAT[3])" in fixed_cos

    fixed_l2 = str(
        select(tbl_fixed).order_by(tbl_fixed.c.embedding.l2_distance([1.0, 0.0, 0.0])).compile(dialect=duck_dialect)
    )
    assert "array_distance(docs_fixed.embedding, CAST(" in fixed_l2
    assert "AS FLOAT[3])" in fixed_l2

    fixed_ip = str(
        select(tbl_fixed).order_by(tbl_fixed.c.embedding.inner_product([1.0, 0.0, 0.0])).compile(dialect=duck_dialect)
    )
    assert "array_negative_inner_product(docs_fixed.embedding, CAST(" in fixed_ip
    assert "AS FLOAT[3])" in fixed_ip

    unbounded_cos = str(
        select(tbl_unbounded)
        .order_by(tbl_unbounded.c.embedding.cosine_distance([1.0, 0.0, 0.0]))
        .compile(dialect=duck_dialect)
    )
    assert "list_cosine_distance(docs_unbounded.embedding, CAST(" in unbounded_cos
    assert "AS FLOAT[])" in unbounded_cos

    unbounded_l2 = str(
        select(tbl_unbounded)
        .order_by(tbl_unbounded.c.embedding.l2_distance([1.0, 0.0, 0.0]))
        .compile(dialect=duck_dialect)
    )
    assert "list_distance(docs_unbounded.embedding, CAST(" in unbounded_l2
    assert "AS FLOAT[])" in unbounded_l2

    unbounded_ip = str(
        select(tbl_unbounded)
        .order_by(tbl_unbounded.c.embedding.max_inner_product([1.0, 0.0, 0.0]))
        .compile(dialect=duck_dialect)
    )
    assert "list_negative_inner_product(docs_unbounded.embedding, CAST(" in unbounded_ip
    assert "AS FLOAT[])" in unbounded_ip

    with pytest.raises(NotImplementedError):
        select(tbl_fixed).order_by(tbl_fixed.c.embedding.l1_distance([1.0, 0.0, 0.0])).compile(dialect=duck_dialect)
    with pytest.raises(NotImplementedError):
        select(tbl_fixed).order_by(tbl_fixed.c.embedding.approx_cosine_distance([1.0, 0.0, 0.0])).compile(
            dialect=duck_dialect
        )
    with pytest.raises(NotImplementedError):
        select(tbl_unbounded).order_by(tbl_unbounded.c.embedding.l1_distance([1.0, 0.0, 0.0])).compile(
            dialect=duck_dialect
        )
    with pytest.raises(NotImplementedError):
        select(tbl_unbounded).order_by(tbl_unbounded.c.embedding.approx_cosine_distance([1.0, 0.0, 0.0])).compile(
            dialect=duck_dialect
        )

    engine = create_engine("duckdb+vertebra:///:memory:")
    live_meta = MetaData()
    items = Table(
        "duck_vectors",
        live_meta,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("fixed", Vector(3)),
        Column("var", Vector()),
    )
    try:
        with engine.begin() as conn:
            live_meta.create_all(conn)
            conn.execute(
                insert(items),
                [
                    {"id": 1, "fixed": [1.0, 0.0, 0.0], "var": [1.0, 0.0, 0.0]},
                    {"id": 2, "fixed": [0.0, 1.0, 0.0], "var": [0.0, 1.0, 0.0]},
                ],
            )
            fetched = conn.execute(select(items.c.id, items.c.fixed, items.c.var).order_by(items.c.id)).fetchall()
            assert fetched == [
                (1, [1.0, 0.0, 0.0], [1.0, 0.0, 0.0]),
                (2, [0.0, 1.0, 0.0], [0.0, 1.0, 0.0]),
            ]
            assert type(fetched[0][1]) is list
            assert type(fetched[0][2]) is list

            fixed_rows = conn.execute(
                select(
                    items.c.id,
                    items.c.fixed.cosine_distance([1.0, 0.0, 0.0]).label("cos"),
                    items.c.fixed.l2_distance([1.0, 0.0, 0.0]).label("l2"),
                    items.c.fixed.inner_product([1.0, 0.0, 0.0]).label("ip"),
                ).order_by(items.c.fixed.cosine_distance([1.0, 0.0, 0.0]))
            ).fetchall()
            assert fixed_rows[0][0] == 1
            assert fixed_rows[0][1] == pytest.approx(0.0)
            assert fixed_rows[0][2] == pytest.approx(0.0)
            assert fixed_rows[0][3] == pytest.approx(-1.0)
            assert fixed_rows[1][0] == 2
            assert fixed_rows[1][1] == pytest.approx(1.0)

            var_rows = conn.execute(
                select(
                    items.c.id,
                    items.c.var.cosine_distance([1.0, 0.0, 0.0]).label("cos"),
                    items.c.var.l2_distance([1.0, 0.0, 0.0]).label("l2"),
                    items.c.var.inner_product([1.0, 0.0, 0.0]).label("ip"),
                ).order_by(items.c.var.cosine_distance([1.0, 0.0, 0.0]))
            ).fetchall()
            assert var_rows[0][0] == 1
            assert var_rows[0][1] == pytest.approx(0.0)
            assert var_rows[0][2] == pytest.approx(0.0)
            assert var_rows[0][3] == pytest.approx(-1.0)
            assert var_rows[1][0] == 2
            assert var_rows[1][1] == pytest.approx(1.0)

            fixed_vs_var_sql = str(select(items.c.fixed.cosine_distance(items.c.var)).compile(dialect=duck_dialect))
            assert "array_cosine_distance(duck_vectors.fixed, CAST(duck_vectors.var AS FLOAT[3]))" in fixed_vs_var_sql

            var_vs_fixed_sql = str(select(items.c.var.cosine_distance(items.c.fixed)).compile(dialect=duck_dialect))
            assert (
                "array_cosine_distance(CAST(duck_vectors.var AS FLOAT[3]), CAST(duck_vectors.fixed AS FLOAT[3]))"
                in var_vs_fixed_sql
            )

            mixed_rows = conn.execute(
                select(
                    items.c.id,
                    items.c.fixed.cosine_distance(items.c.var).label("fv"),
                    items.c.var.cosine_distance(items.c.fixed).label("vf"),
                ).order_by(items.c.id)
            ).fetchall()
            assert mixed_rows[0][0] == 1
            assert mixed_rows[0][1] == pytest.approx(0.0)
            assert mixed_rows[0][2] == pytest.approx(0.0)
            assert mixed_rows[1][0] == 2
            assert mixed_rows[1][1] == pytest.approx(0.0)
            assert mixed_rows[1][2] == pytest.approx(0.0)
    finally:
        engine.dispose()


@pytest.mark.parametrize("dialect_cls", [SyncSpangresDialect, AsyncSpangresDialect])
def test_vector_spangres_ddl_compilation(dialect_cls: type[Any]) -> None:
    """Verify CreateTable compiles Vector(768) and Vector() cleanly on sync and async Spangres dialects."""
    meta = MetaData()
    tbl_dim = Table("docs_dim", meta, Column("embedding", Vector(768)))
    tbl_unbounded = Table("docs_any", meta, Column("embedding", Vector()))
    sp_dialect = dialect_cls()
    assert "VECTOR(768)" in str(CreateTable(tbl_dim).compile(dialect=sp_dialect))
    assert "VECTOR" in str(CreateTable(tbl_unbounded).compile(dialect=sp_dialect))


def test_msgspec_json_dialect_impls_and_sqlite_jsonb_roundtrip() -> None:
    """Verify StructuredJSON dialect impl mapping, str bind encoding, and live SQLite JSONB round-trips."""
    mjson = StructuredJSON()
    assert isinstance(mjson.load_dialect_impl(cast("Any", SyncPostgreSQLDialect)()), sa_postgresql.JSONB)
    assert isinstance(mjson.load_dialect_impl(SyncSQLiteDialect()), sa_sqlite.JSONB)
    mssql_dialect = cast("Any", SyncMSSQLDialect)()
    mssql_impl = mjson.load_dialect_impl(mssql_dialect)
    assert mssql_impl.compile(dialect=mssql_dialect) == "NVARCHAR(max)"
    assert isinstance(mjson.load_dialect_impl(SyncOracleDialect()), sa_oracle.JSON)
    assert isinstance(mjson.load_dialect_impl(SyncMySQLDialect()), SAJSON)
    assert isinstance(mjson.load_dialect_impl(cast("Any", SyncSpangresDialect)()), sa_postgresql.JSONB)
    assert type(mjson.load_dialect_impl(SyncBigQueryDialect())) is SAJSON
    assert type(mjson.load_dialect_impl(SyncSpannerDialect())) is SAJSON
    assert isinstance(mjson.load_dialect_impl(SyncDuckDBDialect()), SAJSON)

    assert mjson.process_bind_param("hello", SyncSQLiteDialect()) == '"hello"'
    assert mjson.process_result_value(memoryview(b'{"k": 2}'), SyncSQLiteDialect()) == {"k": 2}

    engine = create_engine("sqlite+vertebra:///:memory:")
    meta = MetaData()
    items = Table("json_items", meta, Column("id", Integer, primary_key=True), Column("data", StructuredJSON()))
    ddl_sql = str(CreateTable(items).compile(engine))
    assert "JSONB" in ddl_sql
    with engine.begin() as conn:
        meta.create_all(conn)
        conn.execute(
            insert(items),
            [
                {"id": 1, "data": {"nested": [1, 2]}},
                {"id": 2, "data": ["alpha", "beta"]},
                {"id": 3, "data": "hello"},
                {"id": 4, "data": None},
            ],
        )
        rows = conn.execute(select(items).order_by(items.c.id)).fetchall()
        assert rows == [
            (1, {"nested": [1, 2]}),
            (2, ["alpha", "beta"]),
            (3, "hello"),
            (4, None),
        ]
    engine.dispose()


@pytest.mark.parametrize(
    "dialect_cls",
    [
        SyncPostgreSQLDialect,
        AsyncPostgreSQLDialect,
        SyncOracleDialect,
        AsyncOracleDialect,
        SyncMySQLDialect,
        AsyncMySQLDialect,
        SyncMSSQLDialect,
        AsyncMSSQLDialect,
    ],
)
def test_sqlalchemy_dialects_type_descriptor(dialect_cls: type[Any]) -> None:
    """SQLAlchemy dialects adapt colspecs via instance type_descriptor."""
    vec = Vector(4)
    mjson = StructuredJSON()
    generic_json = SAJSON()
    generic_uuid = SAUuid()
    inst = dialect_cls()
    assert inst.type_descriptor(vec) is vec
    assert inst.type_descriptor(mjson) is mjson
    assert inst.type_descriptor(generic_json) is not None
    assert inst.type_descriptor(generic_uuid) is not None
    if dialect_cls is SyncPostgreSQLDialect:
        assert type(inst.type_descriptor(generic_json)) is not SAJSON


class _OracleJsonBlobClient(StubSyncOracleClient):
    """In-memory Oracle native client double servicing SQLAlchemy init and BLOB JSON round-trips."""

    def __init__(self) -> None:
        super().__init__()
        self.rows_by_id: dict[int, tuple[bytes | None, bytes | None]] = {}

    def query(
        self,
        sql: str,
        params: Any = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
    ) -> _oracle_native.OracleQueryResult:
        super().query(
            sql,
            params,
            out_binds=out_binds,
            fetch_decimals=fetch_decimals,
            enable_lowercase_column_names=enable_lowercase_column_names,
        )
        lower_sql = sql.lower()
        if "product_component_version" in lower_sql:
            col = _oracle_native.OracleColumn("version", "VARCHAR2")
            return _oracle_native.OracleQueryResult([col], [("23.4.0.0.0",)], rowcount=1)
        if "current_schema" in lower_sql:
            col = _oracle_native.OracleColumn("schema", "VARCHAR2")
            return _oracle_native.OracleQueryResult([col], [("APP_OWNER",)], rowcount=1)
        if "v$parameter" in lower_sql:
            col = _oracle_native.OracleColumn("value", "VARCHAR2")
            return _oracle_native.OracleQueryResult([col], [("23.4.0.0.0",)], rowcount=1)
        row_id = int(params["id_1"]) if isinstance(params, dict) and "id_1" in params else 1
        stored = self.rows_by_id.get(row_id)
        cols = [
            _oracle_native.OracleColumn("native_data", "BLOB"),
            _oracle_native.OracleColumn("legacy_data", "BLOB"),
        ]
        rows = [stored] if stored is not None else []
        return _oracle_native.OracleQueryResult(cols, rows, rowcount=len(rows))

    def execute(
        self,
        sql: str,
        params: Any = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
    ) -> _oracle_native.OracleQueryResult:
        super().execute(
            sql,
            params,
            out_binds=out_binds,
            fetch_decimals=fetch_decimals,
            enable_lowercase_column_names=enable_lowercase_column_names,
        )
        assert isinstance(params, dict)
        assert "ret_0" not in params
        assert "ret_1" not in params
        row_id = int(params["id"])
        native_val = params.get("native_data")
        legacy_val = params.get("legacy_data")
        assert native_val is None or isinstance(native_val, bytes)
        assert legacy_val is None or isinstance(legacy_val, bytes)
        self.rows_by_id[row_id] = (native_val, legacy_val)
        return _oracle_native.OracleQueryResult(
            [],
            [],
            rowcount=1,
            out_binds={"ret_0": native_val, "ret_1": legacy_val},
        )


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    ("row_id", "payload"),
    [
        (1, {"key": "value"}),
        (2, {"text": "é" * 33_000, "numbers": [7, 1.25]}),
        (3, '{"already_json": 1}'),
        (4, None),
    ],
)
async def test_advanced_alchemy_1130b2_oracle_jsonb_blob_transport_and_returning(
    asynchronous: bool,
    row_id: int,
    payload: Any,
) -> None:
    """Verify Advanced Alchemy 1.13.0b2 ORA_JSONB/JsonB DDL, DBAPI BLOB types, and RETURNING round-trips."""
    sync_dbapi = SyncDBAPIModule(dialect="oracle")
    async_dbapi = AsyncDBAPIModule(dialect="oracle")
    sa_async_dbapi = AsyncSQLAlchemyDBAPI(dialect="oracle")
    for mod in (sync_dbapi, async_dbapi, sa_async_dbapi):
        assert mod.BLOB is BLOB
        assert mod.BFILE is BFILE
        assert mod.CLOB is CLOB
        assert mod.NCLOB is NCLOB
        assert mod.FIXED_CHAR is FIXED_CHAR
        assert mod.BLOB == "BLOB"

    meta = MetaData()
    docs = Table(
        "aa_ora_json_docs",
        meta,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("native_data", JsonB),
        Column("legacy_data", ORA_JSONB(use_blob=True)),
    )

    dialect_23 = SyncOracleDialect()
    dialect_23.server_version_info = (23, 4)
    ddl_23 = str(CreateTable(docs).compile(dialect=dialect_23)).upper()
    select_23 = str(select(docs.c.native_data, docs.c.legacy_data).compile(dialect=dialect_23)).upper()
    assert "NATIVE_DATA JSON" in ddl_23
    assert "LEGACY_DATA BLOB" in ddl_23
    assert "LEGACY_DATA IS JSON" in ddl_23
    assert "JSON_SERIALIZE(AA_ORA_JSON_DOCS.NATIVE_DATA RETURNING BLOB)" in select_23

    dialect_19 = SyncOracleDialect()
    dialect_19.server_version_info = (19, 0)
    ddl_19 = str(CreateTable(docs).compile(dialect=dialect_19)).upper()
    assert "NATIVE_DATA BLOB" in ddl_19
    assert "NATIVE_DATA IS JSON" in ddl_19

    ins_stmt = (
        docs.insert()
        .values(id=row_id, native_data=payload, legacy_data=payload)
        .returning(docs.c.native_data, docs.c.legacy_data)
    )
    sel_stmt = select(docs.c.native_data, docs.c.legacy_data).where(docs.c.id == row_id)

    if not asynchronous:
        sync_client = _OracleJsonBlobClient()
        sync_driver = SyncOracleDriver(OracleConfig(), client=sync_client)
        sync_engine = create_engine(
            "oracle+vertebra://scott:tiger@localhost:1521/freepdb1",
            creator=lambda: SyncDBAPIConnection("oracle+vertebra://localhost", driver=sync_driver),
        )
        try:
            with sync_engine.begin() as conn:
                ret_row = conn.execute(ins_stmt).one()
                assert ret_row.native_data == payload
                assert ret_row.legacy_data == payload
                fetched_row = conn.execute(sel_stmt).one()
                assert fetched_row.native_data == payload
                assert fetched_row.legacy_data == payload
            exec_calls = [data for kind, data in sync_client.calls if kind == "execute"]
            assert len(exec_calls) == 1
            assert exec_calls[0]["out_binds"] == {"ret_0": "BLOB", "ret_1": "BLOB"}
        finally:
            sync_engine.dispose()
        return

    async_stub = StubAsyncOracleClient()
    async_stub._sync = _OracleJsonBlobClient()
    async_driver = AsyncOracleDriver(OracleConfig(), client=async_stub)
    async_engine = create_async_engine(
        "oracle+vertebra_async://scott:tiger@localhost:1521/freepdb1",
        async_creator=lambda: AsyncDBAPIConnection("oracle+vertebra_async://localhost", driver=async_driver),
    )
    try:
        async with async_engine.begin() as aconn:
            aret_row = (await aconn.execute(ins_stmt)).one()
            assert aret_row.native_data == payload
            assert aret_row.legacy_data == payload
            afetched_row = (await aconn.execute(sel_stmt)).one()
            assert afetched_row.native_data == payload
            assert afetched_row.legacy_data == payload
        aexec_calls = [data for kind, data in async_stub.calls if kind == "execute"]
        assert len(aexec_calls) == 1
        assert aexec_calls[0]["out_binds"] == {"ret_0": "BLOB", "ret_1": "BLOB"}
    finally:
        await async_engine.dispose()


@pytest.mark.parametrize("dialect_name", ["postgresql", "oracle", "sqlite", "duckdb", "bigquery", "spanner"])
def test_vector_hoisted_processors_across_dialects(dialect_name: str) -> None:
    """Verify Vector.bind_processor and result_processor hoist dialect specialization once."""
    vec = Vector(3, precision="float32")
    sample = [0.25, 0.5, 1.0]
    dialect_stub = type("_Dialect", (), {"name": dialect_name})()
    binder = vec.bind_processor(dialect_stub)
    result_proc = vec.result_processor(dialect_stub, None)
    bound = binder(sample)
    assert bound == vec.process_bind_param(sample, dialect_name)
    assert result_proc(bound) == pytest.approx(sample)
    assert binder(None) is None
    assert result_proc(None) is None


def test_vector_hoisted_processors_share_identical_callables() -> None:
    """Verify compatible dialects share the same hoisted Vector processor function."""
    vec = Vector(3, precision="float32")
    assert vec.bind_processor(type("_Pg", (), {"name": "postgresql"})()) is vec.bind_processor(
        type("_My", (), {"name": "mysql"})()
    )
    assert vec.result_processor(type("_Duck", (), {"name": "duckdb"})(), None) is vec.result_processor(
        type("_Bq", (), {"name": "bigquery"})(), None
    )


def test_bind_vector_text_non_finite_and_halfvector_raw_f16_bytes() -> None:
    """_bind_vector_text preserves NaN/Inf/-Inf tokens and HalfVector decodes raw little-endian float16 bytes."""
    assert _bind_vector_text([float("nan"), float("inf"), float("-inf")]) == "[nan,inf,-inf]"
    assert _bind_vector_text(None) is None

    half_proc = HalfVector(3).result_processor(type("_Pg", (), {"name": "postgresql"})(), None)
    raw = struct.pack("<3e", 0.5, -1.5, 2.0)
    assert half_proc(raw) == [0.5, -1.5, 2.0]
    assert half_proc(memoryview(raw)) == [0.5, -1.5, 2.0]


async def test_sqlalchemy_store_reuses_precompiled_asts_and_upsert_cache() -> None:
    """Verify SQLAlchemyStore pre-compiles bindparam ASTs and caches dialect upsert statements."""
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    try:
        store = SQLAlchemyStore(engine, table_name="precompiled_kv")
        await store.create_table()
        stmt_ids = (
            id(store._stmt_get),
            id(store._stmt_renew),
            id(store._stmt_delete),
            id(store._stmt_delete_all),
            id(store._stmt_exists),
            id(store._stmt_delete_expired),
            id(store._stmt_fallback_update),
            id(store._stmt_fallback_insert),
        )
        assert len(set(stmt_ids)) == 8

        await store.set("k1", b"v1", expires_in=60)
        assert "sqlite" in store._upsert_cache
        cached_sqlite_upsert = store._upsert_cache["sqlite"]
        await store.set("k1", b"v2", expires_in=60)
        assert store._upsert_cache["sqlite"] is cached_sqlite_upsert

        assert await store.get("k1", renew_for=timedelta(seconds=90)) == b"v2"
        assert await store.exists("k1") is True
        remaining = await store.expires_in("k1")
        assert remaining is not None and remaining > 0
        assert await store.delete_expired() == 0
        await store.delete("k1")
        assert await store.exists("k1") is False

        assert (
            id(store._stmt_get),
            id(store._stmt_renew),
            id(store._stmt_delete),
            id(store._stmt_delete_all),
            id(store._stmt_exists),
            id(store._stmt_delete_expired),
            id(store._stmt_fallback_update),
            id(store._stmt_fallback_insert),
        ) == stmt_ids
    finally:
        engine.dispose()


def test_halfvec_decodes_pgvector_header_raw_zeros_and_colliding_fixed_dimension() -> None:
    """HalfVector decodes pgvector >HH f16 wire bytes, raw zero bytes, and colliding HalfVector(3) raw bytes."""
    dialect = cast("Any", sa_postgresql.dialect)()
    untyped_proc = HalfVector().result_processor(dialect, None)
    assert untyped_proc is not None

    pg_wire = struct.pack(">HHee", 2, 0, 1.5, -2.0)
    assert untyped_proc(pg_wire) == [1.5, -2.0]
    assert untyped_proc(b"\x00\x00\x00\x00") == [0.0, 0.0]

    colliding = b"\x00\x01\x00\x00" + struct.pack("<e", 1.0)
    fixed_proc = HalfVector(3).result_processor(dialect, None)
    assert fixed_proc is not None
    assert fixed_proc(colliding) == list(struct.unpack("<3e", colliding))
    assert untyped_proc(colliding) == list(struct.unpack(">e", struct.pack("<e", 1.0)))
