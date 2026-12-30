"""Parameterized SQL, DDL, type, and identifier compilation matrix tests for SQLAlchemy +vtb dialects."""

import json
import subprocess
import sys
import textwrap
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any, cast

import pytest
from alembic.ddl import impl as alembic_ddl_impl
from alembic.ddl.impl import DefaultImpl
from sqlalchemy import (
    ARRAY,
    BINARY,
    BLOB,
    CHAR,
    CLOB,
    DECIMAL,
    DOUBLE_PRECISION,
    JSON,
    NCHAR,
    NUMERIC,
    NVARCHAR,
    REAL,
    TIMESTAMP,
    VARBINARY,
    VARCHAR,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Double,
    Enum,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    Table,
    Text,
    Time,
    Unicode,
    UnicodeText,
    UniqueConstraint,
    Uuid,
    bindparam,
    create_engine,
    delete,
    func,
    insert,
    literal,
    select,
    text,
    try_cast,
    update,
)
from sqlalchemy import Sequence as SASequence
from sqlalchemy import cast as sa_cast
from sqlalchemy import exc as sa_exc
from sqlalchemy.dialects.mssql.base import MSExecutionContext as _BaseMSExecutionContext
from sqlalchemy.dialects.oracle.base import OracleExecutionContext as _BaseOracleExecutionContext
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.pool import StaticPool
from sqlalchemy.schema import (
    CreateIndex,
    CreateSequence,
    CreateTable,
    DropIndex,
    DropSequence,
    DropTable,
    DropTableComment,
    SetTableComment,
)
from sqlalchemy.sql.elements import quoted_name
from sqlalchemy.types import UserDefinedType

from tests._support.sql import StubConnection, StubCursor, StubDBAPI, StubQmarkDBAPI
from tests.unit.db.adapters.postgres._doubles.ports import (
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.adapters.postgres import (
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.extensions.alchemy import (
    create_async_alchemy_config,
    create_sync_alchemy_config,
    normalize_alchemy_url,
)
from vertebra.extensions.sqlalchemy import (
    ALL_DIALECT_SCHEMES,
    DIALECT_DESCRIPTORS,
    AsyncBigQueryDialect,
    AsyncSpangresDialect,
    AsyncSpannerDialect,
    BigQueryAlembicImpl,
    BigQueryGeography,
    CreateVectorIndexOp,
    SpangresAlembicImpl,
    SpannerAlembicImpl,
    StructuredJSON,
    SyncBigQueryDialect,
    SyncMySQLDialect,
    SyncOracleDialect,
    SyncPostgreSQLDialect,
    SyncSpangresDialect,
    SyncSpannerDialect,
    SyncSQLiteDialect,
    Vector,
)
from vertebra.extensions.sqlalchemy.dialects import (
    AsyncDuckDBDialect,
    AsyncMSSQLDialect,
    AsyncOracleDialect,
    SyncDuckDBDialect,
    SyncMSSQLDialect,
)
from vertebra.extensions.sqlalchemy.dialects.bigquery import (
    BigQueryCompiler,
    BigQueryDDLCompiler,
    BigQueryExecutionContext,
    BigQueryIdentifierPreparer,
    BigQueryTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.bigquery.reflection import clean_bq_scope_part
from vertebra.extensions.sqlalchemy.dialects.databricks import (
    MAP,
    STRUCT,
    TIMESTAMP_NTZ,
    VARIANT,
    AsyncDatabricksDialect,
    DatabricksCompiler,
    DatabricksDDLCompiler,
    DatabricksExecutionContext,
    DatabricksIdentifierPreparer,
    DatabricksTypeCompiler,
    SyncDatabricksDialect,
)
from vertebra.extensions.sqlalchemy.dialects.databricks import (
    TINYINT as DATABRICKS_TINYINT,
)
from vertebra.extensions.sqlalchemy.dialects.databricks.types import (
    resolve_databricks_type,
    split_struct_field,
    split_top_level_databricks,
)
from vertebra.extensions.sqlalchemy.dialects.db2 import (
    DECFLOAT,
    XML,
    DB2DDLCompiler,
    DB2IdentifierPreparer,
    SyncDB2Dialect,
)
from vertebra.extensions.sqlalchemy.dialects.db2 import (
    TIMESTAMP as DB2_TIMESTAMP,
)
from vertebra.extensions.sqlalchemy.dialects.duckdb import (
    DuckDBDDLCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.mssql import MSSQLExecutionContext
from vertebra.extensions.sqlalchemy.dialects.oracle import OracleExecutionContext
from vertebra.extensions.sqlalchemy.dialects.spanner import (
    SpannerDDLCompiler,
    SpannerExecutionContext,
    SpannerIdentifierPreparer,
    SpannerSQLCompiler,
    SpannerTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.sybase import (
    BIGDATETIME,
    BIT,
    IMAGE,
    MONEY,
    SMALLDATETIME,
    SMALLMONEY,
    UNICHAR,
    UNITEXT,
    UNIVARCHAR,
    SybaseDDLCompiler,
    SybaseIdentifierPreparer,
    SyncSybaseDialect,
)
from vertebra.extensions.sqlalchemy.dialects.sybase import (
    TINYINT as SYBASE_TINYINT,
)

_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


@pytest.mark.parametrize(
    "scheme",
    [
        "bigquery+vtb",
        "bigquery+vertebra",
        "bigquery+vtb_async",
        "bigquery+vertebra_async",
        "spanner+vtb",
        "spanner+vertebra",
        "spanner+vtb_async",
        "spanner+vertebra_async",
        "spangres+vtb",
        "spangres+vertebra",
        "spangres+vtb_async",
        "spangres+vertebra_async",
    ],
)
def test_gcp_sqlalchemy_dialect_schemes_registered(scheme: str) -> None:
    """All sync and async BigQuery, Spanner, and Spangres SQLAlchemy schemes are registered."""
    assert scheme in ALL_DIALECT_SCHEMES
    assert scheme in DIALECT_DESCRIPTORS


def test_sqlalchemy_vtb_dialects_types_and_alembic_batching() -> None:
    """Verify SQLAlchemy 2.1 +vtb dialects, Vector/StructuredJSON types, CreateVectorIndexOp, and SpannerAlembicImpl."""
    assert SyncBigQueryDialect.paramstyle == "named"
    assert AsyncBigQueryDialect.is_async is True

    assert SyncSpannerDialect.paramstyle == "named"
    assert AsyncSpannerDialect.is_async is True

    assert SyncSpangresDialect.paramstyle == "numeric_dollar"
    assert AsyncSpangresDialect.is_async is True

    vec32 = Vector(dimensions=768, precision="float32", column_name="embedding")
    vec64 = Vector(dimensions=768, precision="float64", column_name="embedding")
    assert vec32.get_col_spec(dialect_name="bigquery") == "ARRAY<FLOAT64>"
    assert vec32.get_col_spec(dialect_name="spanner") == "ARRAY<FLOAT32>(vector_length=>768)"
    assert vec64.get_col_spec(dialect_name="spanner") == "ARRAY<FLOAT64>(vector_length=>768)"
    assert vec32.get_col_spec(dialect_name="spangres") == "VECTOR(768)"

    tbl = Table("Documents", MetaData(), Column("embedding", vec32))
    bq_sql = str(
        select(tbl).where(tbl.c.embedding.cosine_distance([0.1, 0.2]) < 0.5).compile(dialect=SyncBigQueryDialect())
    )
    assert "COSINE_DISTANCE(`Documents`.`embedding`," in bq_sql

    sp_dialect: Any = SyncSpannerDialect()
    sp_sql = str(select(tbl).where(tbl.c.embedding.cosine_distance([0.1, 0.2]) < 0.5).compile(dialect=sp_dialect))
    assert "COSINE_DISTANCE(`Documents`.embedding," in sp_sql

    approx_sql = str(
        select(tbl)
        .order_by(tbl.c.embedding.approx_cosine_distance([0.1, 0.2], num_leaves_to_search=10))
        .compile(dialect=sp_dialect)
    )
    assert "APPROX_COSINE_DISTANCE(`Documents`.embedding," in approx_sql
    assert "options => JSON '{\"num_leaves_to_search\":10}'" in approx_sql

    mjson = StructuredJSON()
    assert mjson.get_col_spec(dialect_name="bigquery") == "JSON"
    assert mjson.get_col_spec(dialect_name="spanner") == "JSON"
    assert mjson.get_col_spec(dialect_name="spangres") == "JSONB"

    spanner_idx = CreateVectorIndexOp(
        index_name="idx_docs_embedding",
        table_name="Documents",
        column_name="embedding",
        metric="cosine",
        storing=("title", "tenant_id"),
    )
    spanner_idx_sql = spanner_idx.to_sql(dialect_name="spanner")
    assert (
        spanner_idx_sql
        == "CREATE VECTOR INDEX idx_docs_embedding ON Documents (embedding) STORING (title, tenant_id) WHERE embedding IS NOT NULL OPTIONS (tree_type = 'SCANN', distance_type = 'COSINE')"
    )

    bq_idx = CreateVectorIndexOp(
        index_name="idx_events_embedding",
        table_name="analytics.events",
        column_name="embedding",
        metric="cosine",
    )
    bq_idx_sql = bq_idx.to_sql(dialect_name="bigquery")
    assert (
        bq_idx_sql
        == "CREATE VECTOR INDEX idx_events_embedding ON analytics.events(embedding) OPTIONS(index_type = 'IVF', distance_type = 'COSINE')"
    )

    assert DefaultImpl.get_by_dialect(SyncBigQueryDialect()) is BigQueryAlembicImpl
    assert BigQueryAlembicImpl.transactional_ddl is False
    assert DefaultImpl.get_by_dialect(sp_dialect) is SpannerAlembicImpl
    spangres_dialect: Any = cast("Any", SyncSpangresDialect)()
    assert DefaultImpl.get_by_dialect(spangres_dialect) is SpangresAlembicImpl

    assert normalize_alchemy_url("bigquery://proj/dataset", is_async=True) == "bigquery+vtb_async://proj/dataset"
    assert normalize_alchemy_url("bigquery://proj/dataset", is_async=False) == "bigquery+vtb://proj/dataset"
    assert normalize_alchemy_url("spanner://proj/inst/db", is_async=True) == "spanner+vtb_async://proj/inst/db"
    assert normalize_alchemy_url("spangres://proj/inst/db", is_async=False) == "spangres+vtb://proj/inst/db"

    async_cfg = create_async_alchemy_config("bigquery://proj/dataset")
    sync_cfg = create_sync_alchemy_config("spanner://proj/inst/db")
    assert async_cfg.connection_string == "bigquery+vtb_async://proj/dataset"
    assert sync_cfg.connection_string == "spanner+vtb://proj/inst/db"


def test_bigquery_and_spanner_load_and_compile_without_third_party_dialects() -> None:
    """Verify BigQuery and Spanner dialect modules cold-import and compile in a subprocess with third-party packages blocked."""
    script = textwrap.dedent(
        r"""
        import sys

        sys.modules["sqlalchemy_bigquery"] = None
        sys.modules["sqlalchemy_bigquery.base"] = None
        sys.modules["google.cloud.sqlalchemy_spanner"] = None

        from alembic.ddl.impl import DefaultImpl
        from sqlalchemy import ARRAY, JSON, TIMESTAMP, Column, Date, Integer, MetaData, String, Table, insert, select
        from sqlalchemy.engine.default import DefaultDialect
        from sqlalchemy.schema import CreateTable

        from vertebra.extensions.alchemy import create_async_alchemy_config, normalize_alchemy_url
        from vertebra.extensions.sqlalchemy import CreateVectorIndexOp, StructuredJSON, Vector
        import vertebra.extensions.sqlalchemy.alembic.impl as alembic_impl_mod
        import vertebra.extensions.sqlalchemy.dialects.bigquery as bq_mod
        import vertebra.extensions.sqlalchemy.dialects.spanner as sp_mod

        bq_sync = bq_mod.SyncBigQueryDialect()
        bq_async = bq_mod.AsyncBigQueryDialect()
        sp_sync = sp_mod.SyncSpannerDialect()
        sp_async = sp_mod.AsyncSpannerDialect()

        assert issubclass(bq_mod.SyncBigQueryDialect, DefaultDialect)
        assert issubclass(bq_mod.AsyncBigQueryDialect, DefaultDialect)
        assert issubclass(sp_mod.SyncSpannerDialect, DefaultDialect)
        assert issubclass(sp_mod.AsyncSpannerDialect, DefaultDialect)

        assert bq_sync.supports_alter is True
        assert bq_sync.supports_comments is True
        assert bq_sync.inline_comments is True
        assert bq_sync.supports_pk_autoincrement is False
        assert bq_sync.supports_default_values is False
        assert bq_sync.supports_empty_insert is False
        assert bq_sync.supports_multivalues_insert is True
        assert bq_sync.supports_sequences is False
        assert bq_sync.supports_identity_columns is False
        assert bq_sync.supports_native_boolean is True
        assert bq_sync.supports_native_decimal is True
        assert bq_sync.supports_native_jsonb is False
        assert bq_sync.postfetch_lastrowid is False
        assert bq_sync.insert_returning is False
        assert bq_sync.update_returning is False
        assert bq_sync.delete_returning is False
        assert bq_sync.supports_statement_cache is True
        assert bq_async.supports_statement_cache is True
        assert bq_sync.paramstyle == "named"
        assert bq_sync.default_paramstyle == "named"
        assert bq_sync.positional is False

        for type_name in (
            "INT64",
            "FLOAT64",
            "BOOL",
            "STRING",
            "BYTES",
            "NUMERIC",
            "BIGNUMERIC",
            "DATE",
            "DATETIME",
            "TIME",
            "TIMESTAMP",
            "JSON",
            "GEOGRAPHY",
        ):
            assert type_name in bq_sync.ischema_names

        assert String in bq_sync.colspecs
        assert Date in bq_sync.colspecs
        assert TIMESTAMP in bq_sync.colspecs
        assert ARRAY in bq_sync.colspecs
        assert JSON.JSONPathType in bq_sync.colspecs

        assert DefaultImpl.get_by_dialect(bq_sync) is alembic_impl_mod.BigQueryAlembicImpl
        assert alembic_impl_mod.BigQueryAlembicImpl.transactional_ddl is False

        vec32 = Vector(dimensions=768, precision="float32", column_name="embedding")
        assert vec32.get_col_spec(dialect_name="bigquery") == "ARRAY<FLOAT64>"
        assert StructuredJSON().get_col_spec(dialect_name="bigquery") == "JSON"
        bq_idx_sql = CreateVectorIndexOp(
            index_name="idx_events_embedding",
            table_name="analytics.events",
            column_name="embedding",
            metric="cosine",
        ).to_sql(dialect_name="bigquery")
        assert (
            bq_idx_sql
            == "CREATE VECTOR INDEX idx_events_embedding ON analytics.events(embedding) OPTIONS(index_type = 'IVF', distance_type = 'COSINE')"
        )
        assert normalize_alchemy_url("bigquery://proj/dataset", is_async=True) == "bigquery+vtb_async://proj/dataset"
        assert normalize_alchemy_url("bigquery://proj/dataset", is_async=False) == "bigquery+vtb://proj/dataset"
        assert (
            create_async_alchemy_config("bigquery://proj/dataset").connection_string
            == "bigquery+vtb_async://proj/dataset"
        )

        lit_tbl = Table("lit", MetaData(), Column("name", String(32)), Column("ts", TIMESTAMP))
        compiled_lit = str(
            select(lit_tbl)
            .where(lit_tbl.c.name == "a'b")
            .compile(dialect=bq_sync, compile_kwargs={"literal_binds": True})
        )
        assert "'a\\'b'" in compiled_lit

        assert sp_sync.supports_alter is True
        assert sp_sync.supports_sane_rowcount is False
        assert sp_sync.supports_sane_multi_rowcount is False
        assert sp_sync.supports_default_values is False
        assert sp_sync.supports_sequences is True
        assert sp_sync.sequences_optional is False
        assert sp_sync.supports_identity_columns is True
        assert sp_sync.supports_native_boolean is True
        assert sp_sync.supports_native_decimal is True
        assert sp_sync.supports_native_uuid is False
        assert sp_sync.supports_statement_cache is True
        assert sp_async.supports_statement_cache is True
        assert sp_sync.supports_native_enum is False
        assert sp_sync.postfetch_lastrowid is False
        assert sp_sync.insert_returning is True
        assert sp_sync.update_returning is True
        assert sp_sync.delete_returning is True
        assert sp_sync.supports_multivalues_insert is True
        assert sp_sync.use_insertmanyvalues is False
        assert sp_sync.paramstyle == "named"
        assert sp_sync.default_paramstyle == "named"
        assert sp_sync.positional is False

        for type_name in (
            "INT64",
            "FLOAT64",
            "FLOAT32",
            "BOOL",
            "STRING",
            "BYTES",
            "NUMERIC",
            "DATE",
            "TIMESTAMP",
            "JSON",
        ):
            assert type_name in sp_sync.ischema_names

        tbl = Table(
            "Documents",
            MetaData(),
            Column("doc_id", Integer, primary_key=True),
            Column("title", String(64)),
        )
        bq_compiled = select(tbl).where(tbl.c.doc_id == 1).compile(dialect=bq_sync)
        assert "FROM `Documents`" in bq_compiled.string
        assert "@doc_id_1" in bq_compiled.string

        sp_compiled = insert(tbl).values(doc_id=1, title="hi").returning(tbl.c.doc_id).compile(dialect=sp_sync)
        assert "THEN RETURN doc_id" in sp_compiled.string
        assert "@doc_id" in sp_compiled.string

        sp_ddl = str(CreateTable(tbl).compile(dialect=sp_sync))
        assert ") PRIMARY KEY (doc_id)" in sp_ddl
        assert bq_async.is_async is True
        assert sp_async.is_async is True
        """
    )
    subprocess.run([sys.executable, "-c", script], check=True, capture_output=True, text=True, timeout=60)


class _StructStub(UserDefinedType[Any]):
    """Test-only STRUCT type stub carrying named BigQuery subfields."""

    __visit_name__ = "STRUCT"

    def __init__(self, fields: Sequence[tuple[str, Any]]) -> None:
        self.fields = fields

    def get_col_spec(self, **kw: Any) -> str:
        _ = kw
        return "STRUCT<>"


@pytest.mark.parametrize("dialect_cls_name", ["sync", "async"])
def test_bigquery_dialect_uses_self_contained_compilers(dialect_cls_name: str) -> None:
    """Verify SyncBigQueryDialect and AsyncBigQueryDialect wire self-contained BigQuery compilers."""
    dialect = SyncBigQueryDialect() if dialect_cls_name == "sync" else AsyncBigQueryDialect()
    assert isinstance(dialect.identifier_preparer, BigQueryIdentifierPreparer)
    assert isinstance(dialect.type_compiler_instance, BigQueryTypeCompiler)
    assert dialect.statement_compiler is BigQueryCompiler
    assert dialect.ddl_compiler is BigQueryDDLCompiler
    assert dialect.execution_ctx_cls is BigQueryExecutionContext
    assert dialect.paramstyle == "named"
    assert dialect.postfetch_lastrowid is False


@pytest.mark.parametrize(
    ("raw_ident", "expected_quoted"),
    [
        ("embedding", "`embedding`"),
        ("user-events", "`user-events`"),
        ("col`name", "`col\\`name`"),
        ("a\\b", "`a\\\\b`"),
    ],
)
def test_bigquery_identifier_preparer_quoting_and_escaping(raw_ident: str, expected_quoted: str) -> None:
    """Verify BigQueryIdentifierPreparer backtick-quotes all identifiers and escapes backticks/backslashes."""
    dialect = SyncBigQueryDialect()
    preparer = dialect.identifier_preparer
    assert preparer.quote(raw_ident) == expected_quoted
    assert preparer.quote_identifier(raw_ident) == expected_quoted


@pytest.mark.parametrize(
    ("table_name", "schema_name", "expected_sql"),
    [
        ("user-events", None, "`user-events`"),
        ("events", "analytics", "`analytics`.`events`"),
        ("events", "my-proj.analytics", "`my-proj`.`analytics`.`events`"),
        ("analytics.events", None, "`analytics`.`events`"),
        ("my-proj.analytics.events", None, "`my-proj`.`analytics`.`events`"),
    ],
)
def test_bigquery_identifier_preparer_table_formatting(
    table_name: str,
    schema_name: str | None,
    expected_sql: str,
) -> None:
    """Verify dataset.table and project.dataset.table formatting alongside hyphenated table names."""
    dialect = SyncBigQueryDialect()
    tbl = Table(table_name, MetaData(), Column("id", Integer), schema=schema_name)
    assert dialect.identifier_preparer.format_table(tbl) == expected_sql


@pytest.mark.parametrize(
    ("bad_table_name", "bad_schema_name"),
    [
        ("bad\nname", None),
        ("a..b", None),
        ("a.b.c.d", None),
        ("tbl", "p.d.extra"),
    ],
)
def test_bigquery_identifier_preparer_rejects_invalid_identifiers(
    bad_table_name: str,
    bad_schema_name: str | None,
) -> None:
    """Verify BigQueryIdentifierPreparer rejects control characters and invalid dotted table/schema parts."""
    dialect = SyncBigQueryDialect()
    tbl = Table(bad_table_name, MetaData(), Column("id", Integer), schema=bad_schema_name)
    with pytest.raises(sa_exc.CompileError):
        dialect.identifier_preparer.format_table(tbl)


@pytest.mark.parametrize(
    ("sa_type", "expected_bq_type"),
    [
        (Integer(), "INT64"),
        (SmallInteger(), "INT64"),
        (BigInteger(), "INT64"),
        (Float(), "FLOAT64"),
        (Boolean(), "BOOL"),
        (String(), "STRING"),
        (Text(), "STRING"),
        (Unicode(), "STRING"),
        (Enum("a", "b"), "STRING"),
        (LargeBinary(), "BYTES"),
        (Numeric(), "NUMERIC"),
        (Numeric(40, 2), "BIGNUMERIC"),
        (Numeric(12, 10), "BIGNUMERIC"),
        (Date(), "DATE"),
        (DateTime(), "DATETIME"),
        (Time(), "TIME"),
        (TIMESTAMP(), "TIMESTAMP"),
        (JSON(), "JSON"),
        (BigQueryGeography(), "GEOGRAPHY"),
        (Uuid(), "STRING"),
        (ARRAY(Integer()), "ARRAY<INT64>"),
        (_StructStub([("user-id", Integer()), ("tag", String())]), "STRUCT<`user-id` INT64, `tag` STRING>"),
    ],
)
def test_bigquery_type_compiler_mappings(sa_type: Any, expected_bq_type: str) -> None:
    """Verify BigQueryTypeCompiler maps generic SQLAlchemy types to BigQuery Standard SQL types."""
    dialect = SyncBigQueryDialect()
    assert dialect.type_compiler_instance.process(sa_type) == expected_bq_type


def test_bigquery_compiler_crud_hyphenated_names_and_at_binds() -> None:
    """Verify SELECT, INSERT, UPDATE, and DELETE preserve hyphenated identifiers and normalized @name binds."""
    dialect = SyncBigQueryDialect()
    events = Table(
        "user-events",
        MetaData(),
        Column("event-id", Integer, primary_key=True),
        Column("event-name", String(64)),
    )

    sel = select(events).where(events.c["event-id"] == 7).compile(dialect=dialect)
    assert "FROM `user-events`" in sel.string
    assert "WHERE `user-events`.`event-id` = @event_id_1" in sel.string
    assert sel.params == {"event_id_1": 7}

    ins = insert(events).values({"event-id": 1, "event-name": "click"}).compile(dialect=dialect)
    assert ins.string == "INSERT INTO `user-events` (`event-id`, `event-name`) VALUES (@event_id, @event_name)"
    assert ins.params == {"event_id": 1, "event_name": "click"}
    assert ins.postfetch == []

    upd = update(events).where(events.c["event-id"] == 1).values({"event-name": "view"}).compile(dialect=dialect)
    assert (
        upd.string == "UPDATE `user-events` SET `event-name`=@event_name WHERE `user-events`.`event-id` = @event_id_1"
    )
    assert upd.params == {"event_name": "view", "event_id_1": 1}

    dlt = delete(events).where(events.c["event-id"] == 1).compile(dialect=dialect)
    assert dlt.string == "DELETE FROM `user-events` WHERE `user-events`.`event-id` = @event_id_1"
    assert dlt.params == {"event_id_1": 1}

    digit_bind = (
        select(events)
        .where(events.c["event-id"] == bindparam("1st-id", value=99))
        .where(events.c["event-name"] == bindparam("a-b", value="x"))
        .where(events.c["event-name"] == bindparam("a_b", value="y"))
        .compile(dialect=dialect)
    )
    assert "@_1st_id" in digit_bind.string
    assert digit_bind.params["_1st_id"] == 99
    assert len({k for k in digit_bind.params if k.startswith("a_b")}) == 2


def test_bigquery_compiler_sql_constructs_and_operators() -> None:
    """Verify JSON_QUERY/JSON_VALUE, ARRAY OFFSET, IN UNNEST/expanding IN, REGEXP_CONTAINS, MOD, SAFE_CAST, and LIMIT/OFFSET."""
    dialect = SyncBigQueryDialect()
    tbl = Table(
        "metrics",
        MetaData(),
        Column("id", Integer),
        Column("name", String),
        Column("payload", JSON),
        Column("tags", ARRAY(String)),
    )

    json_obj_cached = select(tbl.c.payload["meta"]).compile(dialect=dialect)
    assert "JSON_QUERY(`metrics`.`payload`, __[POSTCOMPILE_" in json_obj_cached.string
    json_obj = select(tbl.c.payload["meta"]).compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    assert "JSON_QUERY(`metrics`.`payload`, '$.meta')" in json_obj.string

    json_str = select(tbl.c.payload["meta"].as_string()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_VALUE(`metrics`.`payload`, '$.meta')" in json_str.string

    json_int = select(tbl.c.payload[("items", 0, "count")].as_integer()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "CAST(JSON_VALUE(`metrics`.`payload`, '$.items[0].count') AS INT64)" in json_int.string

    arr_sub = select(tbl.c.tags[0]).compile(dialect=dialect)
    assert "`metrics`.`tags`[OFFSET(@tags_1)]" in arr_sub.string
    assert arr_sub.params == {"tags_1": 0}

    in_unnest = (
        select(tbl.c.id).where(tbl.c.name.in_(bindparam("tag_list", type_=ARRAY(String)))).compile(dialect=dialect)
    )
    assert "`metrics`.`name` IN UNNEST(@tag_list)" in in_unnest.string

    in_expanded = (
        select(tbl.c.id)
        .where(tbl.c.id.in_([10, 20]))
        .compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    )
    assert "`metrics`.`id` IN (@id_1_1, @id_1_2)" in in_expanded.string
    assert in_expanded.params == {"id_1_1": 10, "id_1_2": 20}

    regex_stmt = select(tbl.c.id).where(tbl.c.name.regexp_match("^evt_")).compile(dialect=dialect)
    assert "REGEXP_CONTAINS(`metrics`.`name`, @name_1)" in regex_stmt.string
    assert regex_stmt.params == {"name_1": "^evt_"}

    not_regex_stmt = select(tbl.c.id).where(~tbl.c.name.regexp_match("^tmp_")).compile(dialect=dialect)
    assert "NOT REGEXP_CONTAINS(`metrics`.`name`, @name_1)" in not_regex_stmt.string

    misc_stmt = (
        select(
            (tbl.c.id % 5).label("bucket"),
            func.now().label("ts"),
            try_cast(tbl.c.name, Integer).label("parsed"),
        )
        .limit(25)
        .offset(50)
        .compile(dialect=dialect)
    )
    assert "MOD(`metrics`.`id`, @id_1)" in misc_stmt.string
    assert "CURRENT_TIMESTAMP()" in misc_stmt.string
    assert "SAFE_CAST(`metrics`.`name` AS INT64)" in misc_stmt.string
    assert "LIMIT @param_1 OFFSET @param_2" in misc_stmt.string
    assert misc_stmt.params["param_1"] == 25
    assert misc_stmt.params["param_2"] == 50

    offset_only = select(tbl.c.id).offset(10).compile(dialect=dialect)
    assert "LIMIT -1" not in offset_only.string
    assert "OFFSET @param_1" in offset_only.string


def test_bigquery_ddl_compiler_create_table_options_partitioning_and_constraints() -> None:
    """Verify BigQueryDDLCompiler emits BigQuery types, NOT NULL, OPTIONS, partitioning/clustering, and NOT ENFORCED constraints."""
    prev_bq_impl = alembic_ddl_impl._impls.get("bigquery")
    dialect = SyncBigQueryDialect()
    meta = MetaData()
    users = Table("users", meta, Column("id", Integer, primary_key=True))
    try:
        events = Table(
            "user-events",
            meta,
            Column("id", Integer, primary_key=True),
            Column("user_id", Integer, ForeignKey("users.id"), nullable=False),
            Column("score", Float, nullable=False),
            Column("active", Boolean),
            Column("label", String(64), comment="Display label"),
            Column("payload", LargeBinary),
            Column("amount", Numeric(12, 2)),
            Column("created_at", TIMESTAMP),
            Column("attrs", JSON),
            Column("vec", ARRAY(Integer)),
            UniqueConstraint("label", name="uq_label"),
            comment="Event store table",
            bigquery_time_partitioning={"field": "created_at", "type": "DAY", "expiration_ms": 172_800_000},
            bigquery_clustering=["user_id", "label"],
        )

        ddl_sql = str(CreateTable(events).compile(dialect=dialect))
        assert "CREATE TABLE `user-events`" in ddl_sql
        assert "`id` INT64 NOT NULL" in ddl_sql
        assert "AUTO_INCREMENT" not in ddl_sql
        assert "SERIAL" not in ddl_sql
        assert "`score` FLOAT64 NOT NULL" in ddl_sql
        assert "`active` BOOL" in ddl_sql
        assert "`label` STRING(64) OPTIONS(description='Display label')" in ddl_sql
        assert "`payload` BYTES" in ddl_sql
        assert "`amount` NUMERIC(12, 2)" in ddl_sql
        assert "`created_at` TIMESTAMP" in ddl_sql
        assert "`attrs` JSON" in ddl_sql
        assert "`vec` ARRAY<INT64>" in ddl_sql
        assert "PRIMARY KEY (`id`) NOT ENFORCED" in ddl_sql
        assert "FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) NOT ENFORCED" in ddl_sql
        assert "UNIQUE" not in ddl_sql
        assert "PARTITION BY TIMESTAMP_TRUNC(`created_at`, DAY)" in ddl_sql
        assert "CLUSTER BY `user_id`, `label`" in ddl_sql
        assert "partition_expiration_days=2" in ddl_sql
        assert "description='Event store table'" in ddl_sql

        ranged = Table(
            "ranged",
            MetaData(),
            Column("bucket", Integer, primary_key=True),
            bigquery_range_partitioning={"field": "bucket", "start": 0, "end": 100, "interval": 10},
        )
        ranged_ddl = str(CreateTable(ranged).compile(dialect=dialect))
        assert "PARTITION BY RANGE_BUCKET(`bucket`, GENERATE_ARRAY(0, 100, 10))" in ranged_ddl

        assert "DROP TABLE `users`" in str(DropTable(users).compile(dialect=dialect))
    finally:
        if prev_bq_impl is not None:
            alembic_ddl_impl._impls["bigquery"] = prev_bq_impl


@pytest.mark.parametrize("dialect_cls_name", ["sync", "async"])
def test_spanner_dialect_uses_self_contained_compilers(dialect_cls_name: str) -> None:
    """Verify SyncSpannerDialect and AsyncSpannerDialect wire self-contained Spanner compilers."""
    dialect = SyncSpannerDialect() if dialect_cls_name == "sync" else AsyncSpannerDialect()
    assert isinstance(dialect.identifier_preparer, SpannerIdentifierPreparer)
    assert isinstance(dialect.type_compiler_instance, SpannerTypeCompiler)
    assert dialect.statement_compiler is SpannerSQLCompiler
    assert dialect.ddl_compiler is SpannerDDLCompiler
    assert dialect.execution_ctx_cls is SpannerExecutionContext
    assert dialect.paramstyle == "named"
    assert dialect.insert_returning is True
    assert dialect.update_returning is True
    assert dialect.delete_returning is True
    assert dialect.postfetch_lastrowid is False


@pytest.mark.parametrize(
    ("raw_ident", "expected_quoted"),
    [
        ("embedding", "embedding"),
        ("Documents", "`Documents`"),
        ("select", "`select`"),
        ("unnest", "`unnest`"),
        ("user-events", "`user-events`"),
        ("col`name", "`col\\`name`"),
        ("a\\b", "`a\\\\b`"),
    ],
)
def test_spanner_identifier_preparer_quoting_and_escaping(raw_ident: str, expected_quoted: str) -> None:
    """Verify SpannerIdentifierPreparer quotes reserved/mixed-case/special names with backticks and escapes."""
    dialect = SyncSpannerDialect()
    preparer = dialect.identifier_preparer
    assert isinstance(preparer, SpannerIdentifierPreparer)
    assert preparer.quote(raw_ident) == expected_quoted
    assert preparer.format_collation('"unicode"') == '"unicode"'
    assert preparer.format_collation("en_US") == "`en_US`"
    with pytest.raises(sa_exc.CompileError):
        preparer.quote("bad\nident")


@pytest.mark.parametrize(
    ("sa_type", "expected_spanner_type"),
    [
        (Integer(), "INT64"),
        (SmallInteger(), "INT64"),
        (BigInteger(), "INT64"),
        (Float(), "FLOAT64"),
        (Float(precision=53), "FLOAT64"),
        (Float(precision=24), "FLOAT32"),
        (REAL(), "FLOAT32"),
        (Double(), "FLOAT64"),
        (Boolean(), "BOOL"),
        (String(), "STRING(MAX)"),
        (String(64), "STRING(64)"),
        (Text(), "STRING(MAX)"),
        (Unicode(), "STRING(MAX)"),
        (Unicode(32), "STRING(32)"),
        (LargeBinary(), "BYTES(MAX)"),
        (LargeBinary(16), "BYTES(16)"),
        (Numeric(), "NUMERIC"),
        (Numeric(12, 2), "NUMERIC"),
        (Date(), "DATE"),
        (DateTime(), "TIMESTAMP"),
        (TIMESTAMP(), "TIMESTAMP"),
        (JSON(), "JSON"),
        (Uuid(), "STRING(36)"),
        (ARRAY(Integer()), "ARRAY<INT64>"),
        (ARRAY(String(16)), "ARRAY<STRING(16)>"),
    ],
)
def test_spanner_type_compiler_mappings(sa_type: Any, expected_spanner_type: str) -> None:
    """Verify SpannerTypeCompiler maps SQLAlchemy types to Cloud Spanner GoogleSQL types."""
    dialect = SyncSpannerDialect()
    assert dialect.type_compiler_instance.process(sa_type) == expected_spanner_type


def test_spanner_sql_compiler_binds_then_return_and_safe_where_true() -> None:
    """Verify SpannerSQLCompiler emits @param binds, THEN RETURN, safe WHERE true, and consistent table quoting."""
    dialect = SyncSpannerDialect()
    docs = Table(
        "Documents",
        MetaData(),
        Column("doc_id", Integer, primary_key=True),
        Column("event-name", String(64)),
        Column("embedding", Vector(dimensions=768, precision="float32")),
    )

    sel = select(docs).where(docs.c["event-name"] == "click").compile(dialect=dialect)
    assert "FROM `Documents`" in sel.string
    assert "WHERE `Documents`.`event-name` = @event_name_1" in sel.string
    assert sel.params == {"event_name_1": "click"}

    ins_ret = (
        insert(docs)
        .values({"doc_id": 1, "event-name": "click"})
        .returning(docs.c.doc_id, docs.c["event-name"])
        .compile(dialect=dialect)
    )
    assert (
        ins_ret.string
        == "INSERT INTO `Documents` (doc_id, `event-name`) VALUES (@doc_id, @event_name) THEN RETURN doc_id, `event-name`"
    )
    assert ins_ret.params == {"doc_id": 1, "event_name": "click"}

    upd_where = (
        update(docs)
        .where(docs.c.doc_id == 1)
        .values({"event-name": "view"})
        .returning(docs.c["event-name"])
        .compile(dialect=dialect)
    )
    assert (
        upd_where.string
        == "UPDATE `Documents` SET `event-name`=@event_name WHERE `Documents`.doc_id = @doc_id_1 THEN RETURN `event-name`"
    )
    assert upd_where.params == {"event_name": "view", "doc_id_1": 1}

    upd_all = update(docs).values({"event-name": "all"}).compile(dialect=dialect)
    assert upd_all.string == "UPDATE `Documents` SET `event-name`=@event_name WHERE true"
    assert upd_all.params == {"event_name": "all"}

    dlt_where = delete(docs).where(docs.c.doc_id == 2).returning(docs.c.doc_id).compile(dialect=dialect)
    assert dlt_where.string == "DELETE FROM `Documents` WHERE `Documents`.doc_id = @doc_id_1 THEN RETURN doc_id"
    assert dlt_where.params == {"doc_id_1": 2}

    dlt_all = delete(docs).compile(dialect=dialect)
    assert dlt_all.string == "DELETE FROM `Documents` WHERE true"

    digit_bind = select(docs).where(docs.c.doc_id == bindparam("1st-id", value=42)).compile(dialect=dialect)
    assert "@_1st_id" in digit_bind.string
    assert digit_bind.params == {"_1st_id": 42}


def test_spanner_sql_compiler_json_sequence_limit_and_operators() -> None:
    """Verify JSON_QUERY/JSON_VALUE, GET_NEXT_SEQUENCE_VALUE, LIMIT/OFFSET, CURRENT_TIMESTAMP(), and GoogleSQL ops."""
    dialect = SyncSpannerDialect()
    tbl = Table(
        "metrics",
        MetaData(),
        Column("id", Integer),
        Column("name", String(64)),
        Column("payload", JSON),
        Column("tags", ARRAY(String(32))),
    )
    seq = SASequence("order_seq")

    json_obj_cached = select(tbl.c.payload["meta"]).compile(dialect=dialect)
    json_obj_other_cached = select(tbl.c.payload["other"]).compile(dialect=dialect)
    assert "JSON_QUERY(metrics.payload, __[POSTCOMPILE_" in json_obj_cached.string
    assert json_obj_cached.string == json_obj_other_cached.string

    json_obj = select(tbl.c.payload["meta"]).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_QUERY(metrics.payload, '$.meta')" in json_obj.string

    json_str = select(tbl.c.payload["meta"].as_string()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_VALUE(metrics.payload, '$.meta')" in json_str.string

    json_idx = select(tbl.c.payload[0]).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_QUERY(metrics.payload, '$[0]')" in json_idx.string

    json_int = select(tbl.c.payload[("items", 0, "count")].as_integer()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "CAST(JSON_VALUE(metrics.payload, '$.items[0].count') AS INT64)" in json_int.string

    seq_sql = str(select(seq.next_value()).compile(dialect=dialect))
    assert "GET_NEXT_SEQUENCE_VALUE(SEQUENCE order_seq)" in seq_sql

    ins_seq = insert(tbl).values(id=seq.next_value(), name="x").compile(dialect=dialect)
    assert "VALUES (GET_NEXT_SEQUENCE_VALUE(SEQUENCE order_seq), @name)" in ins_seq.string

    arr_sub = select(tbl.c.tags[0]).compile(dialect=dialect)
    assert "metrics.tags[OFFSET(@tags_1)]" in arr_sub.string
    assert arr_sub.params == {"tags_1": 0}

    in_unnest = (
        select(tbl.c.id).where(tbl.c.name.in_(bindparam("tag_list", type_=ARRAY(String)))).compile(dialect=dialect)
    )
    assert "metrics.name IN UNNEST(@tag_list)" in in_unnest.string

    misc = (
        select(
            (tbl.c.id % 5).label("bucket"),
            func.now().label("ts"),
            try_cast(tbl.c.name, Integer).label("parsed"),
        )
        .where(tbl.c.name.regexp_match("^evt_"))
        .limit(10)
        .offset(20)
        .compile(dialect=dialect)
    )
    assert "MOD(metrics.id, @id_1)" in misc.string
    assert "CURRENT_TIMESTAMP()" in misc.string
    assert "SAFE_CAST(metrics.name AS INT64)" in misc.string
    assert "REGEXP_CONTAINS(metrics.name, @name_1)" in misc.string
    assert "LIMIT @param_1 OFFSET @param_2" in misc.string

    offset_only = select(tbl.c.id).offset(5).compile(dialect=dialect)
    assert "LIMIT 9223372036854775807 OFFSET @param_1" in offset_only.string


def test_spanner_ddl_compiler_tables_interleave_indexes_and_sequences() -> None:
    """Verify SpannerDDLCompiler emits out-of-line PKs, INTERLEAVE IN PARENT, OPTIONS, INDEX STORING, and SEQUENCE."""
    dialect = SyncSpannerDialect()
    meta = MetaData()
    singers = Table(
        "Singers",
        meta,
        Column("SingerId", Integer, Identity(start=100), primary_key=True),
        Column("Name", String(), nullable=False),
        Column("Bio", Text()),
        Column("Avatar", LargeBinary()),
        Column(
            "UpdatedAt",
            TIMESTAMP,
            spanner_allow_commit_timestamp=True,
            server_default=text("PENDING_COMMIT_TIMESTAMP()"),
        ),
    )
    singers_ddl = str(CreateTable(singers).compile(dialect=dialect))
    assert (
        "`SingerId` INT64 NOT NULL GENERATED BY DEFAULT AS IDENTITY (BIT_REVERSED_POSITIVE START COUNTER WITH 100)"
        in singers_ddl
    )
    assert "`Name` STRING(MAX) NOT NULL" in singers_ddl
    assert "`Bio` STRING(MAX)" in singers_ddl
    assert "`Avatar` BYTES(MAX)" in singers_ddl
    assert (
        "`UpdatedAt` TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP()) OPTIONS (allow_commit_timestamp=true)"
        in singers_ddl
    )
    assert ") PRIMARY KEY (`SingerId`)" in singers_ddl

    albums = Table(
        "Albums",
        meta,
        Column("SingerId", Integer, ForeignKey("Singers.SingerId", ondelete="CASCADE"), primary_key=True),
        Column("AlbumId", Integer, primary_key=True),
        Column("Title", String(128)),
        Column("Rating", Float(precision=24)),
        CheckConstraint("AlbumId > 0", name="ck_album_pos"),
        spanner_interleave_in="Singers",
        spanner_interleave_on_delete_cascade=True,
    )
    albums_ddl = str(CreateTable(albums).compile(dialect=dialect))
    assert "FOREIGN KEY(`SingerId`) REFERENCES `Singers` (`SingerId`) ON DELETE CASCADE" in albums_ddl
    assert ") PRIMARY KEY (`SingerId`, `AlbumId`),\n  INTERLEAVE IN PARENT `Singers` ON DELETE CASCADE" in albums_ddl
    assert "`Rating` FLOAT32" in albums_ddl

    albums_no_action = Table(
        "AlbumTracks",
        meta,
        Column("SingerId", Integer, primary_key=True),
        Column("TrackId", Integer, primary_key=True),
        spanner_interleave_in=singers,
        spanner_interleave_on_delete="NO ACTION",
    )
    tracks_ddl = str(CreateTable(albums_no_action).compile(dialect=dialect))
    assert "INTERLEAVE IN PARENT `Singers` ON DELETE NO ACTION" in tracks_ddl

    null_filtered_idx = Index(
        "idx_albums_title",
        albums.c.Title,
        unique=True,
        spanner_null_filtered=True,
        spanner_storing=[albums.c.Rating],
    )
    idx_sql = str(CreateIndex(null_filtered_idx).compile(dialect=dialect))
    assert idx_sql == "CREATE UNIQUE NULL_FILTERED INDEX idx_albums_title ON `Albums` (`Title`) STORING (`Rating`)"

    seq = SASequence("album_seq", start=50)
    assert (
        str(CreateSequence(seq).compile(dialect=dialect))
        == "CREATE SEQUENCE album_seq OPTIONS (sequence_kind = 'bit_reversed_positive', start_with_counter = 50)"
    )
    assert str(DropSequence(seq).compile(dialect=dialect)) == "DROP SEQUENCE album_seq"


def test_spanner_cast_and_safe_cast_unparameterized_types_vs_ddl() -> None:
    """Verify CAST and SAFE_CAST emit unparameterized STRING/BYTES/ARRAY<STRING> while DDL keeps lengths."""
    dialect = SyncSpannerDialect()
    tbl = Table(
        "items",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String()),
        Column("code", String(64)),
        Column("uid", Uuid()),
        Column("raw", LargeBinary()),
        Column("tags", ARRAY(String())),
    )

    cast_str = str(select(sa_cast(tbl.c.id, String)).compile(dialect=dialect))
    assert "CAST(items.id AS STRING)" in cast_str
    assert "STRING(" not in cast_str

    cast_str64 = str(select(sa_cast(tbl.c.id, String(64))).compile(dialect=dialect))
    assert "CAST(items.id AS STRING)" in cast_str64
    assert "STRING(" not in cast_str64

    cast_uuid = str(select(sa_cast(tbl.c.name, Uuid)).compile(dialect=dialect))
    assert "CAST(items.name AS STRING)" in cast_uuid
    assert "STRING(" not in cast_uuid

    safe_cast_str = str(select(try_cast(tbl.c.id, String)).compile(dialect=dialect))
    assert "SAFE_CAST(items.id AS STRING)" in safe_cast_str
    assert "STRING(" not in safe_cast_str

    cast_bytes = str(select(sa_cast(tbl.c.name, LargeBinary)).compile(dialect=dialect))
    assert "CAST(items.name AS BYTES)" in cast_bytes
    assert "BYTES(" not in cast_bytes

    cast_arr = str(select(sa_cast(tbl.c.tags, ARRAY(String))).compile(dialect=dialect))
    assert "CAST(items.tags AS ARRAY<STRING>)" in cast_arr
    assert "STRING(" not in cast_arr

    ddl_sql = str(CreateTable(tbl).compile(dialect=dialect))
    assert "name STRING(MAX)" in ddl_sql
    assert "code STRING(64)" in ddl_sql
    assert "uid STRING(36)" in ddl_sql
    assert "raw BYTES(MAX)" in ddl_sql


def test_spanner_bytes_and_array_literal_rendering() -> None:
    """Verify bytes literals preserve single % and ARRAY literals render None elements as NULL."""
    dialect = SyncSpannerDialect()
    bytes_sql = str(
        select(literal(b"50%", LargeBinary)).compile(dialect=dialect, compile_kwargs={"literal_binds": True})
    )
    assert "b'50%'" in bytes_sql
    assert "b'50%%'" not in bytes_sql

    array_sql = str(
        select(literal(["a", None, "b"], ARRAY(String))).compile(
            dialect=dialect, compile_kwargs={"literal_binds": True}
        )
    )
    assert "['a', NULL, 'b']" in array_sql


def test_spanner_exclude_from_returning_and_standalone_column_compile_kwargs() -> None:
    """Verify spanner_exclude_from_returning is registered, handles empty RETURNING, and merges standalone compile_kwargs."""
    dialect = SyncSpannerDialect()
    tbl = Table(
        "audit",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("x", String(32), spanner_exclude_from_returning=True),
    )

    partial = insert(tbl).values(id=1, x="secret").returning(tbl.c.id, tbl.c.x).compile(dialect=dialect)
    assert partial.string == "INSERT INTO audit (id, x) VALUES (@id, @x) THEN RETURN id"

    all_excluded = insert(tbl).values(id=1, x="secret").returning(tbl.c.x).compile(dialect=dialect)
    assert "THEN RETURN" not in all_excluded.string
    assert all_excluded.string.strip() == "INSERT INTO audit (id, x) VALUES (@id, @x)"

    received_kwargs: dict[str, Any] = {}

    class _SpySpannerSQLCompiler(SpannerSQLCompiler):
        def process(self, obj: Any, **kwargs: Any) -> str:
            received_kwargs.update(kwargs)
            return super().process(obj, **kwargs)

    col_compiled = _SpySpannerSQLCompiler(dialect, tbl.c.x, compile_kwargs={"literal_binds": True})
    assert str(col_compiled) == "x"
    assert received_kwargs.get("literal_binds") is True
    assert received_kwargs.get("include_table") is False


def test_spanner_ddl_default_balanced_parens_and_index_interleave() -> None:
    """Verify compound server defaults are parenthesized and index INTERLEAVE IN formats schema-qualified Tables and skips empty strings."""
    dialect = SyncSpannerDialect()
    meta = MetaData()
    singers = Table(
        "Singers",
        meta,
        Column("SingerId", Integer, primary_key=True),
        schema="music",
    )
    albums = Table(
        "Albums",
        meta,
        Column("SingerId", Integer, primary_key=True),
        Column("AlbumId", Integer, primary_key=True),
        Column("SumCol", Integer, server_default=text("(1) + (2)")),
        Column("WrappedCol", TIMESTAMP, server_default=text("(PENDING_COMMIT_TIMESTAMP())")),
        Column("Title", String(64)),
        schema="music",
    )

    albums_ddl = str(CreateTable(albums).compile(dialect=dialect))
    assert "`SumCol` INT64 DEFAULT ((1) + (2))" in albums_ddl
    assert "`WrappedCol` TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP())" in albums_ddl

    interleaved_idx = Index("idx_albums_title", albums.c.Title, spanner_interleave_in=singers)
    assert ", INTERLEAVE IN music.`Singers`" in str(CreateIndex(interleaved_idx).compile(dialect=dialect))

    empty_interleave_idx = Index("idx_albums_empty", albums.c.Title, spanner_interleave_in="")
    assert "INTERLEAVE IN" not in str(CreateIndex(empty_interleave_idx).compile(dialect=dialect))


@pytest.mark.parametrize(
    ("schema_name", "expected_from"),
    [
        ("analytics", "`analytics`.`events`"),
        ("my-proj.analytics", "`my-proj`.`analytics`.`events`"),
    ],
)
def test_bigquery_compiler_omits_schema_prefix_from_column_qualifiers(
    schema_name: str,
    expected_from: str,
) -> None:
    """Verify BigQueryCompiler qualifies columns with the bare table name on schema-qualified tables."""
    dialect = SyncBigQueryDialect()
    events = Table(
        "events",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("label", String(64)),
        schema=schema_name,
    )
    compiled = select(events.c.id, events.c.label).where(events.c.id == 5).compile(dialect=dialect)
    assert f"FROM {expected_from}" in compiled.string
    assert "SELECT `events`.`id`, `events`.`label`" in compiled.string
    assert "WHERE `events`.`id` = @id_1" in compiled.string
    assert f"{expected_from}.`id`" not in compiled.string


def test_spanner_ddl_validates_options_keys_and_row_deletion_policy() -> None:
    """Reject malformed Spanner OPTIONS keys and unsafe row_deletion_policy expressions."""
    dialect = SyncSpannerDialect()

    valid_tbl = Table(
        "events_ttl",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("created_at", TIMESTAMP, spanner_options={"allow_commit_timestamp": True}),
        spanner_row_deletion_policy="OLDER_THAN(created_at, INTERVAL 30 DAY)",
        spanner_options={"enable_fine_grained_access": True},
    )
    ddl_sql = str(CreateTable(valid_tbl).compile(dialect=dialect))
    assert "ROW DELETION POLICY (OLDER_THAN(created_at, INTERVAL 30 DAY))" in ddl_sql
    assert "OPTIONS (enable_fine_grained_access=true)" in ddl_sql

    bad_col_tbl = Table(
        "bad_col_opt",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("x", String(16), spanner_options={"bad-key; DROP TABLE x": "y"}),
    )
    with pytest.raises(ValueError, match="Invalid Spanner DDL option key"):
        CreateTable(bad_col_tbl).compile(dialect=dialect)

    bad_tbl_opt = Table(
        "bad_tbl_opt",
        MetaData(),
        Column("id", Integer, primary_key=True),
        spanner_options={"bad key": 1},
    )
    with pytest.raises(ValueError, match="Invalid Spanner DDL option key"):
        CreateTable(bad_tbl_opt).compile(dialect=dialect)

    bad_policy_tbl = Table(
        "bad_policy",
        MetaData(),
        Column("id", Integer, primary_key=True),
        spanner_row_deletion_policy="OLDER_THAN(ts, INTERVAL 1 DAY)), DROP TABLE users --",
    )
    with pytest.raises(ValueError, match="Invalid Spanner row_deletion_policy"):
        CreateTable(bad_policy_tbl).compile(dialect=dialect)


def test_spanner_and_bigquery_bytearray_memoryview_and_array_null_literals() -> None:
    """Bytes literals handle bytearray/memoryview and BigQuery/Spanner ARRAY literals emit NULL for None."""
    spanner_dialect = SyncSpannerDialect()
    bq_dialect = SyncBigQueryDialect()

    dialects: tuple[Any, ...] = (spanner_dialect, bq_dialect)
    for dialect in dialects:
        bytes_proc = dialect.type_descriptor(LargeBinary()).literal_processor(dialect)
        assert bytes_proc is not None
        assert bytes_proc(bytearray(b"\x01ab")) == repr(b"\x01ab")
        assert bytes_proc(memoryview(b"\x01ab")) == repr(b"\x01ab")

        arr_proc = dialect.type_descriptor(ARRAY(Integer())).literal_processor(dialect)
        assert arr_proc is not None
        assert arr_proc([1, None, 3]) == "[1, NULL, 3]"


def test_postgres_vtb_dialect_dbapi_and_compiler_features() -> None:
    """Verify SyncPostgreSQLDialect, SyncDBAPIModule paramstyles, compiler hooks, and cursor descriptions."""
    pg_dbapi = SyncPostgreSQLDialect.import_dbapi()
    assert SyncPostgreSQLDialect.default_paramstyle == "numeric_dollar"
    assert SyncPostgreSQLDialect.paramstyle == "numeric_dollar"
    assert pg_dbapi.paramstyle == "numeric_dollar"
    assert SyncSQLiteDialect.import_dbapi().paramstyle == "qmark"
    assert SyncMySQLDialect.import_dbapi().paramstyle == "qmark"
    assert SyncOracleDialect.import_dbapi().paramstyle == "named"

    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE items (id INTEGER, name TEXT)")
    cluster._conn.execute("INSERT INTO items (id, name) VALUES (1, 'item1'), (2, 'item2')")
    driver = SyncPostgreSQLDriver(
        PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
        pool=FakeSyncPostgresPool(cluster),
    )

    conn = pg_dbapi.connect("postgresql+vtb://localhost:5432/app", driver=driver)
    cur = conn.cursor()
    cur.execute("SELECT id, name FROM items")
    assert cur.description is not None
    assert [d[0] for d in cur.description] == ["id", "name"]
    assert cur.fetchall() == [(1, "item1"), (2, "item2")]
    conn.commit()
    conn.rollback()
    conn.close()
    assert conn.closed is True

    vec = Vector(768)
    mjson = StructuredJSON()
    pg_dialect = cast("Any", SyncPostgreSQLDialect)()
    assert pg_dialect.type_descriptor(vec) is vec
    assert pg_dialect.type_descriptor(mjson) is mjson


@pytest.mark.parametrize("spangres_cls", [SyncSpangresDialect, AsyncSpangresDialect])
def test_sqlalchemy_dialects_spangres_numeric_dollar_compilation(spangres_cls: type[Any]) -> None:
    """Spangres dialects compile positional numeric_dollar ($1..$N) placeholders."""
    meta = MetaData()
    tbl = Table("accounts", meta, Column("id", Integer), Column("email", String))
    sp_dialect = cast("Any", spangres_cls)()
    assert sp_dialect.paramstyle == "numeric_dollar"
    assert sp_dialect.default_paramstyle == "numeric_dollar"
    assert sp_dialect.positional is True
    compiled_sel = select(tbl).where(tbl.c.id == 42, tbl.c.email == "a@b.c").compile(dialect=sp_dialect)
    sql_text = str(compiled_sel)
    assert "$1" in sql_text and "$2" in sql_text
    assert "%(" not in sql_text
    compiled_ins = insert(tbl).values(id=1, email="x@y.z").compile(dialect=sp_dialect)
    ins_text = str(compiled_ins)
    assert "$1" in ins_text and "$2" in ins_text


@pytest.mark.parametrize(
    ("dialect_cls", "expected_ctx", "base_ctx"),
    [
        (SyncMSSQLDialect, MSSQLExecutionContext, _BaseMSExecutionContext),
        (AsyncMSSQLDialect, MSSQLExecutionContext, _BaseMSExecutionContext),
        (SyncOracleDialect, OracleExecutionContext, _BaseOracleExecutionContext),
        (AsyncOracleDialect, OracleExecutionContext, _BaseOracleExecutionContext),
    ],
)
def test_execution_context_classes_inherit_upstream_without_shadowing(
    dialect_cls: type[Any],
    expected_ctx: type[Any],
    base_ctx: type[Any],
) -> None:
    """Verify MSSQL and Oracle dialects bind renamed execution contexts subclassing upstream SQLAlchemy bases."""
    assert dialect_cls.execution_ctx_cls is expected_ctx
    assert expected_ctx is not base_ctx
    assert issubclass(expected_ctx, base_ctx)


def test_duckdb_ddl_pk_without_autoincrement_false_and_explicit_sequence() -> None:
    """Verify DuckDB emits INTEGER (not SERIAL) for PK columns and supports explicit Sequence defaults."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    assert SyncDuckDBDialect.ddl_compiler is DuckDBDDLCompiler
    assert AsyncDuckDBDialect.ddl_compiler is DuckDBDDLCompiler
    assert SyncDuckDBDialect._supports_create_index_concurrently is False

    metadata = MetaData()
    items = Table(
        "duck_pk_items",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String(64), nullable=False),
    )
    seq_items = Table(
        "duck_seq_items",
        metadata,
        Column("id", Integer, SASequence("duck_seq_items_id_seq"), primary_key=True),
        Column("name", String(64), nullable=False),
    )

    ddl_sql = str(CreateTable(items).compile(dialect=SyncDuckDBDialect()))
    assert "SERIAL" not in ddl_sql.upper()
    assert "INTEGER NOT NULL" in ddl_sql

    engine = create_engine("duckdb+vtb:///:memory:")
    try:
        with engine.begin() as conn:
            metadata.create_all(conn)
            conn.execute(insert(items).values(id=42, name="explicit-pk"))
            assert conn.execute(select(items)).fetchall() == [(42, "explicit-pk")]

            conn.execute(insert(seq_items).values(name="seq-first"))
            conn.execute(insert(seq_items).values(name="seq-second"))
            assert conn.execute(select(seq_items).order_by(seq_items.c.id)).fetchall() == [
                (1, "seq-first"),
                (2, "seq-second"),
            ]
    finally:
        engine.dispose()


def test_bigquery_json_subscript_avoids_statement_cache_poisoning() -> None:
    """Verify BigQuery JSON subscripting uses literal_execute postcompile params instead of caching literal keys."""
    dialect = SyncBigQueryDialect()
    tbl = Table(
        "events",
        MetaData(),
        Column("payload", JSON),
    )

    stmt_alpha = select(tbl.c.payload["alpha"])
    stmt_beta = select(tbl.c.payload["beta"])
    cached_alpha = stmt_alpha.compile(dialect=dialect)
    cached_beta = stmt_beta.compile(dialect=dialect)

    assert "$.alpha" not in cached_alpha.string
    assert "$.beta" not in cached_beta.string
    assert cached_alpha.string == cached_beta.string

    rendered_alpha = stmt_alpha.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    rendered_beta = stmt_beta.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    assert "JSON_QUERY(`events`.`payload`, '$.alpha')" in rendered_alpha.string
    assert "JSON_QUERY(`events`.`payload`, '$.beta')" in rendered_beta.string

    rendered_idx_0 = select(tbl.c.payload[0]).compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    rendered_idx_1 = select(tbl.c.payload[1]).compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    assert "JSON_QUERY(`events`.`payload`, '$[0]')" in rendered_idx_0.string
    assert "JSON_QUERY(`events`.`payload`, '$[1]')" in rendered_idx_1.string


def test_bigquery_ddl_constraints_binary_literal_and_unqualified_dml() -> None:
    """Verify BigQuery unnamed PKs, omitted CHECK constraints, BYTES % literals, and unqualified DML."""
    dialect = SyncBigQueryDialect()
    tbl = Table(
        "orders",
        MetaData(),
        Column("id", Integer, nullable=False),
        Column("name", String(64)),
        Column("blob", LargeBinary),
        PrimaryKeyConstraint("id", name="pk_orders"),
        CheckConstraint("id > 0", name="ck_orders_positive"),
    )

    ddl_sql = str(CreateTable(tbl).compile(dialect=dialect))
    assert "PRIMARY KEY (`id`) NOT ENFORCED" in ddl_sql
    assert "CONSTRAINT `pk_orders`" not in ddl_sql
    assert "CHECK" not in ddl_sql

    bytes_sql = str(
        select(literal(b"50%", type_=LargeBinary)).compile(dialect=dialect, compile_kwargs={"literal_binds": True})
    )
    assert "b'50%'" in bytes_sql
    assert "b'50%%'" not in bytes_sql

    upd_all = update(tbl).values(name="updated").compile(dialect=dialect)
    assert upd_all.string == "UPDATE `orders` SET `name`=@name WHERE true"

    del_all = delete(tbl).compile(dialect=dialect)
    assert del_all.string == "DELETE FROM `orders` WHERE true"

    col_compiled = tbl.c.id.compile(dialect=dialect, compile_kwargs={"literal_binds": True})
    assert col_compiled.string == "`id`"


@pytest.mark.parametrize(
    ("bad_interval", "expected_exc"),
    [
        (0, ValueError),
        (-5, ValueError),
        (True, TypeError),
        ("2", TypeError),
    ],
)
def test_bigquery_range_partitioning_rejects_invalid_interval(
    bad_interval: Any,
    expected_exc: type[Exception],
) -> None:
    """Verify BigQuery range partitioning rejects non-positive and non-integer interval values."""
    dialect = SyncBigQueryDialect()
    bad_tbl = Table(
        "bad_range",
        MetaData(),
        Column("id", Integer),
        bigquery_range_partitioning={"field": "id", "start": 0, "end": 100, "interval": bad_interval},
    )
    with pytest.raises(expected_exc):
        CreateTable(bad_tbl).compile(dialect=dialect)


def test_bigquery_schemata_region_qualifier_and_scope_validation() -> None:
    """Verify BigQuery get_schema_names emits region-<location> and URL/scope parsers reject invalid paths."""
    dialect = SyncBigQueryDialect()

    class _StubScalars:
        def __init__(self, values: list[str]) -> None:
            self._values = values

        def all(self) -> list[str]:
            return self._values

    class _StubEngine:
        def __init__(self, url_str: str) -> None:
            self.url = make_url(url_str)

    class _StubConnection:
        def __init__(self, url_str: str) -> None:
            self.engine = _StubEngine(url_str)
            self.queries: list[str] = []

        def scalars(self, stmt: Any) -> _StubScalars:
            self.queries.append(str(stmt))
            return _StubScalars(["analytics"])

    default_conn = _StubConnection("bigquery+vtb://analytics-proj/warehouse")
    assert dialect.get_schema_names(cast("Any", default_conn)) == ["analytics"]
    assert "`analytics-proj`.`region-us`.INFORMATION_SCHEMA.SCHEMATA" in default_conn.queries[0]

    eu_conn = _StubConnection("bigquery+vtb://analytics-proj/warehouse?location=europe-west1")
    assert dialect.get_schema_names(cast("Any", eu_conn)) == ["analytics"]
    assert "`analytics-proj`.`region-europe-west1`.INFORMATION_SCHEMA.SCHEMATA" in eu_conn.queries[0]

    invalid_loc_conn = _StubConnection("bigquery+vtb://analytics-proj/warehouse?location=us;DROP")
    with pytest.raises(ValueError, match="Invalid BigQuery location"):
        dialect.get_schema_names(cast("Any", invalid_loc_conn))

    path_only_conn = _StubConnection("bigquery+vtb:///solo-proj")
    assert dialect._get_url_project_dataset(cast("Any", path_only_conn)) == ("solo-proj", None)

    three_part_conn = _StubConnection("bigquery+vtb:///proj/ds/extra")
    with pytest.raises(sa_exc.ArgumentError, match="Invalid BigQuery URL path"):
        dialect._get_url_project_dataset(cast("Any", three_part_conn))

    with pytest.raises(sa_exc.ArgumentError, match="Invalid BigQuery schema identifier"):
        dialect._resolve_bq_scope(cast("Any", default_conn), "proj..dataset")

    with pytest.raises(sa_exc.ArgumentError, match="Invalid BigQuery metadata identifier"):
        clean_bq_scope_part("proj; DROP TABLE")


def _make_databricks_dialect(arraysize: int = 1000) -> SyncDatabricksDialect:
    return SyncDatabricksDialect(arraysize=arraysize, dbapi=cast("Any", StubDBAPI))


def _make_db2_dialect() -> SyncDB2Dialect:
    return SyncDB2Dialect(dbapi=cast("Any", StubQmarkDBAPI))


def _make_sybase_dialect() -> SyncSybaseDialect:
    return SyncSybaseDialect(dbapi=cast("Any", StubQmarkDBAPI))


@pytest.mark.parametrize(
    ("dialect_cls", "expected_driver", "expected_is_async"),
    [
        pytest.param(SyncDatabricksDialect, "vtb", False, id="databricks-sync"),
        pytest.param(AsyncDatabricksDialect, "vtb_async", True, id="databricks-async"),
    ],
)
def test_databricks_dialect_attributes_and_ischema_names(
    dialect_cls: type[Any],
    expected_driver: str,
    expected_is_async: bool,
) -> None:
    """Verify SyncDatabricksDialect and AsyncDatabricksDialect contract flags, compilers, and ischema_names."""
    assert dialect_cls.name == "databricks"
    assert dialect_cls.driver == expected_driver
    assert dialect_cls.is_async is expected_is_async
    assert dialect_cls.paramstyle == "named"
    assert dialect_cls.default_paramstyle == "named"
    assert dialect_cls.positional is False
    assert dialect_cls.supports_statement_cache is True
    assert dialect_cls.supports_alter is True
    assert dialect_cls.supports_comments is True
    assert dialect_cls.supports_sequences is False
    assert dialect_cls.supports_identity_columns is True
    assert dialect_cls.supports_native_boolean is True
    assert dialect_cls.supports_native_decimal is True
    assert dialect_cls.supports_multivalues_insert is True
    assert dialect_cls.postfetch_lastrowid is False
    assert dialect_cls.insert_returning is False
    assert dialect_cls.update_returning is False
    assert dialect_cls.delete_returning is False
    assert dialect_cls._use_null_pool_when_unbrokered is True
    assert dialect_cls.preparer is DatabricksIdentifierPreparer
    assert dialect_cls.statement_compiler is DatabricksCompiler
    assert dialect_cls.ddl_compiler is DatabricksDDLCompiler
    assert dialect_cls.type_compiler_cls is DatabricksTypeCompiler
    assert dialect_cls.execution_ctx_cls is DatabricksExecutionContext
    expected_ischema_keys = {
        "BOOLEAN",
        "TINYINT",
        "BYTE",
        "SMALLINT",
        "SHORT",
        "INT",
        "INTEGER",
        "BIGINT",
        "LONG",
        "FLOAT",
        "REAL",
        "DOUBLE",
        "DECIMAL",
        "STRING",
        "BINARY",
        "DATE",
        "TIMESTAMP",
        "TIMESTAMP_NTZ",
        "VARIANT",
        "VOID",
    }
    assert expected_ischema_keys <= set(dialect_cls.ischema_names)


@pytest.mark.parametrize(
    ("raw_ident", "expected_sql"),
    [
        ("events", "`events`"),
        ("select", "`select`"),
        ("cluster", "`cluster`"),
        ("my`table", "`my``table`"),
        ("a`b`c", "`a``b``c`"),
        (quoted_name("raw_unquoted", quote=False), "raw_unquoted"),
    ],
)
def test_databricks_identifier_preparer_quoting_and_backtick_doubling(
    raw_ident: str,
    expected_sql: str,
) -> None:
    """Verify DatabricksIdentifierPreparer quotes with backticks and doubles embedded backticks."""
    preparer = DatabricksIdentifierPreparer(_make_databricks_dialect())
    assert preparer.quote(raw_ident) == expected_sql


@pytest.mark.parametrize(
    ("schema_name", "expected_sql"),
    [
        ("analytics", "`analytics`"),
        ("main.analytics", "`main`.`analytics`"),
        ("prod_cat.user`schema", "`prod_cat`.`user``schema`"),
        (quoted_name("main.analytics", quote=True), "`main.analytics`"),
        (quoted_name("main.analytics", quote=False), "main.analytics"),
    ],
)
def test_databricks_identifier_preparer_format_schema(
    schema_name: str,
    expected_sql: str,
) -> None:
    """Verify format_schema quotes 1-part and 2-part Unity Catalog schema segments independently."""
    preparer = DatabricksIdentifierPreparer(_make_databricks_dialect())
    assert preparer.format_schema(schema_name) == expected_sql


@pytest.mark.parametrize(
    ("table_name", "schema_name", "expected_sql"),
    [
        ("events", None, "`events`"),
        ("events", "analytics", "`analytics`.`events`"),
        ("events", "main.analytics", "`main`.`analytics`.`events`"),
        ("main.analytics.events", None, "`main`.`analytics`.`events`"),
        ("analytics.events", "main", "`main`.`analytics`.`events`"),
    ],
)
def test_databricks_identifier_preparer_format_table(
    table_name: str,
    schema_name: str | None,
    expected_sql: str,
) -> None:
    """Verify 2-level schema.table and 3-level Unity Catalog catalog.schema.table formatting."""
    preparer = DatabricksIdentifierPreparer(_make_databricks_dialect())
    tbl = Table(table_name, MetaData(), Column("id", BigInteger), schema=schema_name)
    assert preparer.format_table(tbl) == expected_sql


@pytest.mark.parametrize(
    ("bad_table", "bad_schema"),
    [
        ("bad\x00tbl", None),
        ("events", "main..analytics"),
        ("events", "a.b.c"),
        ("a.b.c.d", None),
        (".events", None),
    ],
)
def test_databricks_identifier_preparer_rejects_invalid_identifiers(
    bad_table: str,
    bad_schema: str | None,
) -> None:
    """Verify control characters and malformed dotted Unity Catalog names raise CompileError."""
    preparer = DatabricksIdentifierPreparer(_make_databricks_dialect())
    tbl = Table(bad_table, MetaData(), Column("id", BigInteger), schema=bad_schema)
    with pytest.raises(sa_exc.CompileError):
        preparer.format_table(tbl)


@pytest.mark.parametrize(
    ("sa_type", "expected_sql"),
    [
        (Boolean(), "BOOLEAN"),
        (DATABRICKS_TINYINT(), "TINYINT"),
        (SmallInteger(), "SMALLINT"),
        (Integer(), "INT"),
        (BigInteger(), "BIGINT"),
        (Float(), "FLOAT"),
        (REAL(), "FLOAT"),
        (Float(precision=53), "DOUBLE"),
        (Double(), "DOUBLE"),
        (DOUBLE_PRECISION(), "DOUBLE"),
        (NUMERIC(), "DECIMAL"),
        (NUMERIC(10), "DECIMAL(10)"),
        (DECIMAL(18, 4), "DECIMAL(18, 4)"),
        (String(), "STRING"),
        (Text(), "STRING"),
        (Unicode(), "STRING"),
        (UnicodeText(), "STRING"),
        (Uuid(), "STRING"),
        (VARCHAR(), "STRING"),
        (String(64), "VARCHAR(64)"),
        (CHAR(8), "CHAR(8)"),
        (BINARY(16), "BINARY"),
        (VARBINARY(32), "BINARY"),
        (LargeBinary(), "BINARY"),
        (Date(), "DATE"),
        (Time(), "STRING"),
        (DateTime(), "TIMESTAMP"),
        (TIMESTAMP(), "TIMESTAMP"),
        (TIMESTAMP_NTZ(), "TIMESTAMP_NTZ"),
        (VARIANT(), "VARIANT"),
        (JSON(), "STRING"),
        (ARRAY(String()), "ARRAY<STRING>"),
        (ARRAY(Integer(), dimensions=2), "ARRAY<ARRAY<INT>>"),
        (ARRAY(MAP(String(), BigInteger())), "ARRAY<MAP<STRING, BIGINT>>"),
        (MAP(String(), BigInteger()), "MAP<STRING, BIGINT>"),
    ],
)
def test_databricks_type_compiler_mappings(sa_type: Any, expected_sql: str) -> None:
    """Verify DatabricksTypeCompiler maps SQLAlchemy and Databricks types to Databricks SQL."""
    assert DatabricksTypeCompiler(_make_databricks_dialect()).process(sa_type) == expected_sql


def test_databricks_compiler_named_binds_and_core_encoding_parity() -> None:
    """Verify :name binds match DatabricksCore.encode_parameters_json expectations."""
    dialect = _make_databricks_dialect()
    tbl = Table(
        "events",
        MetaData(),
        Column("id", BigInteger, primary_key=True),
        Column("name", String()),
        schema="main.analytics",
    )
    compiled = (
        select(tbl.c.id)
        .where(
            tbl.c.name == bindparam("event_name", value="signup"),
            tbl.c.id > bindparam("user-id", value=10),
        )
        .compile(dialect=dialect)
    )
    sql = str(compiled)
    assert ":event_name" in sql
    assert ":user_id" in sql
    assert "?" not in sql
    assert compiled.params == {"event_name": "signup", "user_id": 10}
    encoded_raw = DatabricksCore.encode_parameters_json(compiled.params)
    assert encoded_raw is not None
    assert json.loads(encoded_raw) == [
        {"name": "event_name", "type": "STRING", "value": "signup"},
        {"name": "user_id", "type": "BIGINT", "value": "10"},
    ]


@pytest.mark.parametrize(
    ("limit_val", "offset_val", "expected_fragment"),
    [
        (25, None, "LIMIT 25"),
        (25, 10, "LIMIT 25 OFFSET 10"),
        (None, 10, "LIMIT ALL OFFSET 10"),
    ],
)
def test_databricks_compiler_limit_and_offset(
    limit_val: int | None,
    offset_val: int | None,
    expected_fragment: str,
) -> None:
    """Verify LIMIT and OFFSET compilation including LIMIT ALL when OFFSET appears alone."""
    dialect = _make_databricks_dialect()
    tbl = Table("events", MetaData(), Column("id", BigInteger))
    stmt = select(tbl.c.id)
    if limit_val is not None:
        stmt = stmt.limit(limit_val)
    if offset_val is not None:
        stmt = stmt.offset(offset_val)
    sql = str(stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))
    assert expected_fragment in sql
    assert "LIMIT -1" not in sql


def test_databricks_compiler_rlike_now_mod_json_and_insert_without_returning() -> None:
    """Verify RLIKE, CURRENT_TIMESTAMP(), %, get_json_object, and INSERT without RETURNING."""
    dialect = _make_databricks_dialect()
    tbl = Table(
        "events",
        MetaData(),
        Column("id", BigInteger, Identity(), primary_key=True),
        Column("name", String()),
        Column("bucket", Integer()),
        Column("payload", JSON()),
        schema="main.analytics",
    )
    select_sql = str(
        select(
            func.now(),
            tbl.c.bucket % 4,
            tbl.c.payload["actor"],
            tbl.c.payload[0],
            tbl.c.payload[("meta", 0, "count")].as_integer(),
        )
        .where(
            tbl.c.name.regexp_match("^evt_"),
            ~tbl.c.name.regexp_match("test$"),
        )
        .compile(dialect=dialect, compile_kwargs={"literal_binds": True})
    )
    assert "CURRENT_TIMESTAMP()" in select_sql
    assert "`main`.`analytics`.`events`.`bucket` % 4" in select_sql
    assert "get_json_object(`main`.`analytics`.`events`.`payload`, '$.actor')" in select_sql
    assert "get_json_object(`main`.`analytics`.`events`.`payload`, '$[0]')" in select_sql
    assert "CAST(get_json_object(`main`.`analytics`.`events`.`payload`, '$.meta[0].count') AS INT)" in select_sql
    assert "`main`.`analytics`.`events`.`name` RLIKE '^evt_'" in select_sql
    assert "`main`.`analytics`.`events`.`name` NOT RLIKE 'test$'" in select_sql

    insert_sql = str(insert(tbl).values(name="click", bucket=2).compile(dialect=dialect))
    assert insert_sql.startswith("INSERT INTO `main`.`analytics`.`events`")
    assert "VALUES (:name, :bucket)" in insert_sql
    assert "RETURNING" not in insert_sql

    cache_cursor = StubCursor(rows=[('"alice"',), ('"us-east"',)], select_column="VAL")
    cache_engine = Engine(
        StaticPool(cast("Any", lambda: StubConnection(cache_cursor))),
        _make_databricks_dialect(),
        make_url("databricks://"),
    )
    with cache_engine.connect() as conn:
        first_row = conn.execute(select(tbl.c.payload["actor"])).fetchone()
        second_row = conn.execute(select(tbl.c.payload["region"])).fetchone()
    assert first_row == ("alice",)
    assert second_row == ("us-east",)
    assert len(cache_cursor.executed) == 2
    assert cache_cursor.executed[0][0] == cache_cursor.executed[1][0]
    assert list(cache_cursor.executed[0][1].values()) == ["$.actor"]
    assert list(cache_cursor.executed[1][1].values()) == ["$.region"]


def test_databricks_ddl_compiler_delta_identity_constraints_clustering_and_properties() -> None:
    """Verify Delta DDL, IDENTITY, NOT ENFORCED PK/FK, CLUSTER BY, comments, and TBLPROPERTIES."""
    dialect = _make_databricks_dialect()
    metadata = MetaData()
    Table("tenants", metadata, Column("id", BigInteger, primary_key=True), schema="main.analytics")
    events = Table(
        "events",
        metadata,
        Column("id", BigInteger, Identity(), primary_key=True, comment="Surrogate event's ID"),
        Column("tenant_id", BigInteger, ForeignKey("main.analytics.tenants.id"), nullable=False),
        Column("seq", BigInteger, Identity(always=True, start=10, increment=2), nullable=False),
        Column("kind", String(), nullable=False, server_default="page_view"),
        UniqueConstraint("tenant_id", "seq", name="uq_tenant_seq"),
        schema="main.analytics",
        comment="Analytics event stream",
        databricks_cluster_by=("tenant_id", "kind"),
        databricks_tblproperties={"delta.appendOnly": True, "delta.autoOptimize.optimizeWrite": "true"},
    )
    ddl = str(CreateTable(events).compile(dialect=dialect))
    assert "CREATE TABLE `main`.`analytics`.`events`" in ddl
    assert "`id` BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY COMMENT 'Surrogate event\\'s ID'" in ddl
    assert "`seq` BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 2)" in ddl
    assert "`kind` STRING NOT NULL DEFAULT 'page_view'" in ddl
    assert "PRIMARY KEY (`id`) NOT ENFORCED" in ddl
    assert "FOREIGN KEY (`tenant_id`) REFERENCES `main`.`analytics`.`tenants` (`id`) NOT ENFORCED" in ddl
    assert "UNIQUE" not in ddl
    assert "USING DELTA" in ddl
    assert "CLUSTER BY (`tenant_id`, `kind`)" in ddl
    assert "COMMENT 'Analytics event stream'" in ddl
    assert "TBLPROPERTIES ('delta.appendOnly' = 'true', 'delta.autoOptimize.optimizeWrite' = 'true')" in ddl

    custom_table = Table(
        "raw_logs",
        MetaData(),
        Column("id", BigInteger, primary_key=True, autoincrement=True),
        databricks_using="parquet",
        databricks_partitioned_by=["id"],
        databricks_cluster_by="AUTO",
        databricks_location="abfss://logs@acct.dfs.core.windows.net/raw",
    )
    custom_ddl = str(CreateTable(custom_table).compile(dialect=dialect))
    assert "GENERATED BY DEFAULT AS IDENTITY" in custom_ddl
    assert "USING PARQUET" in custom_ddl
    assert "PARTITIONED BY (`id`)" in custom_ddl
    assert "CLUSTER BY AUTO" in custom_ddl
    assert "LOCATION 'abfss://logs@acct.dfs.core.windows.net/raw'" in custom_ddl

    assert str(SetTableComment(events).compile(dialect=dialect)) == (
        "COMMENT ON TABLE `main`.`analytics`.`events` IS 'Analytics event stream'"
    )
    assert str(DropTableComment(events).compile(dialect=dialect)) == (
        "COMMENT ON TABLE `main`.`analytics`.`events` IS NULL"
    )


def test_databricks_ddl_compiler_rejects_invalid_cluster_column() -> None:
    """Verify CLUSTER BY raises NoSuchColumnError for unknown columns."""
    tbl = Table("events", MetaData(), Column("id", BigInteger), databricks_cluster_by=["missing_col"])
    with pytest.raises(sa_exc.NoSuchColumnError):
        str(CreateTable(tbl).compile(dialect=_make_databricks_dialect()))


@pytest.mark.parametrize("bad_using", ["", "   ", "DELTA; DROP TABLE t", "DELTA' OR 1=1", "DELTA PARQUET"])
def test_databricks_ddl_compiler_rejects_invalid_using_format(bad_using: str) -> None:
    """Verify databricks_using rejects characters outside ^[A-Za-z0-9_.]+$ with CompileError."""
    tbl = Table("events", MetaData(), Column("id", BigInteger), databricks_using=bad_using)
    with pytest.raises(sa_exc.CompileError, match="Invalid Databricks USING format"):
        str(CreateTable(tbl).compile(dialect=_make_databricks_dialect()))


@pytest.mark.parametrize(
    ("raw_struct", "expected_fields"),
    [
        ("STRUCT<`a,b`: STRING, `c<d>`: INT>", [("a,b", String), ("c<d>", Integer)]),
        ("STRUCT<`my field` INT, `x(y)` BIGINT>", [("my field", Integer), ("x(y)", BigInteger)]),
        (
            "STRUCT<`a``b,c`: STRING, `nested field` STRUCT<`k:1` INT>>",
            [("a`b,c", String), ("nested field", STRUCT)],
        ),
    ],
)
def test_databricks_struct_backtick_identifiers(
    raw_struct: str,
    expected_fields: list[tuple[str, type[Any]]],
) -> None:
    """Verify STRUCT parsing keeps commas, brackets, spaces, and doubled backticks inside quoted field names."""
    resolved = resolve_databricks_type(SyncDatabricksDialect.ischema_names, raw_struct)
    assert isinstance(resolved, STRUCT)
    assert [name for name, _ in resolved.fields] == [name for name, _ in expected_fields]
    assert all(
        isinstance(actual, expected)
        for (_, actual), (_, expected) in zip(resolved.fields, expected_fields, strict=True)
    )


@pytest.mark.parametrize(
    ("raw_field", "expected"),
    [
        ("`my field` INT", ("my field", "INT")),
        ("`a,b`: STRING", ("a,b", "STRING")),
        ("`a``b`: INT", ("a`b", "INT")),
        ("`a<b,c>` MAP<STRING, INT>", ("a<b,c>", "MAP<STRING, INT>")),
        ("nested STRUCT<a: INT>", ("nested", "STRUCT<a: INT>")),
        ("`unclosed INT", None),
        ("`` INT", None),
    ],
)
def test_databricks_split_struct_field_and_top_level_backticks(
    raw_field: str,
    expected: tuple[str, str] | None,
) -> None:
    """Verify _split_struct_field and _split_top_level_databricks respect backtick-quoted identifiers."""
    assert split_struct_field(raw_field) == expected
    assert split_top_level_databricks("`a,b`: STRING, `c<d>,e` INT, `f``g)h`: BIGINT") == [
        "`a,b`: STRING",
        "`c<d>,e` INT",
        "`f``g)h`: BIGINT",
    ]


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        ("users", "users"),
        ("ALIAS", '"ALIAS"'),
        ("alias", '"alias"'),
        ("audit", '"audit"'),
        ("auxiliary", '"auxiliary"'),
        ("ccsid", '"ccsid"'),
        ("cluster", '"cluster"'),
        ("collection", '"collection"'),
        ("cycle", '"cycle"'),
        ("database", '"database"'),
        ("days", '"days"'),
        ("disallow", '"disallow"'),
        ("editproc", '"editproc"'),
        ("erase", '"erase"'),
        ("fieldproc", '"fieldproc"'),
        ("generated", '"generated"'),
        ("hours", '"hours"'),
        ("locksize", '"locksize"'),
        ("microseconds", '"microseconds"'),
        ("minutes", '"minutes"'),
        ("months", '"months"'),
        ("nocache", '"nocache"'),
        ("nocycle", '"nocycle"'),
        ("nomaxvalue", '"nomaxvalue"'),
        ("nominvalue", '"nominvalue"'),
        ("noorder", '"noorder"'),
        ("optimize", '"optimize"'),
        ("package", '"package"'),
        ("part", '"part"'),
        ("pctfree", '"pctfree"'),
        ("priqty", '"priqty"'),
        ("program", '"program"'),
        ("psid", '"psid"'),
        ("seconds", '"seconds"'),
        ("secqty", '"secqty"'),
        ("security", '"security"'),
        ("stogroup", '"stogroup"'),
        ("subpages", '"subpages"'),
        ("synonym", '"synonym"'),
        ("tablespace", '"tablespace"'),
        ("validproc", '"validproc"'),
        ("years", '"years"'),
        ('col"name', '"col""name"'),
    ],
)
def test_db2_identifier_preparer_quotes_reserved_and_special_identifiers(identifier: str, expected: str) -> None:
    """Verify Db2 LUW reserved words and quote escaping use standard double quotes."""
    assert DB2IdentifierPreparer(_make_db2_dialect()).quote(identifier) == expected


@pytest.mark.parametrize(
    ("sa_type", "expected_sql"),
    [
        (SmallInteger(), "SMALLINT"),
        (Integer(), "INTEGER"),
        (BigInteger(), "BIGINT"),
        (DECIMAL(10, 2), "DECIMAL(10, 2)"),
        (NUMERIC(12, 4), "DECIMAL(12, 4)"),
        (NUMERIC(), "DECIMAL"),
        (REAL(), "REAL"),
        (Float(precision=16), "REAL"),
        (Float(), "DOUBLE"),
        (Double(), "DOUBLE"),
        (DOUBLE_PRECISION(), "DOUBLE"),
        (Boolean(), "BOOLEAN"),
        (CHAR(8), "CHAR(8)"),
        (String(120), "VARCHAR(120)"),
        (String(), "CLOB"),
        (Text(), "CLOB"),
        (CLOB(), "CLOB"),
        (NCHAR(4), "GRAPHIC(4)"),
        (NVARCHAR(64), "VARGRAPHIC(64)"),
        (Unicode(32), "VARGRAPHIC(32)"),
        (Unicode(), "DBCLOB"),
        (UnicodeText(), "DBCLOB"),
        (BINARY(16), "CHAR(16) FOR BIT DATA"),
        (VARBINARY(32), "VARCHAR(32) FOR BIT DATA"),
        (LargeBinary(), "BLOB"),
        (BLOB(2048), "BLOB(2048)"),
        (Date(), "DATE"),
        (Time(), "TIME"),
        (DateTime(), "TIMESTAMP"),
        (DB2_TIMESTAMP(), "TIMESTAMP"),
        (DB2_TIMESTAMP(precision=9), "TIMESTAMP(9)"),
        (DECFLOAT(), "DECFLOAT"),
        (DECFLOAT(16), "DECFLOAT(16)"),
        (DECFLOAT(34), "DECFLOAT(34)"),
        (XML(), "XML"),
        (JSON(), "CLOB"),
        (Uuid(), "CHAR(32)"),
    ],
)
def test_db2_type_compiler_mappings(sa_type: Any, expected_sql: str) -> None:
    """Verify Db2 LUW SQL type compilation across scalar, LOB, temporal, DECFLOAT, XML, and JSON types."""
    assert _make_db2_dialect().type_compiler_instance.process(sa_type) == expected_sql


def test_db2_default_from_and_scalar_functions() -> None:
    """Verify parameterless SELECT without FROM targets SYSIBM.SYSDUMMY1 and compiles NOW/MOD/SEQUENCE."""
    dialect = _make_db2_dialect()
    select_one = select(text("1")).compile(dialect=dialect)
    assert str(select_one) == "SELECT 1 FROM SYSIBM.SYSDUMMY1"
    assert select_one.params == {}
    assert str(select(func.now()).compile(dialect=dialect)) == "SELECT CURRENT TIMESTAMP AS now_1 FROM SYSIBM.SYSDUMMY1"
    assert (
        str(select(SASequence("order_seq").next_value()).compile(dialect=dialect))
        == "SELECT NEXT VALUE FOR order_seq AS next_value_1 FROM SYSIBM.SYSDUMMY1"
    )
    select_lit = select(literal(1)).compile(dialect=dialect)
    assert str(select_lit) == "SELECT ? AS anon_1 FROM SYSIBM.SYSDUMMY1"
    assert select_lit.positiontup == ["param_1"]
    assert select_lit.params == {"param_1": 1}


@pytest.mark.parametrize(
    ("limit_val", "offset_val", "expected_tail", "expected_values"),
    [
        (0, None, "FETCH FIRST ? ROWS ONLY", [0]),
        (5, None, "FETCH FIRST ? ROWS ONLY", [5]),
        (None, 10, "OFFSET ? ROWS", [10]),
        (5, 10, "OFFSET ? ROWS\n FETCH NEXT ? ROWS ONLY", [10, 5]),
    ],
)
def test_db2_limit_and_offset_compilation(
    limit_val: int | None,
    offset_val: int | None,
    expected_tail: str,
    expected_values: list[int],
) -> None:
    """Verify limit_clause emits OFFSET/FETCH FIRST/FETCH NEXT without negative offsets."""
    dialect = _make_db2_dialect()
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))
    stmt = select(items)
    if limit_val is not None:
        stmt = stmt.limit(limit_val)
    if offset_val is not None:
        stmt = stmt.offset(offset_val)
    compiled = stmt.compile(dialect=dialect)
    sql = str(compiled)
    assert "-1" not in sql
    assert expected_tail in sql
    assert compiled.positiontup is not None
    assert [compiled.params[name] for name in compiled.positiontup] == expected_values
    if limit_val == 0 and offset_val is None:
        assert "FETCH FIRST 0 ROWS ONLY" in str(stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))


def test_db2_qmark_positional_ordering_and_mod_binary() -> None:
    """Verify positional ? placeholder ordering matches compiled.params in filter/mod/limit queries."""
    dialect = _make_db2_dialect()
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))
    compiled = (
        select(items.c.id, (items.c.id % 3).label("bucket"))
        .where(items.c.name == "alpha", items.c.id > 4)
        .order_by(items.c.id)
        .offset(2)
        .limit(10)
        .compile(dialect=dialect)
    )
    sql = str(compiled)
    assert "MOD(items.id, ?)" in sql
    assert sql.count("?") == 5
    assert compiled.positiontup is not None
    assert len(compiled.positiontup) == 5
    assert [compiled.params[name] for name in compiled.positiontup] == [3, "alpha", 4, 2, 10]


def test_db2_final_table_returning_and_non_returning_dml() -> None:
    """Verify INSERT/UPDATE wrap RETURNING in FINAL TABLE, DELETE uses OLD TABLE, and outer columns are unqualified."""
    dialect = _make_db2_dialect()
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))
    qualified_items = Table(
        "items",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String(50)),
        schema="app",
    )
    plain_insert = insert(items).values(name="plain").compile(dialect=dialect)
    assert str(plain_insert) == "INSERT INTO items (name) VALUES (?)"
    assert plain_insert.positiontup == ["name"]
    assert plain_insert.params == {"name": "plain"}

    ret_insert = insert(items).values(name="alpha").returning(items.c.id, items.c.name).compile(dialect=dialect)
    assert str(ret_insert) == "SELECT id, name FROM FINAL TABLE (INSERT INTO items (name) VALUES (?))"
    assert ret_insert.positiontup == ["name"]
    assert ret_insert.params == {"name": "alpha"}

    ret_qualified_insert = (
        insert(qualified_items)
        .values(name="alpha")
        .returning(qualified_items.c.id, qualified_items.c.name)
        .compile(dialect=dialect)
    )
    assert str(ret_qualified_insert) == "SELECT id, name FROM FINAL TABLE (INSERT INTO app.items (name) VALUES (?))"

    ret_update = update(items).where(items.c.id == 7).values(name="beta").returning(items.c.id).compile(dialect=dialect)
    assert str(ret_update) == "SELECT id FROM FINAL TABLE (UPDATE items SET name=? WHERE items.id = ?)"
    assert ret_update.positiontup == ["name", "id_1"]
    assert [ret_update.params[key] for key in ret_update.positiontup] == ["beta", 7]

    ret_delete = delete(items).where(items.c.id == 9).returning(items.c.id).compile(dialect=dialect)
    assert str(ret_delete) == "SELECT id FROM OLD TABLE (DELETE FROM items WHERE items.id = ?)"
    assert ret_delete.positiontup == ["id_1"]
    assert ret_delete.params == {"id_1": 9}

    ret_cursor = StubCursor(
        rows=[(7, "alpha")],
        description=[
            ("id", None, None, None, None, None, None),
            ("name", None, None, None, None, None, None),
        ],
    )
    ret_engine = Engine(
        StaticPool(cast("Any", lambda: StubConnection(ret_cursor))),
        _make_db2_dialect(),
        make_url("db2://user@host/db"),
    )
    with ret_engine.connect() as conn:
        row = conn.execute(insert(items).values(name="alpha").returning(items.c.id, items.c.name)).one()
        assert row._mapping[items.c.id] == 7
        assert row._mapping[items.c.name] == "alpha"


def test_db2_ddl_compiler_table_identity_constraints_and_unbounded_keys() -> None:
    """Verify CREATE TABLE compiles identity, constraints, VARCHAR/CLOB/BLOB/DECFLOAT/XML, and key fallbacks."""
    dialect = _make_db2_dialect()
    metadata = MetaData()
    parents = Table(
        "parents",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("code", String(), unique=True),
        Column("ucode", Unicode(), index=True),
        Column("amount", DECFLOAT(34)),
        Column("payload", LargeBinary()),
        Column("body", String()),
        Column("doc", XML()),
        CheckConstraint("id > 0", name="ck_parents_pos"),
    )
    children = Table(
        "children",
        metadata,
        Column("id", Integer, Identity(always=True, start=10, increment=2), primary_key=True),
        Column("parent_id", Integer, nullable=False),
        Column("label", String(64), nullable=False),
        PrimaryKeyConstraint("id", name="pk_children"),
        ForeignKeyConstraint(["parent_id"], ["parents.id"], name="fk_children_parent"),
        UniqueConstraint("label", name="uq_children_label"),
    )
    parents_ddl = str(CreateTable(parents).compile(dialect=dialect))
    assert "id INTEGER NOT NULL GENERATED BY DEFAULT AS IDENTITY" in parents_ddl
    assert "code VARCHAR(32672)" in parents_ddl
    assert "ucode VARGRAPHIC(16336)" in parents_ddl
    assert "amount DECFLOAT(34)" in parents_ddl
    assert "payload BLOB" in parents_ddl
    assert "body CLOB" in parents_ddl
    assert "doc XML" in parents_ddl
    assert "CONSTRAINT ck_parents_pos CHECK (id > 0)" in parents_ddl

    children_ddl = str(CreateTable(children).compile(dialect=dialect))
    assert "id INTEGER NOT NULL GENERATED ALWAYS AS IDENTITY (INCREMENT BY 2 START WITH 10)" in children_ddl
    assert "CONSTRAINT pk_children PRIMARY KEY (id)" in children_ddl
    assert "CONSTRAINT fk_children_parent FOREIGN KEY(parent_id) REFERENCES parents (id)" in children_ddl
    assert "CONSTRAINT uq_children_label UNIQUE (label)" in children_ddl

    fk_table = Table("ref_keys", metadata, Column("code_ref", String(), ForeignKey("parents.code")))
    assert "code_ref VARCHAR(32672)" in str(CreateTable(fk_table).compile(dialect=dialect))


def test_db2_ddl_compiler_sequences_and_alter_column_type() -> None:
    """Verify CREATE/DROP SEQUENCE and ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE compilation."""
    dialect = _make_db2_dialect()
    seq = SASequence("invoice_seq", data_type=BigInteger(), start=100, increment=5)
    assert str(CreateSequence(seq).compile(dialect=dialect)) == (
        "CREATE SEQUENCE invoice_seq AS BIGINT INCREMENT BY 5 START WITH 100"
    )
    assert str(DropSequence(seq).compile(dialect=dialect)) == "DROP SEQUENCE invoice_seq"
    ddl_compiler = DB2DDLCompiler(dialect, cast("Any", None))
    assert (
        ddl_compiler.visit_alter_column(
            SimpleNamespace(table_name="orders", schema="sales", column_name="notes", type_=String(255))
        )
        == "ALTER TABLE sales.orders ALTER COLUMN notes SET DATA TYPE VARCHAR(255)"
    )
    assert (
        ddl_compiler.visit_column_type(
            SimpleNamespace(table_name="orders", schema=None, column_name="alias", type_=DECFLOAT(16))
        )
        == 'ALTER TABLE orders ALTER COLUMN "alias" SET DATA TYPE DECFLOAT(16)'
    )


def test_db2_final_and_old_table_returning_parameter_order() -> None:
    """Verify RETURNING bind parameters precede DML bind parameters in positiontup for FINAL/OLD TABLE."""
    dialect = SyncDB2Dialect()
    tbl = Table(
        "orders",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("code", String(32)),
        Column("qty", Integer),
    )
    compiled_insert = (
        insert(tbl)
        .values(id=1, code="alpha", qty=5)
        .returning(tbl.c.id, literal("inserted-tag").label("tag"))
        .compile(dialect=dialect)
    )
    assert compiled_insert.string.startswith("SELECT ")
    assert "FROM FINAL TABLE (INSERT INTO" in compiled_insert.string
    assert compiled_insert.positiontup is not None
    assert len(compiled_insert.positiontup) == 4
    assert compiled_insert.positiontup[0] == "param_1"

    compiled_update = (
        update(tbl)
        .where(tbl.c.id == 2)
        .values(qty=9)
        .returning(tbl.c.id, literal("updated-tag").label("tag"))
        .compile(dialect=dialect)
    )
    assert "FROM FINAL TABLE (UPDATE" in compiled_update.string
    assert compiled_update.positiontup is not None
    assert len(compiled_update.positiontup) == 3
    assert compiled_update.positiontup[0] == "param_1"

    compiled_delete = (
        delete(tbl)
        .where(tbl.c.id == 3)
        .returning(tbl.c.id, literal("deleted-tag").label("tag"))
        .compile(dialect=dialect)
    )
    assert "FROM OLD TABLE (DELETE" in compiled_delete.string
    assert compiled_delete.positiontup is not None
    assert len(compiled_delete.positiontup) == 2
    assert compiled_delete.positiontup[0] == "param_1"


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        ("orders", "orders"),
        ("COMPUTE", '"COMPUTE"'),
        ("compute", '"compute"'),
        ("HOLDLOCK", '"HOLDLOCK"'),
        ("IDENTITY", '"IDENTITY"'),
        ("NOHOLDLOCK", '"NOHOLDLOCK"'),
        ("OFFSETS", '"OFFSETS"'),
        ("PRINT", '"PRINT"'),
        ("RAISERROR", '"RAISERROR"'),
        ("READTEXT", '"READTEXT"'),
        ("ROWCOUNT", '"ROWCOUNT"'),
        ("TEXTSIZE", '"TEXTSIZE"'),
        ("TRUNCATE", '"TRUNCATE"'),
        ("WRITETEXT", '"WRITETEXT"'),
        ('col"name', '"col""name"'),
    ],
)
def test_sybase_identifier_preparer_quotes_reserved_and_special_identifiers(identifier: str, expected: str) -> None:
    """Verify SAP ASE reserved words, max_identifier_length, and double-quote escaping."""
    preparer = SybaseIdentifierPreparer(_make_sybase_dialect())
    assert preparer.max_identifier_length == 255
    assert preparer.quote(identifier) == expected


def test_sybase_identifier_preparer_supports_brackets_and_schema_qualification() -> None:
    """Verify bracket quoting mode and database.owner schema qualification."""
    dialect = _make_sybase_dialect()
    bracket_preparer = SybaseIdentifierPreparer(dialect, initial_quote="[", final_quote="]")
    assert bracket_preparer.quote("COMPUTE") == "[COMPUTE]"
    assert bracket_preparer.quote("col]name") == "[col]]name]"
    assert bracket_preparer.quote_schema("sales.dbo") == "sales.dbo"
    assert bracket_preparer.quote_schema("sales.compute") == "sales.[compute]"
    assert bracket_preparer.quote_schema("my sales.dbo") == "[my sales].dbo"

    quote_preparer = SybaseIdentifierPreparer(dialect)
    assert quote_preparer.quote_schema("sales.compute") == 'sales."compute"'
    with pytest.raises(sa_exc.CompileError, match="Invalid SAP ASE schema identifier"):
        quote_preparer.quote_schema("a.b.c")


@pytest.mark.parametrize(
    ("sa_type", "expected_sql"),
    [
        (SYBASE_TINYINT(), "TINYINT"),
        (SmallInteger(), "SMALLINT"),
        (Integer(), "INT"),
        (BigInteger(), "BIGINT"),
        (NUMERIC(), "NUMERIC"),
        (NUMERIC(10, 2), "NUMERIC(10, 2)"),
        (DECIMAL(12, 4), "DECIMAL(12, 4)"),
        (REAL(), "REAL"),
        (Float(), "FLOAT"),
        (Float(precision=32), "FLOAT(32)"),
        (Double(), "DOUBLE PRECISION"),
        (DOUBLE_PRECISION(), "DOUBLE PRECISION"),
        (BIT(), "BIT"),
        (Boolean(), "BIT"),
        (CHAR(8), "CHAR(8)"),
        (NCHAR(4), "NCHAR(4)"),
        (UNICHAR(6), "UNICHAR(6)"),
        (String(120), "VARCHAR(120)"),
        (String(), "TEXT"),
        (Text(), "TEXT"),
        (NVARCHAR(64), "NVARCHAR(64)"),
        (UNIVARCHAR(32), "UNIVARCHAR(32)"),
        (Unicode(48), "NVARCHAR(48)"),
        (Unicode(), "UNITEXT"),
        (UnicodeText(), "UNITEXT"),
        (UNITEXT(), "UNITEXT"),
        (BINARY(16), "BINARY(16)"),
        (VARBINARY(32), "VARBINARY(32)"),
        (LargeBinary(), "IMAGE"),
        (IMAGE(), "IMAGE"),
        (Date(), "DATE"),
        (Time(), "TIME"),
        (DateTime(), "DATETIME"),
        (BIGDATETIME(), "BIGDATETIME"),
        (SMALLDATETIME(), "SMALLDATETIME"),
        (MONEY(), "MONEY"),
        (SMALLMONEY(), "SMALLMONEY"),
        (JSON(), "TEXT"),
        (Uuid(), "VARCHAR(36)"),
    ],
)
def test_sybase_type_compiler_mappings(sa_type: Any, expected_sql: str) -> None:
    """Verify SAP ASE SQL type compilation across numeric, boolean, text, binary, temporal, and JSON types."""
    assert _make_sybase_dialect().type_compiler_instance.process(sa_type) == expected_sql


def test_sybase_compiler_top_offset_error_qmark_and_functions() -> None:
    """Verify SELECT TOP, OFFSET CompileError, + concatenation, GETDATE(), length functions, CAST, and ? binds."""
    dialect = _make_sybase_dialect()
    items = Table(
        "items",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String(50)),
        Column("payload", LargeBinary(64)),
    )
    top_stmt = (
        select(
            items.c.id,
            (items.c.name + "-tag").label("tagged"),
            items.c.name.concat("-").concat("sfx").label("tri_concat"),
            func.now().label("ts"),
            func.char_length(items.c.name).label("clen"),
            func.length(items.c.name).label("llen"),
            func.octet_length(items.c.payload).label("blen"),
            sa_cast(items.c.id, String(16)).label("id_str"),
        )
        .distinct()
        .where(items.c.name == "alpha", items.c.id > 3)
        .limit(5)
    )
    compiled = top_stmt.compile(dialect=dialect)
    sql = str(compiled)
    assert sql.startswith("SELECT DISTINCT TOP __[POSTCOMPILE_")
    assert "items.name + ?" in sql
    assert "items.name + ? + ? AS tri_concat" in sql
    assert "||" not in sql
    assert "GETDATE() AS ts" in sql
    assert "CHAR_LENGTH(items.name) AS clen" in sql
    assert "CHAR_LENGTH(items.name) AS llen" in sql
    assert "DATALENGTH(items.payload) AS blen" in sql
    assert "CAST(items.id AS VARCHAR(16)) AS id_str" in sql
    assert sql.count("?") == 5
    assert compiled.positiontup is not None
    assert [compiled.params[name] for name in compiled.positiontup] == [5, "-tag", "-", "sfx", "alpha", 3]

    literal_top_sql = str(top_stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))
    assert literal_top_sql.startswith("SELECT DISTINCT TOP 5 ")

    cache_cursor = StubCursor(rows=[(1,), (2,)], select_column="IDENTITY")
    cache_engine = Engine(
        StaticPool(cast("Any", lambda: StubConnection(cache_cursor))),
        _make_sybase_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )
    with cache_engine.connect() as conn:
        conn.execute(select(items.c.id).limit(5)).fetchall()
        conn.execute(select(items.c.id).limit(20)).fetchall()
    assert cache_cursor.executed[0][0].startswith("SELECT TOP 5 ")
    assert cache_cursor.executed[1][0].startswith("SELECT TOP 20 ")

    with pytest.raises(sa_exc.CompileError, match="OFFSET"):
        select(items.c.id).offset(0).limit(2).compile(dialect=dialect)
    with pytest.raises(sa_exc.CompileError, match="OFFSET"):
        select(items.c.id).offset(5).compile(dialect=dialect)
    with pytest.raises(sa_exc.CompileError, match="OFFSET"):
        select(items.c.id).limit(10).offset(5).compile(dialect=dialect)
    with pytest.raises(sa_exc.CompileError, match="OFFSET"):
        select(items.c.id).offset(bindparam("off", 1)).compile(dialect=dialect)
    with pytest.raises(sa_exc.CompileError, match="non-negative"):
        select(items.c.id).limit(-1).compile(dialect=dialect)


def test_sybase_compiler_dml_qmark_binds() -> None:
    """Verify INSERT/UPDATE/DELETE emit positional ? placeholders matching compiled.positiontup."""
    dialect = _make_sybase_dialect()
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))
    ins = insert(items).values(name="alpha").compile(dialect=dialect)
    assert str(ins) == "INSERT INTO items (name) VALUES (?)"
    assert ins.positiontup == ["name"]
    assert ins.params == {"name": "alpha"}

    upd = update(items).where(items.c.id == 7).values(name="beta").compile(dialect=dialect)
    assert str(upd) == "UPDATE items SET name=? WHERE items.id = ?"
    assert upd.positiontup == ["name", "id_1"]
    assert [upd.params[k] for k in upd.positiontup] == ["beta", 7]

    dlt = delete(items).where(items.c.id == 9).compile(dialect=dialect)
    assert str(dlt) == "DELETE FROM items WHERE items.id = ?"
    assert dlt.positiontup == ["id_1"]
    assert dlt.params == {"id_1": 9}


def test_sybase_ddl_compiler_identity_bit_drop_index_and_alter() -> None:
    """Verify IDENTITY columns, nullable Boolean/BIT safeguards, qualified DROP INDEX, and ALTER TABLE MODIFY/ADD."""
    dialect = _make_sybase_dialect()
    metadata = MetaData()
    orders = Table(
        "orders",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("seq_id", BigInteger, Identity()),
        Column("is_active", Boolean, nullable=False),
        Column("is_opt", Boolean),
        Column("bit_col", BIT(), nullable=True),
        Column("total", MONEY()),
        Column("created_at", BIGDATETIME()),
        Column("notes", UnicodeText()),
        Column("raw_blob", LargeBinary()),
        Column("meta_json", JSON()),
    )
    idx = Index("ix_orders_active", orders.c.is_active)
    ddl_sql = str(CreateTable(orders).compile(dialect=dialect))
    assert "id INT IDENTITY," in ddl_sql
    assert "seq_id BIGINT IDENTITY," in ddl_sql
    assert "IDENTITY NOT NULL" not in ddl_sql
    assert "is_active BIT NOT NULL" in ddl_sql
    assert "is_opt TINYINT NULL" in ddl_sql
    assert "bit_col BIT DEFAULT 0 NOT NULL" in ddl_sql
    assert "BIT NULL" not in ddl_sql
    assert "total MONEY NULL" in ddl_sql
    assert "created_at BIGDATETIME NULL" in ddl_sql
    assert "notes UNITEXT NULL" in ddl_sql
    assert "raw_blob IMAGE NULL" in ddl_sql
    assert "meta_json TEXT NULL" in ddl_sql

    assert str(CreateIndex(idx).compile(dialect=dialect)) == "CREATE INDEX ix_orders_active ON orders (is_active)"
    assert str(DropIndex(idx).compile(dialect=dialect)) == "\nDROP INDEX orders.ix_orders_active"

    schema_tbl = Table("audit_log", metadata, Column("id", Integer), schema="dbo")
    assert str(DropIndex(Index("ix_audit_id", schema_tbl.c.id)).compile(dialect=dialect)) == (
        "\nDROP INDEX dbo.audit_log.ix_audit_id"
    )
    unnamed_idx = Index("tmp_idx", orders.c.total)
    unnamed_idx.name = None
    with pytest.raises(sa_exc.CompileError, match="name"):
        DropIndex(unnamed_idx).compile(dialect=dialect)

    ddl_compiler = SybaseDDLCompiler(dialect, cast("Any", None))
    assert (
        ddl_compiler.visit_alter_column(
            SimpleNamespace(table_name="orders", schema="dbo", column_name="notes", type_=String(255), nullable=False)
        )
        == "ALTER TABLE dbo.orders MODIFY notes VARCHAR(255) NOT NULL"
    )
    assert (
        ddl_compiler.visit_column_type(
            SimpleNamespace(table_name="orders", schema=None, column_name="compute", type_=MONEY())
        )
        == 'ALTER TABLE orders MODIFY "compute" MONEY'
    )
    assert (
        ddl_compiler.visit_add_column(
            SimpleNamespace(table_name="orders", schema=None, column=Column("region", String(32), nullable=False))
        )
        == "ALTER TABLE orders ADD region VARCHAR(32) NOT NULL"
    )
