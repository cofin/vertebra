"""Parameterized SQL, DDL, type, and identifier compilation matrix tests for SQLAlchemy +vtb dialects."""

import subprocess
import sys
import textwrap
from collections.abc import Sequence
from typing import Any, cast

import pytest
from alembic.ddl import impl as alembic_ddl_impl
from alembic.ddl.impl import DefaultImpl
from sqlalchemy import (
    ARRAY,
    JSON,
    REAL,
    TIMESTAMP,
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
from sqlalchemy.engine import make_url
from sqlalchemy.schema import CreateIndex, CreateSequence, CreateTable, DropSequence, DropTable
from sqlalchemy.types import UserDefinedType

from tests.unit.db.adapters.postgres._doubles.ports import (
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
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
    _clean_bq_scope_part,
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
        """
        import sys

        sys.modules["sqlalchemy_bigquery"] = None
        sys.modules["sqlalchemy_bigquery.base"] = None
        sys.modules["google.cloud.sqlalchemy_spanner"] = None

        from sqlalchemy import Column, Integer, MetaData, String, Table, insert, select
        from sqlalchemy.engine.default import DefaultDialect
        from sqlalchemy.schema import CreateTable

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
        _clean_bq_scope_part("proj; DROP TABLE")
