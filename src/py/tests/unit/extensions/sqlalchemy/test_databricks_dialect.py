"""Unit tests for Databricks SQLAlchemy preparer, compilers, reflection, and dialects."""

import json
import os
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import (
    ARRAY,
    BINARY,
    CHAR,
    DECIMAL,
    DOUBLE_PRECISION,
    JSON,
    NUMERIC,
    REAL,
    TIMESTAMP,
    VARBINARY,
    VARCHAR,
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Double,
    Float,
    ForeignKey,
    Identity,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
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
    exc,
    func,
    insert,
    inspect,
    select,
    text,
)
from sqlalchemy.dialects import registry
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool, StaticPool
from sqlalchemy.schema import CreateTable, DropTableComment, SetTableComment
from sqlalchemy.sql.elements import quoted_name
from sqlalchemy.types import NullType

from vertebra._vertebra import ConnectionFailure
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.dbapi import AsyncDBAPIConnection, NotSupportedError, SyncDBAPIConnection
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.broker.transport import BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy.dialects.databricks import (
    MAP,
    STRUCT,
    TIMESTAMP_NTZ,
    TINYINT,
    VARIANT,
    AsyncDatabricksDialect,
    DatabricksCompiler,
    DatabricksDDLCompiler,
    DatabricksExecutionContext,
    DatabricksIdentifierPreparer,
    DatabricksTypeCompiler,
    SyncDatabricksDialect,
    _resolve_databricks_type,
    _split_struct_field,
    _split_top_level_databricks,
)
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import ImproperConfigurationError


class _StubCursor:
    def __init__(
        self,
        rows: list[tuple[Any, ...]] | None = None,
        *,
        lastrowid: int | None = None,
        rowcount: int = 1,
    ) -> None:
        self._rows = list(rows or [])
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self.arraysize = 1
        self.executed: list[tuple[str, Any]] = []

    def execute(self, statement: str, parameters: Any = None) -> None:
        self.executed.append((statement, parameters))
        if statement.strip().upper().startswith("SELECT"):
            self.description = [("VAL", None, None, None, None, None, None)]
        else:
            self.description = None

    def fetchone(self) -> tuple[Any, ...] | None:
        if not self._rows:
            return None
        return self._rows.pop(0)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        return None


class _StubConnection:
    def __init__(self, cursor: _StubCursor, *, mode: str = "rest") -> None:
        self._cursor = cursor
        self.mode = mode
        self.committed = 0
        self.rolled_back = 0

    def cursor(self) -> _StubCursor:
        return self._cursor

    def commit(self) -> None:
        self.committed += 1

    def rollback(self) -> None:
        self.rolled_back += 1

    def close(self) -> None:
        return None


class _StubDBAPI:
    paramstyle = "named"

    class Error(Exception):
        pass


def _make_dialect(arraysize: int = 1000) -> SyncDatabricksDialect:
    return SyncDatabricksDialect(arraysize=arraysize, dbapi=cast("Any", _StubDBAPI))


@pytest.mark.parametrize(
    ("dialect_cls", "expected_driver", "expected_is_async"),
    [
        (SyncDatabricksDialect, "vtb", False),
        (AsyncDatabricksDialect, "vtb_async", True),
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
    preparer = DatabricksIdentifierPreparer(_make_dialect())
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
    preparer = DatabricksIdentifierPreparer(_make_dialect())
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
    preparer = DatabricksIdentifierPreparer(_make_dialect())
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
    preparer = DatabricksIdentifierPreparer(_make_dialect())
    tbl = Table(bad_table, MetaData(), Column("id", BigInteger), schema=bad_schema)
    with pytest.raises(exc.CompileError):
        preparer.format_table(tbl)


@pytest.mark.parametrize(
    ("sa_type", "expected_sql"),
    [
        (Boolean(), "BOOLEAN"),
        (TINYINT(), "TINYINT"),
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
    type_compiler = DatabricksTypeCompiler(_make_dialect())
    assert type_compiler.process(sa_type) == expected_sql


def test_databricks_compiler_named_binds_and_core_encoding_parity() -> None:
    """Verify :name binds match DatabricksCore.encode_parameters_json expectations."""
    dialect = _make_dialect()
    tbl = Table(
        "events",
        MetaData(),
        Column("id", BigInteger, primary_key=True),
        Column("name", String()),
        schema="main.analytics",
    )
    stmt = select(tbl.c.id).where(
        tbl.c.name == bindparam("event_name", value="signup"),
        tbl.c.id > bindparam("user-id", value=10),
    )
    compiled = stmt.compile(dialect=dialect)
    sql = str(compiled)
    assert ":event_name" in sql
    assert ":user_id" in sql
    assert "?" not in sql
    assert compiled.params == {"event_name": "signup", "user_id": 10}

    encoded_raw = DatabricksCore.encode_parameters_json(compiled.params)
    assert encoded_raw is not None
    decoded = json.loads(encoded_raw)
    assert decoded == [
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
    dialect = _make_dialect()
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
    dialect = _make_dialect()
    tbl = Table(
        "events",
        MetaData(),
        Column("id", BigInteger, Identity(), primary_key=True),
        Column("name", String()),
        Column("bucket", Integer()),
        Column("payload", JSON()),
        schema="main.analytics",
    )

    select_stmt = select(
        func.now(),
        tbl.c.bucket % 4,
        tbl.c.payload["actor"],
        tbl.c.payload[0],
        tbl.c.payload[("meta", 0, "count")].as_integer(),
    ).where(
        tbl.c.name.regexp_match("^evt_"),
        ~tbl.c.name.regexp_match("test$"),
    )
    select_sql = str(select_stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))
    assert "CURRENT_TIMESTAMP()" in select_sql
    assert "`main`.`analytics`.`events`.`bucket` % 4" in select_sql
    assert "get_json_object(`main`.`analytics`.`events`.`payload`, '$.actor')" in select_sql
    assert "get_json_object(`main`.`analytics`.`events`.`payload`, '$[0]')" in select_sql
    assert "CAST(get_json_object(`main`.`analytics`.`events`.`payload`, '$.meta[0].count') AS INT)" in select_sql
    assert "`main`.`analytics`.`events`.`name` RLIKE '^evt_'" in select_sql
    assert "`main`.`analytics`.`events`.`name` NOT RLIKE 'test$'" in select_sql

    insert_stmt = insert(tbl).values(name="click", bucket=2)
    insert_compiled = insert_stmt.compile(dialect=dialect)
    insert_sql = str(insert_compiled)
    assert insert_sql.startswith("INSERT INTO `main`.`analytics`.`events`")
    assert "VALUES (:name, :bucket)" in insert_sql
    assert "RETURNING" not in insert_sql

    cache_cursor = _StubCursor(rows=[('"alice"',), ('"us-east"',)])
    cache_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(cache_cursor))),
        _make_dialect(),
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


def test_databricks_ddl_compiler_delta_identity_constraints_clustering_and_properties(
    register_databricks_dialects: None,
) -> None:
    """Verify Delta DDL, IDENTITY, NOT ENFORCED PK/FK, CLUSTER BY, comments, and TBLPROPERTIES."""
    _ = register_databricks_dialects
    dialect = _make_dialect()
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


def test_databricks_ddl_compiler_rejects_invalid_cluster_column(register_databricks_dialects: None) -> None:
    """Verify CLUSTER BY raises NoSuchColumnError for unknown columns."""
    _ = register_databricks_dialects
    dialect = _make_dialect()
    tbl = Table("events", MetaData(), Column("id", BigInteger), databricks_cluster_by=["missing_col"])
    with pytest.raises(exc.NoSuchColumnError):
        str(CreateTable(tbl).compile(dialect=dialect))


@pytest.mark.parametrize("bad_using", ["", "   ", "DELTA; DROP TABLE t", "DELTA' OR 1=1", "DELTA PARQUET"])
def test_databricks_ddl_compiler_rejects_invalid_using_format(
    register_databricks_dialects: None,
    bad_using: str,
) -> None:
    """Verify databricks_using rejects characters outside ^[A-Za-z0-9_.]+$ with CompileError."""
    _ = register_databricks_dialects
    dialect = _make_dialect()
    tbl = Table("events", MetaData(), Column("id", BigInteger), databricks_using=bad_using)
    with pytest.raises(exc.CompileError, match="Invalid Databricks USING format"):
        str(CreateTable(tbl).compile(dialect=dialect))


@pytest.mark.parametrize("mode", ["rest", "thrift"])
def test_databricks_execution_context_pre_exec_and_insert_defaults(mode: str) -> None:
    """Verify DatabricksExecutionContext handles pre_exec and insert defaults in REST and Thrift modes."""
    cursor = _StubCursor(rowcount=1)
    stub_conn = _StubConnection(cursor, mode=mode)
    dialect = _make_dialect(arraysize=250)
    engine = Engine(
        StaticPool(cast("Any", lambda: stub_conn)),
        dialect,
        make_url("databricks://"),
    )

    tbl = Table(
        "items",
        MetaData(),
        Column("id", BigInteger, primary_key=True),
        Column("label", String(), default="default-label"),
        Column("token", String(), default=lambda: "test-token-placeholder"),
    )

    with engine.begin() as conn:
        result = conn.execute(insert(tbl).values(id=1))
        assert result.rowcount == 1

    assert cursor.arraysize == 250
    assert len(cursor.executed) == 1
    executed_sql, executed_params = cursor.executed[0]
    assert "INSERT INTO `items`" in executed_sql
    assert executed_params == {
        "id": 1,
        "label": "default-label",
        "token": "test-token-placeholder",
    }

    ctx = DatabricksExecutionContext.__new__(DatabricksExecutionContext)
    ctx.cursor = cast("Any", SimpleNamespace(lastrowid=None))
    assert ctx.get_lastrowid() == 0
    ctx.cursor = cast("Any", SimpleNamespace(lastrowid=42))
    assert ctx.get_lastrowid() == 42


class _ProtocolFakeDatabricksCursor:
    def __init__(self, driver: "_ProtocolFakeDatabricksDriver") -> None:
        self._driver = driver
        self._rows: list[tuple[Any, ...]] = []
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = 0
        self.lastrowid: int | None = None
        self.arraysize: int = 1

    def execute(self, sql: str, parameters: Any = None) -> None:
        rows, desc = self._driver.execute_with_description(sql, parameters)
        self._rows = list(rows)
        self.description = desc
        self.rowcount = len(self._rows) if desc else 1

    def fetchone(self) -> tuple[Any, ...] | None:
        if not self._rows:
            return None
        return self._rows.pop(0)

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        if size is None:
            size = 1
        out = self._rows[:size]
        self._rows = self._rows[size:]
        return out

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        return None


class _AsyncProtocolFakeDatabricksCursor:
    def __init__(self, sync_cursor: _ProtocolFakeDatabricksCursor) -> None:
        self._cursor = sync_cursor

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount

    @property
    def lastrowid(self) -> int | None:
        return self._cursor.lastrowid

    @property
    def arraysize(self) -> int:
        return self._cursor.arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._cursor.arraysize = value

    async def execute(self, sql: str, parameters: Any = None) -> "_AsyncProtocolFakeDatabricksCursor":
        self._cursor.execute(sql, parameters)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._cursor.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._cursor.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._cursor.fetchall()

    async def close(self) -> None:
        self._cursor.close()


class _ProtocolFakeDatabricksDriver:
    """Protocol-fake synchronous Databricks SQL driver for execution and Unity Catalog reflection."""

    def __init__(
        self,
        *,
        dbr_version: str | None = "15.4.x-scala2.12",
        raise_on_version: bool = False,
        current_schema: str = "default",
        protocol: str = "rest",
    ) -> None:
        self.queries: list[tuple[str, Any]] = []
        self.begins: int = 0
        self.commits: int = 0
        self.rollbacks: int = 0
        self.closed: bool = False
        self.dbr_version = dbr_version
        self.raise_on_version = raise_on_version
        self.current_schema = current_schema
        self.protocol = protocol
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> _ProtocolFakeDatabricksCursor:
        _ = kwargs
        return _ProtocolFakeDatabricksCursor(self)

    @staticmethod
    def _param(parameters: Any, key: str) -> Any:
        if isinstance(parameters, dict):
            return parameters.get(key)
        return None

    @staticmethod
    def _desc(*names: str) -> tuple[tuple[Any, ...], ...]:
        return tuple((name, None, None, None, None, None, None) for name in names)

    def execute_with_description(self, sql: str, parameters: Any = None) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        upper = " ".join(sql.split()).upper()

        if "CURRENT_VERSION().DBR_VERSION" in upper:
            if self.raise_on_version:
                raise RuntimeError("current_version() unavailable on stub")
            return [(self.dbr_version,)], self._desc("dbr_version")

        if "SELECT CURRENT_SCHEMA()" in upper:
            return [(self.current_schema,)], self._desc("current_schema")

        if upper == "SELECT 1":
            return [(1,)], self._desc("col_0")

        if "INFORMATION_SCHEMA.SCHEMATA" in upper:
            if "LIMIT 1" in upper:
                schema_arg = str(self._param(parameters, "schema_name") or "")
                found = [(1,)] if schema_arg in {"default", "analytics"} else []
                return found, self._desc("col_0")
            if "`MAIN`.INFORMATION_SCHEMA.SCHEMATA" in upper:
                return [("analytics",), ("default",), ("staging",)], self._desc("schema_name")
            return [("analytics",), ("default",)], self._desc("schema_name")

        if "INFORMATION_SCHEMA.TABLES" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.TABLES" in upper
            if "SELECT COMMENT" in upper:
                table_arg = str(self._param(parameters, "table_name") or "")
                if is_main and schema_arg == "analytics" and table_arg == "events":
                    return [("Analytics event stream",)], self._desc("comment")
                if not is_main and schema_arg == "default" and table_arg == "items":
                    return [(None,)], self._desc("comment")
                return [], self._desc("comment")
            if "SELECT 1" in upper:
                table_arg = str(self._param(parameters, "table_name") or "")
                exists = (is_main and schema_arg == "analytics" and table_arg in {"events", "tenants"}) or (
                    not is_main and schema_arg == "default" and table_arg in {"items", "active_items"}
                )
                return ([(1,)] if exists else []), self._desc("col_0")
            if is_main and schema_arg == "analytics":
                return [("events",), ("tenants",)], self._desc("table_name")
            if not is_main and schema_arg == "default":
                return [("items",)], self._desc("table_name")
            return [], self._desc("table_name")

        if "INFORMATION_SCHEMA.VIEWS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.VIEWS" in upper
            if "VIEW_DEFINITION" in upper:
                view_arg = str(self._param(parameters, "view_name") or "")
                if is_main and schema_arg == "analytics" and view_arg == "active_events":
                    return [("SELECT id, name FROM `main`.`analytics`.`events`",)], self._desc("view_definition")
                if not is_main and schema_arg == "default" and view_arg == "active_items":
                    return [("SELECT id, name FROM `items`",)], self._desc("view_definition")
                return [], self._desc("view_definition")
            if is_main and schema_arg == "analytics":
                return [("active_events",)], self._desc("table_name")
            if not is_main and schema_arg == "default":
                return [("active_items",)], self._desc("table_name")
            return [], self._desc("table_name")

        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            table_arg = str(self._param(parameters, "table_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.COLUMNS" in upper
            col_desc = self._desc(
                "column_name",
                "data_type",
                "full_data_type",
                "is_nullable",
                "column_default",
                "character_maximum_length",
                "numeric_precision",
                "numeric_scale",
                "is_identity",
                "identity_generation",
                "identity_start",
                "identity_increment",
                "comment",
            )
            if is_main and schema_arg == "analytics" and table_arg == "events":
                rows: list[tuple[Any, ...]] = [
                    ("id", "BIGINT", "BIGINT", "NO", None, None, None, None, "YES", "ALWAYS", 10, 2, "Event ID"),
                    ("tenant_id", "LONG", "LONG", "NO", None, None, None, None, "NO", None, None, None, None),
                    ("flag", "BOOLEAN", "BOOLEAN", "NO", "true", None, None, None, "NO", None, None, None, None),
                    ("tiny_b", "TINYINT", "TINYINT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("byte_b", "BYTE", "BYTE", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("small_s", "SMALLINT", "SMALLINT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("short_s", "SHORT", "SHORT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("count_i", "INT", "INT", "YES", None, None, None, None, "NO", None, None, None, None),
                    (
                        "count_integer",
                        "INTEGER",
                        "INTEGER",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    ("flt", "FLOAT", "FLOAT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("rl", "REAL", "REAL", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("dbl", "DOUBLE", "DOUBLE", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("amount", "DECIMAL", "DECIMAL(18, 4)", "NO", "0", None, 18, 4, "NO", None, None, None, None),
                    ("label", "STRING", "STRING", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("raw_bytes", "BINARY", "BINARY", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("event_date", "DATE", "DATE", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("event_ts", "TIMESTAMP", "TIMESTAMP", "YES", None, None, None, None, "NO", None, None, None, None),
                    (
                        "event_ntz",
                        "TIMESTAMP_NTZ",
                        "TIMESTAMP_NTZ",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    ("payload", "VARIANT", "VARIANT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("empty_col", "VOID", "VOID", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("tags", "ARRAY", "ARRAY<STRING>", "YES", None, None, None, None, "NO", None, None, None, None),
                    (
                        "attrs",
                        "MAP",
                        "MAP<STRING, BIGINT>",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    (
                        "profile",
                        "STRUCT",
                        "STRUCT<id: BIGINT, tags: ARRAY<STRING>, meta: MAP<STRING, DECIMAL(10, 2)>, nested: STRUCT<`a:b`: INT>>",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    ("bare_struct", "STRUCT", "STRUCT", "YES", None, None, None, None, "NO", None, None, None, None),
                ]
                return rows, col_desc
            if not is_main and schema_arg == "default" and table_arg == "items":
                return [
                    ("id", "BIGINT", "BIGINT", "NO", None, None, None, None, "YES", "BY DEFAULT", 1, 1, None),
                    ("name", "STRING", "STRING", "YES", None, None, None, None, "NO", None, None, None, None),
                ], col_desc
            return [], col_desc

        if "INFORMATION_SCHEMA.TABLE_CONSTRAINTS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            table_arg = str(self._param(parameters, "table_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.TABLE_CONSTRAINTS" in upper
            if is_main and schema_arg == "analytics" and table_arg == "events":
                return [("pk_events", "id")], self._desc("constraint_name", "column_name")
            if not is_main and schema_arg == "default" and table_arg == "items":
                return [("pk_items", "id")], self._desc("constraint_name", "column_name")
            return [], self._desc("constraint_name", "column_name")

        if "INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            table_arg = str(self._param(parameters, "table_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS" in upper
            fk_desc = self._desc(
                "constraint_name",
                "column_name",
                "table_catalog",
                "referred_catalog",
                "referred_schema",
                "referred_table",
                "referred_column",
            )
            if is_main and schema_arg == "analytics" and table_arg == "events":
                return [("fk_events_tenant", "tenant_id", "main", "main", "analytics", "tenants", "id")], fk_desc
            if not is_main and schema_arg == "default" and table_arg == "items":
                return [
                    ("fk_items_self", "parent_id", "main", "main", "default", "items", "id"),
                    ("fk_items_analytics", "event_id", "main", "main", "analytics", "events", "id"),
                    ("fk_items_other_cat", "ext_id", "main", "other_cat", "shared", "external_refs", "id"),
                ], fk_desc
            return [], fk_desc

        if upper.startswith(("INSERT ", "UPDATE ", "DELETE ")):
            return [], None

        return list(self.rows), self._desc("id", "name")

    def execute(self, sql: str, parameters: Any = None) -> int:
        self.queries.append((sql, parameters))
        return 1

    def begin(self) -> None:
        if self.protocol == "rest":
            msg = "Databricks transactions are not supported in stateless 'rest' mode"
            raise NotSupportedError(msg)
        self.begins += 1

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class _AsyncProtocolFakeDatabricksDriver:
    """Protocol-fake asynchronous Databricks SQL driver delegating to _ProtocolFakeDatabricksDriver."""

    def __init__(
        self,
        *,
        dbr_version: str | None = "15.4.x-scala2.12",
        raise_on_version: bool = False,
        current_schema: str = "default",
        protocol: str = "rest",
    ) -> None:
        self.sync_delegate = _ProtocolFakeDatabricksDriver(
            dbr_version=dbr_version,
            raise_on_version=raise_on_version,
            current_schema=current_schema,
            protocol=protocol,
        )
        self.closed: bool = False

    def cursor(self, **kwargs: Any) -> _AsyncProtocolFakeDatabricksCursor:
        _ = kwargs
        return _AsyncProtocolFakeDatabricksCursor(self.sync_delegate.cursor())

    @property
    def queries(self) -> list[tuple[str, Any]]:
        return self.sync_delegate.queries

    @property
    def begins(self) -> int:
        return self.sync_delegate.begins

    @property
    def commits(self) -> int:
        return self.sync_delegate.commits

    @property
    def rollbacks(self) -> int:
        return self.sync_delegate.rollbacks

    async def execute_with_description(self, sql: str, parameters: Any = None) -> tuple[list[tuple[Any, ...]], Any]:
        return self.sync_delegate.execute_with_description(sql, parameters)

    async def execute(self, sql: str, parameters: Any = None) -> int:
        return self.sync_delegate.execute(sql, parameters)

    async def begin(self) -> None:
        self.sync_delegate.begin()

    async def commit(self) -> None:
        self.sync_delegate.commit()

    async def rollback(self) -> None:
        self.sync_delegate.rollback()

    async def close(self) -> None:
        self.closed = True
        self.sync_delegate.close()


class _DatabricksProtocolError(Exception):
    """Test exception carrying optional SQLSTATE and HTTP/vendor status attributes."""

    def __init__(
        self,
        message: str,
        *,
        sqlstate: str | None = None,
        http_status: int | None = None,
        vendor_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        if http_status is not None:
            self.http_status = http_status
        if vendor_code is not None:
            self.vendor_code = vendor_code


class _BrokenStrDatabricksError(Exception):
    """Exception whose __str__ fails to verify is_disconnect never raises."""

    def __str__(self) -> str:
        raise RuntimeError("broken string formatting")


@pytest.fixture
def register_databricks_dialects(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register databricks, databricks+vtb, and databricks+vtb_async temporarily for engine and DDL tests."""
    if "databricks" not in registry.impls:
        monkeypatch.setitem(registry.impls, "databricks", lambda: SyncDatabricksDialect)
    for suffix, cls_name in (
        ("vtb", "SyncDatabricksDialect"),
        ("vertebra", "SyncDatabricksDialect"),
        ("vtb_async", "AsyncDatabricksDialect"),
        ("vertebra_async", "AsyncDatabricksDialect"),
    ):
        key = f"databricks.{suffix}"
        if key not in registry.impls:
            monkeypatch.setitem(
                registry.impls,
                key,
                lambda name=cls_name: globals()[name],
            )


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_databricks_engine_execution_ping_rollback_and_version(
    register_databricks_dialects: None,
    asynchronous: bool,
) -> None:
    """Verify SyncDatabricksDialect and AsyncDatabricksDialect execute SELECT/:name INSERT, ping, and rollback."""
    _ = register_databricks_dialects
    items = Table("items", MetaData(), Column("id", BigInteger, primary_key=True), Column("name", String()))
    dsn_sync = "databricks+vtb://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    dsn_async = "databricks+vtb_async://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"

    if asynchronous:
        async_driver = _AsyncProtocolFakeDatabricksDriver(protocol="thrift")
        async_engine = create_async_engine(
            dsn_async,
            async_creator=lambda: AsyncDBAPIConnection(dsn_async, driver=async_driver),
        )
        try:
            assert isinstance(async_engine.dialect, AsyncDatabricksDialect)
            assert async_engine.dialect.positional is False
            assert async_engine.dialect.paramstyle == "named"
            assert async_engine.pool.__class__ is NullPool
            async with async_engine.connect() as aconn:
                rows = (
                    await aconn.execute(select(items).where(items.c.id == bindparam("item_id", value=1)))
                ).fetchall()
                assert rows == [(1, "alpha")]
                assert async_engine.dialect.server_version_info == (15, 4)
                assert async_engine.dialect.default_schema_name == "default"
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                await aconn.execute(insert(items).values(id=2, name="beta"))
                await aconn.rollback()
            assert async_driver.rollbacks >= 1
            assert any(
                "INSERT INTO `items`" in sql and params == {"id": 2, "name": "beta"}
                for sql, params in async_driver.queries
            )
            assert any(sql == "SELECT 1" for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeDatabricksDriver(protocol="thrift")
    sync_engine = create_engine(
        dsn_sync,
        creator=lambda: SyncDBAPIConnection(dsn_sync, driver=sync_driver),
    )
    try:
        assert isinstance(sync_engine.dialect, SyncDatabricksDialect)
        assert sync_engine.dialect.positional is False
        assert sync_engine.dialect.paramstyle == "named"
        assert sync_engine.pool.__class__ is NullPool
        with sync_engine.connect() as conn:
            rows = conn.execute(select(items).where(items.c.id == bindparam("item_id", value=1))).fetchall()
            assert rows == [(1, "alpha")]
            assert sync_engine.dialect.server_version_info == (15, 4)
            assert sync_engine.dialect.default_schema_name == "default"
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            conn.execute(insert(items).values(id=2, name="beta"))
            conn.rollback()
        assert sync_driver.rollbacks >= 1
        assert any(
            "INSERT INTO `items`" in sql and params == {"id": 2, "name": "beta"} for sql, params in sync_driver.queries
        )
        assert any(sql == "SELECT 1" for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("driver_kwargs", "expected_version"),
    [
        ({"dbr_version": "15.4.x-scala2.12"}, (15, 4)),
        ({"dbr_version": "14.3.2"}, (14, 3, 2)),
        ({"dbr_version": None}, None),
        ({"raise_on_version": True}, None),
    ],
)
def test_databricks_server_version_info_and_fallback(
    register_databricks_dialects: None,
    driver_kwargs: dict[str, Any],
    expected_version: tuple[int, ...] | None,
) -> None:
    """Verify server_version_info parses current_version().dbr_version and falls back safely to None."""
    _ = register_databricks_dialects
    dsn = "databricks+vtb://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    driver = _ProtocolFakeDatabricksDriver(**driver_kwargs)
    engine = create_engine(dsn, creator=lambda: SyncDBAPIConnection(dsn, driver=driver, autocommit=True))
    try:
        with engine.connect():
            assert engine.dialect.server_version_info == expected_version
    finally:
        engine.dispose()


@pytest.mark.anyio
async def test_databricks_unity_catalog_reflection_two_and_three_part(
    register_databricks_dialects: None,
) -> None:
    """Verify active INFORMATION_SCHEMA and 3-part catalog.schema reflection across sync and async dialects."""
    _ = register_databricks_dialects
    dsn_sync = "databricks+vtb://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    dsn_async = "databricks+vtb_async://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    sync_driver = _ProtocolFakeDatabricksDriver()
    sync_engine = create_engine(
        dsn_sync, creator=lambda: SyncDBAPIConnection(dsn_sync, driver=sync_driver, autocommit=True)
    )
    try:
        inspector = inspect(sync_engine)
        assert inspector.default_schema_name == "default"
        assert inspector.get_schema_names() == ["analytics", "default"]
        assert inspector.has_schema("analytics") is True
        assert inspector.has_schema("missing_schema") is False

        assert inspector.get_table_names() == ["items"]
        assert inspector.get_view_names() == ["active_items"]
        assert inspector.get_view_definition("active_items") == "SELECT id, name FROM `items`"
        assert inspector.has_table("items") is True
        assert inspector.has_table("missing_tbl") is False
        assert inspector.get_table_comment("items") == {"text": None}
        assert inspector.get_indexes("items") == []
        assert inspector.get_pk_constraint("items") == {"constrained_columns": ["id"], "name": "pk_items"}
        assert inspector.get_foreign_keys("items") == [
            {
                "name": "fk_items_self",
                "constrained_columns": ["parent_id"],
                "referred_schema": None,
                "referred_table": "items",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_analytics",
                "constrained_columns": ["event_id"],
                "referred_schema": "analytics",
                "referred_table": "events",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_other_cat",
                "constrained_columns": ["ext_id"],
                "referred_schema": "other_cat.shared",
                "referred_table": "external_refs",
                "referred_columns": ["id"],
            },
        ]
        assert inspector.get_foreign_keys("items", schema="default") == [
            {
                "name": "fk_items_self",
                "constrained_columns": ["parent_id"],
                "referred_schema": "default",
                "referred_table": "items",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_analytics",
                "constrained_columns": ["event_id"],
                "referred_schema": "analytics",
                "referred_table": "events",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_other_cat",
                "constrained_columns": ["ext_id"],
                "referred_schema": "other_cat.shared",
                "referred_table": "external_refs",
                "referred_columns": ["id"],
            },
        ]

        assert inspector.get_table_names(schema="main.analytics") == ["events", "tenants"]
        assert any("`main`.INFORMATION_SCHEMA.TABLES" in sql for sql, _ in sync_driver.queries)
        assert inspector.get_view_names(schema="main.analytics") == ["active_events"]
        assert inspector.get_view_definition("active_events", schema="main.analytics") == (
            "SELECT id, name FROM `main`.`analytics`.`events`"
        )
        assert inspector.has_table("events", schema="main.analytics") is True
        assert inspector.get_table_comment("events", schema="main.analytics") == {"text": "Analytics event stream"}
        assert inspector.get_indexes("events", schema="main.analytics") == []
        assert inspector.get_unique_constraints("events", schema="main.analytics") == []
        assert inspector.get_check_constraints("events", schema="main.analytics") == []

        cols = inspector.get_columns("events", schema="main.analytics")
        col_map = {col["name"]: col for col in cols}
        assert isinstance(col_map["id"]["type"], BigInteger)
        assert col_map["id"].get("autoincrement") is True
        id_identity = col_map["id"].get("identity")
        assert id_identity is not None
        assert id_identity["always"] is True
        assert id_identity["start"] == 10
        assert id_identity["increment"] == 2
        assert col_map["id"].get("comment") == "Event ID"
        assert isinstance(col_map["tenant_id"]["type"], BigInteger)
        assert isinstance(col_map["flag"]["type"], Boolean)
        assert isinstance(col_map["tiny_b"]["type"], TINYINT)
        assert isinstance(col_map["byte_b"]["type"], TINYINT)
        assert isinstance(col_map["small_s"]["type"], SmallInteger)
        assert isinstance(col_map["short_s"]["type"], SmallInteger)
        assert isinstance(col_map["count_i"]["type"], Integer)
        assert isinstance(col_map["count_integer"]["type"], Integer)
        assert isinstance(col_map["flt"]["type"], Float)
        assert isinstance(col_map["rl"]["type"], REAL)
        assert isinstance(col_map["dbl"]["type"], Double)
        assert isinstance(col_map["amount"]["type"], Numeric)
        assert col_map["amount"]["type"].precision == 18
        assert col_map["amount"]["type"].scale == 4
        assert isinstance(col_map["label"]["type"], String)
        assert isinstance(col_map["raw_bytes"]["type"], LargeBinary)
        assert isinstance(col_map["event_date"]["type"], Date)
        assert isinstance(col_map["event_ts"]["type"], TIMESTAMP)
        assert isinstance(col_map["event_ntz"]["type"], TIMESTAMP_NTZ)
        assert isinstance(col_map["payload"]["type"], VARIANT)
        assert isinstance(col_map["empty_col"]["type"], NullType)
        assert isinstance(col_map["tags"]["type"], ARRAY)
        assert isinstance(col_map["attrs"]["type"], MAP)
        profile_type = col_map["profile"]["type"]
        assert isinstance(profile_type, STRUCT)
        assert [name for name, _ in profile_type.fields] == ["id", "tags", "meta", "nested"]
        assert isinstance(profile_type.fields[0][1], BigInteger)
        assert isinstance(profile_type.fields[1][1], ARRAY)
        assert isinstance(profile_type.fields[2][1], MAP)
        assert isinstance(profile_type.fields[3][1], STRUCT)
        assert profile_type.fields[3][1].fields[0][0] == "a:b"
        assert isinstance(profile_type.fields[3][1].fields[0][1], Integer)
        bare_struct_type = col_map["bare_struct"]["type"]
        assert isinstance(bare_struct_type, STRUCT)
        assert bare_struct_type.fields == ()
        type_compiler = DatabricksTypeCompiler(sync_engine.dialect)
        assert type_compiler.process(profile_type) == (
            "STRUCT<`id`: BIGINT, `tags`: ARRAY<STRING>, `meta`: MAP<STRING, DECIMAL(10, 2)>, "
            "`nested`: STRUCT<`a:b`: INT>>"
        )

        assert inspector.get_pk_constraint("events", schema="main.analytics") == {
            "constrained_columns": ["id"],
            "name": "pk_events",
        }
        assert inspector.get_foreign_keys("events", schema="main.analytics") == [
            {
                "name": "fk_events_tenant",
                "constrained_columns": ["tenant_id"],
                "referred_schema": "main.analytics",
                "referred_table": "tenants",
                "referred_columns": ["id"],
            }
        ]

        with pytest.raises(exc.NoSuchTableError):
            inspector.get_columns("missing_tbl", schema="main.analytics")
        with pytest.raises(exc.NoSuchTableError):
            inspector.get_indexes("missing_tbl", schema="main.analytics")
        with pytest.raises(exc.NoSuchTableError):
            inspector.get_view_definition("missing_view", schema="main.analytics")
    finally:
        sync_engine.dispose()

    async_driver = _AsyncProtocolFakeDatabricksDriver()
    async_engine = create_async_engine(
        dsn_async,
        async_creator=lambda: AsyncDBAPIConnection(dsn_async, driver=async_driver, autocommit=True),
    )
    try:
        async with async_engine.connect() as aconn:
            tables = await aconn.run_sync(lambda sc: inspect(sc).get_table_names(schema="main.analytics"))
            assert tables == ["events", "tenants"]
    finally:
        await async_engine.dispose()


@pytest.mark.parametrize(
    ("scheme", "dialect_cls", "broker_base"),
    [
        ("databricks+vtb", SyncDatabricksDialect, SyncBrokerPool),
        ("databricks+vtb_async", AsyncDatabricksDialect, AsyncBrokerPool),
    ],
)
def test_databricks_pool_selection_and_connect_args(
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    dialect_cls: type[Any],
    broker_base: type[SyncBrokerPool],
) -> None:
    """Verify Databricks dialects default to NullPool and select bound Sync/AsyncBrokerPool when ?broker=true."""
    base_url = f"{scheme}://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/analytics"
    assert dialect_cls.get_pool_class(make_url(base_url)) is NullPool
    assert dialect_cls.get_pool_class(make_url(f"{base_url}?shm_broker=true")) is NullPool

    dialect = dialect_cls(dbapi=cast("Any", _StubDBAPI))
    args, kwargs = dialect.create_connect_args(make_url(f"{base_url}?shm_broker=true"))
    assert args == []
    assert "shm_broker" not in kwargs["url"]
    assert kwargs.get("autocommit") is True

    _, rest_explicit_kwargs = dialect.create_connect_args(make_url(f"{base_url}?protocol=rest"))
    assert rest_explicit_kwargs.get("autocommit") is True

    _, warehouse_kwargs = dialect.create_connect_args(make_url(f"{base_url}?http_path=/sql/1.0/warehouses/abc123"))
    assert warehouse_kwargs.get("autocommit") is True

    _, thrift_kwargs = dialect.create_connect_args(make_url(f"{base_url}?protocol=thrift"))
    assert "autocommit" not in thrift_kwargs

    _, thrift_path_kwargs = dialect.create_connect_args(make_url(f"{base_url}?http_path=/sql/protocolv1/o/123/456"))
    assert "autocommit" not in thrift_path_kwargs

    _, explicit_autocommit_kwargs = dialect.create_connect_args(make_url(f"{base_url}?autocommit=false"))
    assert "autocommit" not in explicit_autocommit_kwargs

    fake_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: fake_broker))
        for query_param in ("broker=true", "broker_pool=true"):
            bound_cls = dialect_cls.get_pool_class(make_url(f"{base_url}?{query_param}"))
            assert issubclass(bound_cls, broker_base)
            assert bound_cls._bound_broker is fake_broker

        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: None))
        with pytest.raises(ImproperConfigurationError, match="default broker"):
            dialect_cls.get_pool_class(make_url(f"{base_url}?broker=true"))
    finally:
        fake_broker.close()


@pytest.mark.anyio
async def test_databricks_rest_autocommit_default_avoids_begin_error_while_thrift_begins(
    register_databricks_dialects: None,
) -> None:
    """Verify REST mode defaults to autocommit=True (no NotSupportedError on begin) while Thrift retains transactions."""
    _ = register_databricks_dialects
    rest_dsn = "databricks+vtb://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    rest_driver = _ProtocolFakeDatabricksDriver(protocol="rest")
    rest_dialect = SyncDatabricksDialect(dbapi=cast("Any", _StubDBAPI))
    _, rest_kwargs = rest_dialect.create_connect_args(make_url(rest_dsn))
    assert rest_kwargs.get("autocommit") is True

    rest_conn = SyncDBAPIConnection(rest_kwargs["url"], driver=rest_driver, autocommit=rest_kwargs.get("autocommit"))
    rest_conn.begin()
    assert rest_driver.begins == 0
    rest_conn.close()

    rest_tx_conn = SyncDBAPIConnection(
        rest_dsn, driver=_ProtocolFakeDatabricksDriver(protocol="rest"), autocommit=False
    )
    with pytest.raises(NotSupportedError, match="stateless 'rest' mode"):
        rest_tx_conn.begin()
    rest_tx_conn.close()

    thrift_dsn = f"{rest_dsn}?protocol=thrift"
    thrift_driver = _ProtocolFakeDatabricksDriver(protocol="thrift")
    _, thrift_kwargs = rest_dialect.create_connect_args(make_url(thrift_dsn))
    assert "autocommit" not in thrift_kwargs
    thrift_conn = SyncDBAPIConnection(
        thrift_kwargs["url"], driver=thrift_driver, autocommit=thrift_kwargs.get("autocommit")
    )
    thrift_conn.begin()
    assert thrift_driver.begins == 1
    thrift_conn.close()

    async_rest_dsn = "databricks+vtb_async://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    async_rest_driver = _AsyncProtocolFakeDatabricksDriver(protocol="rest")
    async_dialect = AsyncDatabricksDialect(dbapi=cast("Any", _StubDBAPI))
    _, async_rest_kwargs = async_dialect.create_connect_args(make_url(async_rest_dsn))
    assert async_rest_kwargs.get("autocommit") is True
    async_rest_conn = AsyncDBAPIConnection(
        async_rest_kwargs["url"],
        driver=async_rest_driver,
        autocommit=async_rest_kwargs.get("autocommit"),
    )
    await async_rest_conn.begin()
    assert async_rest_driver.begins == 0
    await async_rest_conn.close()


@pytest.mark.parametrize(
    ("exc_factory", "closed_conn", "expected"),
    [
        (lambda: ConnectionFailure("network dropped"), False, True),
        (
            lambda: exc.OperationalError("SELECT 1", {}, cast("Any", ConnectionFailure("transport lost"))),
            False,
            True,
        ),
        (lambda: _DatabricksProtocolError("connection link failure", sqlstate="08001"), False, True),
        (lambda: _DatabricksProtocolError("connection failure", sqlstate="08006"), False, True),
        (lambda: _DatabricksProtocolError("communication link failure", sqlstate="08S01"), False, True),
        (
            lambda: _DatabricksProtocolError("Databricks API error (HTTP 502): Bad Gateway", http_status=502),
            False,
            True,
        ),
        (lambda: _DatabricksProtocolError("Databricks API error (HTTP 503): Service Unavailable"), False, True),
        (lambda: _DatabricksProtocolError("Gateway timeout", http_status=504), False, True),
        (lambda: _DatabricksProtocolError("Databricks Thrift error: transport closed"), False, True),
        (lambda: _DatabricksProtocolError("TTransportException: Thrift transport closed"), False, True),
        (lambda: _DatabricksProtocolError("HTTP transport error: connection reset by peer"), False, True),
        (lambda: _DatabricksProtocolError("Databricks client is closed"), False, True),
        (
            lambda: exc.OperationalError(
                "SELECT 1",
                {},
                cast("Any", _DatabricksProtocolError("Thrift transport closed")),
            ),
            False,
            True,
        ),
        (lambda: _DatabricksProtocolError("query cancelled", sqlstate="57014"), False, False),
        (lambda: _DatabricksProtocolError("deadlock", sqlstate="40001"), False, False),
        (lambda: _DatabricksProtocolError("unauthorized", http_status=401), False, False),
        (lambda: _DatabricksProtocolError("forbidden", http_status=403), False, False),
        (lambda: _DatabricksProtocolError("syntax error", http_status=400, sqlstate="42601"), False, False),
        (lambda: _DatabricksProtocolError("connection dropped"), True, True),
        (lambda: _BrokenStrDatabricksError(), False, False),
    ],
)
@pytest.mark.parametrize("dialect_cls", [SyncDatabricksDialect, AsyncDatabricksDialect])
def test_databricks_is_disconnect_classification(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed_conn: bool,
    expected: bool,
) -> None:
    """Verify Databricks disconnect classification for 08* SQLSTATEs, HTTP 502/503/504, and Thrift transport errors."""
    dialect = dialect_cls(dbapi=cast("Any", _StubDBAPI))
    conn = SimpleNamespace(closed=closed_conn)
    assert dialect.is_disconnect(exc_factory(), connection=conn) is expected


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
    resolved = _resolve_databricks_type(SyncDatabricksDialect.ischema_names, raw_struct)
    assert isinstance(resolved, STRUCT)
    assert [name for name, _ in resolved.fields] == [name for name, _ in expected_fields]
    for (_, actual_type), (_, expected_cls) in zip(resolved.fields, expected_fields, strict=True):
        assert isinstance(actual_type, expected_cls)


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
    assert _split_struct_field(raw_field) == expected
    assert _split_top_level_databricks("`a,b`: STRING, `c<d>,e` INT, `f``g)h`: BIGINT") == [
        "`a,b`: STRING",
        "`c<d>,e` INT",
        "`f``g)h`: BIGINT",
    ]


@pytest.mark.skipif(
    os.environ.get("VERTEBRA_LIVE_DATABRICKS") != "1",
    reason="Live Databricks verification requires VERTEBRA_LIVE_DATABRICKS=1 (Refs #412)",
)
def test_databricks_live_warehouse_roundtrip(register_databricks_dialects: None) -> None:
    """Verify live Databricks SQL Warehouse execution and Unity Catalog reflection when opted in (Refs #412)."""
    _ = register_databricks_dialects
    dsn = os.environ.get(
        "VERTEBRA_DATABRICKS_URL",
        "databricks+vtb://token:test-token-placeholder@127.0.0.1:443/main/default",
    )
    engine = create_engine(dsn)
    try:
        with engine.connect() as conn:
            assert conn.scalar(text("SELECT 1")) == 1
            assert conn.connection.dbapi_connection is not None
            assert engine.dialect.do_ping(conn.connection.dbapi_connection) is True
            inspector = inspect(engine)
            assert isinstance(inspector.get_schema_names(), list)
    finally:
        engine.dispose()
