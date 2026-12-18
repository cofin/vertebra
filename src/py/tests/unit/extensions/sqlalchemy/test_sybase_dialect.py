"""Unit tests for SAP ASE / Sybase SQLAlchemy compilers, reflection, and dialects."""

import os
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import (
    BINARY,
    CHAR,
    DECIMAL,
    DOUBLE_PRECISION,
    NCHAR,
    NUMERIC,
    NVARCHAR,
    REAL,
    VARBINARY,
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Double,
    Float,
    Identity,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    SmallInteger,
    String,
    Table,
    Text,
    Time,
    Unicode,
    UnicodeText,
    Uuid,
    bindparam,
    create_engine,
    delete,
    exc,
    func,
    insert,
    inspect,
    select,
    text,
    update,
)
from sqlalchemy import cast as sa_cast
from sqlalchemy.dialects import registry
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.exc import ArgumentError, NoSuchTableError, OperationalError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool, QueuePool, StaticPool
from sqlalchemy.schema import CreateIndex, CreateTable, DropIndex
from sqlalchemy.types import JSON

from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.broker.transport import BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy.dialects.sybase import (
    BIGDATETIME,
    BIT,
    IMAGE,
    MONEY,
    SMALLDATETIME,
    SMALLMONEY,
    TINYINT,
    UNICHAR,
    UNITEXT,
    UNIVARCHAR,
    AsyncSybaseDialect,
    SybaseDDLCompiler,
    SybaseIdentifierPreparer,
    SyncSybaseDialect,
)
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import ImproperConfigurationError


class _StubCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None, *, lastrowid: int | None = None) -> None:
        self._rows = list(rows or [])
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = 1
        self.lastrowid = lastrowid
        self.executed: list[tuple[str, Any]] = []

    def execute(self, statement: str, parameters: Any = None) -> None:
        self.executed.append((statement, parameters))
        if statement.strip().upper().startswith("SELECT"):
            self.description = [("IDENTITY", None, None, None, None, None, None)]
        else:
            self.description = None

    def executemany(self, statement: str, seq_of_parameters: Any) -> None:
        self.executed.append((statement, list(seq_of_parameters)))
        self.description = None
        self.rowcount = len(list(seq_of_parameters))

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
    def __init__(self, cursor: _StubCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _StubCursor:
        return self._cursor

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


class _StubDBAPI:
    paramstyle = "qmark"

    class Error(Exception):
        pass


def _make_dialect() -> SyncSybaseDialect:
    return SyncSybaseDialect(dbapi=cast("Any", _StubDBAPI))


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
    preparer = SybaseIdentifierPreparer(_make_dialect())
    assert preparer.max_identifier_length == 255
    assert preparer.quote(identifier) == expected


def test_sybase_identifier_preparer_supports_brackets_and_schema_qualification() -> None:
    """Verify bracket quoting mode and database.owner schema qualification."""
    dialect = _make_dialect()
    bracket_preparer = SybaseIdentifierPreparer(dialect, initial_quote="[", final_quote="]")
    assert bracket_preparer.quote("COMPUTE") == "[COMPUTE]"
    assert bracket_preparer.quote("col]name") == "[col]]name]"
    assert bracket_preparer.quote_schema("sales.dbo") == "sales.dbo"
    assert bracket_preparer.quote_schema("sales.compute") == "sales.[compute]"
    assert bracket_preparer.quote_schema("my sales.dbo") == "[my sales].dbo"

    quote_preparer = SybaseIdentifierPreparer(dialect)
    assert quote_preparer.quote_schema("sales.compute") == 'sales."compute"'
    with pytest.raises(exc.CompileError, match="Invalid SAP ASE schema identifier"):
        quote_preparer.quote_schema("a.b.c")


@pytest.mark.parametrize(
    ("sa_type", "expected_sql"),
    [
        (TINYINT(), "TINYINT"),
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
    dialect = _make_dialect()
    assert dialect.type_compiler_instance.process(sa_type) == expected_sql


def test_sybase_compiler_top_offset_error_qmark_and_functions() -> None:
    """Verify SELECT TOP, OFFSET CompileError, + concatenation, GETDATE(), length functions, CAST, and ? binds."""
    dialect = _make_dialect()
    metadata = MetaData()
    items = Table(
        "items",
        metadata,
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

    cache_cursor = _StubCursor(rows=[(1,), (2,)])
    cache_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(cache_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )
    with cache_engine.connect() as conn:
        conn.execute(select(items.c.id).limit(5)).fetchall()
        conn.execute(select(items.c.id).limit(20)).fetchall()
    assert cache_cursor.executed[0][0].startswith("SELECT TOP 5 ")
    assert cache_cursor.executed[1][0].startswith("SELECT TOP 20 ")

    with pytest.raises(exc.CompileError, match="OFFSET"):
        select(items.c.id).offset(0).limit(2).compile(dialect=dialect)

    with pytest.raises(exc.CompileError, match="OFFSET"):
        select(items.c.id).offset(5).compile(dialect=dialect)

    with pytest.raises(exc.CompileError, match="OFFSET"):
        select(items.c.id).limit(10).offset(5).compile(dialect=dialect)

    with pytest.raises(exc.CompileError, match="OFFSET"):
        select(items.c.id).offset(bindparam("off", 1)).compile(dialect=dialect)

    with pytest.raises(exc.CompileError, match="non-negative"):
        select(items.c.id).limit(-1).compile(dialect=dialect)


def test_sybase_compiler_dml_qmark_binds() -> None:
    """Verify INSERT/UPDATE/DELETE emit positional ? placeholders matching compiled.positiontup."""
    dialect = _make_dialect()
    metadata = MetaData()
    items = Table("items", metadata, Column("id", Integer, primary_key=True), Column("name", String(50)))

    ins = insert(items).values(name="alpha").compile(dialect=dialect)
    assert str(ins) == "INSERT INTO items (name) VALUES (?)"
    assert ins.positiontup == ["name"]
    assert ins.params == {"name": "alpha"}

    upd = update(items).where(items.c.id == 7).values(name="beta").compile(dialect=dialect)
    assert str(upd) == "UPDATE items SET name=? WHERE items.id = ?"
    assert upd.positiontup == ["name", "id_1"]
    assert upd.positiontup is not None
    assert [upd.params[k] for k in upd.positiontup] == ["beta", 7]

    dlt = delete(items).where(items.c.id == 9).compile(dialect=dialect)
    assert str(dlt) == "DELETE FROM items WHERE items.id = ?"
    assert dlt.positiontup == ["id_1"]
    assert dlt.params == {"id_1": 9}


def test_sybase_ddl_compiler_identity_bit_drop_index_and_alter() -> None:
    """Verify IDENTITY columns, nullable Boolean/BIT safeguards, qualified DROP INDEX, and ALTER TABLE MODIFY/ADD."""
    dialect = _make_dialect()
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
    assert "id INT IDENTITY NOT NULL" in ddl_sql
    assert "seq_id BIGINT IDENTITY NOT NULL" in ddl_sql
    assert "is_active BIT NOT NULL" in ddl_sql
    assert "is_opt TINYINT NULL" in ddl_sql
    assert "bit_col BIT DEFAULT 0 NOT NULL" in ddl_sql
    assert "BIT NULL" not in ddl_sql
    assert "total MONEY NULL" in ddl_sql
    assert "created_at BIGDATETIME NULL" in ddl_sql
    assert "notes UNITEXT NULL" in ddl_sql
    assert "raw_blob IMAGE NULL" in ddl_sql
    assert "meta_json TEXT NULL" in ddl_sql

    create_idx_sql = str(CreateIndex(idx).compile(dialect=dialect))
    assert create_idx_sql == "CREATE INDEX ix_orders_active ON orders (is_active)"

    drop_idx_sql = str(DropIndex(idx).compile(dialect=dialect))
    assert drop_idx_sql == "\nDROP INDEX orders.ix_orders_active"

    schema_tbl = Table("audit_log", metadata, Column("id", Integer), schema="dbo")
    schema_idx = Index("ix_audit_id", schema_tbl.c.id)
    assert str(DropIndex(schema_idx).compile(dialect=dialect)) == "\nDROP INDEX dbo.audit_log.ix_audit_id"

    unnamed_idx = Index("tmp_idx", orders.c.total)
    unnamed_idx.name = None
    with pytest.raises(exc.CompileError, match="name"):
        DropIndex(unnamed_idx).compile(dialect=dialect)

    ddl_compiler = SybaseDDLCompiler(dialect, cast("Any", None))
    alter_sql = ddl_compiler.visit_alter_column(
        SimpleNamespace(table_name="orders", schema="dbo", column_name="notes", type_=String(255), nullable=False)
    )
    assert alter_sql == "ALTER TABLE dbo.orders MODIFY notes VARCHAR(255) NOT NULL"

    col_type_sql = ddl_compiler.visit_column_type(
        SimpleNamespace(table_name="orders", schema=None, column_name="compute", type_=MONEY())
    )
    assert col_type_sql == 'ALTER TABLE orders MODIFY "compute" MONEY'

    add_sql = ddl_compiler.visit_add_column(
        SimpleNamespace(table_name="orders", schema=None, column=Column("region", String(32), nullable=False))
    )
    assert add_sql == "ALTER TABLE orders ADD region VARCHAR(32) NOT NULL"


def test_sybase_execution_context_identity_postfetch() -> None:
    """Verify SybaseExecutionContext fetches SELECT @@identity only on implicit-PK inserts without cursor.lastrowid."""
    metadata = MetaData()
    items = Table("items", metadata, Column("id", Integer, primary_key=True), Column("name", String(50)))

    fallback_cursor = _StubCursor(rows=[(Decimal("42"),)], lastrowid=None)
    fallback_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(fallback_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )

    with fallback_engine.connect() as conn:
        result = conn.execute(insert(items).values(name="widget"))
        assert result.inserted_primary_key == (42,)
        assert result.rowcount == 1

    assert fallback_cursor.executed == [
        ("INSERT INTO items (name) VALUES (?)", ("widget",)),
        ("SELECT @@identity", ()),
    ]

    direct_cursor = _StubCursor(lastrowid=17)
    direct_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(direct_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )

    with direct_engine.connect() as conn:
        result = conn.execute(insert(items).values(name="gadget"))
        assert result.inserted_primary_key == (17,)

    assert direct_cursor.executed == [("INSERT INTO items (name) VALUES (?)", ("gadget",))]

    explicit_cursor = _StubCursor(rows=[(99,)], lastrowid=None)
    explicit_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(explicit_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )

    with explicit_engine.connect() as conn:
        result = conn.execute(insert(items).values(id=5, name="explicit"))
        assert result.inserted_primary_key == (5,)

    assert explicit_cursor.executed == [("INSERT INTO items (id, name) VALUES (?, ?)", (5, "explicit"))]

    non_insert_cursor = _StubCursor(rows=[(1, "alpha")], lastrowid=None)
    non_insert_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(non_insert_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )

    with non_insert_engine.connect() as conn:
        conn.execute(update(items).where(items.c.id == 1).values(name="updated"))
        conn.execute(delete(items).where(items.c.id == 1))
        conn.execute(select(items.c.id, items.c.name))

    assert [stmt for stmt, _ in non_insert_cursor.executed] == [
        "UPDATE items SET name=? WHERE items.id = ?",
        "DELETE FROM items WHERE items.id = ?",
        "SELECT items.id, items.name \nFROM items",
    ]

    bulk_cursor = _StubCursor(rows=[(77,)], lastrowid=None)
    bulk_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(bulk_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )
    with bulk_engine.connect() as conn:
        conn.execute(insert(items), [{"name": "one"}, {"name": "two"}])
    assert bulk_cursor.executed == [("INSERT INTO items (name) VALUES (?)", [("one",), ("two",)])]

    composite_items = Table(
        "composite_items",
        MetaData(),
        Column("tenant_id", Integer, primary_key=True, autoincrement=False),
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("name", String(50)),
    )
    comp_cursor = _StubCursor(rows=[(Decimal("88"),)], lastrowid=None)
    comp_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(comp_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )
    with comp_engine.connect() as conn:
        comp_res = conn.execute(insert(composite_items).values(tenant_id=10, name="comp"))
        assert comp_res.inserted_primary_key == (10, 88)
    assert comp_cursor.executed == [
        ("INSERT INTO composite_items (tenant_id, name) VALUES (?, ?)", (10, "comp")),
        ("SELECT @@identity", ()),
    ]

    comp_explicit_cursor = _StubCursor(rows=[(Decimal("99"),)], lastrowid=None)
    comp_explicit_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(comp_explicit_cursor))),
        _make_dialect(),
        make_url("sybase://sa@127.0.0.1:5000/master"),
    )
    with comp_explicit_engine.connect() as conn:
        comp_exp_res = conn.execute(insert(composite_items).values(tenant_id=10, id=7, name="explicit"))
        assert comp_exp_res.inserted_primary_key == (10, 7)
    assert comp_explicit_cursor.executed == [
        ("INSERT INTO composite_items (tenant_id, id, name) VALUES (?, ?, ?)", (10, 7, "explicit")),
    ]


class _ProtocolFakeSybaseCursor:
    def __init__(self, driver: "_ProtocolFakeSybaseDriver") -> None:
        self._driver = driver
        self._rows: list[tuple[Any, ...]] = []
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = 0
        self.lastrowid: int | None = None

    def execute(self, sql: str, parameters: Any = ()) -> None:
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


class _AsyncProtocolFakeSybaseCursor:
    def __init__(self, sync_cursor: _ProtocolFakeSybaseCursor) -> None:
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

    async def execute(self, sql: str, parameters: Any = ()) -> "_AsyncProtocolFakeSybaseCursor":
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


class _ProtocolFakeSybaseDriver:
    """Protocol-fake synchronous SAP ASE driver supporting execution, @@identity, isolation, and catalog reflection."""

    def __init__(
        self,
        *,
        version_banner: Any = "Adaptive Server Enterprise/16.0.4/EBF 30456 SMP/P/x86_64/64-bit",
        raise_on_version: bool = False,
        server_version_info: Any = None,
    ) -> None:
        self.queries: list[tuple[str, Any]] = []
        self.commits: int = 0
        self.rollbacks: int = 0
        self.closed: bool = False
        self.current_isolation: int = 1
        self.next_identity: int = 100
        self.version_banner = version_banner
        self.raise_on_version = raise_on_version
        if server_version_info is not None:
            self.server_version_info = server_version_info
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> _ProtocolFakeSybaseCursor:
        _ = kwargs
        return _ProtocolFakeSybaseCursor(self)

    def _param(self, parameters: Any, index: int) -> Any:
        if isinstance(parameters, (list, tuple)) and len(parameters) > index:
            return parameters[index]
        return None

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        upper = " ".join(sql.split()).upper()

        if "SELECT @@VERSION" in upper:
            if self.raise_on_version:
                raise RuntimeError("@@version unavailable on stub")
            return [(self.version_banner,)], (("version", None, None, None, None, None, None),)

        if "SELECT @@IDENTITY" in upper:
            return [(Decimal(self.next_identity),)], (("identity", None, None, None, None, None, None),)

        if "SELECT @@ISOLATION" in upper:
            return [(self.current_isolation,)], (("isolation", None, None, None, None, None, None),)

        if upper.startswith("SET TRANSACTION ISOLATION LEVEL "):
            self.current_isolation = int(upper.rsplit(" ", 1)[-1].strip())
            return [], None

        if upper == "SELECT 1":
            return [(1,)], (("col_0", None, None, None, None, None, None),)

        if "FROM SYSUSERS" in upper and "SYSOBJECTS" not in upper:
            return [("dbo",), ("sales",)], (("name", None, None, None, None, None, None),)

        if "FROM SYSOBJECTS AS O JOIN SYSUSERS AS U" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            if "O.TYPE IN ('U', 'V')" in upper:
                table_arg = str(self._param(parameters, 1) or "")
                exists = schema_arg == "sales" and table_arg in {"orders", "customers", "active_orders"}
                return ([(1,)] if exists else []), (("col_0", None, None, None, None, None, None),)
            if "O.TYPE = 'V'" in upper:
                views = [("active_orders",)] if schema_arg == "sales" else []
                return views, (("name", None, None, None, None, None, None),)
            tables = [("customers",), ("orders",)] if schema_arg == "sales" else []
            return tables, (("name", None, None, None, None, None, None),)

        if "FROM SYSCOMMENTS AS C JOIN SYSOBJECTS AS O" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            view_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "sales" and view_arg == "active_orders":
                return [
                    ("SELECT id, total ",),
                    ("FROM sales.orders WHERE is_active = 1",),
                ], (("text", None, None, None, None, None, None),)
            return [], (("text", None, None, None, None, None, None),)

        if "FROM SYSCOLUMNS AS C JOIN SYSOBJECTS AS O" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "sales" and table_arg == "orders":
                col_rows: list[tuple[Any, ...]] = [
                    ("id", "int", 4, 0, 0, 128, None),
                    ("customer_id", "int", 4, 0, 0, 0, None),
                    ("total", "numeric", 9, 12, 2, 0, "DEFAULT 0.00"),
                    ("tag", "univarchar", 64, 0, 0, 8, None),
                    ("is_active", "bit", 1, 0, 0, 0, "DEFAULT 1"),
                    ("amount", "money", 8, 0, 0, 8, None),
                    ("created_at", "bigdatetime", 8, 0, 0, 0, None),
                    ("notes", "unitext", 16, 0, 0, 8, None),
                    ("payload", "image", 16, 0, 0, 8, None),
                ]
                return col_rows, (
                    ("name", None, None, None, None, None, None),
                    ("type_name", None, None, None, None, None, None),
                    ("length", None, None, None, None, None, None),
                    ("prec", None, None, None, None, None, None),
                    ("scale", None, None, None, None, None, None),
                    ("status", None, None, None, None, None, None),
                    ("default_text", None, None, None, None, None, None),
                )
            return [], (
                ("name", None, None, None, None, None, None),
                ("type_name", None, None, None, None, None, None),
                ("length", None, None, None, None, None, None),
                ("prec", None, None, None, None, None, None),
                ("scale", None, None, None, None, None, None),
                ("status", None, None, None, None, None, None),
                ("default_text", None, None, None, None, None, None),
            )

        if "FROM SYSINDEXES AS I" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "sales" and table_arg == "orders":
                idx_rows: list[tuple[Any, ...]] = [
                    ("pk_orders", 1, 2050, 1, 2),
                    ("uq_orders_tag", 2, 2, 1, 2),
                    ("ix_orders_cust_created", 3, 0, 3, 0),
                ]
                return idx_rows, (
                    ("name", None, None, None, None, None, None),
                    ("indid", None, None, None, None, None, None),
                    ("status", None, None, None, None, None, None),
                    ("keycnt", None, None, None, None, None, None),
                    ("status2", None, None, None, None, None, None),
                )
            return [], (
                ("name", None, None, None, None, None, None),
                ("indid", None, None, None, None, None, None),
                ("status", None, None, None, None, None, None),
                ("keycnt", None, None, None, None, None, None),
                ("status2", None, None, None, None, None, None),
            )

        if "SELECT INDEX_COL(" in upper:
            table_arg = str(self._param(parameters, 0) or "")
            indid = self._param(parameters, 1)
            key_num = self._param(parameters, 2)
            schema_arg = str(self._param(parameters, 3) or "")
            idx_map: dict[tuple[str, str, int, int], str] = {
                ("sales", "orders", 1, 1): "id",
                ("sales", "orders", 2, 1): "tag",
                ("sales", "orders", 3, 1): "customer_id",
                ("sales", "orders", 3, 2): "created_at",
            }
            col_name = idx_map.get((schema_arg, table_arg, int(indid), int(key_num)))
            return ([(col_name,)] if col_name is not None else [(None,)]), (
                ("col_0", None, None, None, None, None, None),
            )

        if "FROM SYSREFERENCES AS R" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "sales" and table_arg == "orders":
                fk_row: tuple[Any, ...] = (
                    "fk_orders_customer",
                    "customers",
                    "sales",
                    1,
                    101,
                    102,
                    2,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    1,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                )
                return [fk_row], tuple((f"col_{i}", None, None, None, None, None, None) for i in range(38))
            return [], tuple((f"col_{i}", None, None, None, None, None, None) for i in range(38))

        if "SELECT C.COLID, C.NAME FROM SYSCOLUMNS AS C WHERE C.ID =" in upper:
            obj_id = int(self._param(parameters, 0) or 0)
            col_maps: dict[int, list[tuple[int, str]]] = {
                101: [(1, "id"), (2, "customer_id")],
                102: [(1, "id"), (2, "email")],
            }
            return col_maps.get(obj_id, []), (
                ("colid", None, None, None, None, None, None),
                ("name", None, None, None, None, None, None),
            )

        if "FROM SYSCONSTRAINTS AS C" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "sales" and table_arg == "orders":
                return [
                    ("ck_orders_total", "CHECK (total >= "),
                    ("ck_orders_total", "0)"),
                ], (
                    ("name", None, None, None, None, None, None),
                    ("text", None, None, None, None, None, None),
                )
            return [], (
                ("name", None, None, None, None, None, None),
                ("text", None, None, None, None, None, None),
            )

        if upper.startswith("INSERT "):
            self.next_identity += 1
            return [], None

        if upper.startswith(("UPDATE ", "DELETE ")):
            return [], None

        return list(self.rows), (
            ("id", None, None, None, None, None, None),
            ("name", None, None, None, None, None, None),
        )

    def execute(self, sql: str, parameters: Any = ()) -> int:
        self.queries.append((sql, parameters))
        return 1

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class _AsyncProtocolFakeSybaseDriver:
    """Protocol-fake asynchronous SAP ASE driver delegating to _ProtocolFakeSybaseDriver."""

    def __init__(
        self,
        *,
        version_banner: Any = "Adaptive Server Enterprise/16.0.4/EBF 30456 SMP/P/x86_64/64-bit",
        raise_on_version: bool = False,
        server_version_info: Any = None,
    ) -> None:
        self.sync_delegate = _ProtocolFakeSybaseDriver(
            version_banner=version_banner,
            raise_on_version=raise_on_version,
            server_version_info=server_version_info,
        )
        self.closed: bool = False

    def cursor(self, **kwargs: Any) -> _AsyncProtocolFakeSybaseCursor:
        _ = kwargs
        return _AsyncProtocolFakeSybaseCursor(self.sync_delegate.cursor())

    @property
    def queries(self) -> list[tuple[str, Any]]:
        return self.sync_delegate.queries

    @property
    def commits(self) -> int:
        return self.sync_delegate.commits

    @property
    def rollbacks(self) -> int:
        return self.sync_delegate.rollbacks

    @property
    def current_isolation(self) -> int:
        return self.sync_delegate.current_isolation

    @property
    def server_version_info(self) -> Any:
        return getattr(self.sync_delegate, "server_version_info", None)

    async def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        return self.sync_delegate.execute_with_description(sql, parameters)

    async def execute(self, sql: str, parameters: Any = ()) -> int:
        return self.sync_delegate.execute(sql, parameters)

    async def commit(self) -> None:
        self.sync_delegate.commit()

    async def rollback(self) -> None:
        self.sync_delegate.rollback()

    async def close(self) -> None:
        self.closed = True
        self.sync_delegate.close()


class _SybaseProtocolError(Exception):
    """Test exception carrying optional SQLSTATE and Sybase vendor_code attributes."""

    def __init__(
        self,
        message: str,
        *,
        sqlstate: str | None = None,
        vendor_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        if vendor_code is not None:
            self.vendor_code = vendor_code


class _BrokenStrSybaseError(Exception):
    """Exception whose __str__ raises to verify is_disconnect never propagates formatting errors."""

    def __str__(self) -> str:
        raise RuntimeError("broken string formatting")


@pytest.fixture
def register_sybase_dialects(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register sybase+vtb and sybase+vtb_async temporarily for engine creation tests."""
    for suffix, cls_name in (
        ("vtb", "SyncSybaseDialect"),
        ("vertebra", "SyncSybaseDialect"),
        ("vtb_async", "AsyncSybaseDialect"),
        ("vertebra_async", "AsyncSybaseDialect"),
    ):
        key = f"sybase.{suffix}"
        if key not in registry.impls:
            monkeypatch.setitem(
                registry.impls,
                key,
                lambda name=cls_name: globals()[name],
            )


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_sybase_engine_execution_identity_ping_and_transactions(
    register_sybase_dialects: None,
    asynchronous: bool,
) -> None:
    """Verify SyncSybaseDialect and AsyncSybaseDialect execute SELECT/INSERT+identity, commit/rollback, and ping."""
    _ = register_sybase_dialects
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))

    if asynchronous:
        async_driver = _AsyncProtocolFakeSybaseDriver()
        async_engine = create_async_engine(
            "sybase+vtb_async://sa:test-token-placeholder@127.0.0.1:5000/master",
            async_creator=lambda: AsyncDBAPIConnection(
                "sybase+vtb_async://sa:test-token-placeholder@127.0.0.1:5000/master",
                driver=async_driver,
            ),
        )
        try:
            assert isinstance(async_engine.dialect, AsyncSybaseDialect)
            assert async_engine.dialect.name == "sybase"
            assert async_engine.dialect.driver == "vtb_async"
            assert async_engine.dialect.positional is True
            assert async_engine.dialect.paramstyle == "qmark"
            async with async_engine.connect() as aconn:
                rows = (await aconn.execute(select(items).where(items.c.id == 1))).fetchall()
                assert rows == [(1, "alpha")]
                assert async_engine.dialect.server_version_info == (16, 0, 4)
                assert async_engine.dialect.default_schema_name == "dbo"
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                ins_res = await aconn.execute(insert(items).values(name="beta"))
                assert ins_res.inserted_primary_key == (101,)
                await aconn.commit()
                await aconn.execute(insert(items).values(name="gamma"))
                await aconn.rollback()
            assert async_driver.commits >= 1
            assert async_driver.rollbacks >= 1
            assert any("INSERT INTO items" in sql and params == ("beta",) for sql, params in async_driver.queries)
            assert any("SELECT @@identity" in sql for sql, _ in async_driver.queries)
            assert any(sql == "SELECT 1" for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeSybaseDriver()
    sync_engine = create_engine(
        "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
            driver=sync_driver,
        ),
    )
    try:
        assert isinstance(sync_engine.dialect, SyncSybaseDialect)
        assert sync_engine.dialect.name == "sybase"
        assert sync_engine.dialect.driver == "vtb"
        assert sync_engine.dialect.positional is True
        assert sync_engine.dialect.paramstyle == "qmark"
        with sync_engine.connect() as conn:
            rows = conn.execute(select(items).where(items.c.id == 1)).fetchall()
            assert rows == [(1, "alpha")]
            assert sync_engine.dialect.server_version_info == (16, 0, 4)
            assert sync_engine.dialect.default_schema_name == "dbo"
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            ins_res = conn.execute(insert(items).values(name="beta"))
            assert ins_res.inserted_primary_key == (101,)
            conn.commit()
            conn.execute(insert(items).values(name="gamma"))
            conn.rollback()
        assert sync_driver.commits >= 1
        assert sync_driver.rollbacks >= 1
        assert any("INSERT INTO items" in sql and params == ("beta",) for sql, params in sync_driver.queries)
        assert any("SELECT @@identity" in sql for sql, _ in sync_driver.queries)
        assert any(sql == "SELECT 1" for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("driver_kwargs", "expected_version"),
    [
        ({"server_version_info": (16, 0, 4, 2)}, (16, 0, 4, 2)),
        ({"version_banner": "Adaptive Server Enterprise/16.0.4/EBF 30456"}, (16, 0, 4)),
        ({"version_banner": "Adaptive Server Enterprise/15.7/EBF 24645 SMP"}, (15, 7)),
        ({"version_banner": "Non-ASE Stub Banner 9.9"}, (16, 0, 0)),
        ({"version_banner": None}, (16, 0, 0)),
        ({"server_version_info": ("bad", "tuple"), "version_banner": "not-ase"}, (16, 0, 0)),
        ({"raise_on_version": True}, (16, 0, 0)),
    ],
)
def test_sybase_server_version_info_detection_and_fallback(
    register_sybase_dialects: None,
    driver_kwargs: dict[str, Any],
    expected_version: tuple[int, ...],
) -> None:
    """Verify server_version_info parses driver metadata and @@version safely, defaulting to (16, 0, 0)."""
    _ = register_sybase_dialects
    driver = _ProtocolFakeSybaseDriver(**driver_kwargs)
    engine = create_engine(
        "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
            driver=driver,
        ),
    )
    try:
        with engine.connect():
            assert engine.dialect.server_version_info == expected_version
    finally:
        engine.dispose()


def test_sybase_catalog_reflection(register_sybase_dialects: None) -> None:
    """Verify SAP ASE catalog reflection across sysusers, sysobjects, syscomments, syscolumns, sysindexes, and sysreferences."""
    _ = register_sybase_dialects
    driver = _ProtocolFakeSybaseDriver()
    engine = create_engine(
        "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
            driver=driver,
        ),
    )
    try:
        inspector = inspect(engine)
        assert inspector.get_schema_names() == ["dbo", "sales"]
        assert inspector.get_table_names(schema="sales") == ["customers", "orders"]
        assert inspector.get_view_names(schema="sales") == ["active_orders"]
        assert inspector.has_table("orders", schema="sales") is True
        assert inspector.has_table("active_orders", schema="sales") is True
        assert inspector.has_table("missing_tbl", schema="sales") is False
        assert inspector.get_view_definition("active_orders", schema="sales") == (
            "SELECT id, total FROM sales.orders WHERE is_active = 1"
        )

        columns = inspector.get_columns("orders", schema="sales")
        assert [col["name"] for col in columns] == [
            "id",
            "customer_id",
            "total",
            "tag",
            "is_active",
            "amount",
            "created_at",
            "notes",
            "payload",
        ]
        assert isinstance(columns[0]["type"], Integer)
        assert columns[0]["nullable"] is False
        assert columns[0].get("autoincrement") is True
        assert columns[0].get("identity") is not None
        assert isinstance(columns[2]["type"], NUMERIC)
        assert columns[2]["type"].precision == 12
        assert columns[2]["type"].scale == 2
        assert columns[2]["default"] == "0.00"
        assert isinstance(columns[3]["type"], UNIVARCHAR)
        assert columns[3]["type"].length == 32
        assert columns[3]["nullable"] is True
        assert isinstance(columns[4]["type"], BIT)
        assert columns[4]["default"] == "1"
        assert isinstance(columns[5]["type"], MONEY)
        assert isinstance(columns[6]["type"], BIGDATETIME)
        assert isinstance(columns[7]["type"], UNITEXT)
        assert isinstance(columns[8]["type"], IMAGE)

        assert inspector.get_pk_constraint("orders", schema="sales") == {
            "constrained_columns": ["id"],
            "name": "pk_orders",
        }
        assert inspector.get_foreign_keys("orders", schema="sales") == [
            {
                "name": "fk_orders_customer",
                "constrained_columns": ["customer_id"],
                "referred_schema": "sales",
                "referred_table": "customers",
                "referred_columns": ["id"],
            }
        ]
        assert inspector.get_indexes("orders", schema="sales") == [
            {
                "name": "uq_orders_tag",
                "column_names": ["tag"],
                "unique": True,
                "duplicates_constraint": "uq_orders_tag",
            },
            {"name": "ix_orders_cust_created", "column_names": ["customer_id", "created_at"], "unique": False},
        ]
        assert inspector.get_unique_constraints("orders", schema="sales") == [
            {"name": "uq_orders_tag", "column_names": ["tag"]},
        ]
        assert inspector.get_check_constraints("orders", schema="sales") == [
            {"name": "ck_orders_total", "sqltext": "CHECK (total >= 0)"},
        ]

        with pytest.raises(NoSuchTableError):
            inspector.get_columns("nonexistent", schema="sales")
        with pytest.raises(NoSuchTableError):
            inspector.get_check_constraints("nonexistent", schema="sales")
        with pytest.raises(NoSuchTableError):
            inspector.get_view_definition("nonexistent_view", schema="sales")
        with pytest.raises(ArgumentError, match="Cross-database"):
            inspector.get_table_names(schema="otherdb.sales")

        col_queries = [sql for sql, _ in driver.queries if "FROM syscolumns AS c JOIN sysobjects AS o" in sql]
        assert col_queries
        assert all("o.type IN ('U', 'V')" in sql and "d.colid = 1 AND d.colid2 = 0" in sql for sql in col_queries)
        idx_queries = [sql for sql, _ in driver.queries if "FROM sysindexes AS i" in sql]
        assert idx_queries
        assert all("o.type IN ('U', 'V')" in sql for sql in idx_queries)
        index_col_queries = [sql for sql, _ in driver.queries if "index_col(" in sql]
        assert index_col_queries
        assert all("USER_ID(" in sql for sql in index_col_queries)
    finally:
        engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_sybase_isolation_level_switching(
    register_sybase_dialects: None,
    asynchronous: bool,
) -> None:
    """Verify AUTOCOMMIT and SAP ASE 0..3 isolation levels on sync and async dialects."""
    _ = register_sybase_dialects
    expected_levels = (
        "AUTOCOMMIT",
        "READ UNCOMMITTED",
        "READ COMMITTED",
        "REPEATABLE READ",
        "SERIALIZABLE",
    )

    if asynchronous:
        async_driver = _AsyncProtocolFakeSybaseDriver()
        async_engine = create_async_engine(
            "sybase+vtb_async://sa:test-token-placeholder@127.0.0.1:5000/master",
            async_creator=lambda: AsyncDBAPIConnection(
                "sybase+vtb_async://sa:test-token-placeholder@127.0.0.1:5000/master",
                driver=async_driver,
            ),
        )
        try:
            assert async_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
            async with async_engine.connect() as aconn:
                assert await aconn.run_sync(lambda sc: sc.get_isolation_level()) == "READ COMMITTED"
                async_serial_conn = await aconn.execution_options(isolation_level="SERIALIZABLE")
                assert await async_serial_conn.run_sync(lambda sc: sc.get_isolation_level()) == "SERIALIZABLE"
                assert async_driver.current_isolation == 3
                async_ur_conn = await async_serial_conn.execution_options(isolation_level="READ UNCOMMITTED")
                assert await async_ur_conn.run_sync(lambda sc: sc.get_isolation_level()) == "READ UNCOMMITTED"
                assert async_driver.current_isolation == 0
                async_auto_conn = await async_ur_conn.execution_options(isolation_level="AUTOCOMMIT")
                assert await async_auto_conn.run_sync(lambda sc: sc.get_isolation_level()) == "AUTOCOMMIT"
                async_rr_conn = await async_auto_conn.execution_options(isolation_level="REPEATABLE READ")
                assert await async_rr_conn.run_sync(lambda sc: sc.get_isolation_level()) == "REPEATABLE READ"
                assert async_driver.current_isolation == 2
                with pytest.raises(ArgumentError, match="Invalid SAP ASE / Sybase isolation level"):
                    await async_rr_conn.run_sync(
                        lambda sc: async_engine.dialect.set_isolation_level(
                            cast("Any", sc.connection.dbapi_connection),
                            cast("Any", "SNAPSHOT"),
                        )
                    )
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeSybaseDriver()
    sync_engine = create_engine(
        "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
            driver=sync_driver,
        ),
    )
    try:
        assert sync_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
        with sync_engine.connect() as conn:
            assert conn.get_isolation_level() == "READ COMMITTED"
            serial_conn = conn.execution_options(isolation_level="SERIALIZABLE")
            assert serial_conn.get_isolation_level() == "SERIALIZABLE"
            assert sync_driver.current_isolation == 3
            ur_conn = serial_conn.execution_options(isolation_level="READ UNCOMMITTED")
            assert ur_conn.get_isolation_level() == "READ UNCOMMITTED"
            assert sync_driver.current_isolation == 0
            auto_conn = ur_conn.execution_options(isolation_level="AUTOCOMMIT")
            assert auto_conn.get_isolation_level() == "AUTOCOMMIT"
            rr_conn = auto_conn.execution_options(isolation_level="REPEATABLE READ")
            assert rr_conn.get_isolation_level() == "REPEATABLE READ"
            assert sync_driver.current_isolation == 2
            assert rr_conn.connection.dbapi_connection is not None
            with pytest.raises(ArgumentError, match="Invalid SAP ASE / Sybase isolation level"):
                sync_engine.dialect.set_isolation_level(
                    rr_conn.connection.dbapi_connection,
                    cast("Any", "SNAPSHOT"),
                )
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("scheme", "dialect_cls", "default_pool", "broker_base"),
    [
        ("sybase+vtb", SyncSybaseDialect, QueuePool, SyncBrokerPool),
        ("sybase+vtb_async", AsyncSybaseDialect, AsyncAdaptedQueuePool, AsyncBrokerPool),
    ],
)
def test_sybase_pool_selection_and_connect_args(
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    dialect_cls: type[Any],
    default_pool: type[Any],
    broker_base: type[SyncBrokerPool],
) -> None:
    """Verify Sybase dialects select QueuePool, NullPool on shm_broker, and bound Sync/AsyncBrokerPool."""
    base_url = f"{scheme}://sa:test-token-placeholder@127.0.0.1:5000/master"
    assert dialect_cls.get_pool_class(make_url(base_url)) is default_pool
    assert dialect_cls.get_pool_class(make_url(f"{base_url}?shm_broker=true")) is NullPool

    dialect = dialect_cls(dbapi=cast("Any", _StubDBAPI))
    args, kwargs = dialect.create_connect_args(make_url(f"{base_url}?shm_broker=true"))
    assert args == []
    assert "shm_broker" not in kwargs["url"]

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


@pytest.mark.parametrize(
    ("exc_factory", "closed_conn", "expected"),
    [
        (lambda: _SybaseProtocolError("tds link dropped", sqlstate="08S01"), False, True),
        (lambda: _SybaseProtocolError("unable to connect", sqlstate="08001"), False, True),
        (lambda: _SybaseProtocolError("connection already closed", sqlstate="JZ0C0"), False, True),
        (lambda: _SybaseProtocolError("caught ioexception", sqlstate="JZ006"), False, True),
        (lambda: _SybaseProtocolError("network error", vendor_code=1608), False, True),
        (lambda: _SybaseProtocolError("tds pipe closed", vendor_code=2754), False, True),
        (lambda: _SybaseProtocolError("connection reset by peer", vendor_code=10054), False, True),
        (
            lambda: OperationalError(
                "SELECT 1",
                {},
                cast("Any", _SybaseProtocolError("dropped", sqlstate="JZ0C0")),
            ),
            False,
            True,
        ),
        (lambda: _SybaseProtocolError("query cancelled", sqlstate="57014"), False, False),
        (lambda: _SybaseProtocolError("deadlock victim", vendor_code=1205, sqlstate="40001"), False, False),
        (
            lambda: OperationalError(
                "UPDATE t SET x=1",
                {},
                cast("Any", _SybaseProtocolError("deadlock victim", vendor_code=1205, sqlstate="08001")),
            ),
            False,
            False,
        ),
        (lambda: _SybaseProtocolError("login failed", vendor_code=4002, sqlstate="28000"), False, False),
        (lambda: _SybaseProtocolError("duplicate key", vendor_code=2601, sqlstate="23505"), False, False),
        (lambda: _SybaseProtocolError("connection dropped"), True, True),
        (lambda: _BrokenStrSybaseError(), False, False),
    ],
)
@pytest.mark.parametrize("dialect_cls", [SyncSybaseDialect, AsyncSybaseDialect])
def test_sybase_is_disconnect_codes_and_sqlstates(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed_conn: bool,
    expected: bool,
) -> None:
    """Verify Sybase / TDS disconnect rules handle 08*, JZ0C0, JZ006, and codes 1608/2754/10054."""
    dialect = dialect_cls(dbapi=cast("Any", _StubDBAPI))
    conn = SimpleNamespace(closed=closed_conn)
    assert dialect.is_disconnect(exc_factory(), connection=conn) is expected


@pytest.mark.skipif(
    os.environ.get("VERTEBRA_LIVE_SYBASE") != "1",
    reason="Live SAP ASE / Sybase verification requires VERTEBRA_LIVE_SYBASE=1 (Refs #410)",
)
def test_sybase_live_server_roundtrip(register_sybase_dialects: None) -> None:
    """Verify live SAP ASE execution and reflection when VERTEBRA_LIVE_SYBASE=1 (Refs #410)."""
    _ = register_sybase_dialects
    dsn = os.environ.get(
        "VERTEBRA_SYBASE_URL",
        "sybase+vtb://sa:test-token-placeholder@127.0.0.1:5000/master",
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
