"""Unit tests for IBM Db2 LUW SQLAlchemy preparer, type/SQL/DDL compilers, reflection, and dialects."""

from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import (
    BINARY,
    BLOB,
    CHAR,
    CLOB,
    DECIMAL,
    DOUBLE_PRECISION,
    NCHAR,
    NUMERIC,
    NVARCHAR,
    REAL,
    VARBINARY,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Double,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Integer,
    LargeBinary,
    MetaData,
    PrimaryKeyConstraint,
    Sequence,
    SmallInteger,
    String,
    Table,
    Text,
    Time,
    Unicode,
    UnicodeText,
    UniqueConstraint,
    Uuid,
    create_engine,
    delete,
    func,
    insert,
    inspect,
    literal,
    select,
    text,
    update,
)
from sqlalchemy.dialects import registry
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.exc import ArgumentError, NoSuchTableError, OperationalError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool, QueuePool, StaticPool
from sqlalchemy.schema import CreateSequence, CreateTable, DropSequence
from sqlalchemy.sql.elements import quoted_name
from sqlalchemy.types import JSON

from vertebra._vertebra import SerializationFailure
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.broker.transport import BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy.dialects.db2 import (
    DECFLOAT,
    TIMESTAMP,
    XML,
    AsyncDB2Dialect,
    DB2DDLCompiler,
    DB2IdentifierPreparer,
    SyncDB2Dialect,
)
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import ImproperConfigurationError


class _StubCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None, *, lastrowid: int | None = None) -> None:
        self._rows = list(rows or [])
        self.description = [("VAL", None, None, None, None, None, None)]
        self.rowcount = 1
        self.lastrowid = lastrowid
        self.executed: list[tuple[str, Any]] = []

    def execute(self, statement: str, parameters: Any = None) -> None:
        self.executed.append((statement, parameters))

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


def _make_dialect() -> SyncDB2Dialect:
    return SyncDB2Dialect(dbapi=cast("Any", _StubDBAPI))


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
    preparer = DB2IdentifierPreparer(_make_dialect())
    assert preparer.quote(identifier) == expected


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
        (TIMESTAMP(), "TIMESTAMP"),
        (TIMESTAMP(precision=9), "TIMESTAMP(9)"),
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
    dialect = _make_dialect()
    assert dialect.type_compiler_instance.process(sa_type) == expected_sql


def test_db2_default_from_and_scalar_functions() -> None:
    """Verify parameterless SELECT without FROM targets SYSIBM.SYSDUMMY1 and compiles NOW/MOD/SEQUENCE."""
    dialect = _make_dialect()

    select_one = select(text("1")).compile(dialect=dialect)
    assert str(select_one) == "SELECT 1 FROM SYSIBM.SYSDUMMY1"
    assert select_one.params == {}

    select_now = select(func.now()).compile(dialect=dialect)
    assert str(select_now) == "SELECT CURRENT TIMESTAMP AS now_1 FROM SYSIBM.SYSDUMMY1"

    select_seq = select(Sequence("order_seq").next_value()).compile(dialect=dialect)
    assert str(select_seq) == "SELECT NEXT VALUE FOR order_seq AS next_value_1 FROM SYSIBM.SYSDUMMY1"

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
    dialect = _make_dialect()
    metadata = MetaData()
    items = Table("items", metadata, Column("id", Integer, primary_key=True), Column("name", String(50)))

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
        literal_sql = str(stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))
        assert "FETCH FIRST 0 ROWS ONLY" in literal_sql


def test_db2_qmark_positional_ordering_and_mod_binary() -> None:
    """Verify positional ? placeholder ordering matches compiled.params in filter/mod/limit queries."""
    dialect = _make_dialect()
    metadata = MetaData()
    items = Table("items", metadata, Column("id", Integer, primary_key=True), Column("name", String(50)))

    stmt = (
        select(items.c.id, (items.c.id % 3).label("bucket"))
        .where(items.c.name == "alpha", items.c.id > 4)
        .order_by(items.c.id)
        .offset(2)
        .limit(10)
    )
    compiled = stmt.compile(dialect=dialect)
    sql = str(compiled)

    assert "MOD(items.id, ?)" in sql
    assert sql.count("?") == 5
    assert compiled.positiontup is not None
    assert len(compiled.positiontup) == 5
    ordered_values = [compiled.params[name] for name in compiled.positiontup]
    assert ordered_values == [3, "alpha", 4, 2, 10]


def test_db2_final_table_returning_and_non_returning_dml() -> None:
    """Verify INSERT/UPDATE wrap RETURNING in FINAL TABLE, DELETE uses OLD TABLE, and outer columns are unqualified."""
    dialect = _make_dialect()
    metadata = MetaData()
    items = Table("items", metadata, Column("id", Integer, primary_key=True), Column("name", String(50)))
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
    assert ret_update.positiontup is not None
    assert [ret_update.params[key] for key in ret_update.positiontup] == ["beta", 7]

    ret_delete = delete(items).where(items.c.id == 9).returning(items.c.id).compile(dialect=dialect)
    assert str(ret_delete) == "SELECT id FROM OLD TABLE (DELETE FROM items WHERE items.id = ?)"
    assert ret_delete.positiontup == ["id_1"]
    assert ret_delete.params == {"id_1": 9}

    ret_cursor = _StubCursor(rows=[(7, "alpha")])
    ret_cursor.description = [
        ("id", None, None, None, None, None, None),
        ("name", None, None, None, None, None, None),
    ]
    ret_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(ret_cursor))),
        _make_dialect(),
        make_url("db2://user@host/db"),
    )
    with ret_engine.connect() as conn:
        row = conn.execute(insert(items).values(name="alpha").returning(items.c.id, items.c.name)).one()
        assert row._mapping[items.c.id] == 7
        assert row._mapping[items.c.name] == "alpha"


def test_db2_ddl_compiler_table_identity_constraints_and_unbounded_keys() -> None:
    """Verify CREATE TABLE compiles identity, constraints, VARCHAR/CLOB/BLOB/DECFLOAT/XML, and key fallbacks."""
    dialect = _make_dialect()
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

    fk_table = Table(
        "ref_keys",
        metadata,
        Column("code_ref", String(), ForeignKey("parents.code")),
    )
    fk_ddl = str(CreateTable(fk_table).compile(dialect=dialect))
    assert "code_ref VARCHAR(32672)" in fk_ddl


def test_db2_ddl_compiler_sequences_and_alter_column_type() -> None:
    """Verify CREATE/DROP SEQUENCE and ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE compilation."""
    dialect = _make_dialect()
    seq = Sequence("invoice_seq", data_type=BigInteger(), start=100, increment=5)

    create_sql = str(CreateSequence(seq).compile(dialect=dialect))
    assert create_sql == "CREATE SEQUENCE invoice_seq AS BIGINT INCREMENT BY 5 START WITH 100"

    drop_sql = str(DropSequence(seq).compile(dialect=dialect))
    assert drop_sql == "DROP SEQUENCE invoice_seq"

    ddl_compiler = DB2DDLCompiler(dialect, cast("Any", None))
    alter_elem = SimpleNamespace(
        table_name="orders",
        schema="sales",
        column_name="notes",
        type_=String(255),
    )
    assert (
        ddl_compiler.visit_alter_column(alter_elem)
        == "ALTER TABLE sales.orders ALTER COLUMN notes SET DATA TYPE VARCHAR(255)"
    )
    assert (
        ddl_compiler.visit_column_type(
            SimpleNamespace(table_name="orders", schema=None, column_name="alias", type_=DECFLOAT(16))
        )
        == 'ALTER TABLE orders ALTER COLUMN "alias" SET DATA TYPE DECFLOAT(16)'
    )


def test_db2_execution_context_fire_sequence_and_lastrowid() -> None:
    """Verify DB2ExecutionContext fires NEXT VALUE FOR sequences and falls back to IDENTITY_VAL_LOCAL()."""
    dialect = _make_dialect()
    seq_cursor = _StubCursor(rows=[(42,)])
    seq_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(seq_cursor))),
        dialect,
        make_url("db2://user@host/db"),
    )

    with seq_engine.connect() as conn:
        next_val = conn.scalar(Sequence("seq_orders"))
        assert next_val == 42

    assert seq_cursor.executed == [("SELECT NEXT VALUE FOR seq_orders FROM SYSIBM.SYSDUMMY1", ())]

    metadata = MetaData()
    items = Table("items", metadata, Column("id", Integer, primary_key=True), Column("name", String(50)))

    fallback_cursor = _StubCursor(rows=[(Decimal("99"),)], lastrowid=None)
    fallback_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(fallback_cursor))),
        dialect,
        make_url("db2://user@host/db"),
    )
    dialect_no_ret = fallback_engine.dialect
    dialect_no_ret.insert_returning = False

    with fallback_engine.connect() as conn:
        result = conn.execute(insert(items).values(name="widget"))
        assert result.inserted_primary_key == (99,)

    assert fallback_cursor.executed == [
        ("INSERT INTO items (name) VALUES (?)", ("widget",)),
        ("SELECT IDENTITY_VAL_LOCAL() FROM SYSIBM.SYSDUMMY1", ()),
    ]

    direct_cursor = _StubCursor(lastrowid=17)
    direct_engine = Engine(
        StaticPool(cast("Any", lambda: _StubConnection(direct_cursor))),
        _make_dialect(),
        make_url("db2://user@host/db"),
    )
    direct_engine.dialect.insert_returning = False

    with direct_engine.connect() as conn:
        result = conn.execute(insert(items).values(name="gadget"))
        assert result.inserted_primary_key == (17,)

    assert direct_cursor.executed == [("INSERT INTO items (name) VALUES (?)", ("gadget",))]


class _ProtocolFakeDB2Cursor:
    def __init__(self, driver: "_ProtocolFakeDB2Driver") -> None:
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


class _AsyncProtocolFakeDB2Cursor:
    def __init__(self, sync_cursor: _ProtocolFakeDB2Cursor) -> None:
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

    async def execute(self, sql: str, parameters: Any = ()) -> "_AsyncProtocolFakeDB2Cursor":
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


class _ProtocolFakeDB2Driver:
    """Protocol-fake synchronous IBM Db2 driver supporting execution, isolation, and SYSCAT reflection."""

    def __init__(
        self,
        *,
        service_level: str | None = "DB2 v11.5.9.0",
        raise_on_sysproc: bool = False,
        server_version_info: tuple[int, ...] | None = None,
    ) -> None:
        self.queries: list[tuple[str, Any]] = []
        self.commits: int = 0
        self.rollbacks: int = 0
        self.closed: bool = False
        self.current_isolation: str = "CS"
        self.current_schema: str = "DB2INST1"
        self.service_level = service_level
        self.raise_on_sysproc = raise_on_sysproc
        if server_version_info is not None:
            self.server_version_info = server_version_info
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> _ProtocolFakeDB2Cursor:
        _ = kwargs
        return _ProtocolFakeDB2Cursor(self)

    def _param(self, parameters: Any, index: int) -> Any:
        if isinstance(parameters, (list, tuple)) and len(parameters) > index:
            return parameters[index]
        return None

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        upper = " ".join(sql.split()).upper()

        if "SYSPROC.ENV_GET_INST_INFO" in upper:
            if self.raise_on_sysproc:
                raise RuntimeError("SYSPROC.ENV_GET_INST_INFO is unavailable on stub")
            return [(self.service_level,)], (("service_level", None, None, None, None, None, None),)

        if "SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1" in upper:
            return [(self.current_schema,)], (("current_schema", None, None, None, None, None, None),)

        if "SELECT CURRENT ISOLATION FROM SYSIBM.SYSDUMMY1" in upper:
            return [(self.current_isolation,)], (("current_isolation", None, None, None, None, None, None),)

        if upper.startswith("SET CURRENT ISOLATION = "):
            self.current_isolation = upper.rsplit("=", 1)[-1].strip()
            return [], None

        if "SELECT 1 FROM SYSIBM.SYSDUMMY1" in upper:
            return [(1,)], (("col_0", None, None, None, None, None, None),)

        if "FROM SYSCAT.SCHEMATA" in upper:
            if "FETCH FIRST 1 ROWS ONLY" in upper:
                schema_arg = str(self._param(parameters, 0) or "")
                found = [(1,)] if schema_arg in {"DB2INST1", "APP"} else []
                return found, (("col_0", None, None, None, None, None, None),)
            return [("APP",), ("DB2INST1",)], (("schemaname", None, None, None, None, None, None),)

        if "FROM SYSCAT.TABLES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            if "TYPE IN ('T', 'V')" in upper:
                table_arg = str(self._param(parameters, 1) or "")
                exists = schema_arg == "APP" and table_arg in {"ORDERS", "ACTIVE_ORDERS"}
                return ([(1,)] if exists else []), (("col_0", None, None, None, None, None, None),)
            if "TYPE = 'V'" in upper:
                views = [("ACTIVE_ORDERS",)] if schema_arg == "APP" else []
                return views, (("tabname", None, None, None, None, None, None),)
            tables = [("CUSTOMERS",), ("ORDERS",)] if schema_arg == "APP" else []
            return tables, (("tabname", None, None, None, None, None, None),)

        if "FROM SYSCAT.VIEWS" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            view_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and view_arg == "ACTIVE_ORDERS":
                return [("SELECT ID, TOTAL FROM APP.ORDERS WHERE STATUS = 'OPEN'",)], (
                    ("text", None, None, None, None, None, None),
                )
            return [], (("text", None, None, None, None, None, None),)

        if "FROM SYSCAT.COLUMNS" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            col_desc = (
                ("colname", None, None, None, None, None, None),
                ("typename", None, None, None, None, None, None),
                ("length", None, None, None, None, None, None),
                ("scale", None, None, None, None, None, None),
                ("nulls", None, None, None, None, None, None),
                ("default", None, None, None, None, None, None),
                ("identity", None, None, None, None, None, None),
                ("generated", None, None, None, None, None, None),
                ("text", None, None, None, None, None, None),
                ("remarks", None, None, None, None, None, None),
                ("codepage", None, None, None, None, None, None),
            )
            if schema_arg == "APP" and table_arg == "ORDERS":
                col_rows: list[tuple[Any, ...]] = [
                    ("ID", "BIGINT", 8, 0, "N", None, "Y", "A", None, "Primary order identifier", 0),
                    ("CUSTOMER_ID", "INTEGER", 4, 0, "N", None, "N", " ", None, None, 0),
                    ("TOTAL", "DECIMAL", 12, 2, "N", "0.00", "N", " ", None, None, 0),
                    ("TAG", "VARCHAR", 64, 0, "Y", None, "N", " ", None, None, 1208),
                    ("IS_ACTIVE", "BOOLEAN", 1, 0, "N", None, "N", " ", None, None, 0),
                    ("WEIGHT", "DECFLOAT", 8, 0, "Y", None, "N", " ", None, None, 0),
                    ("PRECISE_WEIGHT", "DECFLOAT", 16, 0, "Y", None, "N", " ", None, None, 0),
                    ("PAYLOAD", "XML", 0, 0, "Y", None, "N", " ", None, None, 1208),
                    ("CREATED_AT", "TIMESTAMP", 10, 6, "N", "CURRENT TIMESTAMP", "N", " ", None, None, 0),
                    ("DOUBLE_TOTAL", "DECIMAL", 12, 2, "Y", None, "N", "A", "TOTAL * 2", None, 0),
                    ("FIXED_HASH", "CHARACTER", 16, 0, "N", None, "N", " ", None, None, 0),
                    ("RAW_TOKEN", "VARCHAR", 32, 0, "Y", None, "N", " ", None, None, 0),
                ]
                return col_rows, col_desc
            return [], col_desc

        if "FROM SYSCAT.TABCONST" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and table_arg == "ORDERS":
                if "TC.TYPE = 'P'" in upper:
                    return [("PK_ORDERS", "ID")], (
                        ("constname", None, None, None, None, None, None),
                        ("colname", None, None, None, None, None, None),
                    )
                if "TC.TYPE = 'U'" in upper:
                    return [("UQ_ORDERS_TAG", "TAG")], (
                        ("constname", None, None, None, None, None, None),
                        ("colname", None, None, None, None, None, None),
                    )
            return [], (
                ("constname", None, None, None, None, None, None),
                ("colname", None, None, None, None, None, None),
            )

        if "FROM SYSCAT.REFERENCES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and table_arg == "ORDERS":
                return [("FK_ORDERS_CUSTOMER", "CUSTOMER_ID", "APP", "CUSTOMERS", "ID", "C", "A")], (
                    ("constname", None, None, None, None, None, None),
                    ("colname", None, None, None, None, None, None),
                    ("reftabschema", None, None, None, None, None, None),
                    ("reftabname", None, None, None, None, None, None),
                    ("pk_col", None, None, None, None, None, None),
                    ("deleterule", None, None, None, None, None, None),
                    ("updaterule", None, None, None, None, None, None),
                )
            return [], (
                ("constname", None, None, None, None, None, None),
                ("colname", None, None, None, None, None, None),
                ("reftabschema", None, None, None, None, None, None),
                ("reftabname", None, None, None, None, None, None),
                ("pk_col", None, None, None, None, None, None),
                ("deleterule", None, None, None, None, None, None),
                ("updaterule", None, None, None, None, None, None),
            )

        if "FROM SYSCAT.INDEXES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and table_arg == "ORDERS":
                idx_rows: list[tuple[Any, ...]] = [
                    ("IDX_ORDERS_CUSTOMER_CREATED", "D", "CUSTOMER_ID", "A"),
                    ("IDX_ORDERS_CUSTOMER_CREATED", "D", "CREATED_AT", "D"),
                    ("IDX_ORDERS_CUSTOMER_CREATED", "D", "TOTAL", "I"),
                    ("IDX_ORDERS_TAG", "U", "TAG", "A"),
                ]
                return idx_rows, (
                    ("indname", None, None, None, None, None, None),
                    ("uniquerule", None, None, None, None, None, None),
                    ("colname", None, None, None, None, None, None),
                    ("colorder", None, None, None, None, None, None),
                )
            return [], (
                ("indname", None, None, None, None, None, None),
                ("uniquerule", None, None, None, None, None, None),
                ("colname", None, None, None, None, None, None),
                ("colorder", None, None, None, None, None, None),
            )

        if "FROM SYSCAT.CHECKS" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and table_arg == "ORDERS":
                return [("CK_ORDERS_TOTAL", "TOTAL >= 0")], (
                    ("constname", None, None, None, None, None, None),
                    ("text", None, None, None, None, None, None),
                )
            return [], (
                ("constname", None, None, None, None, None, None),
                ("text", None, None, None, None, None, None),
            )

        if "FROM SYSCAT.SEQUENCES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            if "FETCH FIRST 1 ROWS ONLY" in upper:
                seq_arg = str(self._param(parameters, 1) or "")
                found = [(1,)] if (schema_arg == "APP" and seq_arg == "ORDER_SEQ") else []
                return found, (("col_0", None, None, None, None, None, None),)
            seqs = [("ORDER_SEQ",)] if schema_arg == "APP" else []
            return seqs, (("seqname", None, None, None, None, None, None),)

        if upper.startswith(("INSERT ", "UPDATE ", "DELETE ")):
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


class _AsyncProtocolFakeDB2Driver:
    """Protocol-fake asynchronous IBM Db2 driver delegating to _ProtocolFakeDB2Driver."""

    def __init__(
        self,
        *,
        service_level: str | None = "DB2 v11.5.9.0",
        raise_on_sysproc: bool = False,
        server_version_info: tuple[int, ...] | None = None,
    ) -> None:
        self.sync_delegate = _ProtocolFakeDB2Driver(
            service_level=service_level,
            raise_on_sysproc=raise_on_sysproc,
            server_version_info=server_version_info,
        )
        self.closed: bool = False

    def cursor(self, **kwargs: Any) -> _AsyncProtocolFakeDB2Cursor:
        _ = kwargs
        return _AsyncProtocolFakeDB2Cursor(self.sync_delegate.cursor())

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
    def current_isolation(self) -> str:
        return self.sync_delegate.current_isolation

    @property
    def server_version_info(self) -> tuple[int, ...] | None:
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


class _DB2ProtocolError(Exception):
    """Test exception carrying optional SQLSTATE and Db2 SQLCODE attributes."""

    def __init__(
        self,
        message: str,
        *,
        sqlstate: str | None = None,
        vendor_code: int | None = None,
        sqlcode: int | str | None = None,
    ) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        if vendor_code is not None:
            self.vendor_code = vendor_code
        if sqlcode is not None:
            self.sqlcode = sqlcode


class _BrokenStrDB2Error(Exception):
    """Exception whose __str__ fails to verify is_disconnect never raises."""

    def __str__(self) -> str:
        raise RuntimeError("broken string formatting")


@pytest.fixture
def register_db2_dialects(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register db2+vtb and db2+vtb_async temporarily for engine creation tests."""
    for suffix, cls_name in (
        ("vtb", "SyncDB2Dialect"),
        ("vertebra", "SyncDB2Dialect"),
        ("vtb_async", "AsyncDB2Dialect"),
        ("vertebra_async", "AsyncDB2Dialect"),
    ):
        key = f"db2.{suffix}"
        if key not in registry.impls:
            monkeypatch.setitem(
                registry.impls,
                key,
                lambda name=cls_name: globals()[name],
            )


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_db2_engine_execution_ping_transactions_and_version(
    register_db2_dialects: None,
    asynchronous: bool,
) -> None:
    """Verify SyncDB2Dialect and AsyncDB2Dialect execute SELECT/INSERT, commit/rollback, ping, and detect version."""
    _ = register_db2_dialects
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))

    if asynchronous:
        async_driver = _AsyncProtocolFakeDB2Driver()
        async_engine = create_async_engine(
            "db2+vtb_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            async_creator=lambda: AsyncDBAPIConnection(
                "db2+vtb_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
                driver=async_driver,
            ),
        )
        try:
            assert isinstance(async_engine.dialect, AsyncDB2Dialect)
            assert async_engine.dialect.positional is True
            assert async_engine.dialect.paramstyle == "qmark"
            async with async_engine.connect() as aconn:
                rows = (await aconn.execute(select(items).where(items.c.id == 1))).fetchall()
                assert rows == [(1, "alpha")]
                assert async_engine.dialect.server_version_info == (11, 5, 9, 0)
                assert async_engine.dialect.default_schema_name == "db2inst1"
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                await aconn.execute(insert(items).values(id=2, name="beta"))
                await aconn.commit()
                await aconn.execute(insert(items).values(id=3, name="gamma"))
                await aconn.rollback()
            assert async_driver.commits >= 1
            assert async_driver.rollbacks >= 1
            assert any("INSERT INTO items" in sql and params == (2, "beta") for sql, params in async_driver.queries)
            assert any("SELECT 1 FROM SYSIBM.SYSDUMMY1" in sql for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeDB2Driver()
    sync_engine = create_engine(
        "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            driver=sync_driver,
        ),
    )
    try:
        assert isinstance(sync_engine.dialect, SyncDB2Dialect)
        assert sync_engine.dialect.positional is True
        assert sync_engine.dialect.paramstyle == "qmark"
        with sync_engine.connect() as conn:
            rows = conn.execute(select(items).where(items.c.id == 1)).fetchall()
            assert rows == [(1, "alpha")]
            assert sync_engine.dialect.server_version_info == (11, 5, 9, 0)
            assert sync_engine.dialect.default_schema_name == "db2inst1"
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            conn.execute(insert(items).values(id=2, name="beta"))
            conn.commit()
            conn.execute(insert(items).values(id=3, name="gamma"))
            conn.rollback()
        assert sync_driver.commits >= 1
        assert sync_driver.rollbacks >= 1
        assert any("INSERT INTO items" in sql and params == (2, "beta") for sql, params in sync_driver.queries)
        assert any("SELECT 1 FROM SYSIBM.SYSDUMMY1" in sql for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("driver_kwargs", "expected_version"),
    [
        ({"server_version_info": (12, 1, 0)}, (12, 1, 0)),
        ({"service_level": "DB2 v11.5.9.0"}, (11, 5, 9, 0)),
        ({"raise_on_sysproc": True}, (11, 5, 0)),
        ({"service_level": None}, (11, 5, 0)),
    ],
)
def test_db2_server_version_info_detection_and_fallback(
    register_db2_dialects: None,
    driver_kwargs: dict[str, Any],
    expected_version: tuple[int, ...],
) -> None:
    """Verify server_version_info uses driver metadata, SYSPROC.ENV_GET_INST_INFO, or (11, 5, 0) fallback."""
    _ = register_db2_dialects
    driver = _ProtocolFakeDB2Driver(**driver_kwargs)
    engine = create_engine(
        "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            driver=driver,
        ),
    )
    try:
        with engine.connect():
            assert engine.dialect.server_version_info == expected_version
    finally:
        engine.dispose()


def test_db2_syscat_reflection(register_db2_dialects: None) -> None:
    """Verify SYSCAT.* reflection for schemas, tables, views, columns, PKs, FKs, indexes, checks, and sequences."""
    _ = register_db2_dialects
    driver = _ProtocolFakeDB2Driver()
    engine = create_engine(
        "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            driver=driver,
        ),
    )
    try:
        inspector = inspect(engine)
        assert inspector.get_schema_names() == ["app", "db2inst1"]
        assert inspector.has_schema("app") is True
        assert inspector.has_schema("MISSING") is False
        assert inspector.get_table_names(schema="app") == ["customers", "orders"]
        assert inspector.get_view_names(schema="APP") == ["active_orders"]
        assert inspector.has_table("orders", schema="app") is True
        assert inspector.has_table("active_orders", schema="APP") is True
        assert inspector.has_table("missing_tbl", schema="app") is False
        assert inspector.get_view_definition("active_orders", schema="app") == (
            "SELECT ID, TOTAL FROM APP.ORDERS WHERE STATUS = 'OPEN'"
        )
        assert inspector.get_sequence_names(schema="app") == ["order_seq"]
        assert inspector.has_sequence("order_seq", schema="app") is True

        columns = inspector.get_columns("orders", schema="app")
        assert [col["name"] for col in columns] == [
            "id",
            "customer_id",
            "total",
            "tag",
            "is_active",
            "weight",
            "precise_weight",
            "payload",
            "created_at",
            "double_total",
            "fixed_hash",
            "raw_token",
        ]
        assert isinstance(columns[0]["type"], BigInteger)
        assert columns[0].get("autoincrement") is True
        identity_info = columns[0].get("identity")
        assert identity_info is not None
        assert identity_info["always"] is True
        assert columns[0].get("comment") == "Primary order identifier"
        assert isinstance(columns[2]["type"], DECIMAL)
        assert columns[2]["type"].precision == 12
        assert columns[2]["type"].scale == 2
        assert columns[2]["default"] == "0.00"
        assert isinstance(columns[3]["type"], String)
        assert columns[3]["type"].length == 64
        assert isinstance(columns[5]["type"], DECFLOAT)
        assert columns[5]["type"].precision == 16
        assert isinstance(columns[6]["type"], DECFLOAT)
        assert columns[6]["type"].precision == 34
        assert isinstance(columns[7]["type"], XML)
        assert isinstance(columns[8]["type"], TIMESTAMP)
        assert columns[8]["type"].precision == 6
        assert columns[9].get("computed") == {"sqltext": "TOTAL * 2", "persisted": True}
        assert isinstance(columns[10]["type"], BINARY)
        assert columns[10]["type"].length == 16
        assert isinstance(columns[11]["type"], VARBINARY)
        assert columns[11]["type"].length == 32

        pk = inspector.get_pk_constraint("orders", schema="app")
        assert pk == {"constrained_columns": ["id"], "name": "pk_orders"}

        fks = inspector.get_foreign_keys("orders", schema="app")
        assert fks == [
            {
                "name": "fk_orders_customer",
                "constrained_columns": ["customer_id"],
                "referred_schema": "app",
                "referred_table": "customers",
                "referred_columns": ["id"],
                "options": {"ondelete": "CASCADE"},
            }
        ]

        indexes = inspector.get_indexes("orders", schema="app")
        assert indexes == [
            {
                "name": "idx_orders_customer_created",
                "column_names": ["customer_id", "created_at"],
                "unique": False,
                "include_columns": ["total"],
                "column_sorting": {"created_at": ("desc",)},
            },
            {
                "name": "idx_orders_tag",
                "column_names": ["tag"],
                "unique": True,
                "duplicates_constraint": "uq_orders_tag",
            },
        ]

        uniques = inspector.get_unique_constraints("orders", schema="app")
        assert uniques == [{"name": "uq_orders_tag", "column_names": ["tag"]}]

        checks = inspector.get_check_constraints("orders", schema="app")
        assert checks == [{"name": "ck_orders_total", "sqltext": "TOTAL >= 0"}]

        with pytest.raises(NoSuchTableError):
            inspector.get_columns("nonexistent", schema="app")
    finally:
        engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_db2_isolation_level_switching(
    register_db2_dialects: None,
    asynchronous: bool,
) -> None:
    """Verify AUTOCOMMIT and UR/CS/RS/RR isolation level switching on sync and async Db2 dialects."""
    _ = register_db2_dialects
    expected_levels = (
        "AUTOCOMMIT",
        "READ UNCOMMITTED",
        "READ COMMITTED",
        "REPEATABLE READ",
        "SERIALIZABLE",
    )

    if asynchronous:
        async_driver = _AsyncProtocolFakeDB2Driver()
        async_engine = create_async_engine(
            "db2+vtb_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            async_creator=lambda: AsyncDBAPIConnection(
                "db2+vtb_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
                driver=async_driver,
            ),
        )
        try:
            assert async_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
            async with async_engine.connect() as aconn:
                assert await aconn.run_sync(lambda sc: sc.get_isolation_level()) == "READ COMMITTED"
                async_serial_conn = await aconn.execution_options(isolation_level="SERIALIZABLE")
                assert await async_serial_conn.run_sync(lambda sc: sc.get_isolation_level()) == "SERIALIZABLE"
                assert async_driver.current_isolation == "RR"
                async_ur_conn = await async_serial_conn.execution_options(isolation_level="READ UNCOMMITTED")
                assert await async_ur_conn.run_sync(lambda sc: sc.get_isolation_level()) == "READ UNCOMMITTED"
                assert async_driver.current_isolation == "UR"
                async_auto_conn = await async_ur_conn.execution_options(isolation_level="AUTOCOMMIT")
                assert await async_auto_conn.run_sync(lambda sc: sc.get_isolation_level()) == "AUTOCOMMIT"
                async_rs_conn = await async_auto_conn.execution_options(isolation_level="REPEATABLE READ")
                assert await async_rs_conn.run_sync(lambda sc: sc.get_isolation_level()) == "REPEATABLE READ"
                assert async_driver.current_isolation == "RS"
                with pytest.raises(ArgumentError, match="Invalid Db2 isolation level"):
                    await async_rs_conn.run_sync(
                        lambda sc: async_engine.dialect.set_isolation_level(
                            cast("Any", sc.connection.dbapi_connection),
                            cast("Any", "SNAPSHOT"),
                        )
                    )
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeDB2Driver()
    sync_engine = create_engine(
        "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            driver=sync_driver,
        ),
    )
    try:
        assert sync_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
        with sync_engine.connect() as conn:
            assert conn.get_isolation_level() == "READ COMMITTED"
            sync_serial_conn = conn.execution_options(isolation_level="SERIALIZABLE")
            assert sync_serial_conn.get_isolation_level() == "SERIALIZABLE"
            assert sync_driver.current_isolation == "RR"
            sync_ur_conn = sync_serial_conn.execution_options(isolation_level="READ UNCOMMITTED")
            assert sync_ur_conn.get_isolation_level() == "READ UNCOMMITTED"
            assert sync_driver.current_isolation == "UR"
            sync_auto_conn = sync_ur_conn.execution_options(isolation_level="AUTOCOMMIT")
            assert sync_auto_conn.get_isolation_level() == "AUTOCOMMIT"
            sync_rs_conn = sync_auto_conn.execution_options(isolation_level="REPEATABLE READ")
            assert sync_rs_conn.get_isolation_level() == "REPEATABLE READ"
            assert sync_driver.current_isolation == "RS"
            assert sync_rs_conn.connection.dbapi_connection is not None
            with pytest.raises(ArgumentError, match="Invalid Db2 isolation level"):
                sync_engine.dialect.set_isolation_level(
                    sync_rs_conn.connection.dbapi_connection,
                    cast("Any", "SNAPSHOT"),
                )
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("scheme", "dialect_cls", "default_pool", "broker_base"),
    [
        ("db2+vtb", SyncDB2Dialect, QueuePool, SyncBrokerPool),
        ("db2+vtb_async", AsyncDB2Dialect, AsyncAdaptedQueuePool, AsyncBrokerPool),
    ],
)
@pytest.mark.parametrize("query_param", ["broker=true", "broker_pool=true"])
def test_db2_pool_selection_and_connect_args(
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    dialect_cls: type[Any],
    default_pool: type[Any],
    broker_base: type[SyncBrokerPool],
    query_param: str,
) -> None:
    """Verify Db2 dialects select QueuePool, NullPool on shm_broker, and bound Sync/AsyncBrokerPool."""
    base_url = f"{scheme}://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb"
    assert dialect_cls.get_pool_class(make_url(base_url)) is default_pool
    assert dialect_cls.get_pool_class(make_url(f"{base_url}?shm_broker=true")) is NullPool

    dialect = dialect_cls(dbapi=cast("Any", _StubDBAPI))
    args, kwargs = dialect.create_connect_args(make_url(f"{base_url}?shm_broker=true"))
    assert args == []
    assert "shm_broker" not in kwargs["url"]

    fake_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: fake_broker))
        bound_cls = dialect_cls.get_pool_class(make_url(f"{base_url}?{query_param}"))
        assert issubclass(bound_cls, broker_base)
        assert bound_cls._bound_broker is fake_broker

        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: None))
        with pytest.raises(ImproperConfigurationError, match="default broker"):
            dialect_cls.get_pool_class(make_url(f"{base_url}?broker=true"))
    finally:
        fake_broker.close()


def _make_serialization_failure(
    message: str,
    *,
    sqlstate: str | None = None,
    vendor_code: int | None = None,
) -> SerializationFailure:
    err = SerializationFailure(message)
    if sqlstate is not None:
        err.sqlstate = sqlstate
    if vendor_code is not None:
        err.vendor_code = vendor_code
    return err


def test_db2_quoted_name_preserved_for_case_sensitive_identifiers(register_db2_dialects: None) -> None:
    """Verify _get_default_schema_name and _norm_ident preserve quoted_name(quote=True) for lowercase Db2 names."""
    _ = register_db2_dialects
    dialect = _make_dialect()
    lower_ident = dialect._norm_ident("lowercase_col")
    assert isinstance(lower_ident, quoted_name)
    assert lower_ident.quote is True
    assert lower_ident == "lowercase_col"

    upper_ident = dialect._norm_ident("ORDERS")
    assert upper_ident == "orders"

    driver = _ProtocolFakeDB2Driver()
    driver.current_schema = "lowercase_schema"
    engine = create_engine(
        "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vtb://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            driver=driver,
        ),
    )
    try:
        with engine.connect():
            default_schema = engine.dialect.default_schema_name
            assert isinstance(default_schema, quoted_name)
            assert default_schema.quote is True
            assert default_schema == "lowercase_schema"
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("exc_factory", "closed_conn", "expected"),
    [
        (lambda: _DB2ProtocolError("comm failure", vendor_code=-30081), False, True),
        (lambda: _DB2ProtocolError("db manager not available", sqlcode=-1224), False, True),
        (lambda: _DB2ProtocolError("rollback on disconnect", sqlcode="-1229"), False, True),
        (lambda: _DB2ProtocolError("connection failure", sqlstate="08006"), False, True),
        (lambda: _DB2ProtocolError("client unable to connect", sqlstate="08001"), False, True),
        (lambda: _DB2ProtocolError("unit of work rolled back", sqlstate="40003"), False, True),
        (lambda: _DB2ProtocolError("resource unavailable", sqlstate="57019"), False, True),
        (lambda: _make_serialization_failure("uow rollback", sqlstate="40003"), False, True),
        (lambda: _make_serialization_failure("session dropped", vendor_code=-1229), False, True),
        (lambda: _make_serialization_failure("deadlock rollback", sqlstate="40001", vendor_code=-911), False, False),
        (
            lambda: OperationalError(
                "SELECT 1",
                {},
                cast("Any", _DB2ProtocolError("dropped", vendor_code=-30081)),
            ),
            False,
            True,
        ),
        (lambda: _DB2ProtocolError("query cancelled", vendor_code=-952, sqlstate="57014"), False, False),
        (lambda: _DB2ProtocolError("cancelled with transport state", vendor_code=-952, sqlstate="08001"), False, False),
        (lambda: _DB2ProtocolError("statement cancelled", sqlstate="57014"), False, False),
        (lambda: _DB2ProtocolError("auth failure", vendor_code=-30082, sqlstate="08001"), False, False),
        (lambda: _DB2ProtocolError("unique violation", vendor_code=-803, sqlstate="23505"), False, False),
        (lambda: _DB2ProtocolError("deadlock rollback", vendor_code=-911, sqlstate="40001"), False, False),
        (lambda: _DB2ProtocolError("lock timeout", vendor_code=-913), False, False),
        (lambda: _DB2ProtocolError("connection dropped"), True, True),
        (lambda: _BrokenStrDB2Error(), False, False),
    ],
)
@pytest.mark.parametrize("dialect_cls", [SyncDB2Dialect, AsyncDB2Dialect])
def test_db2_is_disconnect_codes_and_sqlstates(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed_conn: bool,
    expected: bool,
) -> None:
    """Verify Db2 disconnect rules handle negative SQLCODEs, SQLSTATEs, and non-disconnect overrides."""
    dialect = dialect_cls(dbapi=cast("Any", _StubDBAPI))
    conn = SimpleNamespace(closed=closed_conn)
    assert dialect.is_disconnect(exc_factory(), connection=conn) is expected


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

    insert_stmt = (
        insert(tbl).values(id=1, code="alpha", qty=5).returning(tbl.c.id, literal("inserted-tag").label("tag"))
    )
    compiled_insert = insert_stmt.compile(dialect=dialect)
    assert compiled_insert.string.startswith("SELECT ")
    assert "FROM FINAL TABLE (INSERT INTO" in compiled_insert.string
    assert compiled_insert.positiontup is not None
    assert len(compiled_insert.positiontup) == 4
    assert compiled_insert.positiontup[0] == "param_1"

    update_stmt = (
        update(tbl).where(tbl.c.id == 2).values(qty=9).returning(tbl.c.id, literal("updated-tag").label("tag"))
    )
    compiled_update = update_stmt.compile(dialect=dialect)
    assert "FROM FINAL TABLE (UPDATE" in compiled_update.string
    assert compiled_update.positiontup is not None
    assert len(compiled_update.positiontup) == 3
    assert compiled_update.positiontup[0] == "param_1"

    delete_stmt = delete(tbl).where(tbl.c.id == 3).returning(tbl.c.id, literal("deleted-tag").label("tag"))
    compiled_delete = delete_stmt.compile(dialect=dialect)
    assert "FROM OLD TABLE (DELETE" in compiled_delete.string
    assert compiled_delete.positiontup is not None
    assert len(compiled_delete.positiontup) == 2
    assert compiled_delete.positiontup[0] == "param_1"
