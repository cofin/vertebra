"""Django SQL Server (MSSQL) DatabaseWrapper, introspection, operations, and schema editor."""

import functools
import re
from functools import cached_property
from typing import TYPE_CHECKING, Any, Final, NamedTuple, cast

from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import (
    DatabaseWrapperMixin,
    _QmarkFormatCursorWrapper,
    translate_format_placeholders,
)
from vertebra.extensions.django.db.backends._common import (
    LIKE_ESCAPE_OPERATORS,
    BaseDatabaseClient,
    BaseDatabaseCreation,
    BaseDatabaseFeatures,
    BaseDatabaseIntrospection,
    BaseDatabaseOperations,
    BaseDatabaseSchemaEditor,
    BaseDatabaseValidation,
    BaseDatabaseWrapper,
    NotSupportedError,
    TableInfo,
    make_constraint_entry,
    quote_brackets,
    quote_sql_literal,
    render_lookup_cast,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from django.db.models.fields.composite import CompositePrimaryKey
else:
    CompositePrimaryKey = ensure_module("django.db.models.fields.composite", package="django").CompositePrimaryKey

__all__ = (
    "DatabaseWrapper",
    "MSSQLClient",
    "MSSQLCreation",
    "MSSQLCursorWrapper",
    "MSSQLFeatures",
    "MSSQLIntrospection",
    "MSSQLOperations",
    "MSSQLSchemaEditor",
    "MSSQLValidation",
)


class FieldInfo(NamedTuple):
    """SQL Server column metadata extending Django's base ``FieldInfo`` with identity state."""

    name: str
    type_code: Any
    display_size: Any
    internal_size: Any
    precision: Any
    scale: Any
    null_ok: Any
    default: Any
    collation: Any
    is_identity: bool


_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?(?:\.(\d+))?")
_DIRECT_OPTION_KEYS: Final[tuple[str, ...]] = (
    "instance_name",
    "encryption",
    "trust_server_certificate",
    "ca_pem",
    "client_cert_pem",
    "client_key_pem",
    "server_name",
    "tls_profile",
    "read_only_intent",
    "cloud_sql_instance",
    "cloudsql_ip_type",
    "cloudsql_auth_type",
    "cloudsql_proxy_addr",
    "application_name",
    "connect_timeout_ms",
    "query_timeout_ms",
    "token_provider",
    "aad_token",
    "tenant_id",
    "client_id",
    "client_secret",
    "federated_token_file",
    "authority_host",
    "token_endpoint",
    "imds_endpoint",
    "scope",
    "fedauth",
    "authentication",
)
_IDENTITY_FIELD_MAP: dict[str, str] = {
    "BigIntegerField": "BigAutoField",
    "SmallIntegerField": "SmallAutoField",
    "IntegerField": "AutoField",
}
_MAX_QUERY_PARAMS: Final[int] = 2100
_MAX_VALUES_ROWS: Final[int] = 1000
_DATEPART_MAP: Final[dict[str, str]] = {
    "year": "year",
    "quarter": "quarter",
    "month": "month",
    "week": "iso_week",
    "day": "day",
    "week_day": "weekday",
    "hour": "hour",
    "minute": "minute",
    "second": "second",
    "millisecond": "millisecond",
    "microsecond": "microsecond",
    "dayofyear": "dayofyear",
}
_DATETRUNC_PARTS: Final[frozenset[str]] = frozenset(
    {"year", "quarter", "month", "week", "day", "hour", "minute", "second"}
)
_ON_DELETE_OPERATIONS: Final[frozenset[str]] = frozenset({"CASCADE", "NO ACTION", "SET DEFAULT", "SET NULL"})
_NOOP_ALTER_COLUMN: Final[str] = "__VTB_MSSQL_NOOP_ALTER__"


class MSSQLIntrospection(BaseDatabaseIntrospection):
    """Driver-free SQL Server catalog introspection over ``INFORMATION_SCHEMA`` and ``sys.*`` views."""

    data_types_reverse: dict[Any, str] = {
        "int": "IntegerField",
        "integer": "IntegerField",
        "bigint": "BigIntegerField",
        "smallint": "SmallIntegerField",
        "tinyint": "SmallIntegerField",
        "bit": "BooleanField",
        "float": "FloatField",
        "real": "FloatField",
        "decimal": "DecimalField",
        "numeric": "DecimalField",
        "varchar": "CharField",
        "nvarchar": "CharField",
        "char": "CharField",
        "nchar": "CharField",
        "text": "TextField",
        "ntext": "TextField",
        "varbinary": "BinaryField",
        "binary": "BinaryField",
        "date": "DateField",
        "time": "TimeField",
        "datetime": "DateTimeField",
        "datetime2": "DateTimeField",
        "datetimeoffset": "DateTimeField",
        "uniqueidentifier": "UUIDField",
    }

    def get_field_type(self, data_type: Any, description: Any) -> str:
        """Map SQL Server column types and identity metadata to Django field class names."""
        field_type = str(super().get_field_type(data_type, description))
        if getattr(description, "is_identity", False):
            return _IDENTITY_FIELD_MAP.get(field_type, field_type)
        return field_type

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """Return base tables and views visible in the active schema."""
        cursor.execute(
            "SELECT TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = SCHEMA_NAME() AND TABLE_TYPE IN ('BASE TABLE', 'VIEW')"
        )
        return [TableInfo(row[0], "t" if str(row[1]).upper() == "BASE TABLE" else "v") for row in cursor.fetchall()]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` metadata describing columns of ``table_name`` in the active schema."""
        cursor.execute(
            "SELECT ic.COLUMN_NAME, ic.DATA_TYPE, ic.CHARACTER_MAXIMUM_LENGTH, "
            "ic.NUMERIC_PRECISION, ic.NUMERIC_SCALE, ic.IS_NULLABLE, "
            "ic.COLUMN_DEFAULT, ic.COLLATION_NAME, c.is_identity "
            "FROM INFORMATION_SCHEMA.COLUMNS ic "
            "JOIN sys.objects o ON o.name = ic.TABLE_NAME AND SCHEMA_NAME(o.schema_id) = ic.TABLE_SCHEMA "
            "AND o.type IN ('U', 'V') "
            "JOIN sys.columns c ON c.object_id = o.object_id AND c.name = ic.COLUMN_NAME "
            "WHERE ic.TABLE_SCHEMA = SCHEMA_NAME() AND ic.TABLE_NAME = %s "
            "ORDER BY ic.ORDINAL_POSITION",
            [table_name],
        )
        return [
            FieldInfo(
                name=row[0],
                type_code=cast("Any", str(row[1]).lower()),
                display_size=cast("Any", None),
                internal_size=cast("Any", None if row[2] == -1 else row[2]),
                precision=row[3],
                scale=row[4],
                null_ok=str(row[5]).upper() == "YES",
                default=row[6],
                collation=row[7],
                is_identity=bool(row[8]),
            )
            for row in cursor.fetchall()
        ]

    def get_sequences(self, cursor: Any, table_name: str, table_fields: "Iterable[Any]" = ()) -> list[Any]:
        """Return identity column descriptors from ``sys.identity_columns`` for ``table_name``."""
        _ = table_fields
        cursor.execute(
            "SELECT ic.name FROM sys.identity_columns ic "
            "JOIN sys.tables t ON t.object_id = ic.object_id "
            "WHERE SCHEMA_NAME(t.schema_id) = SCHEMA_NAME() AND t.name = %s",
            [table_name],
        )
        return [{"table": table_name, "column": row[0]} for row in cursor.fetchall()]

    def get_relations(self, cursor: Any, table_name: str) -> Any:
        """Return Django 6.0 foreign key mapping ``{col: (ref_col, ref_table, db_on_delete)}``."""
        cursor.execute(
            "SELECT pc.name, rc.name, rt.name, fk.delete_referential_action_desc "
            "FROM sys.foreign_key_columns fkc "
            "JOIN sys.foreign_keys fk ON fk.object_id = fkc.constraint_object_id "
            "JOIN sys.tables pt ON pt.object_id = fkc.parent_object_id "
            "JOIN sys.columns pc ON pc.object_id = fkc.parent_object_id AND pc.column_id = fkc.parent_column_id "
            "JOIN sys.tables rt ON rt.object_id = fkc.referenced_object_id "
            "JOIN sys.columns rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id "
            "WHERE SCHEMA_NAME(pt.schema_id) = SCHEMA_NAME() AND pt.name = %s "
            "ORDER BY fk.name, fkc.constraint_column_id",
            [table_name],
        )
        return {
            col_name: (
                ref_col,
                ref_table,
                self.on_delete_types.get(str(raw_rule or "NO_ACTION").replace("_", " ").upper()),
            )
            for col_name, ref_col, ref_table, raw_rule in cursor.fetchall()
        }

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return primary key, unique, foreign key, check, and index definitions for ``table_name``."""
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT tc.CONSTRAINT_NAME, tc.CONSTRAINT_TYPE, kcu.COLUMN_NAME "
            "FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
            "LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            "ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME AND tc.TABLE_NAME = kcu.TABLE_NAME "
            "AND kcu.TABLE_SCHEMA = tc.TABLE_SCHEMA AND kcu.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA "
            "WHERE tc.TABLE_SCHEMA = SCHEMA_NAME() AND tc.TABLE_NAME = %s "
            "ORDER BY tc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION",
            [table_name],
        )
        for name, kind, col_name in cursor.fetchall():
            kind_upper = str(kind).upper()
            entry = constraints.setdefault(
                name,
                make_constraint_entry(
                    primary_key=kind_upper == "PRIMARY KEY",
                    unique=kind_upper in {"PRIMARY KEY", "UNIQUE"},
                    check=kind_upper == "CHECK",
                    index=kind_upper in {"PRIMARY KEY", "UNIQUE"},
                    include_orders=True,
                    include_type=True,
                ),
            )
            if col_name is not None and col_name not in entry["columns"]:
                entry["columns"].append(col_name)

        cursor.execute(
            "SELECT fk.name, rt.name, rc.name "
            "FROM sys.foreign_key_columns fkc "
            "JOIN sys.foreign_keys fk ON fk.object_id = fkc.constraint_object_id "
            "JOIN sys.tables pt ON pt.object_id = fkc.parent_object_id "
            "JOIN sys.tables rt ON rt.object_id = fkc.referenced_object_id "
            "JOIN sys.columns rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id "
            "WHERE SCHEMA_NAME(pt.schema_id) = SCHEMA_NAME() AND pt.name = %s "
            "ORDER BY fk.name, fkc.constraint_column_id",
            [table_name],
        )
        for fk_name, ref_table, ref_col in cursor.fetchall():
            if fk_name in constraints and constraints[fk_name]["foreign_key"] is None:
                constraints[fk_name]["foreign_key"] = (ref_table, ref_col)

        cursor.execute(
            "SELECT i.name, c.name, i.is_unique, i.is_primary_key, ic.is_descending_key "
            "FROM sys.indexes i "
            "JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id "
            "JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id "
            "JOIN sys.tables t ON t.object_id = i.object_id "
            "WHERE SCHEMA_NAME(t.schema_id) = SCHEMA_NAME() AND t.name = %s "
            "AND i.name IS NOT NULL AND i.is_hypothetical = 0 AND ic.is_included_column = 0 "
            "ORDER BY i.name, ic.key_ordinal",
            [table_name],
        )
        existing_constraints = set(constraints)
        for idx_name, col_name, is_unique, is_primary_key, is_desc in cursor.fetchall():
            if idx_name in existing_constraints:
                constraints[idx_name]["index"] = True
                continue
            entry = constraints.setdefault(
                idx_name,
                make_constraint_entry(
                    primary_key=bool(is_primary_key),
                    unique=bool(is_unique),
                    index=True,
                    constraint_type="idx",
                    include_orders=True,
                ),
            )
            entry["columns"].append(col_name)
            entry["orders"].append("DESC" if is_desc else "ASC")

        return constraints


class MSSQLOperations(BaseDatabaseOperations):
    """Driver-free SQL Server (T-SQL) operations for Django."""

    compiler_module: str = "vertebra.extensions.django.db.backends.mssql.compiler"
    cast_char_field_without_max_length: str = "nvarchar(max)"
    cast_data_types: dict[str, str] = {
        "AutoField": "int",
        "BigAutoField": "bigint",
        "SmallAutoField": "smallint",
        "TextField": "nvarchar(max)",
    }

    def max_name_length(self) -> int:
        """Return SQL Server maximum identifier length (128 characters)."""
        return 128

    def quote_name(self, name: str) -> str:
        """Wrap an identifier in SQL Server square brackets, escaping embedded ``]`` as ``]]``."""
        return quote_brackets(name)

    def no_limit_value(self) -> None:
        """Return None so unbounded SQL Server OFFSET queries omit a FETCH clause."""
        return

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render T-SQL ``OFFSET ... ROWS [FETCH NEXT ... ROWS ONLY]`` pagination SQL."""
        offset = low_mark or 0
        if high_mark is not None:
            count = high_mark - offset
            return f"OFFSET {offset} ROWS FETCH NEXT {count} ROWS ONLY" if count > 0 else ""
        return f"OFFSET {offset} ROWS" if offset else ""

    def start_transaction_sql(self) -> str:
        """Return the T-SQL statement starting an explicit transaction."""
        return "BEGIN TRANSACTION;"

    def returning_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]:
        """Render ``OUTPUT INSERTED.[col], ...`` for T-SQL INSERT statements."""
        if not fields:
            return "", ()
        return f"OUTPUT {', '.join(f'INSERTED.{self.quote_name(field.column)}' for field in fields)}", ()

    def fetch_returned_rows(self, cursor: Any, returning_params: Any) -> list[tuple[Any, ...]]:
        """Return rows from ``OUTPUT INSERTED``, skipping leading count-only result sets."""
        _ = returning_params
        nextset = getattr(cursor, "nextset", None)
        if callable(nextset):
            while getattr(cursor, "description", None) is None and nextset():
                pass
        return list(cursor.fetchall())

    def last_insert_id(self, cursor: Any, table_name: str, pk_name: str) -> Any:
        """Return the most recent identity value generated in the current T-SQL scope."""
        _ = (table_name, pk_name)
        cursor.execute("SELECT CAST(SCOPE_IDENTITY() AS BIGINT)")
        row = cursor.fetchone()
        return row[0] if row else None

    def savepoint_create_sql(self, sid: str) -> str:
        """Return T-SQL statement creating a transaction savepoint."""
        return f"SAVE TRANSACTION {self.quote_name(sid)}"

    def savepoint_rollback_sql(self, sid: str) -> str:
        """Return T-SQL statement rolling back to a transaction savepoint."""
        return f"ROLLBACK TRANSACTION {self.quote_name(sid)}"

    def savepoint_commit_sql(self, sid: str) -> str:
        """Return empty string because T-SQL does not release savepoints explicitly."""
        _ = sid
        return ""

    def date_extract_sql(self, lookup_type: str, sql: str, params: "Sequence[Any]") -> tuple[str, tuple[Any, ...]]:
        """Render T-SQL ``DATEPART(...)`` expression for date component extraction."""
        key = lookup_type.lower()
        if key == "iso_week_day":
            return f"((DATEPART(weekday, {sql}) + @@DATEFIRST - 2) % 7) + 1", tuple(params)
        if key == "iso_year":
            param_tuple = tuple(params)
            return f"YEAR(DATEADD(day, 26 - DATEPART(iso_week, {sql}), {sql}))", param_tuple + param_tuple
        part = _DATEPART_MAP.get(key)
        if part is None:
            msg = f"Invalid lookup_type for date_extract_sql: {lookup_type!r}"
            raise ValueError(msg)
        return f"DATEPART({part}, {sql})", tuple(params)

    def datetime_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render T-SQL ``DATEPART(...)`` expression for datetime component extraction."""
        _ = tzname
        return self.date_extract_sql(lookup_type, sql, params)

    def datetime_cast_date_sql(
        self, sql: str, params: "Sequence[Any]", tzname: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        """Cast a datetime SQL expression to T-SQL ``date``."""
        _ = tzname
        return f"CAST({sql} AS date)", tuple(params)

    def datetime_cast_time_sql(
        self, sql: str, params: "Sequence[Any]", tzname: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        """Cast a datetime SQL expression to T-SQL ``time``."""
        _ = tzname
        return f"CAST({sql} AS time)", tuple(params)

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render T-SQL ``DATETRUNC(...)`` expression for date truncation (SQL Server 2022+ / 16.0)."""
        _ = tzname
        part = lookup_type if lookup_type in _DATETRUNC_PARTS else "day"
        return f"DATETRUNC({part}, {sql})", tuple(params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> Any:
        """Render T-SQL ``DATETRUNC(...)`` expression for datetime truncation (SQL Server 2022+ / 16.0)."""
        return self.date_trunc_sql(lookup_type, sql, params, tzname=tzname)

    def time_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> Any:
        """Render T-SQL ``DATETRUNC(...)`` expression for time truncation (SQL Server 2022+ / 16.0)."""
        return self.date_trunc_sql(lookup_type, sql, params, tzname=tzname)

    def sql_flush(
        self,
        style: Any,
        tables: "Sequence[str]",
        *,
        reset_sequences: bool = False,
        allow_cascade: bool = False,
    ) -> list[str]:
        """Generate T-SQL flush statements with optional constraint handling and guarded identity reseeds."""
        if not tables:
            return []
        statements: list[str] = []
        if allow_cascade:
            for table in tables:
                quoted = style.SQL_FIELD(self.quote_name(table))
                statements.append(
                    f"{style.SQL_KEYWORD('ALTER TABLE')} {quoted} {style.SQL_KEYWORD('NOCHECK CONSTRAINT ALL')};"
                )
        for table in tables:
            quoted = style.SQL_FIELD(self.quote_name(table))
            statements.append(f"{style.SQL_KEYWORD('DELETE FROM')} {quoted};")
            if reset_sequences:
                escaped_obj = self.quote_name(table).replace("'", "''")
                statements.append(
                    f"{style.SQL_KEYWORD('IF EXISTS')} (SELECT 1 FROM sys.identity_columns "
                    f"WHERE object_id = OBJECT_ID(N'{escaped_obj}') AND last_value IS NOT NULL) "
                    f"{style.SQL_KEYWORD('DBCC CHECKIDENT')} (N'{escaped_obj}', RESEED, 0);"
                )
        if allow_cascade:
            for table in tables:
                quoted = style.SQL_FIELD(self.quote_name(table))
                statements.append(
                    f"{style.SQL_KEYWORD('ALTER TABLE')} {quoted} "
                    f"{style.SQL_KEYWORD('WITH CHECK CHECK CONSTRAINT ALL')};"
                )
        return statements

    def format_for_duration_arithmetic(self, sql: str) -> str:
        """Format a duration microsecond expression for T-SQL arithmetic."""
        return f"CAST({sql} AS BIGINT)"

    def fk_on_delete_sql(self, operation: str) -> str:
        """Render T-SQL ``ON DELETE`` referential action clause."""
        if operation in _ON_DELETE_OPERATIONS:
            return f" ON DELETE {operation}"
        if operation == "":
            return ""
        msg = f"ON DELETE {operation} is not supported."
        raise NotImplementedError(msg)

    def regex_lookup(self, lookup_type: str) -> str:
        """Raise ``NotSupportedError`` because SQL Server lacks native regex operators."""
        msg = f"SQL Server does not support {lookup_type!r} regular expression lookups."
        raise NotSupportedError(msg)

    def lookup_cast(self, lookup_type: str, internal_type: str | None = None) -> str:
        """Wrap LHS in ``UPPER(...)`` for case-insensitive lookups so both sides match."""
        return render_lookup_cast(lookup_type, internal_type)

    def prep_for_like_query(self, x: str) -> str:
        r"""Prepare a literal value for use in a T-SQL ``LIKE ... ESCAPE '\\'`` pattern."""
        return str(x).replace("\\", "\\\\").replace("%", r"\%").replace("_", r"\_").replace("[", r"\[")

    def prep_for_iexact_query(self, x: str) -> str:
        """Return operand unchanged for case-insensitive exact lookups."""
        return x

    def bulk_batch_size(self, fields: "Sequence[Any]", objs: "Sequence[Any]") -> int:
        """Cap bulk insert batch size to T-SQL's 1000-row VALUES limit and 2100-parameter limit."""
        obj_count = len(objs)
        if obj_count == 0:
            return 1
        col_count = sum(len(field.fields) if isinstance(field, CompositePrimaryKey) else 1 for field in fields)
        if col_count == 0:
            return min(obj_count, _MAX_VALUES_ROWS)
        return max(1, min(obj_count, _MAX_VALUES_ROWS, _MAX_QUERY_PARAMS // col_count))


class MSSQLSchemaEditor(BaseDatabaseSchemaEditor):
    """T-SQL DDL schema editor handling IDENTITY, ALTER COLUMN, sp_rename, and default constraints."""

    sql_create_table: str = "CREATE TABLE %(table)s (%(definition)s)"
    sql_delete_table: str = "DROP TABLE %(table)s"
    sql_rename_table: str = "EXEC sp_rename %(old_table)s, %(new_table)s"
    sql_rename_column: str = "EXEC sp_rename %(old_object)s, %(new_column)s, N'COLUMN'"
    sql_create_column: str = "ALTER TABLE %(table)s ADD %(column)s %(definition)s"
    sql_alter_column_type: str = "ALTER COLUMN %(column)s %(type)s%(collation)s%(null)s"
    sql_alter_column_null: str = "ALTER COLUMN %(column)s %(type)s NULL"
    sql_alter_column_not_null: str = "ALTER COLUMN %(column)s %(type)s NOT NULL"
    sql_alter_column_default: str = "ADD DEFAULT %(default)s FOR %(column)s"
    sql_delete_column: str = "ALTER TABLE %(table)s DROP COLUMN %(column)s"
    sql_delete_index: str = "DROP INDEX %(name)s ON %(table)s"
    sql_delete_fk: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"
    sql_delete_unique: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"
    sql_delete_default: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"

    def execute(self, sql: Any, params: Any = ()) -> None:
        """Execute a T-SQL DDL statement, skipping internal no-op markers."""
        if isinstance(sql, str) and _NOOP_ALTER_COLUMN in sql:
            return
        super().execute(sql, params)

    def remove_field(self, model: Any, field: Any) -> None:
        """Drop any attached T-SQL default constraints before dropping the column."""
        is_auto_m2m = bool(field.many_to_many and field.remote_field.through._meta.auto_created)
        if not is_auto_m2m and field.db_parameters(connection=self.connection)["type"] is not None:
            self._drop_default_constraints(model, field.column)
        super().remove_field(model, field)

    def quote_value(self, value: Any) -> str:
        """Quote a Python scalar literal for T-SQL DDL statements."""
        return quote_sql_literal(value, mode="tsql")

    def prepare_default(self, value: Any) -> str:
        """Render a literal default value for T-SQL ``DEFAULT`` constraints."""
        return self.quote_value(value)

    def alter_db_table(self, model: Any, old_db_table: str, new_db_table: str) -> None:
        """Rename a table using T-SQL ``EXEC sp_rename`` with string-literal arguments."""
        _ = model
        if old_db_table == new_db_table or (
            self.connection.features.ignores_table_name_case and old_db_table.lower() == new_db_table.lower()
        ):
            return
        self.execute(
            self.sql_rename_table
            % {
                "old_table": self.quote_value(self.quote_name(old_db_table)),
                "new_table": self.quote_value(new_db_table),
            }
        )
        if self.collect_sql:
            editor: Any = self
            editor.collected_table_renames[new_db_table] = editor.collected_table_renames.pop(
                old_db_table, old_db_table
            )
        for sql in self.deferred_sql:
            rename_fn = getattr(sql, "rename_table_references", None)
            if callable(rename_fn):
                rename_fn(old_db_table, new_db_table)

    def _alter_column_type_sql(
        self,
        model: Any,
        old_field: Any,
        new_field: Any,
        new_type: str,
        old_collation: str | None,
        new_collation: str | None,
    ) -> tuple[tuple[str, list[Any]], list[tuple[str, list[Any]]]]:
        editor: Any = self
        collate_sql = editor._collate_sql(new_collation, old_collation, model._meta.db_table)
        four_way = old_field.null and not new_field.null and (new_field.has_default() or new_field.has_db_default())
        fragment: tuple[str, list[Any]] = (
            self.sql_alter_column_type
            % {
                "column": self.quote_name(new_field.column),
                "type": new_type,
                "collation": f" {collate_sql}" if collate_sql else "",
                "null": " NULL" if (new_field.null or four_way) else " NOT NULL",
            },
            [],
        )
        return fragment, []

    def _rename_field_sql(self, table: str, old_field: Any, new_field: Any, new_type: str) -> str:
        _ = new_type
        return self.sql_rename_column % {
            "old_object": self.quote_value(f"{self.quote_name(table)}.{self.quote_name(old_field.column)}"),
            "new_column": self.quote_value(new_field.column),
        }

    def _alter_column_default_sql(
        self,
        model: Any,
        old_field: Any,
        new_field: Any,
        drop: bool = False,
    ) -> tuple[str, list[Any]]:
        if drop:
            return self._drop_default_constraint_fragment(model, old_field.column)
        self._drop_default_constraints(model, old_field.column)
        sql = self.sql_alter_column_default % {
            "column": self.quote_name(new_field.column),
            "default": self.prepare_default(self.effective_default(new_field)),
        }
        return sql, []

    def _alter_column_database_default_sql(
        self,
        model: Any,
        old_field: Any,
        new_field: Any,
        drop: bool = False,
    ) -> tuple[str, list[Any]]:
        if drop:
            return self._drop_default_constraint_fragment(model, old_field.column)
        self._drop_default_constraints(model, old_field.column)
        default_sql, params = self.db_default_sql(new_field)
        sql = self.sql_alter_column_default % {
            "column": self.quote_name(new_field.column),
            "default": default_sql,
        }
        return sql, list(params)

    def _get_default_constraint_names(self, model: Any, column: str) -> list[str]:
        if self.collect_sql and self.connection.connection is None:
            return []
        with self.connection.cursor() as cursor:
            cursor.execute(
                "SELECT dc.name FROM sys.default_constraints dc "
                "JOIN sys.tables t ON t.object_id = dc.parent_object_id "
                "JOIN sys.columns c ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id "
                "WHERE SCHEMA_NAME(t.schema_id) = SCHEMA_NAME() AND t.name = %s AND c.name = %s",
                [model._meta.db_table, column],
            )
            return [str(row[0]) for row in cursor.fetchall()]

    def _drop_default_constraint_fragment(self, model: Any, column: str) -> tuple[str, list[Any]]:
        constraint_names = self._get_default_constraint_names(model, column)
        if not constraint_names:
            return _NOOP_ALTER_COLUMN, []
        quoted_table = self.quote_name(model._meta.db_table)
        for constraint_name in constraint_names[:-1]:
            self.execute(self.sql_delete_default % {"table": quoted_table, "name": self.quote_name(constraint_name)})
        return f"DROP CONSTRAINT {self.quote_name(constraint_names[-1])}", []

    def _drop_default_constraints(self, model: Any, column: str) -> None:
        quoted_table = self.quote_name(model._meta.db_table)
        for constraint_name in self._get_default_constraint_names(model, column):
            self.execute(self.sql_delete_default % {"table": quoted_table, "name": self.quote_name(constraint_name)})


class MSSQLCursorWrapper(_QmarkFormatCursorWrapper):
    """Slotted DB-API cursor wrapper translating Django ``%s`` placeholders to ``?`` for SQL Server."""

    __slots__ = ()

    def _translate_sql(self, query: str) -> str:
        return _format_to_qmark_mssql(query)


class MSSQLClient(BaseDatabaseClient):
    """Django database client wrapper targeting ``sqlcmd``."""

    executable_name: str | None = "sqlcmd"


class MSSQLValidation(BaseDatabaseValidation):
    """Django field validation hooks for SQL Server."""


class MSSQLCreation(BaseDatabaseCreation):
    """Django test database creation and teardown for SQL Server."""

    def _create_test_db(self, verbosity: int, autoclobber: bool, keepdb: bool = False) -> str:
        """Create the test database using T-SQL ``CREATE DATABASE [name]``."""
        _ = (verbosity, autoclobber, keepdb)
        creation: Any = self
        test_database_name = str(creation._get_test_db_name())
        with creation._nodb_cursor() as cursor:
            cursor.execute(f"CREATE DATABASE {self.connection.ops.quote_name(test_database_name)}")
        return test_database_name

    def _destroy_test_db(self, test_database_name: str, verbosity: int) -> None:
        """Drop the test database after closing active sessions with ``SINGLE_USER`` rollback."""
        _ = verbosity
        creation: Any = self
        quoted = self.connection.ops.quote_name(test_database_name)
        with creation._nodb_cursor() as cursor:
            cursor.execute(f"ALTER DATABASE {quoted} SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            cursor.execute(f"DROP DATABASE {quoted}")


class MSSQLFeatures(BaseDatabaseFeatures):
    """Driver-free SQL Server capability flags."""

    uses_savepoints: bool = True
    can_release_savepoints: bool = False
    can_rollback_ddl: bool = True
    minimum_database_version: tuple[int, ...] | None = (16,)
    supports_sequence_reset: bool = False
    can_return_columns_from_insert: bool = True
    can_return_rows_from_bulk_insert: bool = False
    has_native_uuid_field: bool = True
    has_select_for_update: bool = False
    max_query_params: int | None = 2100
    requires_literal_defaults: bool = True
    supports_ignore_conflicts: bool = False
    supports_over_clause: bool = True
    supports_paramstyle_pyformat: bool = False
    supports_nullable_unique_constraints: bool = False
    supports_partially_nullable_unique_constraints: bool = False
    supports_order_by_nulls_modifier: bool = False
    supports_functions_in_partial_indexes: bool = False
    supports_expression_indexes: bool = False
    supports_comparing_boolean_expr: bool = False
    supports_json_field_contains: bool = False
    supports_json_negative_indexing: bool = False
    supports_tuple_lookups: bool = False
    supports_tuple_comparison_against_subquery: bool = False

    @cached_property
    def supports_boolean_expr_in_select_clause(self) -> bool:
        """SQL Server requires CASE expressions instead of bare boolean predicates in SELECT clauses."""
        return False

    @cached_property
    def supports_transactions(self) -> bool:
        """SQL Server supports transactional DDL and DML."""
        return True


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django SQL Server database wrapper backed by Vertebra native TDS 7.4 driver."""

    vendor: str = "mssql"
    display_name: str = "SQL Server (Vertebra)"
    driver_scheme: str = "mssql"
    Database: Any = SyncDBAPIModule(paramstyle="qmark")
    client_class = MSSQLClient
    creation_class = MSSQLCreation
    features_class = MSSQLFeatures
    introspection_class = MSSQLIntrospection
    ops_class = MSSQLOperations
    validation_class = MSSQLValidation
    SchemaEditorClass = MSSQLSchemaEditor

    data_types: dict[str, Any] = {
        "AutoField": "int",
        "BigAutoField": "bigint",
        "SmallAutoField": "smallint",
        "IntegerField": "int",
        "BigIntegerField": "bigint",
        "SmallIntegerField": "smallint",
        "PositiveIntegerField": "int",
        "PositiveBigIntegerField": "bigint",
        "PositiveSmallIntegerField": "smallint",
        "BooleanField": "bit",
        "CharField": "nvarchar(%(max_length)s)",
        "FileField": "nvarchar(%(max_length)s)",
        "FilePathField": "nvarchar(%(max_length)s)",
        "SlugField": "nvarchar(%(max_length)s)",
        "TextField": "nvarchar(max)",
        "BinaryField": "varbinary(max)",
        "DateField": "date",
        "DateTimeField": "datetime2",
        "TimeField": "time",
        "DecimalField": "numeric(%(max_digits)s, %(decimal_places)s)",
        "DurationField": "bigint",
        "FloatField": "double precision",
        "IPAddressField": "nvarchar(15)",
        "GenericIPAddressField": "nvarchar(39)",
        "JSONField": "nvarchar(max)",
        "UUIDField": "uniqueidentifier",
    }
    data_type_check_constraints: dict[str, str] = {
        "PositiveIntegerField": "[%(column)s] >= 0",
        "PositiveBigIntegerField": "[%(column)s] >= 0",
        "PositiveSmallIntegerField": "[%(column)s] >= 0",
    }
    data_types_suffix: dict[str, str] = {
        "AutoField": "IDENTITY (1, 1)",
        "BigAutoField": "IDENTITY (1, 1)",
        "SmallAutoField": "IDENTITY (1, 1)",
    }
    operators: dict[str, str] = dict(LIKE_ESCAPE_OPERATORS)
    pattern_esc: str = r"REPLACE(REPLACE(REPLACE(REPLACE({}, '\', '\\'), '%%', '\%%'), '_', '\_'), '[', '\[')"
    pattern_ops: dict[str, str] = {
        "contains": r"LIKE '%%' + {} + '%%' ESCAPE '\'",
        "icontains": r"LIKE '%%' + UPPER({}) + '%%' ESCAPE '\'",
        "startswith": r"LIKE {} + '%%' ESCAPE '\'",
        "istartswith": r"LIKE UPPER({}) + '%%' ESCAPE '\'",
        "endswith": r"LIKE '%%' + {} ESCAPE '\'",
        "iendswith": r"LIKE '%%' + UPPER({}) ESCAPE '\'",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize SQL Server DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``MSSQLConfig`` from Django ``DATABASES`` settings, TLS, Cloud SQL, and Entra options."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        overrides: dict[str, Any] = {
            key: options[key] for key in _DIRECT_OPTION_KEYS if key in options and options[key] is not None
        }
        if "broker" in options:
            overrides["broker"] = options["broker"]
        elif self._share_pool:
            overrides["broker"] = self._broker
        if self.pooler_config.cloud_sql_instance and "cloud_sql_instance" not in overrides:
            overrides["cloud_sql_instance"] = self.pooler_config.cloud_sql_instance

        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            return {"config": MSSQLConfig.from_url(explicit_dsn.strip(), **overrides)}

        raw_port = self.settings_dict.get("PORT")
        cfg_kwargs: dict[str, Any] = {
            "host": str(self.settings_dict.get("HOST") or "127.0.0.1"),
            "port": int(raw_port) if raw_port not in (None, "") else None,
            "database": str(self.settings_dict.get("NAME") or "master"),
            "user": str(self.settings_dict.get("USER") or "sa"),
            "password": str(self.settings_dict.get("PASSWORD") or ""),
            **overrides,
        }
        return {"config": MSSQLConfig._resolve_driver_config(None, cfg_kwargs)}

    def get_new_connection(self, conn_params: "Mapping[str, Any]") -> SyncDBAPIConnection:
        """Open an isolated native ``SyncDBAPIConnection`` using ``MSSQLConfig`` and its configured broker."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg, share_pool=False, broker=cfg.broker)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a DB-API cursor translating Django ``%s`` binds to SQL Server ``?`` binds."""
        _ = name
        return MSSQLCursorWrapper(self._open_cursor())

    def get_database_version(self) -> tuple[int, ...]:
        """Query the connected SQL Server ``ProductVersion`` and return a version tuple."""
        with self.temporary_connection() as cursor:
            cursor.execute("SELECT CAST(SERVERPROPERTY('ProductVersion') AS VARCHAR(64))")
            row = cursor.fetchone()
        version_str = str(row[0]) if row and row[0] is not None else "16.0"
        match = _VERSION_RE.search(version_str)
        return (16, 0) if match is None else tuple(int(group) for group in match.groups() if group is not None)


@functools.lru_cache(maxsize=2048)
def _format_to_qmark_mssql(sql: str) -> str:
    """Translate unquoted ``%s`` to ``?`` and ``%%`` to ``%``, skipping strings, ``[...]``/``"..."`` identifiers, and comments."""
    translated, _ = translate_format_placeholders(
        sql,
        placeholder="?",
        string_quotes=("'",),
        identifier_quotes=('"',),
        bracket_identifiers=True,
        backslash_escape=False,
    )
    return translated
