"""Django DuckDB DatabaseWrapper, introspection, operations, and schema editor."""

import datetime
import functools
import hashlib
import re
from collections.abc import Iterable, Mapping, Sequence
from decimal import Decimal
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.dbapi import SyncDBAPIModule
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
    FieldInfo,
    TableInfo,
    build_field_info,
    django_settings,
    extract_typed_options,
    make_constraint_entry,
    quote_double,
    render_lookup_cast,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable

    from django.db.models import Index
else:
    Index = ensure_module("django.db.models", package="django").Index

__all__ = (
    "DatabaseWrapper",
    "DuckDBClient",
    "DuckDBCreation",
    "DuckDBCursorWrapper",
    "DuckDBFeatures",
    "DuckDBIntrospection",
    "DuckDBOperations",
    "DuckDBSchemaEditor",
    "DuckDBValidation",
)

_DUCKDB_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?")
_DUCKDB_OPTION_CONVERTERS: Final[dict[str, "Callable[[Any], Any] | None"]] = {
    "memory_limit_mb": int,
    "threads": int,
    "temp_directory": str,
    "read_only": bool,
    "parquet_metadata_cache": bool,
    "httpfs_connection_caching": bool,
    "enable_http_metadata_cache": bool,
    "secrets": lambda raw: tuple(raw) if isinstance(raw, Sequence) else (raw,),
    "extensions": lambda raw: (raw,) if isinstance(raw, str) else tuple(raw),
    "init_statements": lambda raw: (raw,) if isinstance(raw, str) else tuple(raw),
    "config": lambda raw: {str(k): str(v) for k, v in dict(raw).items()},
}
_NEXTVAL_RE = re.compile(r"nextval\(\s*'([^']+)'\s*\)", re.IGNORECASE)
_ON_DELETE_RE = re.compile(r"\bON\s+DELETE\s+(CASCADE|SET\s+NULL|SET\s+DEFAULT|NO\s+ACTION)\b", re.IGNORECASE)
_EXTRACT_MAP: dict[str, str] = {"week_day": "dow", "iso_week_day": "isodow", "iso_year": "isoyear"}
_EXTRACT_PART_RE = re.compile(r"^[A-Z_]+$")
_FIXED_TZ_OFFSET_RE = re.compile(r"^(?:UTC)?([+-])(\d{2}):?(\d{2})$", re.IGNORECASE)
_AUTO_FIELD_TYPES: frozenset[str] = frozenset({"AutoField", "BigAutoField", "SmallAutoField"})


class DuckDBIntrospection(BaseDatabaseIntrospection):
    """DuckDB schema introspection over ``information_schema``, ``duckdb_constraints()``, and ``duckdb_indexes()``."""

    data_types_reverse: dict[Any, str] = {
        "integer": "IntegerField",
        "int4": "IntegerField",
        "bigint": "BigIntegerField",
        "int8": "BigIntegerField",
        "smallint": "SmallIntegerField",
        "int2": "SmallIntegerField",
        "hugeint": "BigIntegerField",
        "double": "FloatField",
        "float8": "FloatField",
        "float": "FloatField",
        "real": "FloatField",
        "decimal": "DecimalField",
        "numeric": "DecimalField",
        "varchar": "CharField",
        "text": "CharField",
        "boolean": "BooleanField",
        "bool": "BooleanField",
        "blob": "BinaryField",
        "bytea": "BinaryField",
        "date": "DateField",
        "timestamp": "DateTimeField",
        "timestamp with time zone": "DateTimeField",
        "timestamptz": "DateTimeField",
        "time": "TimeField",
        "interval": "DurationField",
        "uuid": "UUIDField",
        "json": "JSONField",
    }

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """Return tables and views in the active DuckDB schema."""
        cursor.execute(
            "SELECT table_name, CASE WHEN table_type = 'VIEW' THEN 'v' ELSE 't' END "
            "FROM information_schema.tables WHERE table_schema = current_schema() ORDER BY table_name"
        )
        return [TableInfo(row[0], row[1]) for row in cursor.fetchall()]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` metadata describing columns of ``table_name``."""
        cursor.execute(
            "SELECT column_name, data_type, character_maximum_length, "
            "numeric_precision, numeric_scale, is_nullable, column_default "
            "FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = %s ORDER BY ordinal_position",
            [table_name],
        )
        return [
            build_field_info(
                name=row[0],
                type_code=_normalize_duckdb_type(str(row[1])),
                internal_size=row[2],
                precision=row[3],
                scale=row[4],
                null_ok=str(row[5]).upper() == "YES",
                default=row[6],
            )
            for row in cursor.fetchall()
        ]

    def get_sequences(self, cursor: Any, table_name: str, table_fields: Iterable[Any] = ()) -> list[Any]:
        """Return sequence descriptors extracted from ``nextval('...')`` column defaults on ``table_name``."""
        _ = table_fields
        cursor.execute(
            "SELECT column_name, column_default FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = %s AND column_default IS NOT NULL "
            "ORDER BY ordinal_position",
            [table_name],
        )
        return [
            {"table": table_name, "column": col_name, "name": match.group(1)}
            for col_name, col_default in cursor.fetchall()
            if (match := _NEXTVAL_RE.search(str(col_default))) is not None
        ]

    def get_relations(self, cursor: Any, table_name: str) -> Any:
        """Return Django 6.0 foreign key mapping ``{column: (ref_column, ref_table, db_on_delete)}``."""
        cursor.execute(
            "SELECT constraint_column_names, referenced_table, referenced_column_names, constraint_text "
            "FROM duckdb_constraints() "
            "WHERE schema_name = current_schema() AND table_name = %s AND constraint_type = 'FOREIGN KEY'",
            [table_name],
        )
        relations: dict[str, tuple[str, str, Any]] = {}
        on_delete_types: dict[str, Any] = getattr(self, "on_delete_types", {})
        for col_names, ref_table, ref_col_names, constraint_text in cursor.fetchall():
            if not col_names or not ref_table or not ref_col_names:
                continue
            match = _ON_DELETE_RE.search(str(constraint_text)) if constraint_text else None
            delete_rule = " ".join(match.group(1).upper().split()) if match is not None else None
            relations[str(col_names[0])] = (
                str(ref_col_names[0]),
                str(ref_table),
                on_delete_types.get(delete_rule) if delete_rule is not None else None,
            )
        return relations

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return primary key, unique, foreign key, check, and index constraints for ``table_name``."""
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT constraint_name, constraint_type, constraint_column_names, "
            "referenced_table, referenced_column_names, constraint_text, constraint_index "
            "FROM duckdb_constraints() "
            "WHERE schema_name = current_schema() AND table_name = %s "
            "AND constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY', 'CHECK')",
            [table_name],
        )
        for raw_name, ctype, col_names, ref_table, ref_col_names, constraint_text, cidx in cursor.fetchall():
            name = str(raw_name) if raw_name else f"{table_name}_{str(ctype).lower().replace(' ', '_')}_{cidx}"
            fk = (
                (str(ref_table), str(ref_col_names[0]))
                if ctype == "FOREIGN KEY" and ref_table and ref_col_names
                else None
            )
            constraints[name] = make_constraint_entry(
                columns=[str(col) for col in (col_names or ())],
                primary_key=ctype == "PRIMARY KEY",
                unique=ctype in {"PRIMARY KEY", "UNIQUE"},
                foreign_key=fk,
                check=ctype == "CHECK",
                definition=str(constraint_text) if ctype == "CHECK" and constraint_text is not None else None,
                include_type=True,
            )
        cursor.execute(
            "SELECT index_name, is_unique, is_primary, expressions, sql FROM duckdb_indexes() "
            "WHERE schema_name = current_schema() AND table_name = %s",
            [table_name],
        )
        for index_name, is_unique, is_primary, expressions, index_sql in cursor.fetchall():
            idx_key = str(index_name)
            if idx_key in constraints:
                continue
            cols = _parse_index_columns(expressions)
            constraints[idx_key] = make_constraint_entry(
                columns=cols,
                orders=["ASC"] * len(cols),
                primary_key=bool(is_primary),
                unique=bool(is_unique),
                index=True,
                constraint_type=Index.suffix,
                definition=str(index_sql) if index_sql is not None else None,
            )
        return constraints


class DuckDBOperations(BaseDatabaseOperations):
    """DuckDB SQL compilation and execution operations for Django."""

    compiler_module: str = "django.db.models.sql.compiler"
    cast_char_field_without_max_length: str = "varchar"
    cast_data_types: dict[str, str] = {
        "AutoField": "integer",
        "BigAutoField": "bigint",
        "SmallAutoField": "smallint",
        "TextField": "varchar",
    }
    explain_prefix: str | None = "EXPLAIN"

    def max_name_length(self) -> int:
        """Return DuckDB identifier length limit (63 bytes)."""
        return 63

    def quote_name(self, name: str) -> str:
        """Double-quote a DuckDB identifier while escaping embedded double quotes."""
        return quote_double(name)

    def no_limit_value(self) -> None:
        """Return None so unbounded DuckDB OFFSET queries omit LIMIT."""
        return

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render ``LIMIT`` and ``OFFSET`` SQL clauses for DuckDB queries."""
        parts: list[str] = []
        if high_mark is not None:
            parts.append(f"LIMIT {max(high_mark - low_mark, 0)}")
        if low_mark:
            parts.append(f"OFFSET {low_mark}")
        return " ".join(parts)

    def returning_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]:
        """Render ``RETURNING`` clause for DuckDB INSERT and UPDATE statements."""
        if not fields:
            return "", ()
        columns = [f"{self.quote_name(field.model._meta.db_table)}.{self.quote_name(field.column)}" for field in fields]
        return f"RETURNING {', '.join(columns)}", ()

    def lookup_cast(self, lookup_type: str, internal_type: str | None = None) -> str:
        """Cast non-text columns to ``VARCHAR`` for string lookups and uppercase for ``i*`` lookups."""
        return render_lookup_cast(lookup_type, internal_type, cast_type="VARCHAR")

    def date_extract_sql(self, lookup_type: str, sql: str, params: Sequence[Any]) -> tuple[str, tuple[Any, ...]]:
        """Render ``EXTRACT(... FROM ...)`` SQL for DuckDB date lookups."""
        if lookup_type == "week_day":
            return f"EXTRACT(DOW FROM {sql}) + 1", tuple(params)
        mapped = _EXTRACT_MAP.get(lookup_type, lookup_type).upper()
        if not _EXTRACT_PART_RE.fullmatch(mapped):
            msg = f"Invalid lookup type: {lookup_type!r}"
            raise ValueError(msg)
        return f"EXTRACT({mapped} FROM {sql})", tuple(params)

    def datetime_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-adjusted ``EXTRACT(... FROM ...)`` SQL for DuckDB datetimes."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return self.date_extract_sql(lookup_type, shifted_sql, shifted_params)

    def datetime_cast_date_sql(
        self, sql: str, params: Sequence[Any], tzname: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-adjusted ``CAST(... AS DATE)`` SQL for DuckDB datetimes."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"CAST({shifted_sql} AS DATE)", shifted_params

    def datetime_cast_time_sql(
        self, sql: str, params: Sequence[Any], tzname: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-adjusted ``CAST(... AS TIME)`` SQL for DuckDB datetimes."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"CAST({shifted_sql} AS TIME)", shifted_params

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render ``DATE_TRUNC(%s, ...)`` SQL for DuckDB dates."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"DATE_TRUNC(%s, {shifted_sql})", (lookup_type, *shifted_params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> Any:
        """Render timezone-adjusted ``DATE_TRUNC(%s, ...)`` SQL for DuckDB datetimes."""
        return self.date_trunc_sql(lookup_type, sql, params, tzname=tzname)

    def time_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None = None,
    ) -> Any:
        """Render ``DATE_TRUNC(%s, ...)`` anchored to a base date and cast to ``TIME`` for DuckDB."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return (
            f"CAST(DATE_TRUNC(%s, (DATE '1970-01-01' + CAST({shifted_sql} AS TIME))) AS TIME)",
            (lookup_type, *shifted_params),
        )

    def regex_lookup(self, lookup_type: str) -> str:
        """Render DuckDB ``REGEXP_MATCHES`` predicate for ``regex`` and ``iregex`` lookups."""
        return "REGEXP_MATCHES(%s, %s, 'i')" if lookup_type == "iregex" else "REGEXP_MATCHES(%s, %s)"

    def sql_flush(
        self,
        style: Any,
        tables: Sequence[str],
        *,
        reset_sequences: bool = False,
        allow_cascade: bool = False,
    ) -> list[str]:
        """Generate ``DELETE FROM`` statements flushing ``tables`` with optional sequence resets."""
        _ = allow_cascade
        if not tables:
            return []
        statements = [
            f"{style.SQL_KEYWORD('DELETE')} {style.SQL_KEYWORD('FROM')} {style.SQL_FIELD(self.quote_name(table))};"
            for table in tables
        ]
        if reset_sequences:
            sequences: list[Any] = []
            with self.connection.cursor() as cursor:
                for table in tables:
                    sequences.extend(self.connection.introspection.get_sequences(cursor, table))
            statements.extend(self.sequence_reset_by_name_sql(style, sequences))
        return statements

    def sequence_reset_by_name_sql(self, style: Any, sequences: Sequence[Mapping[str, Any]]) -> list[str]:
        """Generate DuckDB statements detaching, resetting to ``1``, and reattaching each sequence."""
        statements: list[str] = []
        for seq in sequences:
            table = str(seq["table"])
            column = str(seq.get("column") or "id")
            seq_name = str(seq.get("name") or f"{table}_{column}_seq")
            quoted_table = self.quote_name(table)
            quoted_col = self.quote_name(column)
            escaped_seq = seq_name.replace("'", "''")
            statements.extend(
                (
                    (
                        f"{style.SQL_KEYWORD('ALTER TABLE')} {style.SQL_FIELD(quoted_table)} "
                        f"{style.SQL_KEYWORD('ALTER COLUMN')} {style.SQL_FIELD(quoted_col)} "
                        f"{style.SQL_KEYWORD('DROP DEFAULT')};"
                    ),
                    (
                        f"{style.SQL_KEYWORD('CREATE OR REPLACE SEQUENCE')} {style.SQL_FIELD(self.quote_name(seq_name))} "
                        f"{style.SQL_KEYWORD('START')} 1;"
                    ),
                    (
                        f"{style.SQL_KEYWORD('ALTER TABLE')} {style.SQL_FIELD(quoted_table)} "
                        f"{style.SQL_KEYWORD('ALTER COLUMN')} {style.SQL_FIELD(quoted_col)} "
                        f"{style.SQL_KEYWORD('SET DEFAULT')} nextval('{escaped_seq}');"
                    ),
                )
            )
        return statements

    def format_for_duration_arithmetic(self, sql: str) -> str:
        """Return DuckDB duration SQL unchanged because DuckDB supports native ``INTERVAL`` arithmetic."""
        return sql

    def fk_on_delete_sql(self, operation: str) -> str:
        """Return empty SQL for default foreign key rules and reject unsupported DuckDB ``ON DELETE`` clauses."""
        if operation == "":
            return ""
        msg = f"DuckDB does not support ON DELETE {operation}."
        raise NotImplementedError(msg)

    def prep_for_iexact_query(self, x: Any) -> str:
        """Return ``x`` as a plain string because DuckDB ``iexact`` uses ``= UPPER(%s)`` instead of ``LIKE``."""
        return str(x)

    def subtract_temporals(
        self,
        internal_type: str,
        lhs: tuple[str, Sequence[Any]],
        rhs: tuple[str, Sequence[Any]],
    ) -> tuple[str, tuple[Any, ...]]:
        """Render temporal subtraction SQL yielding DuckDB ``INTERVAL`` values."""
        lhs_sql, lhs_params = lhs
        rhs_sql, rhs_params = rhs
        if internal_type == "DateField":
            return f"(INTERVAL 1 DAY * ({lhs_sql} - {rhs_sql}))", (*lhs_params, *rhs_params)
        return f"({lhs_sql} - {rhs_sql})", (*lhs_params, *rhs_params)

    def adapt_datetimefield_value(self, value: datetime.datetime | None) -> str | None:
        """Format a Python ``datetime`` for DuckDB ``TIMESTAMP`` storage, normalizing aware values to UTC."""
        if value is None:
            return None
        if value.tzinfo is not None:
            if not django_settings.USE_TZ:
                msg = "DuckDB backend does not support timezone-aware datetimes when USE_TZ is False."
                raise ValueError(msg)
            value = value.astimezone(datetime.UTC).replace(tzinfo=None)
        return value.isoformat(sep=" ")

    def _convert_field_to_tz(
        self,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        if not django_settings.USE_TZ or tzname is None:
            return sql, tuple(params)
        conn_tzname = self.connection.timezone_name
        if tzname == conn_tzname:
            return sql, tuple(params)
        tz_fixed = _parse_fixed_tz_offset(tzname)
        conn_fixed = _parse_fixed_tz_offset(conn_tzname)
        if tz_fixed is not None and conn_fixed is not None:
            delta_seconds = tz_fixed - conn_fixed
            if delta_seconds == 0:
                return sql, tuple(params)
            return f"({sql} + (INTERVAL 1 SECOND * %s))", (*params, delta_seconds)
        return f"(({sql} AT TIME ZONE %s) AT TIME ZONE %s)", (
            *params,
            _validate_tz_name(conn_tzname),
            _validate_tz_name(tzname),
        )


class DuckDBSchemaEditor(BaseDatabaseSchemaEditor):
    """DuckDB DDL schema editor emitting sequences for auto-increment fields and inline foreign keys."""

    sql_create_sequence: str = "CREATE SEQUENCE IF NOT EXISTS %(sequence)s START 1"
    sql_delete_sequence: str = "DROP SEQUENCE IF EXISTS %(sequence)s"
    sql_create_inline_fk: str | None = "REFERENCES %(to_table)s (%(to_column)s)%(on_delete_db)s"
    sql_delete_table: str = "DROP TABLE IF EXISTS %(table)s"
    sql_alter_column_type: str = "ALTER COLUMN %(column)s TYPE %(type)s"
    sql_alter_column_null: str = "ALTER COLUMN %(column)s DROP NOT NULL"
    sql_alter_column_not_null: str = "ALTER COLUMN %(column)s SET NOT NULL"
    sql_alter_column_default: str = "ALTER COLUMN %(column)s SET DEFAULT %(default)s"
    sql_alter_column_no_default: str = "ALTER COLUMN %(column)s DROP DEFAULT"
    sql_delete_index: str = "DROP INDEX IF EXISTS %(name)s"
    sql_delete_unique: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"

    def create_model(self, model: Any) -> None:
        """Create required DuckDB sequences for auto-increment fields before creating the table."""
        for field in model._meta.local_fields:
            if field.get_internal_type() in _AUTO_FIELD_TYPES:
                seq_name = self._sequence_name(model._meta.db_table, field.column)
                self.execute(self.sql_create_sequence % {"sequence": self.quote_name(seq_name)})
        super().create_model(model)

    def add_field(self, model: Any, field: Any) -> None:
        """Create the backing DuckDB sequence for auto-increment fields before adding the column."""
        if field.get_internal_type() in _AUTO_FIELD_TYPES:
            seq_name = self._sequence_name(model._meta.db_table, field.column)
            self.execute(self.sql_create_sequence % {"sequence": self.quote_name(seq_name)})
        super().add_field(model, field)

    def column_sql(
        self,
        model: Any,
        field: Any,
        include_default: bool = False,
    ) -> tuple[None, None] | tuple[str, list[Any]]:
        """Return column DDL, attaching ``DEFAULT nextval(...)`` for auto-increment fields."""
        sql, params = super().column_sql(model, field, include_default=include_default)
        if sql is None or params is None:
            return None, None
        if field.get_internal_type() in _AUTO_FIELD_TYPES and "DEFAULT " not in sql.upper():
            seq_name = self._sequence_name(model._meta.db_table, field.column)
            escaped_seq = seq_name.replace("'", "''")
            sql = f"{sql} DEFAULT nextval('{escaped_seq}')"
        return sql, params

    def delete_model(self, model: Any) -> None:
        """Drop the model table and any backing DuckDB auto-increment sequences."""
        super().delete_model(model)
        for field in model._meta.local_fields:
            if field.get_internal_type() in _AUTO_FIELD_TYPES:
                seq_name = self._sequence_name(model._meta.db_table, field.column)
                self.execute(self.sql_delete_sequence % {"sequence": self.quote_name(seq_name)})

    def quote_value(self, value: Any) -> str:
        """Format a Python literal value for inline DuckDB DDL defaults."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float, Decimal)):
            return str(value)
        if isinstance(value, (bytes, bytearray, memoryview)):
            return f"from_hex('{bytes(value).hex()}')"
        escaped = str(value).replace("'", "''")
        return f"'{escaped}'"

    def prepare_default(self, value: Any) -> str:
        """Prepare a literal default value for DuckDB DDL statements."""
        return self.quote_value(value)

    def _sequence_name(self, table_name: str, column_name: str) -> str:
        """Build a DuckDB sequence identifier truncated to ``ops.max_name_length()``."""
        raw = f"{table_name}_{column_name}_seq"
        max_len = self.connection.ops.max_name_length() or 63
        if len(raw) <= max_len:
            return raw
        digest = hashlib.blake2b(raw.encode("utf-8"), digest_size=4).hexdigest()
        suffix = f"_{digest}_seq"
        prefix_len = max(max_len - len(suffix), 1)
        return f"{raw[:prefix_len]}{suffix}"


class DuckDBCursorWrapper(_QmarkFormatCursorWrapper):
    """Cursor wrapper translating Django ``%s`` placeholders to ``?`` outside quotes and comments."""

    __slots__ = ()

    def _translate_sql(self, query: str) -> str:
        return _format_to_qmark(query)


class DuckDBClient(BaseDatabaseClient):
    """DuckDB CLI client wrapper for ``manage.py dbshell``."""

    executable_name: str | None = "duckdb"

    @classmethod
    def settings_to_cmd_args_env(
        cls,
        settings_dict: Mapping[str, Any],
        parameters: Iterable[str],
    ) -> tuple[list[str], dict[str, str] | None]:
        """Build ``duckdb`` CLI arguments for ``settings_dict``."""
        args = [cls.executable_name or "duckdb"]
        db_name = str(settings_dict.get("NAME") or "")
        if db_name and db_name != ":memory:":
            args.append(db_name)
        args.extend(parameters)
        return args, None


class DuckDBValidation(BaseDatabaseValidation):
    """DuckDB backend validation hooks."""


class DuckDBCreation(BaseDatabaseCreation):
    """DuckDB test database lifecycle manager for ``:memory:`` and file-backed databases."""

    def _get_test_db_name(self) -> str:
        """Resolve the DuckDB test database path, defaulting to ``:memory:`` when unset."""
        test_settings = self.connection.settings_dict.get("TEST") or {}
        if test_settings.get("NAME"):
            return str(test_settings["NAME"])
        db_name = str(self.connection.settings_dict.get("NAME") or ":memory:")
        if db_name == ":memory:":
            return ":memory:"
        db_path = Path(db_name)
        return str(db_path.with_name(f"test_{db_path.name}"))

    def _create_test_db(self, verbosity: int, autoclobber: bool, keepdb: bool = False) -> str:
        """Prepare a ``:memory:`` or file-backed DuckDB test database without running ``CREATE DATABASE``."""
        _ = verbosity
        test_database_name = str(self._get_test_db_name() or ":memory:")
        if test_database_name == ":memory:":
            return ":memory:"
        db_path = Path(test_database_name)
        if db_path.exists() and not keepdb and autoclobber:
            db_path.unlink(missing_ok=True)
            Path(f"{test_database_name}.wal").unlink(missing_ok=True)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        return test_database_name

    def _destroy_test_db(self, test_database_name: str, verbosity: int) -> None:
        """Remove a file-backed DuckDB test database and any WAL sidecar."""
        _ = verbosity
        if not test_database_name or test_database_name == ":memory:":
            return
        Path(test_database_name).unlink(missing_ok=True)
        Path(f"{test_database_name}.wal").unlink(missing_ok=True)


class DuckDBFeatures(BaseDatabaseFeatures):
    """DuckDB database capability flags for Django ORM compilation and execution."""

    uses_savepoints: bool = True
    can_release_savepoints: bool = True
    can_return_columns_from_insert: bool = True
    can_return_rows_from_bulk_insert: bool = True
    has_native_uuid_field: bool = True
    has_native_json_field: bool = True
    has_native_duration_field: bool = True
    supports_paramstyle_pyformat: bool = False
    requires_literal_defaults: bool = True
    supports_on_delete_db_cascade: bool = False
    supports_on_delete_db_default: bool = False
    supports_on_delete_db_null: bool = False

    @cached_property
    def supports_transactions(self) -> bool:
        """DuckDB supports transactional DML and savepoints."""
        return True


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django DuckDB database wrapper backed by Vertebra ``SyncDBAPIConnection`` and ``DuckDBConfig``."""

    vendor: str = "duckdb"
    display_name: str = "DuckDB (Vertebra)"
    driver_scheme: str = "duckdb"
    Database: Any = SyncDBAPIModule(paramstyle="qmark")
    SchemaEditorClass = DuckDBSchemaEditor
    client_class = DuckDBClient
    creation_class = DuckDBCreation
    features_class = DuckDBFeatures
    introspection_class = DuckDBIntrospection
    ops_class = DuckDBOperations
    validation_class = DuckDBValidation

    data_types: dict[str, str] = {
        "AutoField": "integer",
        "BigAutoField": "bigint",
        "SmallAutoField": "smallint",
        "IntegerField": "integer",
        "BigIntegerField": "bigint",
        "SmallIntegerField": "smallint",
        "PositiveIntegerField": "integer",
        "PositiveBigIntegerField": "bigint",
        "PositiveSmallIntegerField": "smallint",
        "BooleanField": "boolean",
        "CharField": "varchar",
        "FileField": "varchar",
        "FilePathField": "varchar",
        "SlugField": "varchar",
        "TextField": "varchar",
        "BinaryField": "blob",
        "DateField": "date",
        "DateTimeField": "timestamp",
        "TimeField": "time",
        "DecimalField": "decimal(%(max_digits)s, %(decimal_places)s)",
        "DurationField": "interval",
        "FloatField": "double",
        "IPAddressField": "varchar",
        "GenericIPAddressField": "varchar",
        "JSONField": "json",
        "UUIDField": "uuid",
    }
    data_type_check_constraints: dict[str, str] = {
        "PositiveBigIntegerField": '"%(column)s" >= 0',
        "PositiveIntegerField": '"%(column)s" >= 0',
        "PositiveSmallIntegerField": '"%(column)s" >= 0',
    }
    operators: dict[str, str] = dict(LIKE_ESCAPE_OPERATORS)
    pattern_esc: str = r"REPLACE(REPLACE(REPLACE({}, '\', '\\'), '%%', '\%%'), '_', '\_')"
    pattern_ops: dict[str, str] = {
        "contains": r"LIKE '%%' || {} || '%%' ESCAPE '\'",
        "icontains": r"LIKE '%%' || UPPER({}) || '%%' ESCAPE '\'",
        "startswith": r"LIKE {} || '%%' ESCAPE '\'",
        "istartswith": r"LIKE UPPER({}) || '%%' ESCAPE '\'",
        "endswith": r"LIKE '%%' || {} ESCAPE '\'",
        "iendswith": r"LIKE '%%' || UPPER({}) ESCAPE '\'",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize DuckDB DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    def get_database_version(self) -> tuple[int, ...]:
        """Query the embedded DuckDB engine version via ``SELECT version()``."""
        with self.temporary_connection() as cursor:
            cursor.execute("SELECT version()")
            row = cursor.fetchone()
        version_str = str(row[0]) if row and row[0] is not None else "1.0.0"
        match = _DUCKDB_VERSION_RE.search(version_str)
        return (1, 0, 0) if match is None else tuple(int(group) for group in match.groups() if group is not None)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``DuckDBConfig`` from Django ``NAME`` and ``OPTIONS``."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        cfg_kwargs: dict[str, Any] = {
            "broker": options.get("broker") if "broker" in options else (self._broker if self._share_pool else None),
            **extract_typed_options(options, _DUCKDB_OPTION_CONVERTERS),
        }
        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            cfg = DuckDBConfig.from_url(explicit_dsn.strip(), **cfg_kwargs)
        else:
            db_path = str(self.settings_dict.get("NAME") or ":memory:")
            cfg = DuckDBConfig(path=db_path, database=db_path, **cfg_kwargs)
        return {"config": cfg}

    def create_cursor(self, name: str | None = None) -> DuckDBCursorWrapper:
        """Create and return a ``DuckDBCursorWrapper`` around the active DBAPI cursor."""
        _ = name
        return DuckDBCursorWrapper(self._open_cursor())


@functools.lru_cache(maxsize=2048)
def _format_to_qmark(sql: str) -> str:
    """Translate Django ``%s`` placeholders to DuckDB ``?`` outside quotes and comments."""
    translated, _ = translate_format_placeholders(
        sql,
        placeholder="?",
        string_quotes=("'",),
        identifier_quotes=('"',),
        backslash_escape=False,
    )
    return translated


def _normalize_duckdb_type(raw_type: str) -> str:
    lowered = raw_type.strip().lower()
    paren_idx = lowered.find("(")
    return lowered[:paren_idx].strip() if paren_idx != -1 else lowered


def _parse_index_columns(expressions: Any) -> list[str]:
    if expressions is None:
        return []
    if isinstance(expressions, (list, tuple)):
        return [str(item).strip().strip('"').strip("'") for item in expressions if str(item).strip()]
    raw = str(expressions).strip()
    if raw.startswith("[") and raw.endswith("]"):
        raw = raw[1:-1]
    return [part.strip().strip("'").strip('"') for part in raw.split(",") if part.strip()] if raw else []


def _parse_fixed_tz_offset(tzname: str) -> int | None:
    normalized = tzname.strip()
    if normalized.upper() in {"UTC", "GMT", "ETC/UTC", "Z"}:
        return 0
    fixed_match = _FIXED_TZ_OFFSET_RE.fullmatch(normalized)
    if fixed_match is not None:
        sign = 1 if fixed_match.group(1) == "+" else -1
        return sign * (int(fixed_match.group(2)) * 3600 + int(fixed_match.group(3)) * 60)
    return None


def _validate_tz_name(tzname: str) -> str:
    normalized = tzname.strip()
    if _parse_fixed_tz_offset(normalized) is not None:
        return normalized
    try:
        ZoneInfo(normalized)
    except ZoneInfoNotFoundError as exc:
        msg = f"Unknown timezone: {tzname!r}"
        raise ValueError(msg) from exc
    return normalized
