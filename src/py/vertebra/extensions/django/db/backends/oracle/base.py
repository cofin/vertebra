"""Django Oracle DatabaseWrapper over vertebra.db.dbapi with mTLS Wallet and LeaseBroker."""

from __future__ import annotations

import functools
from collections.abc import Iterable, Mapping, Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, Self, cast
from urllib.parse import quote

from vertebra.db.adapters.oracle import OracleConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import DatabaseWrapperMixin
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from django.db.backends.base.base import BaseDatabaseWrapper
    from django.db.backends.base.introspection import BaseDatabaseIntrospection, FieldInfo, TableInfo
    from django.db.backends.base.operations import BaseDatabaseOperations
    from django.db.backends.oracle.client import DatabaseClient as OracleDatabaseClient
    from django.db.backends.oracle.creation import DatabaseCreation as OracleDatabaseCreation
    from django.db.backends.oracle.features import DatabaseFeatures as OracleDatabaseFeatures
    from django.db.backends.oracle.schema import DatabaseSchemaEditor as OracleDatabaseSchemaEditor
    from django.db.backends.oracle.validation import DatabaseValidation as OracleDatabaseValidation
    from django.db.backends.utils import strip_quotes, truncate_name
else:
    BaseDatabaseWrapper = ensure_module("django.db.backends.base.base", package="django").BaseDatabaseWrapper
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    FieldInfo = _introspection_mod.FieldInfo
    TableInfo = _introspection_mod.TableInfo
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations
    _utils_mod = ensure_module("django.db.backends.utils", package="django")
    strip_quotes = _utils_mod.strip_quotes
    truncate_name = _utils_mod.truncate_name
    OracleDatabaseClient = ensure_module("django.db.backends.oracle.client", package="django").DatabaseClient
    OracleDatabaseCreation = ensure_module("django.db.backends.oracle.creation", package="django").DatabaseCreation
    OracleDatabaseFeatures = ensure_module("django.db.backends.oracle.features", package="django").DatabaseFeatures
    OracleDatabaseSchemaEditor = ensure_module(
        "django.db.backends.oracle.schema", package="django"
    ).DatabaseSchemaEditor
    OracleDatabaseValidation = ensure_module(
        "django.db.backends.oracle.validation", package="django"
    ).DatabaseValidation

__all__ = ("DatabaseWrapper", "OracleCursorWrapper")

_ORACLE_TRUNC_FORMATS: dict[str, str] = {
    "year": "YEAR",
    "quarter": "Q",
    "month": "MONTH",
    "week": "IW",
    "day": "DDD",
    "hour": "HH24",
    "minute": "MI",
}


@functools.lru_cache(maxsize=2048)
def _format_to_named(sql: str) -> tuple[str, int]:
    """Translate unquoted ``%s`` placeholders to ``:arg0``, ``:arg1``, ... and unescape ``%%``."""
    if "%" not in sql:
        return sql, 0
    out: list[str] = []
    length = len(sql)
    idx = 0
    arg_index = 0
    while idx < length:
        ch = sql[idx]
        if ch == "-" and idx + 1 < length and sql[idx + 1] == "-":
            nl = sql.find("\n", idx + 2)
            end = length if nl == -1 else nl + 1
            out.append(sql[idx:end])
            idx = end
            continue
        if ch == "/" and idx + 1 < length and sql[idx + 1] == "*":
            close_idx = sql.find("*/", idx + 2)
            end = length if close_idx == -1 else close_idx + 2
            out.append(sql[idx:end])
            idx = end
            continue
        if ch in ("'", '"'):
            quote_ch = ch
            out.append(quote_ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                if c == quote_ch:
                    out.append(c)
                    if idx + 1 < length and sql[idx + 1] == quote_ch:
                        idx += 1
                        out.append(quote_ch)
                        idx += 1
                        continue
                    idx += 1
                    break
                if c == "%" and quote_ch == "'" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "%" and idx + 1 < length:
            nxt = sql[idx + 1]
            if nxt == "s":
                out.append(f":arg{arg_index}")
                arg_index += 1
                idx += 2
                continue
            if nxt == "%":
                out.append("%")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out), arg_index


def _bind_named_args(args: Any, count: int) -> Any:
    """Convert positional sequence arguments into ``{arg0: ..., arg1: ...}`` bindings."""
    if args is None:
        return ()
    if isinstance(args, Mapping) or count == 0:
        return args
    if isinstance(args, Sequence) and not isinstance(args, (str, bytes, bytearray)):
        return {f"arg{i}": val for i, val in enumerate(args)}
    return args


class OracleCursorWrapper:
    """Cursor wrapper translating Django ``%s`` placeholders to Oracle ``:arg0`` named binds."""

    def __init__(self, cursor: Any) -> None:
        """Initialize cursor wrapper with underlying DBAPI cursor."""
        self.cursor = cursor

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with translated ``:argN`` named placeholders."""
        if args is None:
            return self.cursor.execute(query)
        translated, count = _format_to_named(query)
        return self.cursor.execute(translated, _bind_named_args(args, count))

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with translated ``:argN`` named placeholders."""
        translated, count = _format_to_named(query)
        bound = [_bind_named_args(row, count) for row in args] if count > 0 else args
        return self.cursor.executemany(translated, bound)

    def __getattr__(self, name: str) -> Any:
        """Delegate attribute lookup to underlying cursor."""
        return getattr(self.cursor, name)

    def __iter__(self) -> Any:
        """Iterate over result rows."""
        return iter(self.cursor)

    def __enter__(self) -> Self:
        """Enter cursor context."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit cursor context and close cursor."""
        self.cursor.close()


class _OracleOperations(BaseDatabaseOperations):
    """Driver-free Oracle SQL operations helper."""

    integer_field_ranges: dict[str, tuple[int, int]] = {
        "SmallIntegerField": (-99999999999, 99999999999),
        "IntegerField": (-99999999999, 99999999999),
        "BigIntegerField": (-9999999999999999999, 9999999999999999999),
        "PositiveBigIntegerField": (0, 9999999999999999999),
        "PositiveSmallIntegerField": (0, 99999999999),
        "PositiveIntegerField": (0, 99999999999),
        "SmallAutoField": (-99999, 99999),
        "AutoField": (-99999999999, 99999999999),
        "BigAutoField": (-9999999999999999999, 9999999999999999999),
    }
    set_operators: dict[str, str] = {**BaseDatabaseOperations.set_operators, "difference": "MINUS"}
    cast_char_field_without_max_length: str = "NVARCHAR2(2000)"
    cast_data_types: dict[str, str] = {
        "AutoField": "NUMBER(11)",
        "BigAutoField": "NUMBER(19)",
        "SmallAutoField": "NUMBER(5)",
        "TextField": "NVARCHAR2(2000)",
    }

    def max_name_length(self) -> int:
        """Return Oracle 12.2+ identifier length limit (128 bytes)."""
        return 128

    def no_limit_value(self) -> str | None:
        """Return None so Oracle OFFSET/FETCH omits explicit unbounded limits."""
        return None

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render ANSI OFFSET/FETCH SQL clauses for Oracle."""
        offset = low_mark or 0
        fetch = (high_mark - offset) if high_mark is not None else None
        clauses = [
            f"OFFSET {offset} ROWS" if offset else None,
            f"FETCH FIRST {fetch} ROWS ONLY" if fetch else None,
        ]
        return " ".join(clause for clause in clauses if clause)

    def quote_name(self, name: str) -> str:
        """Quote and uppercase an Oracle identifier truncated to ``max_name_length``."""
        if not name.startswith('"') and not name.endswith('"'):
            name = f'"{truncate_name(name, self.max_name_length())}"'
        return name.replace("%", "%%").upper()

    def pk_default_value(self) -> str:
        """Return the SQL placeholder for Oracle identity primary key defaults."""
        return "NULL"

    def prep_for_iexact_query(self, x: str) -> str:
        """Return pattern operand unchanged for Oracle iexact lookups."""
        return x

    def date_extract_sql(self, lookup_type: str, sql: str, params: Sequence[Any]) -> tuple[str, tuple[Any, ...]]:
        """Render Oracle ``EXTRACT`` or ``TO_CHAR`` SQL for date components."""
        if lookup_type == "week_day":
            return f"TO_NUMBER(TO_CHAR({sql}, 'D'))", tuple(params)
        if lookup_type == "iso_week_day":
            return f"TO_NUMBER(TO_CHAR({sql}, 'D'))", tuple(params)
        if lookup_type == "week":
            return f"TO_NUMBER(TO_CHAR({sql}, 'IW'))", tuple(params)
        if lookup_type == "quarter":
            return f"TO_NUMBER(TO_CHAR({sql}, 'Q'))", tuple(params)
        if lookup_type == "iso_year":
            return f"TO_NUMBER(TO_CHAR({sql}, 'IYYY'))", tuple(params)
        return f"EXTRACT({lookup_type.upper()} FROM {sql})", tuple(params)

    def datetime_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render Oracle datetime extraction SQL."""
        _ = tzname
        return self.date_extract_sql(lookup_type, sql, params)

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render Oracle ``TRUNC(...)`` SQL for dates."""
        _ = tzname
        fmt = _ORACLE_TRUNC_FORMATS.get(lookup_type, "DDD")
        return f"TRUNC({sql}, '{fmt}')", tuple(params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> Any:
        """Render Oracle ``TRUNC(...)`` SQL for timestamps."""
        return self.date_trunc_sql(lookup_type, sql, params, tzname=tzname)

    def sql_flush(
        self,
        style: Any,
        tables: Sequence[str],
        *,
        reset_sequences: bool = False,
        allow_cascade: bool = False,
    ) -> list[str]:
        """Generate ``TRUNCATE TABLE`` statements for Oracle."""
        _ = reset_sequences
        if not tables:
            return []
        suffix = f" {style.SQL_KEYWORD('CASCADE')}" if allow_cascade else ""
        return [
            f"{style.SQL_KEYWORD('TRUNCATE TABLE')} {style.SQL_FIELD(self.quote_name(table))}{suffix};"
            for table in tables
        ]

    def bulk_batch_size(self, fields: Sequence[Any], objs: Sequence[Any]) -> int:
        """Limit Oracle bulk insert batch sizes to stay within bind limits."""
        _ = fields
        return max(1, min(len(objs) or 1, 1000))

    def _get_no_autofield_sequence_name(self, table: str) -> str:
        name_length = self.max_name_length() - 3
        return f"{truncate_name(strip_quotes(table), name_length).upper()}_SQ"


class _OracleIntrospection(BaseDatabaseIntrospection):
    """Driver-free Oracle schema introspection helper."""

    data_types_reverse: dict[Any, str] = {
        "NUMBER": "DecimalField",
        "FLOAT": "FloatField",
        "BINARY_FLOAT": "FloatField",
        "BINARY_DOUBLE": "FloatField",
        "VARCHAR2": "CharField",
        "NVARCHAR2": "CharField",
        "CHAR": "CharField",
        "NCHAR": "CharField",
        "CLOB": "TextField",
        "NCLOB": "TextField",
        "BLOB": "BinaryField",
        "RAW": "BinaryField",
        "DATE": "DateField",
        "TIMESTAMP": "DateTimeField",
    }

    def identifier_converter(self, name: str) -> str:
        """Normalize Oracle uppercase identifiers to lowercase for comparison."""
        return name.lower()

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """Return table and view entries visible to the current Oracle user."""
        cursor.execute(
            "SELECT user_tables.table_name, 't' FROM user_tables UNION ALL SELECT view_name, 'v' FROM user_views"
        )
        return [TableInfo(self.identifier_converter(row[0]), row[1]) for row in cursor.fetchall()]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` metadata describing columns of ``table_name``."""
        cursor.execute(
            "SELECT column_name, data_type, char_length, data_precision, data_scale, nullable, data_default "
            "FROM user_tab_columns WHERE table_name = %s ORDER BY column_id",
            [table_name.upper()],
        )
        return [
            FieldInfo(
                name=self.identifier_converter(row[0]),
                type_code=cast("Any", str(row[1]).split("(", 1)[0].upper() if row[1] is not None else "VARCHAR2"),
                display_size=cast("Any", None),
                internal_size=row[2],
                precision=row[3],
                scale=row[4],
                null_ok=str(row[5]).upper() == "Y",
                default=row[6],
                collation=cast("Any", None),
            )
            for row in cursor.fetchall()
        ]

    def get_relations(self, cursor: Any, table_name: str) -> dict[str, tuple[str, str]]:
        """Return foreign key mapping ``{column_name: (target_column, target_table)}``."""
        cursor.execute(
            "SELECT a.column_name, b.column_name, b.table_name "
            "FROM user_constraints c "
            "JOIN user_cons_columns a ON c.constraint_name = a.constraint_name "
            "JOIN user_cons_columns b ON c.r_constraint_name = b.constraint_name AND a.position = b.position "
            "WHERE c.constraint_type = 'R' AND c.table_name = %s",
            [table_name.upper()],
        )
        return {
            self.identifier_converter(row[0]): (
                self.identifier_converter(row[1]),
                self.identifier_converter(row[2]),
            )
            for row in cursor.fetchall()
        }

    def get_sequences(self, cursor: Any, table_name: str, table_fields: Iterable[Any] = ()) -> list[Any]:
        """Return identity sequence descriptors attached to ``table_name``."""
        _ = table_fields
        cursor.execute(
            "SELECT column_name, sequence_name FROM user_tab_identity_cols WHERE table_name = %s",
            [table_name.upper()],
        )
        return [
            {
                "table": self.identifier_converter(table_name),
                "column": self.identifier_converter(row[0]),
                "name": row[1],
            }
            for row in cursor.fetchall()
        ]

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return primary key, unique, check, and foreign key constraints for ``table_name``."""
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT c.constraint_name, c.constraint_type, col.column_name, rcol.table_name, rcol.column_name "
            "FROM user_constraints c "
            "LEFT JOIN user_cons_columns col ON c.constraint_name = col.constraint_name "
            "LEFT JOIN user_cons_columns rcol ON c.r_constraint_name = rcol.constraint_name "
            "AND col.position = rcol.position "
            "WHERE c.table_name = %s ORDER BY c.constraint_name, col.position",
            [table_name.upper()],
        )
        for name, ctype, col, ref_table, ref_col in cursor.fetchall():
            norm_name = self.identifier_converter(name)
            fk = (
                (self.identifier_converter(ref_table), self.identifier_converter(ref_col))
                if ctype == "R" and ref_table and ref_col
                else None
            )
            entry = constraints.setdefault(
                norm_name,
                {
                    "columns": [],
                    "primary_key": ctype == "P",
                    "unique": ctype in {"P", "U"},
                    "foreign_key": fk,
                    "check": ctype == "C",
                    "index": ctype in {"P", "U"},
                    "definition": None,
                    "options": None,
                },
            )
            if col is not None:
                norm_col = self.identifier_converter(col)
                if norm_col not in entry["columns"]:
                    entry["columns"].append(norm_col)
        return constraints


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django Oracle database wrapper backed by Vertebra native driver and LeaseBroker."""

    vendor: str = "oracle"
    display_name: str = "Oracle (Vertebra)"
    Database: Any = SyncDBAPIModule(paramstyle="named")
    SchemaEditorClass = OracleDatabaseSchemaEditor
    client_class = OracleDatabaseClient
    creation_class = OracleDatabaseCreation
    features_class = OracleDatabaseFeatures
    introspection_class = _OracleIntrospection
    ops_class = _OracleOperations
    validation_class = OracleDatabaseValidation

    data_types: dict[str, str] = {
        "AutoField": "NUMBER(11) GENERATED BY DEFAULT ON NULL AS IDENTITY",
        "BigAutoField": "NUMBER(19) GENERATED BY DEFAULT ON NULL AS IDENTITY",
        "BinaryField": "BLOB",
        "BooleanField": "NUMBER(1)",
        "CharField": "NVARCHAR2(%(max_length)s)",
        "DateField": "DATE",
        "DateTimeField": "TIMESTAMP",
        "DecimalField": "NUMBER(%(max_digits)s, %(decimal_places)s)",
        "DurationField": "INTERVAL DAY(9) TO SECOND(6)",
        "FileField": "NVARCHAR2(%(max_length)s)",
        "FilePathField": "NVARCHAR2(%(max_length)s)",
        "FloatField": "DOUBLE PRECISION",
        "IntegerField": "NUMBER(11)",
        "JSONField": "NCLOB",
        "BigIntegerField": "NUMBER(19)",
        "IPAddressField": "VARCHAR2(15)",
        "GenericIPAddressField": "VARCHAR2(39)",
        "PositiveBigIntegerField": "NUMBER(19)",
        "PositiveIntegerField": "NUMBER(11)",
        "PositiveSmallIntegerField": "NUMBER(11)",
        "SlugField": "NVARCHAR2(%(max_length)s)",
        "SmallAutoField": "NUMBER(5) GENERATED BY DEFAULT ON NULL AS IDENTITY",
        "SmallIntegerField": "NUMBER(11)",
        "TextField": "NCLOB",
        "TimeField": "TIMESTAMP",
        "URLField": "VARCHAR2(%(max_length)s)",
        "UUIDField": "VARCHAR2(32)",
    }

    data_type_check_constraints: dict[str, str] = {
        "BooleanField": "%(qn_column)s IN (0,1)",
        "JSONField": "%(qn_column)s IS JSON",
        "PositiveBigIntegerField": "%(qn_column)s >= 0",
        "PositiveIntegerField": "%(qn_column)s >= 0",
        "PositiveSmallIntegerField": "%(qn_column)s >= 0",
    }

    _limited_data_types: tuple[str, ...] = ("clob", "nclob", "blob")

    operators: dict[str, str] = {
        "exact": "= %s",
        "iexact": "= UPPER(%s)",
        "contains": "LIKE TRANSLATE(%s USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "icontains": "LIKE UPPER(TRANSLATE(%s USING NCHAR_CS)) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "gt": "> %s",
        "gte": ">= %s",
        "lt": "< %s",
        "lte": "<= %s",
        "startswith": "LIKE TRANSLATE(%s USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "endswith": "LIKE TRANSLATE(%s USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "istartswith": "LIKE UPPER(TRANSLATE(%s USING NCHAR_CS)) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "iendswith": "LIKE UPPER(TRANSLATE(%s USING NCHAR_CS)) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
    }

    pattern_esc: str = r"REPLACE(REPLACE(REPLACE({}, '\', '\\'), '%%', '\%%'), '_', '\_')"
    pattern_ops: dict[str, str] = {
        "contains": "LIKE TRANSLATE( '%%' || {} || '%%' USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "icontains": "LIKE TRANSLATE( '%%' || UPPER({}) || '%%' USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "startswith": "LIKE TRANSLATE( {} || '%%' USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "istartswith": "LIKE TRANSLATE( UPPER({}) || '%%' USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "endswith": "LIKE TRANSLATE( '%%' || {} USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
        "iendswith": "LIKE TRANSLATE( '%%' || UPPER({}) USING NCHAR_CS) ESCAPE TRANSLATE('\\' USING NCHAR_CS)",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize Oracle DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    @property
    def is_pool(self) -> bool:
        """Return True when Django connection pooling is enabled in OPTIONS."""
        return bool(self.settings_dict.get("OPTIONS", {}).get("pool", False))

    @cached_property
    def oracle_version(self) -> tuple[int, ...]:
        """Return parsed Oracle database server version tuple."""
        with self.temporary_connection() as cursor:
            cursor.execute("SELECT VERSION FROM V$INSTANCE")
            row = cursor.fetchone()
        version_str = str(row[0]) if row and row[0] is not None else "23.0.0"
        return tuple(int(part) for part in version_str.split(".") if part.isdigit()) or (23, 0, 0)

    def get_database_version(self) -> tuple[int, ...]:
        """Return Oracle server version tuple."""
        return self.oracle_version

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``OracleConfig`` from Django ``DATABASES`` settings with escaped credentials."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        host = str(self.settings_dict.get("HOST") or "localhost")
        port = int(self.settings_dict.get("PORT") or 1521)
        name = str(self.settings_dict.get("NAME") or "FREEPDB1")
        user = str(self.settings_dict.get("USER") or "system")
        password = str(self.settings_dict.get("PASSWORD") or "")
        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            dsn = explicit_dsn.strip()
        else:
            quoted_user = quote(user, safe="")
            quoted_password = quote(password, safe="")
            quoted_name = quote(name, safe="")
            auth = f"{quoted_user}:{quoted_password}@" if (user and password) else (f"{quoted_user}@" if user else "")
            dsn = f"oracle://{auth}{host}:{port}/{quoted_name}"

        cfg_kwargs: dict[str, Any] = {
            "dsn": dsn,
            "host": host,
            "port": port,
            "service_name": name,
            "user": user,
            "password": password,
            "wallet_zip": self.pooler_config.wallet_zip,
            "broker": self._broker if self._share_pool else None,
        }
        for key in ("wallet_path", "tns_alias", "edition", "sid", "connect_descriptor_str"):
            val = options.get(key)
            if val is not None:
                cfg_kwargs[key] = str(val)

        cfg = OracleConfig(**cfg_kwargs)
        return {"config": cfg}

    def get_new_connection(self, conn_params: Mapping[str, Any]) -> SyncDBAPIConnection:
        """Open a native SyncDBAPIConnection using OracleConfig."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a DBAPI cursor translating Django ``%s`` binds to Oracle ``:arg0`` binds."""
        _ = name
        return OracleCursorWrapper(self.connection.cursor())

    def _set_autocommit(self, autocommit: bool) -> None:
        """Set autocommit on the underlying connection."""
        with self.wrap_database_errors:
            self.connection.autocommit = autocommit

    def is_usable(self) -> bool:
        """Verify connection liveness with a ping."""
        if self.connection is None or getattr(self.connection, "closed", True):
            return False
        try:
            with self.connection.cursor() as cur:
                cur.execute("SELECT 1 FROM DUAL")
            return True
        except Exception:
            return False
