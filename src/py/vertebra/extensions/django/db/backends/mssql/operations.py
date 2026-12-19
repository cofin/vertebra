"""Django SQL Server (MSSQL) database operations."""

from typing import TYPE_CHECKING, Any, Final

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from django.db.backends.base.operations import BaseDatabaseOperations
    from django.db.models.fields.composite import CompositePrimaryKey
    from django.db.utils import NotSupportedError
else:
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations
    CompositePrimaryKey = ensure_module("django.db.models.fields.composite", package="django").CompositePrimaryKey
    NotSupportedError = ensure_module("django.db.utils", package="django").NotSupportedError

__all__ = ("MSSQLOperations",)

_MAX_QUERY_PARAMS: Final[int] = 2100
_MAX_VALUES_ROWS: Final[int] = 1000
_CASE_INSENSITIVE_LOOKUPS: Final[frozenset[str]] = frozenset({"iexact", "icontains", "istartswith", "iendswith"})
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
_DATETRUNC_MAP: Final[dict[str, str]] = {
    "year": "year",
    "quarter": "quarter",
    "month": "month",
    "week": "week",
    "day": "day",
    "hour": "hour",
    "minute": "minute",
    "second": "second",
}
_ON_DELETE_OPERATIONS: Final[frozenset[str]] = frozenset({"CASCADE", "NO ACTION", "SET DEFAULT", "SET NULL"})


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
        if len(name) >= 2 and name.startswith("[") and name.endswith("]"):
            return name
        escaped = name.replace("]", "]]")
        return f"[{escaped}]"

    def no_limit_value(self) -> None:
        """Return None so unbounded SQL Server OFFSET queries omit a FETCH clause."""
        return

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render T-SQL ``OFFSET ... ROWS [FETCH NEXT ... ROWS ONLY]`` pagination SQL."""
        offset = low_mark or 0
        if high_mark is not None:
            count = high_mark - offset
            if count <= 0:
                return ""
            return f"OFFSET {offset} ROWS FETCH NEXT {count} ROWS ONLY"
        if offset:
            return f"OFFSET {offset} ROWS"
        return ""

    def start_transaction_sql(self) -> str:
        """Return the T-SQL statement starting an explicit transaction."""
        return "BEGIN TRANSACTION;"

    def returning_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]:
        """Render ``OUTPUT INSERTED.[col], ...`` for T-SQL INSERT statements."""
        if not fields:
            return "", ()
        columns = ", ".join(f"INSERTED.{self.quote_name(field.column)}" for field in fields)
        return f"OUTPUT {columns}", ()

    def fetch_returned_rows(self, cursor: Any, returning_params: Any) -> list[tuple[Any, ...]]:
        """Return rows from ``OUTPUT INSERTED``, skipping leading count-only result sets."""
        _ = returning_params
        nextset = getattr(cursor, "nextset", None)
        if callable(nextset):
            while getattr(cursor, "description", None) is None:
                if not nextset():
                    break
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
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Cast a datetime SQL expression to T-SQL ``date``."""
        _ = tzname
        return f"CAST({sql} AS date)", tuple(params)

    def datetime_cast_time_sql(
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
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
        part = _DATETRUNC_MAP.get(lookup_type, "day")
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
        _ = internal_type
        if lookup_type in _CASE_INSENSITIVE_LOOKUPS:
            return "UPPER(%s)"
        return "%s"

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
