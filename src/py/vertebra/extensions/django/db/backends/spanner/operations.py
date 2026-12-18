"""Django Cloud Spanner SQL compilation operations for GoogleSQL and Spangres."""

from typing import TYPE_CHECKING, Any, Final

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from django.db.backends.base.operations import BaseDatabaseOperations
else:
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations

__all__ = ("SpannerOperations",)

_GOOGLESQL_EXTRACT_MAP: Final[dict[str, str]] = {
    "week_day": "DAYOFWEEK",
    "iso_year": "ISOYEAR",
    "week": "ISOWEEK",
}
_SPANGRES_EXTRACT_MAP: Final[dict[str, str]] = {
    "week_day": "DOW",
    "iso_week_day": "ISODOW",
    "iso_year": "ISOYEAR",
}
_GOOGLESQL_TRUNC_MAP: Final[dict[str, str]] = {
    "year": "YEAR",
    "quarter": "QUARTER",
    "month": "MONTH",
    "week": "WEEK(MONDAY)",
    "day": "DAY",
    "hour": "HOUR",
    "minute": "MINUTE",
    "second": "SECOND",
}
_VALID_EXTRACT_LOOKUPS: Final[frozenset[str]] = frozenset(
    {
        "year",
        "iso_year",
        "quarter",
        "month",
        "week",
        "day",
        "week_day",
        "iso_week_day",
        "hour",
        "minute",
        "second",
        "microsecond",
        "millisecond",
    }
)
_VALID_TRUNC_LOOKUPS: Final[frozenset[str]] = frozenset(_GOOGLESQL_TRUNC_MAP)
_CASE_INSENSITIVE_LOOKUPS: Final[frozenset[str]] = frozenset({"iexact", "icontains", "istartswith", "iendswith"})
_MAX_INT64: Final[int] = 9_223_372_036_854_775_807


class SpannerOperations(BaseDatabaseOperations):
    """Cloud Spanner SQL operations supporting both GoogleSQL and Spangres dialects."""

    compiler_module: str = "django.db.models.sql.compiler"

    def max_name_length(self) -> int:
        """Return Cloud Spanner identifier length limit (128 characters)."""
        return 128

    def quote_name(self, name: str) -> str:
        """Quote an identifier with double quotes for Spangres or backticks for GoogleSQL."""
        if self._is_spangres():
            if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
                return name
            escaped = name.replace('"', '""')
            return f'"{escaped}"'
        if len(name) >= 2 and name.startswith("`") and name.endswith("`"):
            return name
        escaped = name.replace("\\", "\\\\").replace("`", "\\`")
        return f"`{escaped}`"

    def lookup_cast(self, lookup_type: str, internal_type: str | None = None) -> str:
        """Uppercase the left-hand side for case-insensitive lookups across both Spanner dialects."""
        _ = internal_type
        if lookup_type in _CASE_INSENSITIVE_LOOKUPS:
            return "UPPER(%s)"
        return "%s"

    def no_limit_value(self) -> None:
        """Return None so unbounded queries do not inject a synthetic row cap."""
        return

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render ``LIMIT`` and ``OFFSET`` SQL clauses for GoogleSQL and Spangres."""
        limit = high_mark - low_mark if high_mark is not None else None
        offset = low_mark or 0
        clauses: list[str] = []
        if limit is not None:
            clauses.append(f"LIMIT {limit}")
        elif offset and not self._is_spangres():
            clauses.append(f"LIMIT {_MAX_INT64}")
        if offset:
            clauses.append(f"OFFSET {offset}")
        return " ".join(clauses)

    def returning_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]:
        """Render ``RETURNING`` for Spangres or ``THEN RETURN`` for GoogleSQL DML."""
        if not fields:
            return "", ()
        if self._is_spangres():
            columns = [
                f"{self.quote_name(field.model._meta.db_table)}.{self.quote_name(field.column)}" for field in fields
            ]
            return f"RETURNING {', '.join(columns)}", ()
        columns = [self.quote_name(field.column) for field in fields]
        return f"THEN RETURN {', '.join(columns)}", ()

    def date_extract_sql(self, lookup_type: str, sql: str, params: "Sequence[Any]") -> tuple[str, tuple[Any, ...]]:
        """Render ``EXTRACT(...)`` SQL for GoogleSQL or Spangres date lookups."""
        normalized = _validate_date_part(lookup_type, _VALID_EXTRACT_LOOKUPS)
        if self._is_spangres():
            if normalized == "week_day":
                return f"EXTRACT(DOW FROM {sql}) + 1", tuple(params)
            mapped = _SPANGRES_EXTRACT_MAP.get(normalized, normalized.upper())
            return f"EXTRACT({mapped} FROM {sql})", tuple(params)
        if normalized == "iso_week_day":
            return f"MOD(EXTRACT(DAYOFWEEK FROM {sql}) + 5, 7) + 1", tuple(params)
        mapped = _GOOGLESQL_EXTRACT_MAP.get(normalized, normalized.upper())
        return f"EXTRACT({mapped} FROM {sql})", tuple(params)

    def datetime_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-aware ``EXTRACT(...)`` SQL for GoogleSQL or Spangres datetimes."""
        normalized = _validate_date_part(lookup_type, _VALID_EXTRACT_LOOKUPS)
        if self._is_spangres():
            shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
            return self.date_extract_sql(normalized, shifted_sql, shifted_params)
        if tzname:
            if normalized == "iso_week_day":
                return f"MOD(EXTRACT(DAYOFWEEK FROM {sql} AT TIME ZONE %s) + 5, 7) + 1", (*params, tzname)
            mapped = _GOOGLESQL_EXTRACT_MAP.get(normalized, normalized.upper())
            return f"EXTRACT({mapped} FROM {sql} AT TIME ZONE %s)", (*params, tzname)
        return self.date_extract_sql(normalized, sql, params)

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render ``DATE_TRUNC(...)`` SQL for GoogleSQL or Spangres dates."""
        part = _validate_date_part(lookup_type, _VALID_TRUNC_LOOKUPS)
        if self._is_spangres():
            shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
            return f"DATE_TRUNC(%s, {shifted_sql})", (part, *shifted_params)
        gsql_part = _GOOGLESQL_TRUNC_MAP[part]
        return f"DATE_TRUNC({sql}, {gsql_part})", tuple(params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> Any:
        """Render ``TIMESTAMP_TRUNC`` for GoogleSQL or ``DATE_TRUNC`` for Spangres datetimes."""
        part = _validate_date_part(lookup_type, _VALID_TRUNC_LOOKUPS)
        if self._is_spangres():
            return self.date_trunc_sql(part, sql, params, tzname=tzname)
        gsql_part = _GOOGLESQL_TRUNC_MAP[part]
        if tzname:
            return f"TIMESTAMP_TRUNC({sql}, {gsql_part}, %s)", (*params, tzname)
        return f"TIMESTAMP_TRUNC({sql}, {gsql_part})", tuple(params)

    def time_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> Any:
        """Render truncated time SQL for ``TimeField`` stored as ``STRING(32)`` / ``varchar(32)``."""
        part = _validate_date_part(lookup_type, _VALID_TRUNC_LOOKUPS)
        if self._is_spangres():
            if tzname:
                shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
                return f"DATE_TRUNC(%s, {shifted_sql})", (part, *shifted_params)
            return f"DATE_TRUNC(%s, CAST(('1970-01-01 ' || CAST({sql} AS text)) AS timestamptz))", (part, *params)
        gsql_part = _GOOGLESQL_TRUNC_MAP[part]
        if tzname:
            return f"TIMESTAMP_TRUNC({sql}, {gsql_part}, %s)", (*params, tzname)
        return f"TIMESTAMP_TRUNC(PARSE_TIMESTAMP('%H:%M:%E*S', CAST({sql} AS STRING)), {gsql_part})", tuple(params)

    def regex_lookup(self, lookup_type: str) -> str:
        """Render regex predicate for Spangres (``~`` / ``~*``) or GoogleSQL (``REGEXP_CONTAINS``)."""
        if self._is_spangres():
            if lookup_type == "regex":
                return "%s ~ %s"
            if lookup_type == "iregex":
                return "%s ~* %s"
        elif lookup_type == "regex":
            return "REGEXP_CONTAINS(%s, %s)"
        elif lookup_type == "iregex":
            return "REGEXP_CONTAINS(%s, CONCAT('(?i)', %s))"
        msg = f"Unsupported regex lookup type: {lookup_type!r}"
        raise NotImplementedError(msg)

    def sql_flush(
        self,
        style: Any,
        tables: "Sequence[str]",
        *,
        reset_sequences: bool = False,
        allow_cascade: bool = False,
    ) -> list[str]:
        """Generate ``DELETE FROM <table> WHERE TRUE;`` statements for each table."""
        _ = reset_sequences, allow_cascade
        if not tables:
            return []
        return [
            f"{style.SQL_KEYWORD('DELETE')} {style.SQL_KEYWORD('FROM')} "
            f"{style.SQL_FIELD(self.quote_name(table))} "
            f"{style.SQL_KEYWORD('WHERE')} {style.SQL_KEYWORD('TRUE')};"
            for table in tables
        ]

    def format_for_duration_arithmetic(self, sql: str) -> str:
        """Return duration arithmetic SQL unchanged because durations are stored as int64 microseconds."""
        return sql

    def fk_on_delete_sql(self, operation: str) -> str:
        """Return ``ON DELETE CASCADE`` or ``ON DELETE NO ACTION`` supported by Cloud Spanner."""
        if operation in {"CASCADE", "NO ACTION"}:
            return f" ON DELETE {operation}"
        if operation == "":
            return ""
        msg = f"ON DELETE {operation} is not supported by Cloud Spanner."
        raise NotImplementedError(msg)

    def prep_for_iexact_query(self, x: str) -> str:
        """Return the value unchanged for case-insensitive exact lookups."""
        return x

    def _is_spangres(self) -> bool:
        return getattr(self.connection, "dialect", "googlesql") == "spangres"

    def _convert_field_to_tz(
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        if tzname and getattr(self.connection, "timezone_name", None) != tzname:
            return f"{sql} AT TIME ZONE %s", (*params, tzname)
        return sql, tuple(params)


def _validate_date_part(lookup_type: str, allowed: frozenset[str]) -> str:
    """Validate and normalize a Django date/time extract or truncation lookup type."""
    normalized = lookup_type.strip().lower()
    if normalized not in allowed:
        msg = f"Unsupported date/time lookup type: {lookup_type!r}"
        raise ValueError(msg)
    return normalized
