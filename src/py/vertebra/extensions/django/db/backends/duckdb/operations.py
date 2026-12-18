"""Django DuckDB SQL operations backed by Vertebra."""

import datetime
import re
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from django.conf import settings
    from django.db.backends.base.operations import BaseDatabaseOperations
else:
    settings = ensure_module("django.conf", package="django").settings
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations

__all__ = ("DuckDBOperations",)

_EXTRACT_MAP: dict[str, str] = {
    "week_day": "dow",
    "iso_week_day": "isodow",
    "iso_year": "isoyear",
}
_EXTRACT_PART_RE = re.compile(r"^[A-Z_]+$")
_FIXED_TZ_OFFSET_RE = re.compile(r"^(?:UTC)?([+-])(\d{2}):?(\d{2})$", re.IGNORECASE)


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
        if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
            return name
        escaped = name.replace('"', '""')
        return f'"{escaped}"'

    def no_limit_value(self) -> None:
        """Return None so unbounded DuckDB OFFSET queries omit LIMIT."""
        return

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render ``LIMIT`` and ``OFFSET`` SQL clauses for DuckDB queries."""
        parts: list[str] = []
        if high_mark is not None:
            limit = max(high_mark - low_mark, 0)
            parts.append(f"LIMIT {limit}")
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
        lookup = "%s"
        if internal_type in {"IPAddressField", "GenericIPAddressField", "UUIDField"}:
            lookup = "CAST(%s AS VARCHAR)"
        if lookup_type in {"iexact", "icontains", "istartswith", "iendswith"}:
            return f"UPPER({lookup})" if lookup != "%s" else "UPPER(CAST(%s AS VARCHAR))"
        if lookup_type in {"contains", "startswith", "endswith", "regex", "iregex"}:
            return lookup if lookup != "%s" else "CAST(%s AS VARCHAR)"
        return lookup

    def date_extract_sql(self, lookup_type: str, sql: str, params: "Sequence[Any]") -> tuple[str, tuple[Any, ...]]:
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
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-adjusted ``EXTRACT(... FROM ...)`` SQL for DuckDB datetimes."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return self.date_extract_sql(lookup_type, shifted_sql, shifted_params)

    def datetime_cast_date_sql(
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-adjusted ``CAST(... AS DATE)`` SQL for DuckDB datetimes."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"CAST({shifted_sql} AS DATE)", shifted_params

    def datetime_cast_time_sql(
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-adjusted ``CAST(... AS TIME)`` SQL for DuckDB datetimes."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"CAST({shifted_sql} AS TIME)", shifted_params

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render ``DATE_TRUNC(%s, ...)`` SQL for DuckDB dates."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"DATE_TRUNC(%s, {shifted_sql})", (lookup_type, *shifted_params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> Any:
        """Render timezone-adjusted ``DATE_TRUNC(%s, ...)`` SQL for DuckDB datetimes."""
        return self.date_trunc_sql(lookup_type, sql, params, tzname=tzname)

    def time_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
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
        if lookup_type == "iregex":
            return "REGEXP_MATCHES(%s, %s, 'i')"
        return "REGEXP_MATCHES(%s, %s)"

    def sql_flush(
        self,
        style: Any,
        tables: "Sequence[str]",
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

    def sequence_reset_by_name_sql(self, style: Any, sequences: "Sequence[Mapping[str, Any]]") -> list[str]:
        """Generate DuckDB statements detaching, resetting to ``1``, and reattaching each sequence."""
        statements: list[str] = []
        for seq in sequences:
            table = str(seq["table"])
            column = str(seq.get("column") or "id")
            seq_name = str(seq.get("name") or f"{table}_{column}_seq")
            quoted_table = self.quote_name(table)
            quoted_col = self.quote_name(column)
            quoted_seq = self.quote_name(seq_name)
            escaped_seq = seq_name.replace("'", "''")
            statements.append(
                f"{style.SQL_KEYWORD('ALTER TABLE')} {style.SQL_FIELD(quoted_table)} "
                f"{style.SQL_KEYWORD('ALTER COLUMN')} {style.SQL_FIELD(quoted_col)} "
                f"{style.SQL_KEYWORD('DROP DEFAULT')};"
            )
            statements.append(
                f"{style.SQL_KEYWORD('CREATE OR REPLACE SEQUENCE')} {style.SQL_FIELD(quoted_seq)} "
                f"{style.SQL_KEYWORD('START')} 1;"
            )
            statements.append(
                f"{style.SQL_KEYWORD('ALTER TABLE')} {style.SQL_FIELD(quoted_table)} "
                f"{style.SQL_KEYWORD('ALTER COLUMN')} {style.SQL_FIELD(quoted_col)} "
                f"{style.SQL_KEYWORD('SET DEFAULT')} nextval('{escaped_seq}');"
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
        lhs: "tuple[str, Sequence[Any]]",
        rhs: "tuple[str, Sequence[Any]]",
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
            if not settings.USE_TZ:
                msg = "DuckDB backend does not support timezone-aware datetimes when USE_TZ is False."
                raise ValueError(msg)
            value = value.astimezone(datetime.UTC).replace(tzinfo=None)
        return value.isoformat(sep=" ")

    def _convert_field_to_tz(
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Shift a UTC-anchored DuckDB ``TIMESTAMP`` expression to ``tzname`` when ``USE_TZ`` is enabled."""
        if not settings.USE_TZ or tzname is None:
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
        validated_conn_tz = _validate_tz_name(conn_tzname)
        validated_tz = _validate_tz_name(tzname)
        return f"(({sql} AT TIME ZONE %s) AT TIME ZONE %s)", (*params, validated_conn_tz, validated_tz)


def _parse_fixed_tz_offset(tzname: str) -> int | None:
    """Return a fixed UTC offset in seconds for ``UTC``/``±HH:MM`` names, or ``None`` for IANA zones."""
    normalized = tzname.strip()
    if normalized.upper() in {"UTC", "GMT", "ETC/UTC", "Z"}:
        return 0
    fixed_match = _FIXED_TZ_OFFSET_RE.fullmatch(normalized)
    if fixed_match is not None:
        sign = 1 if fixed_match.group(1) == "+" else -1
        hours = int(fixed_match.group(2))
        minutes = int(fixed_match.group(3))
        return sign * (hours * 3600 + minutes * 60)
    return None


def _validate_tz_name(tzname: str) -> str:
    """Validate a fixed-offset or IANA timezone name via ``ZoneInfo`` and return its trimmed name."""
    normalized = tzname.strip()
    if _parse_fixed_tz_offset(normalized) is not None:
        return normalized
    try:
        ZoneInfo(normalized)
    except ZoneInfoNotFoundError as exc:
        msg = f"Unknown timezone: {tzname!r}"
        raise ValueError(msg) from exc
    return normalized
