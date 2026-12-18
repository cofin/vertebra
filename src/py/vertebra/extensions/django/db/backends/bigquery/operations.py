"""GoogleSQL SQL compilation operations for the Django BigQuery database backend."""

import re
from typing import TYPE_CHECKING, Any, Final

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from django.db.backends.base.operations import BaseDatabaseOperations
else:
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations

__all__ = ("BigQueryOperations",)

_MAX_INT64: Final[int] = 9_223_372_036_854_775_807
_VALID_SQL_PART_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Z_]+$")

_EXTRACT_PART_MAP: dict[str, str] = {
    "year": "YEAR",
    "iso_year": "ISOYEAR",
    "quarter": "QUARTER",
    "month": "MONTH",
    "week": "ISOWEEK",
    "day": "DAY",
    "week_day": "DAYOFWEEK",
    "hour": "HOUR",
    "minute": "MINUTE",
    "second": "SECOND",
}

_ALLOWED_EXTRACT_PARTS: Final[frozenset[str]] = frozenset(
    {
        "MICROSECOND",
        "MILLISECOND",
        "SECOND",
        "MINUTE",
        "HOUR",
        "DAYOFWEEK",
        "DAY",
        "DAYOFYEAR",
        "WEEK",
        "ISOWEEK",
        "MONTH",
        "QUARTER",
        "YEAR",
        "ISOYEAR",
    }
)

_TRUNC_PART_MAP: dict[str, str] = {
    "year": "YEAR",
    "iso_year": "ISOYEAR",
    "quarter": "QUARTER",
    "month": "MONTH",
    "week": "WEEK(MONDAY)",
    "day": "DAY",
    "hour": "HOUR",
    "minute": "MINUTE",
    "second": "SECOND",
    "millisecond": "MILLISECOND",
    "microsecond": "MICROSECOND",
}

_ALLOWED_TRUNC_PARTS: Final[frozenset[str]] = frozenset(
    {
        "MICROSECOND",
        "MILLISECOND",
        "SECOND",
        "MINUTE",
        "HOUR",
        "DAY",
        "WEEK",
        "WEEK(MONDAY)",
        "ISOWEEK",
        "MONTH",
        "QUARTER",
        "YEAR",
        "ISOYEAR",
    }
)


def _resolve_extract_part(lookup_type: str) -> str:
    """Resolve and validate a GoogleSQL ``EXTRACT`` part name."""
    part = _EXTRACT_PART_MAP.get(lookup_type.lower(), lookup_type.upper())
    if part not in _ALLOWED_EXTRACT_PARTS or not _VALID_SQL_PART_RE.fullmatch(part):
        msg = f"Invalid lookup type: {lookup_type!r}"
        raise ValueError(msg)
    return part


def _resolve_trunc_part(lookup_type: str) -> str:
    """Resolve and validate a GoogleSQL ``*_TRUNC`` part name."""
    part = _TRUNC_PART_MAP.get(lookup_type.lower(), lookup_type.upper())
    if part not in _ALLOWED_TRUNC_PARTS:
        msg = f"Invalid lookup type: {lookup_type!r}"
        raise ValueError(msg)
    return part


class BigQueryOperations(BaseDatabaseOperations):
    """GoogleSQL operations for the Django BigQuery backend."""

    compiler_module: str = "django.db.models.sql.compiler"
    cast_char_field_without_max_length: str = "STRING"
    cast_data_types: dict[str, str] = {
        "AutoField": "INT64",
        "BigAutoField": "INT64",
        "SmallAutoField": "INT64",
        "TextField": "STRING",
        "CharField": "STRING",
    }

    def max_name_length(self) -> int:
        """Return BigQuery column and identifier length limit (300 characters)."""
        return 300

    def quote_name(self, name: str) -> str:
        """Backtick-quote a BigQuery identifier, preserving qualified ``dataset.table`` references."""
        if len(name) >= 2 and name.startswith("`") and name.endswith("`"):
            return name
        if "." in name:
            parts = name.split(".")
            quoted_parts = [
                part
                if len(part) >= 2 and part.startswith("`") and part.endswith("`")
                else f"`{part.replace('\\', '\\\\').replace('`', '\\`')}`"
                for part in parts
            ]
            return ".".join(quoted_parts)
        escaped = name.replace("\\", "\\\\").replace("`", "\\`")
        return f"`{escaped}`"

    def no_limit_value(self) -> str | None:
        """Return ``None`` so unbounded BigQuery queries omit ``LIMIT``."""
        return None

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render BigQuery ``LIMIT`` and ``OFFSET`` clauses."""
        if high_mark is not None:
            limit = max(0, high_mark - low_mark)
            if low_mark:
                return f"LIMIT {limit} OFFSET {low_mark}"
            return f"LIMIT {limit}"
        if low_mark:
            return f"LIMIT {_MAX_INT64} OFFSET {low_mark}"
        return ""

    def last_insert_id(self, cursor: Any, table_name: str, pk_name: str) -> Any:
        """Return ``None`` because BigQuery does not provide auto-increment insert IDs."""
        _ = (cursor, table_name, pk_name)
        return None

    def date_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
    ) -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``EXTRACT(<part> FROM <expr>)`` for date lookups."""
        if lookup_type.lower() == "iso_week_day":
            return f"MOD(EXTRACT(DAYOFWEEK FROM {sql}) + 5, 7) + 1", tuple(params)
        part = _resolve_extract_part(lookup_type)
        return f"EXTRACT({part} FROM {sql})", tuple(params)

    def datetime_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-aware GoogleSQL ``EXTRACT(<part> FROM <expr> AT TIME ZONE %s)``."""
        target = f"{sql} AT TIME ZONE %s" if tzname else sql
        out_params = (*params, tzname) if tzname else tuple(params)
        if lookup_type.lower() == "iso_week_day":
            return f"MOD(EXTRACT(DAYOFWEEK FROM {target}) + 5, 7) + 1", out_params
        part = _resolve_extract_part(lookup_type)
        return f"EXTRACT({part} FROM {target})", out_params

    def datetime_cast_date_sql(
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``DATE(<expr>[, <tz>])`` cast."""
        if tzname:
            return f"DATE({sql}, %s)", (*params, tzname)
        return f"DATE({sql})", tuple(params)

    def datetime_cast_time_sql(
        self,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``TIME(<expr>[, <tz>])`` cast."""
        if tzname:
            return f"TIME({sql}, %s)", (*params, tzname)
        return f"TIME({sql})", tuple(params)

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``DATE_TRUNC`` or timezone-aware ``DATE(TIMESTAMP_TRUNC(...))``."""
        part = _resolve_trunc_part(lookup_type)
        if tzname:
            return f"DATE(TIMESTAMP_TRUNC({sql}, {part}, %s), %s)", (*params, tzname, tzname)
        return f"DATE_TRUNC({sql}, {part})", tuple(params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> Any:
        """Render GoogleSQL ``TIMESTAMP_TRUNC(<expr>, <part>[, <tz>])``."""
        part = _resolve_trunc_part(lookup_type)
        if tzname:
            return f"TIMESTAMP_TRUNC({sql}, {part}, %s)", (*params, tzname)
        return f"TIMESTAMP_TRUNC({sql}, {part})", tuple(params)

    def time_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> Any:
        """Render GoogleSQL ``TIME_TRUNC`` or timezone-aware ``TIME(TIMESTAMP_TRUNC(...))``."""
        part = _resolve_trunc_part(lookup_type)
        if tzname:
            return f"TIME(TIMESTAMP_TRUNC({sql}, {part}, %s), %s)", (*params, tzname, tzname)
        return f"TIME_TRUNC({sql}, {part})", tuple(params)

    def regex_lookup(self, lookup_type: str) -> str:
        """Render GoogleSQL ``REGEXP_CONTAINS`` expressions for ``regex`` and ``iregex`` lookups."""
        if lookup_type == "iregex":
            return "REGEXP_CONTAINS(%s, CONCAT('(?i)', %s))"
        return "REGEXP_CONTAINS(%s, %s)"

    def sql_flush(
        self,
        style: Any,
        tables: "Sequence[str]",
        *,
        reset_sequences: bool = False,
        allow_cascade: bool = False,
    ) -> list[str]:
        """Generate BigQuery ``TRUNCATE TABLE`` statements for ``tables``."""
        _ = (reset_sequences, allow_cascade)
        if not tables:
            return []
        return [f"{style.SQL_KEYWORD('TRUNCATE TABLE')} {style.SQL_FIELD(self.quote_name(table))};" for table in tables]

    def format_for_duration_arithmetic(self, sql: str) -> str:
        """Format microsecond duration expressions for GoogleSQL interval arithmetic."""
        return f"INTERVAL {sql} MICROSECOND"

    def fk_on_delete_sql(self, operation: Any) -> str:
        """Return empty string because BigQuery does not enforce ``ON DELETE`` actions."""
        _ = operation
        return ""

    def prep_for_iexact_query(self, x: str) -> str:
        """Return value unchanged for case-insensitive exact lookups."""
        return x

    def lookup_cast(self, lookup_type: str, internal_type: str | None = None) -> str:
        """Cast non-string columns to ``STRING`` and uppercase values for case-insensitive lookups."""
        lookup = (
            "CAST(%s AS STRING)" if internal_type in {"IPAddressField", "GenericIPAddressField", "UUIDField"} else "%s"
        )
        if lookup_type in {"iexact", "icontains", "istartswith", "iendswith"}:
            return f"UPPER({lookup})" if lookup != "%s" else "UPPER(CAST(%s AS STRING))"
        if lookup_type in {"contains", "startswith", "endswith", "regex", "iregex"}:
            return lookup if lookup != "%s" else "CAST(%s AS STRING)"
        return lookup
