"""Django Cloud Spanner schema introspection over INFORMATION_SCHEMA for GoogleSQL and Spangres."""

import re
from typing import TYPE_CHECKING, Any, Final, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable

    from django.db.backends.base.introspection import BaseDatabaseIntrospection, FieldInfo, TableInfo
else:
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    FieldInfo = _introspection_mod.FieldInfo
    TableInfo = _introspection_mod.TableInfo

__all__ = ("SpannerIntrospection",)

_PARAMETERIZED_TYPE_RE: Final[re.Pattern[str]] = re.compile(r"^([A-Za-z0-9_ ]+?)\(([^)]+)\)$")


class SpannerIntrospection(BaseDatabaseIntrospection):
    """Cloud Spanner schema introspection for GoogleSQL and Spangres ``INFORMATION_SCHEMA``."""

    data_types_reverse: dict[str, str] = {
        "INT64": "BigIntegerField",
        "FLOAT64": "FloatField",
        "NUMERIC": "DecimalField",
        "BOOL": "BooleanField",
        "STRING": "CharField",
        "BYTES": "BinaryField",
        "DATE": "DateField",
        "TIMESTAMP": "DateTimeField",
        "JSON": "JSONField",
        "bigint": "BigIntegerField",
        "double precision": "FloatField",
        "numeric": "DecimalField",
        "boolean": "BooleanField",
        "character varying": "CharField",
        "varchar": "CharField",
        "text": "TextField",
        "bytea": "BinaryField",
        "date": "DateField",
        "timestamp with time zone": "DateTimeField",
        "timestamptz": "DateTimeField",
        "jsonb": "JSONField",
    }

    def get_field_type(self, data_type: Any, description: Any) -> str:
        """Resolve Django internal field type after stripping parameterized type suffixes."""
        _ = description
        base_type, _ = _parse_spanner_type(str(data_type))
        if base_type in self.data_types_reverse:
            return self.data_types_reverse[base_type]
        upper_type = base_type.upper()
        if upper_type in self.data_types_reverse:
            return self.data_types_reverse[upper_type]
        lower_type = base_type.lower()
        if lower_type in self.data_types_reverse:
            return self.data_types_reverse[lower_type]
        return super().get_field_type(base_type, description)

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """List user tables and views from ``INFORMATION_SCHEMA.TABLES``."""
        schema_name = self._schema_name()
        cursor.execute(
            "SELECT table_name, table_type FROM INFORMATION_SCHEMA.TABLES WHERE table_schema = %s ORDER BY table_name",
            [schema_name],
        )
        return [TableInfo(row[0], "v" if "VIEW" in str(row[1]).upper() else "t") for row in cursor.fetchall()]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Inspect columns of ``table_name`` via ``INFORMATION_SCHEMA.COLUMNS``."""
        if self._is_spangres():
            cursor.execute(
                "SELECT column_name, data_type, is_nullable, column_default, "
                "character_maximum_length, numeric_precision, numeric_scale "
                "FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE table_schema = 'public' AND table_name = %s "
                "ORDER BY ordinal_position",
                [table_name],
            )
        else:
            cursor.execute(
                "SELECT column_name, spanner_type, is_nullable, column_default "
                "FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE table_schema = '' AND table_name = %s "
                "ORDER BY ordinal_position",
                [table_name],
            )
        fields: list[FieldInfo] = []
        for row in cursor.fetchall():
            base_type, parsed_size = _parse_spanner_type(str(row[1]))
            internal_size = parsed_size if parsed_size is not None else (row[4] if len(row) > 4 else None)
            precision = row[5] if len(row) > 5 else None
            scale = row[6] if len(row) > 6 else None
            fields.append(
                FieldInfo(
                    name=row[0],
                    type_code=cast("Any", base_type),
                    display_size=cast("Any", None),
                    internal_size=cast("Any", internal_size),
                    precision=cast("Any", precision),
                    scale=cast("Any", scale),
                    null_ok=str(row[2]).upper() == "YES",
                    default=row[3],
                    collation=cast("Any", None),
                )
            )
        return fields

    def get_sequences(
        self,
        cursor: Any,
        table_name: str,
        table_fields: "Iterable[Any]" = (),
    ) -> list[Any]:
        """Inspect bit-reversed positive or sequence-backed columns on ``table_name``."""
        _ = table_fields
        if self._is_spangres():
            cursor.execute(
                "SELECT column_name, column_default, identity_generation "
                "FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE table_schema = 'public' AND table_name = %s "
                "AND (identity_generation IS NOT NULL OR LOWER(COALESCE(column_default, '')) LIKE '%%nextval%%') "
                "ORDER BY ordinal_position",
                [table_name],
            )
        else:
            cursor.execute(
                "SELECT column_name, column_default, identity_kind "
                "FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE table_schema = '' AND table_name = %s "
                "AND (identity_kind = 'BIT_REVERSED_POSITIVE' "
                "OR UPPER(COALESCE(column_default, '')) LIKE '%%GET_NEXT_SEQUENCE_VALUE%%' "
                "OR UPPER(COALESCE(generation_expression, '')) LIKE '%%GET_NEXT_SEQUENCE_VALUE%%') "
                "ORDER BY ordinal_position",
                [table_name],
            )
        return [{"table": table_name, "column": row[0]} for row in cursor.fetchall()]

    def get_relations(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return foreign key relations as ``{column: (ref_col, ref_table, on_delete)}`` 3-tuples."""
        schema_name = self._schema_name()
        cursor.execute(
            "SELECT kcu.column_name, ccu.column_name, ccu.table_name, rc.delete_rule "
            "FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            "JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc "
            "ON rc.constraint_schema = kcu.constraint_schema "
            "AND rc.constraint_name = kcu.constraint_name "
            "JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu "
            "ON ccu.constraint_schema = rc.unique_constraint_schema "
            "AND ccu.constraint_name = rc.unique_constraint_name "
            "WHERE kcu.table_schema = %s AND kcu.table_name = %s "
            "ORDER BY kcu.ordinal_position",
            [schema_name, table_name],
        )
        return {row[0]: (row[1], row[2], self.on_delete_types.get(row[3])) for row in cursor.fetchall()}

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return table constraints and secondary indexes excluding synthetic PK and managed FK indexes."""
        schema_name = self._schema_name()
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT tc.constraint_name, tc.constraint_type, kcu.column_name, ccu.table_name, ccu.column_name "
            "FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
            "LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            "ON kcu.constraint_schema = tc.constraint_schema "
            "AND kcu.constraint_name = tc.constraint_name "
            "AND kcu.table_name = tc.table_name "
            "LEFT JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc "
            "ON rc.constraint_schema = tc.constraint_schema "
            "AND rc.constraint_name = tc.constraint_name "
            "LEFT JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu "
            "ON ccu.constraint_schema = rc.unique_constraint_schema "
            "AND ccu.constraint_name = rc.unique_constraint_name "
            "WHERE tc.table_schema = %s AND tc.table_name = %s "
            "ORDER BY tc.constraint_name, kcu.ordinal_position",
            [schema_name, table_name],
        )
        for name, kind, col_name, ref_table, ref_col in cursor.fetchall():
            kind_upper = str(kind).upper()
            entry = constraints.get(name)
            if entry is None:
                fk = (ref_table, ref_col) if kind_upper == "FOREIGN KEY" and ref_table and ref_col else None
                entry = {
                    "columns": [],
                    "primary_key": kind_upper == "PRIMARY KEY",
                    "unique": kind_upper in {"PRIMARY KEY", "UNIQUE"},
                    "foreign_key": fk,
                    "check": kind_upper == "CHECK",
                    "index": kind_upper in {"PRIMARY KEY", "UNIQUE"},
                    "orders": [],
                    "type": None,
                    "definition": None,
                    "options": None,
                }
                constraints[name] = entry
            if col_name and col_name not in entry["columns"]:
                entry["columns"].append(col_name)

        if self._is_spangres():
            cursor.execute(
                "SELECT idx.index_name, idx.is_unique, ic.column_name, ic.column_ordering "
                "FROM INFORMATION_SCHEMA.INDEXES idx "
                "JOIN INFORMATION_SCHEMA.INDEX_COLUMNS ic "
                "ON ic.table_schema = idx.table_schema "
                "AND ic.table_name = idx.table_name "
                "AND ic.index_name = idx.index_name "
                "WHERE idx.table_schema = 'public' AND idx.table_name = %s "
                "AND idx.index_type != 'PRIMARY_KEY' "
                "ORDER BY idx.index_name, ic.ordinal_position",
                [table_name],
            )
        else:
            cursor.execute(
                "SELECT idx.index_name, idx.is_unique, ic.column_name, ic.column_ordering "
                "FROM INFORMATION_SCHEMA.INDEXES idx "
                "JOIN INFORMATION_SCHEMA.INDEX_COLUMNS ic "
                "ON ic.table_schema = idx.table_schema "
                "AND ic.table_name = idx.table_name "
                "AND ic.index_name = idx.index_name "
                "WHERE idx.table_schema = '' AND idx.table_name = %s "
                "AND idx.index_type != 'PRIMARY_KEY' "
                "AND COALESCE(idx.spanner_is_managed, FALSE) = FALSE "
                "ORDER BY idx.index_name, ic.ordinal_position",
                [table_name],
            )
        existing_constraints = set(constraints)
        for index_name, raw_unique, col_name, ordering in cursor.fetchall():
            if index_name in existing_constraints:
                continue
            is_unique = raw_unique if isinstance(raw_unique, bool) else str(raw_unique).upper() in {"YES", "TRUE", "1"}
            entry = constraints.get(index_name)
            if entry is None:
                entry = {
                    "columns": [],
                    "primary_key": False,
                    "unique": is_unique,
                    "foreign_key": None,
                    "check": False,
                    "index": True,
                    "orders": [],
                    "type": "idx",
                    "definition": None,
                    "options": None,
                }
                constraints[index_name] = entry
            if col_name:
                entry["columns"].append(col_name)
                entry["orders"].append(str(ordering or "ASC").upper())
        return constraints

    def _is_spangres(self) -> bool:
        return getattr(self.connection, "dialect", "googlesql") == "spangres"

    def _schema_name(self) -> str:
        return "public" if self._is_spangres() else ""


def _parse_spanner_type(raw_type: str) -> tuple[str, int | None]:
    """Strip length parameters from Spanner types such as ``STRING(128)`` or ``STRING(MAX)``."""
    cleaned = raw_type.strip()
    match = _PARAMETERIZED_TYPE_RE.match(cleaned)
    if match is None:
        return cleaned, None
    base_type = match.group(1).strip()
    size_arg = match.group(2).strip()
    internal_size = int(size_arg) if size_arg.isdigit() else None
    return base_type, internal_size
