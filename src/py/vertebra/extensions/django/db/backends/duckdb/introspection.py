"""Django DuckDB schema introspection over information_schema and DuckDB catalog functions."""

import re
from typing import TYPE_CHECKING, Any

from vertebra.extensions.django.db.backends._common import (
    BaseDatabaseIntrospection,
    FieldInfo,
    TableInfo,
    build_field_info,
    make_constraint_entry,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable

    from django.db.models import Index
else:
    Index = ensure_module("django.db.models", package="django").Index

__all__ = ("DuckDBIntrospection",)

_NEXTVAL_RE = re.compile(r"nextval\(\s*'([^']+)'\s*\)", re.IGNORECASE)
_ON_DELETE_RE = re.compile(r"\bON\s+DELETE\s+(CASCADE|SET\s+NULL|SET\s+DEFAULT|NO\s+ACTION)\b", re.IGNORECASE)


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

    def get_sequences(self, cursor: Any, table_name: str, table_fields: "Iterable[Any]" = ()) -> list[Any]:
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
