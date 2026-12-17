"""Django DuckDB schema introspection over information_schema and DuckDB catalog functions."""

import re
from typing import TYPE_CHECKING, Any, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable

    from django.db.backends.base.introspection import BaseDatabaseIntrospection, FieldInfo, TableInfo
    from django.db.models import Index
else:
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    FieldInfo = _introspection_mod.FieldInfo
    TableInfo = _introspection_mod.TableInfo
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
            "SELECT table_name, "
            "CASE WHEN table_type = 'VIEW' THEN 'v' ELSE 't' END "
            "FROM information_schema.tables "
            "WHERE table_schema = current_schema() "
            "ORDER BY table_name"
        )
        return [TableInfo(row[0], row[1]) for row in cursor.fetchall()]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` metadata describing columns of ``table_name``."""
        cursor.execute(
            "SELECT column_name, data_type, character_maximum_length, "
            "numeric_precision, numeric_scale, is_nullable, column_default "
            "FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = %s "
            "ORDER BY ordinal_position",
            [table_name],
        )
        return [
            FieldInfo(
                name=row[0],
                type_code=cast("Any", _normalize_duckdb_type(str(row[1]))),
                display_size=cast("Any", None),
                internal_size=row[2],
                precision=row[3],
                scale=row[4],
                null_ok=str(row[5]).upper() == "YES",
                default=row[6],
                collation=cast("Any", None),
            )
            for row in cursor.fetchall()
        ]

    def get_sequences(self, cursor: Any, table_name: str, table_fields: "Iterable[Any]" = ()) -> list[Any]:
        """Return sequence descriptors extracted from ``nextval('...')`` column defaults on ``table_name``."""
        _ = table_fields
        cursor.execute(
            "SELECT column_name, column_default "
            "FROM information_schema.columns "
            "WHERE table_schema = current_schema() "
            "AND table_name = %s "
            "AND column_default IS NOT NULL "
            "ORDER BY ordinal_position",
            [table_name],
        )
        sequences: list[dict[str, Any]] = []
        for col_name, col_default in cursor.fetchall():
            match = _NEXTVAL_RE.search(str(col_default))
            if match is not None:
                sequences.append({"table": table_name, "column": col_name, "name": match.group(1)})
        return sequences

    def get_relations(self, cursor: Any, table_name: str) -> Any:
        """Return Django 6.0 foreign key mapping ``{column: (ref_column, ref_table, db_on_delete)}``."""
        cursor.execute(
            "SELECT constraint_column_names, referenced_table, referenced_column_names, constraint_text "
            "FROM duckdb_constraints() "
            "WHERE schema_name = current_schema() "
            "AND table_name = %s "
            "AND constraint_type = 'FOREIGN KEY'",
            [table_name],
        )
        relations: dict[str, tuple[str, str, Any]] = {}
        on_delete_types: dict[str, Any] = getattr(self, "on_delete_types", {})
        for col_names, ref_table, ref_col_names, constraint_text in cursor.fetchall():
            if not col_names or not ref_table or not ref_col_names:
                continue
            delete_rule: str | None = None
            if constraint_text:
                match = _ON_DELETE_RE.search(str(constraint_text))
                if match is not None:
                    delete_rule = " ".join(match.group(1).upper().split())
            db_on_delete = on_delete_types.get(delete_rule) if delete_rule is not None else None
            relations[str(col_names[0])] = (str(ref_col_names[0]), str(ref_table), db_on_delete)
        return relations

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return primary key, unique, foreign key, check, and index constraints for ``table_name``."""
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT constraint_name, constraint_type, constraint_column_names, "
            "referenced_table, referenced_column_names, constraint_text, constraint_index "
            "FROM duckdb_constraints() "
            "WHERE schema_name = current_schema() "
            "AND table_name = %s "
            "AND constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY', 'CHECK')",
            [table_name],
        )
        for raw_name, ctype, col_names, ref_table, ref_col_names, constraint_text, cidx in cursor.fetchall():
            name = str(raw_name) if raw_name else f"{table_name}_{str(ctype).lower().replace(' ', '_')}_{cidx}"
            cols = [str(col) for col in (col_names or ())]
            fk = (
                (str(ref_table), str(ref_col_names[0]))
                if ctype == "FOREIGN KEY" and ref_table and ref_col_names
                else None
            )
            constraints[name] = {
                "columns": cols,
                "primary_key": ctype == "PRIMARY KEY",
                "unique": ctype in {"PRIMARY KEY", "UNIQUE"},
                "foreign_key": fk,
                "check": ctype == "CHECK",
                "index": False,
                "type": None,
                "definition": str(constraint_text) if ctype == "CHECK" and constraint_text is not None else None,
                "options": None,
            }
        cursor.execute(
            "SELECT index_name, is_unique, is_primary, expressions, sql "
            "FROM duckdb_indexes() "
            "WHERE schema_name = current_schema() "
            "AND table_name = %s",
            [table_name],
        )
        for index_name, is_unique, is_primary, expressions, index_sql in cursor.fetchall():
            idx_key = str(index_name)
            if idx_key in constraints:
                continue
            cols = _parse_index_columns(expressions)
            constraints[idx_key] = {
                "columns": cols,
                "orders": ["ASC"] * len(cols),
                "primary_key": bool(is_primary),
                "unique": bool(is_unique),
                "foreign_key": None,
                "check": False,
                "index": True,
                "type": Index.suffix,
                "definition": str(index_sql) if index_sql is not None else None,
                "options": None,
            }
        return constraints


def _normalize_duckdb_type(raw_type: str) -> str:
    """Normalize a DuckDB ``information_schema.columns.data_type`` string for ``data_types_reverse``."""
    lowered = raw_type.strip().lower()
    paren_idx = lowered.find("(")
    if paren_idx != -1:
        lowered = lowered[:paren_idx].strip()
    return lowered


def _parse_index_columns(expressions: Any) -> list[str]:
    """Extract column names from ``duckdb_indexes().expressions``."""
    if expressions is None:
        return []
    if isinstance(expressions, (list, tuple)):
        return [str(item).strip().strip('"').strip("'") for item in expressions if str(item).strip()]
    raw = str(expressions).strip()
    if raw.startswith("[") and raw.endswith("]"):
        raw = raw[1:-1]
    if not raw:
        return []
    return [part.strip().strip("'").strip('"') for part in raw.split(",") if part.strip()]
