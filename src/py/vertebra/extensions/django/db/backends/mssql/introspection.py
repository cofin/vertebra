"""Django SQL Server (MSSQL) schema introspection over INFORMATION_SCHEMA and sys.* catalogs."""

from collections import namedtuple
from typing import TYPE_CHECKING, Any, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable
    from typing import NamedTuple

    from django.db.backends.base.introspection import BaseDatabaseIntrospection, TableInfo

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
else:
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    _BaseFieldInfo = _introspection_mod.FieldInfo
    FieldInfo = namedtuple("FieldInfo", [*_BaseFieldInfo._fields, "is_identity"])  # noqa: PYI024
    TableInfo = _introspection_mod.TableInfo

__all__ = ("MSSQLIntrospection",)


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
            if field_type == "BigIntegerField":
                return "BigAutoField"
            if field_type == "SmallIntegerField":
                return "SmallAutoField"
            if field_type == "IntegerField":
                return "AutoField"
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
        results: list[FieldInfo] = []
        for row in cursor.fetchall():
            max_len = None if row[2] == -1 else row[2]
            results.append(
                FieldInfo(
                    name=row[0],
                    type_code=cast("Any", str(row[1]).lower()),
                    display_size=cast("Any", None),
                    internal_size=cast("Any", max_len),
                    precision=row[3],
                    scale=row[4],
                    null_ok=str(row[5]).upper() == "YES",
                    default=row[6],
                    collation=row[7],
                    is_identity=bool(row[8]),
                )
            )
        return results

    def get_sequences(self, cursor: Any, table_name: str, table_fields: "Iterable[Any]" = ()) -> list[Any]:
        """Return identity column descriptors from ``sys.identity_columns`` for ``table_name``."""
        _ = table_fields
        cursor.execute(
            "SELECT ic.name "
            "FROM sys.identity_columns ic "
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
        relations: dict[str, tuple[str, str, Any]] = {}
        for col_name, ref_col, ref_table, raw_delete_rule in cursor.fetchall():
            delete_rule = str(raw_delete_rule or "NO_ACTION").replace("_", " ").upper()
            relations[col_name] = (ref_col, ref_table, self.on_delete_types.get(delete_rule))
        return relations

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return primary key, unique, foreign key, check, and index definitions for ``table_name``."""
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT tc.CONSTRAINT_NAME, tc.CONSTRAINT_TYPE, kcu.COLUMN_NAME "
            "FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
            "LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            "ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME "
            "AND tc.TABLE_NAME = kcu.TABLE_NAME "
            "AND kcu.TABLE_SCHEMA = tc.TABLE_SCHEMA "
            "AND kcu.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA "
            "WHERE tc.TABLE_SCHEMA = SCHEMA_NAME() AND tc.TABLE_NAME = %s "
            "ORDER BY tc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION",
            [table_name],
        )
        for name, kind, col_name in cursor.fetchall():
            kind_upper = str(kind).upper()
            entry = constraints.setdefault(
                name,
                {
                    "columns": [],
                    "orders": [],
                    "primary_key": kind_upper == "PRIMARY KEY",
                    "unique": kind_upper in {"PRIMARY KEY", "UNIQUE"},
                    "foreign_key": None,
                    "check": kind_upper == "CHECK",
                    "index": kind_upper in {"PRIMARY KEY", "UNIQUE"},
                    "type": None,
                    "definition": None,
                    "options": None,
                },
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
                {
                    "columns": [],
                    "orders": [],
                    "primary_key": bool(is_primary_key),
                    "unique": bool(is_unique),
                    "foreign_key": None,
                    "check": False,
                    "index": True,
                    "type": "idx",
                    "definition": None,
                    "options": None,
                },
            )
            entry["columns"].append(col_name)
            entry["orders"].append("DESC" if is_desc else "ASC")

        return constraints
