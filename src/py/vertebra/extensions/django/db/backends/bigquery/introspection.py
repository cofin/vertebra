"""Dataset-scoped INFORMATION_SCHEMA introspection for the Django BigQuery backend."""

from typing import TYPE_CHECKING, Any, cast

from vertebra.db.adapters.bigquery.config import BigQueryConfig
from vertebra.db.adapters.bigquery.core import BigQueryTableIdentifier
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from collections.abc import Iterable

    from django.db.backends.base.introspection import BaseDatabaseIntrospection, FieldInfo, TableInfo
else:
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    FieldInfo = _introspection_mod.FieldInfo
    TableInfo = _introspection_mod.TableInfo

__all__ = ("BigQueryIntrospection",)


class BigQueryIntrospection(BaseDatabaseIntrospection):
    """BigQuery schema introspection querying dataset-scoped ``INFORMATION_SCHEMA`` views."""

    data_types_reverse: dict[Any, str] = {
        "INT64": "BigIntegerField",
        "INTEGER": "BigIntegerField",
        "FLOAT64": "FloatField",
        "FLOAT": "FloatField",
        "NUMERIC": "DecimalField",
        "BIGNUMERIC": "DecimalField",
        "BOOL": "BooleanField",
        "BOOLEAN": "BooleanField",
        "STRING": "TextField",
        "BYTES": "BinaryField",
        "DATE": "DateField",
        "DATETIME": "DateTimeField",
        "TIME": "TimeField",
        "TIMESTAMP": "DateTimeField",
        "JSON": "JSONField",
        "ARRAY": "JSONField",
        "STRUCT": "JSONField",
        "GEOGRAPHY": "TextField",
    }

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """Return tables and views in the configured BigQuery dataset."""
        prefix = self._dataset_prefix()
        cursor.execute(f"SELECT table_name, table_type FROM {prefix}.INFORMATION_SCHEMA.TABLES ORDER BY table_name")
        return [
            TableInfo(row[0], "v" if str(row[1]).upper() in {"VIEW", "MATERIALIZED VIEW"} else "t")
            for row in cursor.fetchall()
        ]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` column descriptors for ``table_name``."""
        prefix = self._dataset_prefix()
        cursor.execute(
            f"SELECT column_name, data_type, is_nullable, column_default "
            f"FROM {prefix}.INFORMATION_SCHEMA.COLUMNS "
            f"WHERE table_name = %s "
            f"ORDER BY ordinal_position",
            [table_name],
        )
        fields: list[FieldInfo] = []
        for row in cursor.fetchall():
            raw_type = str(row[1]).split("(", 1)[0].split("<", 1)[0].strip().upper()
            raw_nullable = row[2]
            null_ok = raw_nullable if isinstance(raw_nullable, bool) else str(raw_nullable).upper() == "YES"
            fields.append(
                FieldInfo(
                    name=row[0],
                    type_code=cast("Any", raw_type),
                    display_size=cast("Any", None),
                    internal_size=cast("Any", None),
                    precision=cast("Any", None),
                    scale=cast("Any", None),
                    null_ok=null_ok,
                    default=row[3],
                    collation=cast("Any", None),
                )
            )
        return fields

    def get_sequences(self, cursor: Any, table_name: str, table_fields: "Iterable[Any]" = ()) -> list[Any]:
        """Return an empty list because BigQuery has no auto-increment sequences."""
        _ = (cursor, table_name, table_fields)
        return []

    def get_relations(self, cursor: Any, table_name: str) -> Any:
        """Return foreign key relations as ``{col: (ref_col, ref_table, None)}`` 3-tuples."""
        prefix = self._dataset_prefix()
        cursor.execute(
            f"SELECT kcu.column_name, ccu.column_name, ccu.table_name "
            f"FROM {prefix}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
            f"JOIN {prefix}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            f"ON tc.constraint_name = kcu.constraint_name "
            f"AND tc.constraint_schema = kcu.constraint_schema "
            f"JOIN {prefix}.INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu "
            f"ON tc.constraint_name = ccu.constraint_name "
            f"AND tc.constraint_schema = ccu.constraint_schema "
            f"WHERE tc.table_name = %s AND tc.constraint_type = 'FOREIGN KEY'",
            [table_name],
        )
        return {row[0]: (row[1], row[2], None) for row in cursor.fetchall()}

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return ``PRIMARY KEY`` and ``FOREIGN KEY`` constraint metadata for ``table_name``."""
        prefix = self._dataset_prefix()
        cursor.execute(
            f"SELECT tc.constraint_name, tc.constraint_type, kcu.column_name, ccu.table_name, ccu.column_name "
            f"FROM {prefix}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
            f"LEFT JOIN {prefix}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            f"ON tc.constraint_name = kcu.constraint_name "
            f"AND tc.constraint_schema = kcu.constraint_schema "
            f"AND tc.table_name = kcu.table_name "
            f"LEFT JOIN {prefix}.INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu "
            f"ON tc.constraint_name = ccu.constraint_name "
            f"AND tc.constraint_schema = ccu.constraint_schema "
            f"AND tc.constraint_type = 'FOREIGN KEY' "
            f"WHERE tc.table_name = %s "
            f"ORDER BY tc.constraint_name, kcu.ordinal_position",
            [table_name],
        )
        constraints: dict[str, dict[str, Any]] = {}
        for row in cursor.fetchall():
            name, kind_raw, col_name = row[0], str(row[1]).upper(), row[2]
            ref_table = row[3] if len(row) > 3 else None
            ref_col = row[4] if len(row) > 4 else None
            entry = constraints.get(name)
            if entry is None:
                fk = (ref_table, ref_col) if kind_raw == "FOREIGN KEY" and ref_table and ref_col else None
                entry = {
                    "columns": [],
                    "primary_key": kind_raw == "PRIMARY KEY",
                    "unique": kind_raw in {"PRIMARY KEY", "UNIQUE"},
                    "foreign_key": fk,
                    "check": kind_raw == "CHECK",
                    "index": False,
                    "definition": None,
                    "options": None,
                }
                constraints[name] = entry
            if col_name is not None and col_name not in entry["columns"]:
                entry["columns"].append(col_name)
        return constraints

    def _dataset_prefix(self) -> str:
        """Resolve and validate the backtick-quoted dataset prefix for ``INFORMATION_SCHEMA`` queries."""
        options = dict(self.connection.settings_dict.get("OPTIONS") or {})
        raw_dataset = str(self.connection.settings_dict.get("NAME") or options.get("dataset_id") or "").strip()
        raw_project = str(options.get("project_id") or self.connection.settings_dict.get("PROJECT") or "").strip()
        dsn = str(options.get("dsn") or "").strip()
        if dsn and (not raw_dataset or not raw_project):
            cfg = BigQueryConfig.from_dsn(dsn)
            if not raw_dataset:
                raw_dataset = str(cfg.effective_dataset_id() or "").strip()
            if not raw_project:
                try:
                    raw_project = cfg.effective_project_id()
                except ImproperConfigurationError:
                    raw_project = ""
        if not raw_dataset:
            msg = "BigQuery introspection requires a dataset_id in DATABASES['NAME'], OPTIONS['dataset_id'], or OPTIONS['dsn']"
            raise ImproperConfigurationError(msg)
        if "." in raw_dataset:
            parts = BigQueryTableIdentifier.parse_parts(f"{raw_dataset}._table", field_name="dataset_id")
            if len(parts) != 3:
                msg = f"Invalid BigQuery dataset identifier: {raw_dataset!r}"
                raise ValueError(msg)
            return f"`{parts[0]}`.`{parts[1]}`"
        validate_identifier(raw_dataset, "dataset_id", allow_dots=False, allow_hyphens=False)
        if raw_project:
            parts = BigQueryTableIdentifier.parse_parts(f"{raw_project}.{raw_dataset}._table", field_name="dataset_id")
            return f"`{parts[0]}`.`{parts[1]}`"
        return f"`{raw_dataset}`"
