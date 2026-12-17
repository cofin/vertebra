"""Django DuckDB DDL schema editor with sequence-backed AutoField support."""

import hashlib
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from django.db.backends.base.schema import BaseDatabaseSchemaEditor
else:
    BaseDatabaseSchemaEditor = ensure_module(
        "django.db.backends.base.schema", package="django"
    ).BaseDatabaseSchemaEditor

__all__ = ("DuckDBSchemaEditor",)

_AUTO_FIELD_TYPES: frozenset[str] = frozenset({"AutoField", "BigAutoField", "SmallAutoField"})


class DuckDBSchemaEditor(BaseDatabaseSchemaEditor):
    """DuckDB DDL schema editor emitting sequences for auto-increment fields and inline foreign keys."""

    sql_create_sequence: str = "CREATE SEQUENCE IF NOT EXISTS %(sequence)s START 1"
    sql_delete_sequence: str = "DROP SEQUENCE IF EXISTS %(sequence)s"
    sql_create_inline_fk: str | None = "REFERENCES %(to_table)s (%(to_column)s)%(on_delete_db)s"
    sql_delete_table: str = "DROP TABLE IF EXISTS %(table)s"
    sql_alter_column_type: str = "ALTER COLUMN %(column)s TYPE %(type)s"
    sql_alter_column_null: str = "ALTER COLUMN %(column)s DROP NOT NULL"
    sql_alter_column_not_null: str = "ALTER COLUMN %(column)s SET NOT NULL"
    sql_alter_column_default: str = "ALTER COLUMN %(column)s SET DEFAULT %(default)s"
    sql_alter_column_no_default: str = "ALTER COLUMN %(column)s DROP DEFAULT"
    sql_delete_index: str = "DROP INDEX IF EXISTS %(name)s"
    sql_delete_unique: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"

    def create_model(self, model: Any) -> None:
        """Create required DuckDB sequences for auto-increment fields before creating the table."""
        for field in model._meta.local_fields:
            if field.get_internal_type() in _AUTO_FIELD_TYPES:
                seq_name = self._sequence_name(model._meta.db_table, field.column)
                self.execute(self.sql_create_sequence % {"sequence": self.quote_name(seq_name)})
        super().create_model(model)

    def add_field(self, model: Any, field: Any) -> None:
        """Create the backing DuckDB sequence for auto-increment fields before adding the column."""
        if field.get_internal_type() in _AUTO_FIELD_TYPES:
            seq_name = self._sequence_name(model._meta.db_table, field.column)
            self.execute(self.sql_create_sequence % {"sequence": self.quote_name(seq_name)})
        super().add_field(model, field)

    def column_sql(
        self,
        model: Any,
        field: Any,
        include_default: bool = False,
    ) -> tuple[None, None] | tuple[str, list[Any]]:
        """Return column DDL, attaching ``DEFAULT nextval(...)`` for auto-increment fields."""
        sql, params = super().column_sql(model, field, include_default=include_default)
        if sql is None or params is None:
            return None, None
        if field.get_internal_type() in _AUTO_FIELD_TYPES and "DEFAULT " not in sql.upper():
            seq_name = self._sequence_name(model._meta.db_table, field.column)
            escaped_seq = seq_name.replace("'", "''")
            sql = f"{sql} DEFAULT nextval('{escaped_seq}')"
        return sql, params

    def delete_model(self, model: Any) -> None:
        """Drop the model table and any backing DuckDB auto-increment sequences."""
        super().delete_model(model)
        for field in model._meta.local_fields:
            if field.get_internal_type() in _AUTO_FIELD_TYPES:
                seq_name = self._sequence_name(model._meta.db_table, field.column)
                self.execute(self.sql_delete_sequence % {"sequence": self.quote_name(seq_name)})

    def quote_value(self, value: Any) -> str:
        """Format a Python literal value for inline DuckDB DDL defaults."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float, Decimal)):
            return str(value)
        if isinstance(value, (bytes, bytearray, memoryview)):
            return f"from_hex('{bytes(value).hex()}')"
        escaped = str(value).replace("'", "''")
        return f"'{escaped}'"

    def prepare_default(self, value: Any) -> str:
        """Prepare a literal default value for DuckDB DDL statements."""
        return self.quote_value(value)

    def _sequence_name(self, table_name: str, column_name: str) -> str:
        """Build a DuckDB sequence identifier truncated to ``ops.max_name_length()``."""
        raw = f"{table_name}_{column_name}_seq"
        max_len = self.connection.ops.max_name_length() or 63
        if len(raw) <= max_len:
            return raw
        digest = hashlib.blake2b(raw.encode("utf-8"), digest_size=4).hexdigest()
        suffix = f"_{digest}_seq"
        prefix_len = max(max_len - len(suffix), 1)
        return f"{raw[:prefix_len]}{suffix}"
