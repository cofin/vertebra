"""Non-transactional GoogleSQL DDL schema editor for the Django BigQuery backend."""

from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable

    from django.db.backends.base.schema import BaseDatabaseSchemaEditor
    from django.db.utils import NotSupportedError
else:
    BaseDatabaseSchemaEditor = ensure_module(
        "django.db.backends.base.schema", package="django"
    ).BaseDatabaseSchemaEditor
    NotSupportedError = ensure_module("django.db.utils", package="django").NotSupportedError

__all__ = ("BigQuerySchemaEditor",)


class BigQuerySchemaEditor(BaseDatabaseSchemaEditor):
    """BigQuery DDL schema editor emitting table-level ``NOT ENFORCED`` PKs and omitting unsupported DDL."""

    sql_create_table: str = "CREATE TABLE %(table)s (%(definition)s)"
    sql_pk_constraint: str = "PRIMARY KEY (%(columns)s) NOT ENFORCED"
    sql_delete_table: str = "DROP TABLE IF EXISTS %(table)s"
    sql_create_column: str = "ALTER TABLE %(table)s ADD COLUMN %(column)s %(definition)s"
    sql_alter_column_type: str = "ALTER COLUMN %(column)s SET DATA TYPE %(type)s"
    sql_alter_column_null: str = "ALTER COLUMN %(column)s DROP NOT NULL"
    sql_alter_column_not_null: Any = None
    sql_delete_column: str = "ALTER TABLE %(table)s DROP COLUMN %(column)s"
    sql_create_fk: Any = None
    sql_delete_fk: Any = None
    sql_create_index: Any = None
    sql_delete_index: Any = None
    sql_create_unique: Any = None
    sql_delete_unique: Any = None

    def execute(self, sql: Any, params: Any = ()) -> None:
        """Execute ``sql`` via ``BaseDatabaseSchemaEditor.execute``, skipping empty or ``None`` DDL."""
        if sql is None or (hasattr(sql, "template") and sql.template is None) or not str(sql).strip():
            return
        super().execute(sql, params)

    def table_sql(self, model: Any) -> tuple[str, list[Any]]:
        """Render GoogleSQL ``CREATE TABLE`` with table-level ``PRIMARY KEY (<cols>) NOT ENFORCED``."""
        sql, params = super().table_sql(model)
        pk_columns = self._primary_key_columns(model)
        if pk_columns:
            pk_clause = self._pk_constraint_sql(pk_columns)
            if pk_clause not in sql:
                if sql.endswith("()"):
                    sql = f"{sql[:-1]}{pk_clause})"
                elif sql.endswith(")"):
                    sql = f"{sql[:-1]}, {pk_clause})"
        return sql, params

    def add_index(self, model: Any, index: Any) -> None:
        """Skip traditional B-tree index creation on BigQuery."""
        _ = (model, index)

    def create_index(self, model: Any, index: Any) -> None:
        """Skip traditional B-tree index creation on BigQuery."""
        _ = (model, index)

    def remove_index(self, model: Any, index: Any) -> None:
        """Skip traditional B-tree index removal on BigQuery."""
        _ = (model, index)

    def quote_value(self, value: Any) -> str:
        """Quote a Python literal value for GoogleSQL DDL statements."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float, Decimal)):
            return str(value)
        if isinstance(value, (bytes, bytearray, memoryview)):
            return f"FROM_HEX('{bytes(value).hex()}')"
        escaped = (
            str(value)
            .replace("\\", "\\\\")
            .replace("'", "\\'")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t")
        )
        return f"'{escaped}'"

    def prepare_default(self, value: Any) -> str:
        """Format a column default value as a GoogleSQL literal."""
        return self.quote_value(value)

    def _pk_constraint_sql(self, columns: "Iterable[str]") -> str:
        """Render a GoogleSQL table-level ``PRIMARY KEY (<cols>) NOT ENFORCED`` clause."""
        return self.sql_pk_constraint % {"columns": ", ".join(self.quote_name(column) for column in columns)}

    def _primary_key_columns(self, model: Any) -> list[str]:
        pk = model._meta.pk
        if pk is None:
            return []
        pk_columns = getattr(pk, "columns", None)
        if pk_columns:
            return [str(col) for col in pk_columns]
        pk_fields = getattr(pk, "fields", None)
        if pk_fields:
            return [str(field.column) for field in pk_fields]
        pk_col = getattr(pk, "column", None)
        if pk_col:
            return [str(pk_col)]
        return []

    def _iter_column_sql(
        self,
        column_db_type: str,
        params: list[Any],
        model: Any,
        field: Any,
        field_db_params: dict[str, Any],
        include_default: bool,
    ) -> Any:
        for part in cast("Any", super())._iter_column_sql(
            column_db_type,
            params,
            model,
            field,
            field_db_params,
            include_default,
        ):
            if part in {"PRIMARY KEY", "UNIQUE"}:
                continue
            yield part

    def _create_fk_sql(self, model: Any, field: Any, suffix: str) -> Any:
        _ = (model, field, suffix)
        return None

    def _delete_fk_sql(self, model: Any, name: str) -> Any:
        _ = (model, name)
        return None

    def _create_index_sql(self, model: Any, *args: Any, **kwargs: Any) -> Any:
        _ = (model, args, kwargs)
        return None

    def _delete_index_sql(self, model: Any, name: str, sql: str | None = None) -> Any:
        _ = (model, name, sql)
        return None

    def _create_unique_sql(self, model: Any, fields: Any, *args: Any, **kwargs: Any) -> Any:
        _ = (model, fields, args, kwargs)
        return None

    def _delete_unique_sql(
        self,
        model: Any,
        name: str,
        condition: Any = None,
        deferrable: Any = None,
        include: Any = None,
        opclasses: Any = None,
        expressions: Any = None,
        nulls_distinct: Any = None,
    ) -> Any:
        _ = (model, name, condition, deferrable, include, opclasses, expressions, nulls_distinct)
        return None

    def _model_indexes_sql(self, model: Any) -> list[Any]:
        _ = model
        return []

    def _field_indexes_sql(self, model: Any, field: Any) -> list[Any]:
        _ = (model, field)
        return []

    def _alter_column_null_sql(self, model: Any, old_field: Any, new_field: Any) -> tuple[str, list[Any]]:
        _ = (model, old_field)
        if not new_field.null:
            msg = "BigQuery does not support adding NOT NULL constraints to existing columns"
            raise NotSupportedError(msg)
        return (
            self.sql_alter_column_null % {"column": self.quote_name(new_field.column)},
            [],
        )
