"""Django Cloud Spanner DDL schema editor for GoogleSQL and Spangres."""

from typing import Any, cast

from vertebra.extensions.django.db.backends._common import (
    BaseDatabaseSchemaEditor,
    extract_primary_key_columns,
    quote_sql_literal,
)

__all__ = ("SpannerSchemaEditor",)


class SpannerSchemaEditor(BaseDatabaseSchemaEditor):
    """Cloud Spanner DDL schema editor supporting GoogleSQL and Spangres syntax."""

    sql_delete_table: str = "DROP TABLE %(table)s"
    sql_create_column: str = "ALTER TABLE %(table)s ADD COLUMN %(column)s %(definition)s"
    sql_alter_column_type: str = "ALTER COLUMN %(column)s %(type)s"
    sql_alter_column_null: str = "ALTER COLUMN %(column)s %(type)s"
    sql_alter_column_not_null: str = "ALTER COLUMN %(column)s %(type)s NOT NULL"
    sql_create_unique: str = "CREATE UNIQUE INDEX %(name)s ON %(table)s (%(columns)s)"
    sql_delete_unique: str = "DROP INDEX %(name)s"
    sql_delete_index: str = "DROP INDEX %(name)s"

    def __init__(self, connection: Any, collect_sql: bool = False, atomic: bool = True) -> None:
        """Initialize schema editor and configure dialect-specific DDL templates."""
        super().__init__(connection, collect_sql=collect_sql, atomic=atomic)
        if self._is_spangres():
            self.sql_delete_table = "DROP TABLE IF EXISTS %(table)s"
            self.sql_alter_column_type = "ALTER COLUMN %(column)s TYPE %(type)s"
            self.sql_alter_column_null = "ALTER COLUMN %(column)s DROP NOT NULL"
            self.sql_alter_column_not_null = "ALTER COLUMN %(column)s SET NOT NULL"
            self.sql_delete_index = "DROP INDEX IF EXISTS %(name)s"

    def add_field(self, model: Any, field: Any) -> None:
        """Add a column and defer a ``CREATE UNIQUE INDEX`` when ``field.unique`` is set."""
        super().add_field(model, field)
        if not (field.many_to_many and field.remote_field.through._meta.auto_created):
            self._defer_field_unique_index(model, field)

    def table_sql(self, model: Any) -> tuple[str, list[Any]]:
        """Render ``CREATE TABLE`` DDL with trailing ``PRIMARY KEY (...)`` on GoogleSQL and unique indexes."""
        sql, params = super().table_sql(model)
        for field in model._meta.local_fields:
            self._defer_field_unique_index(model, field)
        if self._is_spangres():
            return sql, params
        pk_columns = extract_primary_key_columns(model, fallback_local_fields=True)
        if not pk_columns:
            return sql, params
        quoted_pks = ", ".join(self.quote_name(col) for col in pk_columns)
        inline_pk = f", PRIMARY KEY ({quoted_pks})"
        if inline_pk in sql:
            sql = sql.replace(inline_pk, "", 1)
        return f"{sql} PRIMARY KEY ({quoted_pks})", params

    def quote_value(self, value: Any) -> str:
        """Render a Python literal as a GoogleSQL or Spangres DDL constant."""
        return quote_sql_literal(value, mode="postgres" if self._is_spangres() else "googlesql")

    def prepare_default(self, value: Any) -> str:
        """Prepare a literal default value for DDL statements."""
        return self.quote_value(value)

    def _column_default_sql(self, field: Any) -> str:
        _ = field
        return "%s" if self._is_spangres() else "(%s)"

    def _iter_column_sql(
        self,
        column_db_type: str,
        params: list[Any],
        model: Any,
        field: Any,
        field_db_params: dict[str, Any],
        include_default: bool,
    ) -> Any:
        is_spangres = self._is_spangres()
        for fragment in cast("Any", super())._iter_column_sql(
            column_db_type,
            params,
            model,
            field,
            field_db_params,
            include_default,
        ):
            if fragment == "UNIQUE" or (not is_spangres and fragment == "PRIMARY KEY"):
                continue
            yield fragment

    def _defer_field_unique_index(self, model: Any, field: Any) -> None:
        if not field.unique or field.primary_key:
            return
        if field.db_parameters(connection=self.connection)["type"] is None:
            return
        stmt = cast("Any", self)._create_unique_sql(model, [field])
        if stmt is not None:
            if not hasattr(self, "deferred_sql"):
                self.deferred_sql = []
            self.deferred_sql.append(stmt)

    def _is_spangres(self) -> bool:
        return getattr(self.connection, "dialect", "googlesql") == "spangres"
