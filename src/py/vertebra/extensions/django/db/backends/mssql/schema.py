"""Django SQL Server (MSSQL) DDL schema editor."""

from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from django.db.backends.base.schema import BaseDatabaseSchemaEditor
else:
    BaseDatabaseSchemaEditor = ensure_module(
        "django.db.backends.base.schema", package="django"
    ).BaseDatabaseSchemaEditor

__all__ = ("MSSQLSchemaEditor",)

_NOOP_ALTER_COLUMN: Final[str] = "__VTB_MSSQL_NOOP_ALTER__"


class MSSQLSchemaEditor(BaseDatabaseSchemaEditor):
    """T-SQL DDL schema editor handling IDENTITY, ALTER COLUMN, sp_rename, and default constraints."""

    sql_create_table: str = "CREATE TABLE %(table)s (%(definition)s)"
    sql_delete_table: str = "DROP TABLE %(table)s"
    sql_rename_table: str = "EXEC sp_rename %(old_table)s, %(new_table)s"
    sql_rename_column: str = "EXEC sp_rename %(old_object)s, %(new_column)s, N'COLUMN'"
    sql_create_column: str = "ALTER TABLE %(table)s ADD %(column)s %(definition)s"
    sql_alter_column_type: str = "ALTER COLUMN %(column)s %(type)s%(collation)s%(null)s"
    sql_alter_column_null: str = "ALTER COLUMN %(column)s %(type)s NULL"
    sql_alter_column_not_null: str = "ALTER COLUMN %(column)s %(type)s NOT NULL"
    sql_alter_column_default: str = "ADD DEFAULT %(default)s FOR %(column)s"
    sql_delete_column: str = "ALTER TABLE %(table)s DROP COLUMN %(column)s"
    sql_delete_index: str = "DROP INDEX %(name)s ON %(table)s"
    sql_delete_fk: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"
    sql_delete_unique: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"
    sql_delete_default: str = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"

    def execute(self, sql: Any, params: Any = ()) -> None:
        """Execute a T-SQL DDL statement, skipping internal no-op markers."""
        if isinstance(sql, str) and _NOOP_ALTER_COLUMN in sql:
            return
        super().execute(sql, params)

    def remove_field(self, model: Any, field: Any) -> None:
        """Drop any attached T-SQL default constraints before dropping the column."""
        is_auto_m2m = bool(field.many_to_many and field.remote_field.through._meta.auto_created)
        if not is_auto_m2m and field.db_parameters(connection=self.connection)["type"] is not None:
            self._drop_default_constraints(model, field.column)
        super().remove_field(model, field)

    def quote_value(self, value: Any) -> str:
        """Quote a Python scalar literal for T-SQL DDL statements."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "1" if value else "0"
        if isinstance(value, (int, float, Decimal)):
            return str(value)
        if isinstance(value, (bytes, bytearray, memoryview)):
            return f"0x{bytes(value).hex().upper()}"
        escaped = str(value).replace("'", "''")
        return f"N'{escaped}'"

    def prepare_default(self, value: Any) -> str:
        """Render a literal default value for T-SQL ``DEFAULT`` constraints."""
        return self.quote_value(value)

    def alter_db_table(self, model: Any, old_db_table: str, new_db_table: str) -> None:
        """Rename a table using T-SQL ``EXEC sp_rename`` with string-literal arguments."""
        _ = model
        if old_db_table == new_db_table or (
            self.connection.features.ignores_table_name_case and old_db_table.lower() == new_db_table.lower()
        ):
            return
        self.execute(
            self.sql_rename_table
            % {
                "old_table": self.quote_value(self.quote_name(old_db_table)),
                "new_table": self.quote_value(new_db_table),
            }
        )
        if self.collect_sql:
            editor: Any = self
            existing_table = editor.collected_table_renames.pop(old_db_table, old_db_table)
            editor.collected_table_renames[new_db_table] = existing_table
        for sql in self.deferred_sql:
            rename_fn = getattr(sql, "rename_table_references", None)
            if callable(rename_fn):
                rename_fn(old_db_table, new_db_table)

    def _alter_column_type_sql(
        self,
        model: Any,
        old_field: Any,
        new_field: Any,
        new_type: str,
        old_collation: str | None,
        new_collation: str | None,
    ) -> tuple[tuple[str, list[Any]], list[tuple[str, list[Any]]]]:
        """Preserve explicit ``NULL`` / ``NOT NULL`` when altering a column type in T-SQL."""
        editor: Any = self
        collate_sql = editor._collate_sql(new_collation, old_collation, model._meta.db_table)
        collate_fragment = f" {collate_sql}" if collate_sql else ""
        four_way = old_field.null and not new_field.null and (new_field.has_default() or new_field.has_db_default())
        null_fragment = " NULL" if (new_field.null or four_way) else " NOT NULL"
        fragment: tuple[str, list[Any]] = (
            self.sql_alter_column_type
            % {
                "column": self.quote_name(new_field.column),
                "type": new_type,
                "collation": collate_fragment,
                "null": null_fragment,
            },
            [],
        )
        return fragment, []

    def _rename_field_sql(self, table: str, old_field: Any, new_field: Any, new_type: str) -> str:
        """Render T-SQL ``EXEC sp_rename`` statement for renaming a column."""
        _ = new_type
        old_object = self.quote_value(f"{self.quote_name(table)}.{self.quote_name(old_field.column)}")
        new_column = self.quote_value(new_field.column)
        return self.sql_rename_column % {
            "old_object": old_object,
            "new_column": new_column,
        }

    def _alter_column_default_sql(
        self,
        model: Any,
        old_field: Any,
        new_field: Any,
        drop: bool = False,
    ) -> tuple[str, list[Any]]:
        """Drop existing T-SQL default constraints and optionally add a new default constraint."""
        if drop:
            return self._drop_default_constraint_fragment(model, old_field.column)
        self._drop_default_constraints(model, old_field.column)
        default_sql = self.prepare_default(self.effective_default(new_field))
        sql = self.sql_alter_column_default % {
            "column": self.quote_name(new_field.column),
            "default": default_sql,
        }
        return sql, []

    def _alter_column_database_default_sql(
        self,
        model: Any,
        old_field: Any,
        new_field: Any,
        drop: bool = False,
    ) -> tuple[str, list[Any]]:
        """Drop existing T-SQL default constraints and optionally add a database default constraint."""
        if drop:
            return self._drop_default_constraint_fragment(model, old_field.column)
        self._drop_default_constraints(model, old_field.column)
        default_sql, params = self.db_default_sql(new_field)
        sql = self.sql_alter_column_default % {
            "column": self.quote_name(new_field.column),
            "default": default_sql,
        }
        return sql, list(params)

    def _get_default_constraint_names(self, model: Any, column: str) -> list[str]:
        """Query ``sys.default_constraints`` for default constraint names attached to ``column``."""
        if self.collect_sql and self.connection.connection is None:
            return []
        table_name = model._meta.db_table
        with self.connection.cursor() as cursor:
            cursor.execute(
                "SELECT dc.name "
                "FROM sys.default_constraints dc "
                "JOIN sys.tables t ON t.object_id = dc.parent_object_id "
                "JOIN sys.columns c ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id "
                "WHERE SCHEMA_NAME(t.schema_id) = SCHEMA_NAME() AND t.name = %s AND c.name = %s",
                [table_name, column],
            )
            return [str(row[0]) for row in cursor.fetchall()]

    def _drop_default_constraint_fragment(self, model: Any, column: str) -> tuple[str, list[Any]]:
        """Drop earlier default constraints immediately and return the final ``DROP CONSTRAINT`` fragment."""
        constraint_names = self._get_default_constraint_names(model, column)
        if not constraint_names:
            return _NOOP_ALTER_COLUMN, []
        quoted_table = self.quote_name(model._meta.db_table)
        for constraint_name in constraint_names[:-1]:
            self.execute(
                self.sql_delete_default
                % {
                    "table": quoted_table,
                    "name": self.quote_name(constraint_name),
                }
            )
        return f"DROP CONSTRAINT {self.quote_name(constraint_names[-1])}", []

    def _drop_default_constraints(self, model: Any, column: str) -> None:
        """Drop every default constraint attached to ``column``."""
        constraint_names = self._get_default_constraint_names(model, column)
        quoted_table = self.quote_name(model._meta.db_table)
        for constraint_name in constraint_names:
            self.execute(
                self.sql_delete_default
                % {
                    "table": quoted_table,
                    "name": self.quote_name(constraint_name),
                }
            )
