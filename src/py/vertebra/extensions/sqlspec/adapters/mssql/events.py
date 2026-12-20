"""SQL Server (MSSQL) event queue store with T-SQL `IF OBJECT_ID` DDL guards."""

from typing import Any, ClassVar

from vertebra.extensions.sqlspec.adapters.mssql.core import (
    escape_sql_literal,
    mssql_table_ref,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("MSSQLEventQueueStore",)


class MSSQLEventQueueStore(AdapterEventQueueStore[Any]):
    """T-SQL event queue store guarded by `IF OBJECT_ID` and `sys.indexes` checks."""

    __slots__ = ()

    adapter_name = "vertebra_mssql"
    dialect: ClassVar[str] = "tsql"
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("NVARCHAR(MAX)", "NVARCHAR(MAX)", "DATETIMEOFFSET(6)")
    _string_type_spec: ClassVar[str] = "NVARCHAR({length})"
    _string_max_type: ClassVar[tuple[int, str] | None] = (4000, "NVARCHAR(MAX)")
    _integer_type_spec: ClassVar[str] = "INT"
    _timestamp_default_spec: ClassVar[str] = "SYSDATETIMEOFFSET()"
    _check_index_existence: ClassVar[bool] = True
    _split_schema_target: ClassVar[bool] = True

    def _split_table_name(self) -> tuple[str | None, str]:
        return split_schema_and_table(self.table_name)

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        """Wrap T-SQL table or index creation inside idempotent existence guards."""
        object_name = escape_sql_literal(mssql_table_ref(self.table_name))
        if object_type == "table":
            return f"IF OBJECT_ID(N'{object_name}', N'U') IS NULL BEGIN {statement}; END"
        if object_type == "index":
            index_name = escape_sql_literal(self._index_name())
            return (
                f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{index_name}' "
                f"AND object_id = OBJECT_ID(N'{object_name}')) BEGIN {statement}; END"
            )
        return statement

    def _wrap_drop_statement(self, statement: str) -> str:
        """Wrap T-SQL `DROP TABLE` inside `IF OBJECT_ID` existence checks."""
        object_name = escape_sql_literal(mssql_table_ref(self.table_name))
        return f"IF OBJECT_ID(N'{object_name}', N'U') IS NOT NULL {statement};"
