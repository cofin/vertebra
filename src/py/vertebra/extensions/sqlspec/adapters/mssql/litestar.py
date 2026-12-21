"""SQL Server (MSSQL) Litestar session store backed by `VARBINARY(MAX)` and `MERGE ... WITH (HOLDLOCK)`."""

from datetime import datetime
from typing import Any, ClassVar

from sqlspec.extensions.litestar.store import CompanionIndex
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.mssql.core import (
    escape_sql_literal,
    is_mssql_table_missing,
    mssql_ensure_utc,
    mssql_row_value,
    mssql_table_ref,
    quote_bracket_identifier,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.litestar import (
    AdapterLitestarStore,
    LitestarSQLTemplates,
    validate_qualified_table_name,
)

__all__ = ("MSSQLLitestarStore",)

_MSSQL_TEMPLATES = LitestarSQLTemplates(
    get_sql=(
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > SYSDATETIMEOFFSET())"
    ),
    renew_sql="UPDATE {table} SET expires_at = ?, updated_at = SYSDATETIMEOFFSET() WHERE session_id = ?",
    set_sql=(
        "MERGE INTO {table} WITH (HOLDLOCK) AS target "
        "USING (SELECT ? AS session_id, CONVERT(VARBINARY(MAX), ?) AS data, ? AS expires_at) AS src "
        "ON target.session_id = src.session_id "
        "WHEN MATCHED THEN UPDATE SET data = src.data, expires_at = src.expires_at, updated_at = SYSDATETIMEOFFSET() "
        "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at) VALUES (src.session_id, src.data, src.expires_at);"
    ),
    delete_sql="DELETE FROM {table} WHERE session_id = ?",
    delete_all_sql="TRUNCATE TABLE {table}",
    exists_sql=(
        "SELECT TOP (1) 1 AS present FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > SYSDATETIMEOFFSET())"
    ),
    expires_in_sql="SELECT TOP (1) expires_at FROM {table} WHERE session_id = ?",
    delete_expired_sql="DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= SYSDATETIMEOFFSET()",
)


class MSSQLLitestarStore(AdapterLitestarStore):
    """SQL Server Litestar session store supporting both sync and async Vertebra TDS drivers."""

    __slots__ = ()

    adapter_name = "vertebra_mssql"
    _dialect: ClassVar[str] = "tsql"
    _reconcile_after_create_table: ClassVar[bool] = True
    _templates: ClassVar[LitestarSQLTemplates | None] = _MSSQL_TEMPLATES

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the filtered SQL Server session expiry index metadata and `IF NOT EXISTS` T-SQL DDL."""
        schema_name, bare_table = split_schema_and_table(self._table_name)
        table_ref = self._table_ref_cached
        raw_index_name = f"IX_{bare_table}_expires_at"
        quoted_index_name = quote_bracket_identifier(raw_index_name)
        ddl = (
            "IF NOT EXISTS ("
            "SELECT 1 FROM sys.indexes "
            f"WHERE name = N'{escape_sql_literal(raw_index_name)}' "
            f"AND object_id = OBJECT_ID(N'{escape_sql_literal(table_ref)}')"
            ") BEGIN "
            f"CREATE INDEX {quoted_index_name} ON {table_ref}(expires_at) WHERE expires_at IS NOT NULL; "
            "END;"
        )
        return [CompanionIndex(name=raw_index_name, table=bare_table, schema=schema_name, ddl=ddl)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        validate_qualified_table_name(table_name, allow_bracket_quotes=True, strict_unwrap=True)

    def _resolve_table_ref(self) -> str:
        return mssql_table_ref(self._table_name)

    def _table_ddl(self) -> str:
        schema_name, table_name = split_schema_and_table(self._table_name)
        table_ref = self._table_ref_cached
        index_name = quote_bracket_identifier(f"IX_{table_name}_expires_at")
        return (
            "IF NOT EXISTS ("
            "SELECT 1 FROM sys.tables "
            f"WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ") BEGIN "
            f"CREATE TABLE {table_ref} ("
            "session_id NVARCHAR(255) PRIMARY KEY, "
            "data VARBINARY(MAX) NOT NULL, "
            "expires_at DATETIMEOFFSET(6) NULL, "
            "created_at DATETIMEOFFSET(6) NOT NULL DEFAULT SYSDATETIMEOFFSET(), "
            "updated_at DATETIMEOFFSET(6) NOT NULL DEFAULT SYSDATETIMEOFFSET()"
            "); "
            f"CREATE INDEX {index_name} ON {table_ref}(expires_at) WHERE expires_at IS NOT NULL; "
            "END;"
        )

    def _drop_table_sql(self) -> list[str]:
        table_ref = self._table_ref_cached
        return [f"IF OBJECT_ID(N'{escape_sql_literal(table_ref)}', N'U') IS NOT NULL DROP TABLE {table_ref};"]

    def _schema_target(self) -> SchemaTarget:
        schema_name, bare_table = split_schema_and_table(self._table_name)
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="tsql")

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_mssql_table_missing(exc)

    @staticmethod
    def _row_value(row: object, key: str, index: int) -> Any:
        return mssql_row_value(row, key, index)

    def _encode_expires_at(self, expires_at: datetime | None) -> datetime | None:
        return None if expires_at is None else mssql_ensure_utc(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else mssql_ensure_utc(raw)
