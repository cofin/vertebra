"""DuckDB Litestar session store supporting both sync and async Vertebra DuckDB configs."""

from datetime import UTC, datetime
from typing import ClassVar

from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.duckdb.core import format_duckdb_identifier, split_schema_and_table
from vertebra.extensions.sqlspec.litestar import (
    AdapterLitestarStore,
    LitestarSQLTemplates,
    validate_qualified_table_name,
)

__all__ = ("DuckDBLitestarStore",)

_DUCKDB_TEMPLATES = LitestarSQLTemplates(
    get_sql=(
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)"
    ),
    renew_sql="UPDATE {table} SET expires_at = ?, updated_at = NOW() WHERE session_id = ?",
    set_sql=(
        "INSERT INTO {table} (session_id, data, expires_at) VALUES (?, ?, ?) "
        "ON CONFLICT (session_id) DO UPDATE SET "
        "data = EXCLUDED.data, expires_at = EXCLUDED.expires_at, updated_at = NOW()"
    ),
    delete_sql="DELETE FROM {table} WHERE session_id = ?",
    delete_all_sql="DELETE FROM {table}",
    exists_sql=(
        "SELECT 1 AS present FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)"
    ),
    expires_in_sql="SELECT expires_at FROM {table} WHERE session_id = ?",
    delete_expired_sql="DELETE FROM {table} WHERE expires_at <= CURRENT_TIMESTAMP RETURNING 1 AS deleted",
)


class DuckDBLitestarStore(AdapterLitestarStore):
    """DuckDB Litestar session store using `ON CONFLICT DO UPDATE` and `provide_session()`."""

    __slots__ = ()

    adapter_name = "vertebra_duckdb"
    _dialect: ClassVar[str] = "duckdb"
    _reconcile_after_create_table: ClassVar[bool] = True
    _delete_expired_uses_select: ClassVar[bool] = True
    _uses_select_value: ClassVar[bool] = True
    _templates: ClassVar[LitestarSQLTemplates | None] = _DUCKDB_TEMPLATES

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        validate_qualified_table_name(table_name, strict_unwrap=False)

    def _resolve_table_ref(self) -> str:
        return format_duckdb_identifier(self._table_name)

    def _table_ddl(self) -> str:
        table_ref = self._table_ref_cached
        idx_name = format_duckdb_identifier(f"idx_{self._table_name.replace('.', '_')}_expires_at")
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} (\n"
            "    session_id VARCHAR PRIMARY KEY,\n"
            "    data BLOB NOT NULL,\n"
            "    expires_at TIMESTAMPTZ,\n"
            "    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,\n"
            "    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP\n"
            ");\n"
            f"CREATE INDEX IF NOT EXISTS {idx_name} ON {table_ref}(expires_at);"
        )

    def _drop_table_sql(self) -> list[str]:
        idx_name = format_duckdb_identifier(f"idx_{self._table_name.replace('.', '_')}_expires_at")
        return [f"DROP INDEX IF EXISTS {idx_name}", f"DROP TABLE IF EXISTS {self._table_ref_cached}"]

    def _schema_target(self) -> SchemaTarget:
        if "." in self._table_name:
            schema_name, bare_table = split_schema_and_table(self._table_name)
            return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="duckdb")
        bare_table = self._table_name.strip('"')
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), dialect="duckdb")

    def _encode_expires_at(self, expires_at: datetime | None) -> str | None:
        return None if expires_at is None else expires_at.astimezone(UTC).isoformat()
