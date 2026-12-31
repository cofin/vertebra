"""SAP ASE / Sybase Litestar session store backed by ``IMAGE`` and ``IF EXISTS ... UPDATE ... ELSE INSERT``."""

import hashlib
from datetime import datetime
from typing import Any, ClassVar, Final

from sqlspec.extensions.litestar.store import CompanionIndex
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.sybase.core import (
    escape_sql_literal,
    is_sybase_table_missing,
    split_schema_and_table,
    sybase_row_value,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.driver.helpers import ensure_utc
from vertebra.extensions.sqlspec.litestar import (
    AdapterLitestarStore,
    LitestarSQLTemplates,
    validate_qualified_table_name,
)

__all__ = ("SybaseLitestarStore",)

_MAX_INDEX_NAME_LENGTH: Final[int] = 28

_SYBASE_TEMPLATES = LitestarSQLTemplates(
    get_sql=(
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > GETUTCDATE())"
    ),
    renew_sql="UPDATE {table} SET expires_at = ?, updated_at = GETUTCDATE() WHERE session_id = ?",
    set_sql=(
        "IF EXISTS (SELECT 1 FROM {table} WHERE session_id = ?) "
        "UPDATE {table} SET data = ?, expires_at = ?, updated_at = GETUTCDATE() WHERE session_id = ? "
        "ELSE INSERT INTO {table} (session_id, data, expires_at) VALUES (?, ?, ?)"
    ),
    delete_sql="DELETE FROM {table} WHERE session_id = ?",
    delete_all_sql="DELETE FROM {table}",
    exists_sql=(
        "SELECT TOP 1 1 AS present FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > GETUTCDATE())"
    ),
    expires_in_sql="SELECT TOP 1 expires_at FROM {table} WHERE session_id = ?",
    delete_expired_sql="DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= GETUTCDATE()",
)


class SybaseLitestarStore(AdapterLitestarStore):
    """SAP ASE / Sybase Litestar session store supporting sync and async Vertebra TDS 5.0 drivers."""

    __slots__ = ()

    adapter_name = "vertebra_sybase"
    _dialect: ClassVar[str] = "sybase"
    _reconcile_after_create_table: ClassVar[bool] = True
    _templates: ClassVar[LitestarSQLTemplates | None] = _SYBASE_TEMPLATES

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the SAP ASE session expiry index metadata and ``dbo.sysindexes`` guarded DDL."""
        schema_name, bare_table = split_schema_and_table(self._table_name)
        table_ref = self._table_ref_cached
        raw_index_name = f"IX_{bare_table}_expires_at"
        if len(raw_index_name) > _MAX_INDEX_NAME_LENGTH:
            digest = hashlib.sha256(raw_index_name.encode("utf-8")).hexdigest()[:6]
            raw_index_name = f"{raw_index_name[: _MAX_INDEX_NAME_LENGTH - 7]}_{digest}"
        create_index_sql = f"CREATE INDEX {raw_index_name} ON {table_ref}(expires_at)"
        ddl = (
            "IF NOT EXISTS ("
            "SELECT 1 FROM dbo.sysindexes "
            f"WHERE id = OBJECT_ID('{escape_sql_literal(table_ref)}') "
            f"AND name = '{escape_sql_literal(raw_index_name)}'"
            f") EXECUTE('{escape_sql_literal(create_index_sql)}')"
        )
        return [CompanionIndex(name=raw_index_name, table=bare_table, schema=schema_name, ddl=ddl)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        validate_qualified_table_name(table_name, allow_bracket_quotes=True, strict_unwrap=True)

    def _resolve_table_ref(self) -> str:
        return sybase_table_ref(self._table_name)

    def _unwrapped_table_ddl(self) -> str:
        return (
            f"CREATE TABLE {self._table_ref_cached} ("
            "session_id VARCHAR(255) NOT NULL PRIMARY KEY, "
            "data IMAGE NOT NULL, "
            "expires_at BIGDATETIME NULL, "
            "created_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL, "
            "updated_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL"
            ")"
        )

    def _table_ddl(self) -> str:
        create_sql = self._unwrapped_table_ddl()
        return f"IF OBJECT_ID('{escape_sql_literal(self._table_ref_cached)}') IS NULL EXECUTE('{escape_sql_literal(create_sql)}')"

    def _create_table_statements(self) -> list[str]:
        return [self._table_ddl(), *(index.ddl for index in self.get_companion_indexes())]

    def _drop_table_sql(self) -> list[str]:
        table_ref = self._table_ref_cached
        return [f"IF OBJECT_ID('{escape_sql_literal(table_ref)}') IS NOT NULL DROP TABLE {table_ref}"]

    def _schema_target(self) -> SchemaTarget:
        schema_name, bare_table = split_schema_and_table(self._table_name)
        return SchemaTarget.from_ddl(bare_table, self._unwrapped_table_ddl(), schema=schema_name, dialect="sybase")

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_sybase_table_missing(exc)

    @staticmethod
    def _row_value(row: object, key: str, index: int) -> Any:
        return sybase_row_value(row, key, index)

    def _encode_expires_at(self, expires_at: datetime | None) -> datetime | None:
        return None if expires_at is None else ensure_utc(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else ensure_utc(raw)

    def _set_params(self, key: str, data: bytes, encoded_expires_at: Any) -> tuple[Any, ...]:
        return (key, data, encoded_expires_at, key, key, data, encoded_expires_at)
