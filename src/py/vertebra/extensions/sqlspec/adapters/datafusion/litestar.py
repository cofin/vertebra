"""Apache DataFusion Litestar session store supporting both sync and async Vertebra configs."""

from datetime import datetime
from typing import Any, ClassVar

from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    is_datafusion_table_missing,
    quote_datafusion_identifier,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.driver.helpers import ensure_utc
from vertebra.extensions.sqlspec.litestar import (
    AdapterLitestarStore,
    LitestarSQLTemplates,
    validate_qualified_table_name,
)

__all__ = ("DataFusionLitestarStore",)

_DATAFUSION_TEMPLATES = LitestarSQLTemplates(
    get_sql="SELECT data, expires_at FROM {table} WHERE session_id = $1 LIMIT 1",
    renew_sql=(
        "UPDATE {table} SET expires_at = CAST($1 AS TIMESTAMP), updated_at = CURRENT_TIMESTAMP WHERE session_id = $2"
    ),
    set_sql=(
        "INSERT INTO {table} (session_id, data, expires_at, created_at, updated_at) "
        "VALUES (CAST($1 AS VARCHAR), CAST($2 AS BYTEA), CAST($3 AS TIMESTAMP), "
        "CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
    ),
    delete_sql="DELETE FROM {table} WHERE session_id = $1",
    delete_all_sql="DELETE FROM {table}",
    exists_sql="SELECT expires_at FROM {table} WHERE session_id = $1 LIMIT 1",
    expires_in_sql="SELECT expires_at FROM {table} WHERE session_id = $1 LIMIT 1",
    delete_expired_sql="DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= CAST($1 AS TIMESTAMP)",
    delete_expired_param="encoded_now",
    delete_before_set=True,
)


class DataFusionLitestarStore(AdapterLitestarStore):
    """DataFusion Litestar session store using index-free DDL and `$1` positional binds."""

    __slots__ = ()

    adapter_name = "vertebra_datafusion"
    _dialect: ClassVar[str] = "datafusion"
    _commit_after_write: ClassVar[bool] = False
    _create_uses_script: ClassVar[bool] = False
    _check_expiry_in_python: ClassVar[bool] = True
    _log_writes: ClassVar[bool] = False
    _has_companion_indexes: ClassVar[bool] = False
    _templates: ClassVar[LitestarSQLTemplates | None] = _DATAFUSION_TEMPLATES

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        validate_qualified_table_name(table_name, strict_unwrap=False)

    def _resolve_table_ref(self) -> str:
        return quote_datafusion_identifier(self._table_name)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._table_ref_cached} ("
            "session_id VARCHAR NOT NULL, "
            "data BYTEA NOT NULL, "
            "expires_at TIMESTAMP, "
            "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, "
            "updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
            ")"
        )

    def _drop_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {self._table_ref_cached}"]

    def _schema_target(self) -> SchemaTarget:
        if "." in self._table_name:
            schema_name, bare_table = split_schema_and_table(self._table_name)
            return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="postgres")
        bare_table = self._table_name.strip('"')
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), dialect="postgres")

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_datafusion_table_missing(exc)

    def _encode_expires_at(self, expires_at: datetime | None) -> str | None:
        return None if expires_at is None else ensure_utc(expires_at).isoformat()

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else ensure_utc(raw)
