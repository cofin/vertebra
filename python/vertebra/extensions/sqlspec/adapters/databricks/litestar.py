"""Databricks SQL Litestar session store backed by Delta Lake ``MERGE INTO``."""

from datetime import datetime
from typing import Any, ClassVar

from sqlspec.extensions.litestar.store import MAX_TABLE_NAME_LENGTH, VALID_TABLE_NAME_PATTERN, BaseSQLSpecStore
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.databricks.core import (
    build_databricks_schema_target,
    databricks_row_value,
    is_databricks_table_missing,
    qualify_databricks_table,
    split_databricks_table_name,
)
from vertebra.extensions.sqlspec.driver.helpers import ensure_utc
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore, LitestarSQLTemplates

__all__ = ("DatabricksLitestarStore",)

_DATABRICKS_TEMPLATES = LitestarSQLTemplates(
    get_sql="SELECT data, expires_at FROM {table} WHERE session_id = ? LIMIT 1",
    renew_sql="UPDATE {table} SET expires_at = ? WHERE session_id = ?",
    set_sql=(
        "MERGE INTO {table} t "
        "USING (SELECT ? AS session_id, UNHEX(?) AS data, CAST(? AS TIMESTAMP) AS expires_at) s "
        "ON t.session_id = s.session_id "
        "WHEN MATCHED THEN UPDATE SET data = s.data, expires_at = s.expires_at "
        "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at) "
        "VALUES (s.session_id, s.data, s.expires_at)"
    ),
    delete_sql="DELETE FROM {table} WHERE session_id = ?",
    delete_all_sql="DELETE FROM {table}",
    exists_sql="SELECT expires_at FROM {table} WHERE session_id = ? LIMIT 1",
    expires_in_sql="SELECT expires_at FROM {table} WHERE session_id = ? LIMIT 1",
    delete_expired_sql="DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?",
    delete_expired_param="encoded_now",
)


class DatabricksLitestarStore(AdapterLitestarStore):
    """Databricks Delta Lake Litestar session store supporting sync and async Vertebra configs."""

    __slots__ = ()

    adapter_name = "vertebra_databricks"
    _dialect: ClassVar[str] = "databricks"
    _commit_after_write: ClassVar[bool] = False
    _create_uses_script: ClassVar[bool] = False
    _check_create_schema_enabled: ClassVar[bool] = False
    _check_expiry_in_python: ClassVar[bool] = True
    _log_writes: ClassVar[bool] = False
    _has_companion_indexes: ClassVar[bool] = False
    _templates: ClassVar[LitestarSQLTemplates | None] = _DATABRICKS_TEMPLATES

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return Unity Catalog-qualified ``SchemaTarget`` definitions for the session table."""
        return [build_databricks_schema_target(self._table_ref_cached, self._table_ddl(), dialect=self._dialect)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        catalog, schema, table = split_databricks_table_name(table_name)
        for segment in (catalog, schema, table):
            if segment is None:
                continue
            if len(segment) > MAX_TABLE_NAME_LENGTH or not VALID_TABLE_NAME_PATTERN.fullmatch(segment):
                msg = f"Invalid Databricks session table identifier segment: {segment!r}"
                raise ValueError(msg)

    def _resolve_table_ref(self) -> str:
        return qualify_databricks_table(self._config, self._table_name)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._table_ref_cached} ("
            "session_id STRING NOT NULL, "
            "data BINARY NOT NULL, "
            "expires_at TIMESTAMP, "
            "PRIMARY KEY (session_id) NOT ENFORCED"
            ")"
        )

    def _drop_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {self._table_ref_cached}"]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_databricks_table_missing(exc)

    @staticmethod
    def _row_value(row: object, key: str, index: int) -> Any:
        return databricks_row_value(row, key, index)

    @staticmethod
    def _decode_binary(value: Any, *, decode_hex_str: bool = False) -> bytes:
        """Decode Databricks ``BINARY`` payloads returned as raw bytes or hexadecimal strings."""
        if isinstance(value, str):
            cleaned = value.strip()
            if cleaned.startswith(("0x", "0X")):
                cleaned = cleaned[2:]
            try:
                return bytes.fromhex(cleaned)
            except ValueError:
                return value.encode("utf-8")
        return BaseSQLSpecStore._coerce_bytes(value, decode_hex_str=decode_hex_str)

    @staticmethod
    def _coerce_bytes(value: Any, *, decode_hex_str: bool = False) -> bytes:
        return DatabricksLitestarStore._decode_binary(value, decode_hex_str=decode_hex_str)

    def _encode_set_data(self, data: bytes) -> str:
        return data.hex()

    def _encode_expires_at(self, expires_at: datetime | None) -> datetime | None:
        return None if expires_at is None else ensure_utc(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else ensure_utc(raw)
