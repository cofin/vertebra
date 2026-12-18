"""Databricks SQL Litestar session store backed by Delta Lake ``MERGE INTO``."""

from datetime import datetime
from typing import Any, ClassVar

from sqlspec.extensions.litestar.store import MAX_TABLE_NAME_LENGTH, VALID_TABLE_NAME_PATTERN, CompanionIndex
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.databricks.core import (
    build_databricks_schema_target,
    databricks_ensure_utc,
    databricks_row_value,
    is_databricks_table_missing,
    qualify_databricks_table,
    split_databricks_table_name,
)
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore

__all__ = ("DatabricksLitestarStore",)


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

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return Unity Catalog-qualified ``SchemaTarget`` definitions for the session table."""
        return [build_databricks_schema_target(self._qualified_table(), self._table_ddl(), dialect=self._dialect)]

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return ``[]`` because Delta Lake tables do not create secondary B-tree indexes."""
        return []

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """No-op companion reconciliation because Delta Lake tables omit secondary indexes."""
        _ = driver

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """No-op async companion reconciliation because Delta Lake tables omit secondary indexes."""
        _ = driver

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        catalog, schema, table = split_databricks_table_name(table_name)
        for segment in (catalog, schema, table):
            if segment is None:
                continue
            if len(segment) > MAX_TABLE_NAME_LENGTH or not VALID_TABLE_NAME_PATTERN.fullmatch(segment):
                msg = f"Invalid Databricks session table identifier segment: {segment!r}"
                raise ValueError(msg)

    def _qualified_table(self) -> str:
        return qualify_databricks_table(self._config, self._table_name)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._qualified_table()} ("
            "session_id STRING NOT NULL, "
            "data BINARY NOT NULL, "
            "expires_at TIMESTAMP, "
            "PRIMARY KEY (session_id) NOT ENFORCED"
            ")"
        )

    def _drop_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {self._qualified_table()}"]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_databricks_table_missing(exc)

    def _row_value(self, row: Any, column: str, index: int) -> Any:
        return databricks_row_value(row, column, index)

    def _decode_binary(self, value: Any) -> bytes:
        """Decode Databricks ``BINARY`` payloads returned as raw bytes or hexadecimal strings."""
        if value is None:
            return b""
        if isinstance(value, bytes):
            return value
        if isinstance(value, (bytearray, memoryview)):
            return bytes(value)
        if isinstance(value, str):
            cleaned = value.strip()
            if cleaned.startswith(("0x", "0X")):
                cleaned = cleaned[2:]
            try:
                return bytes.fromhex(cleaned)
            except ValueError:
                return value.encode("utf-8")
        return bytes(value)

    def _coerce_bytes(self, value: Any) -> bytes:
        return self._decode_binary(value)

    def _encode_expires_at(self, expires_at: datetime | None) -> datetime | None:
        return None if expires_at is None else databricks_ensure_utc(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else databricks_ensure_utc(raw)

    def _get_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return (
            f"SELECT data, expires_at FROM {self._qualified_table()} WHERE session_id = ? LIMIT 1",
            (key,),
        )

    def _renew_query(self, key: str, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        return (
            f"UPDATE {self._qualified_table()} SET expires_at = ? WHERE session_id = ?",
            (encoded_expires_at, key),
        )

    def _set_query(self, key: str, data: bytes, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._qualified_table()
        sql = (
            f"MERGE INTO {table_ref} t "
            "USING (SELECT ? AS session_id, UNHEX(?) AS data, CAST(? AS TIMESTAMP) AS expires_at) s "
            "ON t.session_id = s.session_id "
            "WHEN MATCHED THEN UPDATE SET data = s.data, expires_at = s.expires_at "
            "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at) "
            "VALUES (s.session_id, s.data, s.expires_at)"
        )
        return sql, (key, data.hex(), encoded_expires_at)

    def _delete_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return f"DELETE FROM {self._qualified_table()} WHERE session_id = ?", (key,)

    def _delete_all_query(self) -> tuple[str, tuple[Any, ...]]:
        return f"DELETE FROM {self._qualified_table()}", ()

    def _exists_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return (
            f"SELECT expires_at FROM {self._qualified_table()} WHERE session_id = ? LIMIT 1",
            (key,),
        )

    def _expires_in_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return (
            f"SELECT expires_at FROM {self._qualified_table()} WHERE session_id = ? LIMIT 1",
            (key,),
        )

    def _delete_expired_query(self, now: datetime) -> tuple[str, tuple[Any, ...]]:
        return (
            f"DELETE FROM {self._qualified_table()} WHERE expires_at IS NOT NULL AND expires_at <= ?",
            (databricks_ensure_utc(now),),
        )
