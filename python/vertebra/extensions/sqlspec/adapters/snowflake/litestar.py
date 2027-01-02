"""Snowflake SQL Litestar session store backed by ``MERGE INTO``."""

from datetime import datetime
from typing import Any, ClassVar

from sqlspec.extensions.litestar.store import MAX_TABLE_NAME_LENGTH, VALID_TABLE_NAME_PATTERN, BaseSQLSpecStore
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.snowflake.core import (
    build_snowflake_schema_target,
    is_snowflake_table_missing,
    qualify_snowflake_table,
    snowflake_row_value,
    split_snowflake_table_name,
)
from vertebra.extensions.sqlspec.driver.helpers import ensure_utc
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore, LitestarSQLTemplates

__all__ = ("SnowflakeLitestarStore",)

_SNOWFLAKE_TEMPLATES = LitestarSQLTemplates(
    get_sql="SELECT data, expires_at FROM {table} WHERE session_id = ? LIMIT 1",
    renew_sql="UPDATE {table} SET expires_at = ? WHERE session_id = ?",
    set_sql=(
        "MERGE INTO {table} t "
        "USING (SELECT ? AS session_id, TO_BINARY(?, 'HEX') AS data, CAST(? AS TIMESTAMP_TZ) AS expires_at) s "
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


class SnowflakeLitestarStore(AdapterLitestarStore):
    """Snowflake Litestar session store supporting sync and async Vertebra configs."""

    __slots__ = ()

    adapter_name = "vertebra_snowflake"
    _dialect: ClassVar[str] = "snowflake"
    _commit_after_write: ClassVar[bool] = False
    _create_uses_script: ClassVar[bool] = False
    _check_create_schema_enabled: ClassVar[bool] = False
    _check_expiry_in_python: ClassVar[bool] = True
    _log_writes: ClassVar[bool] = False
    _has_companion_indexes: ClassVar[bool] = False
    _templates: ClassVar[LitestarSQLTemplates | None] = _SNOWFLAKE_TEMPLATES

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return database/schema-qualified ``SchemaTarget`` definitions for the session table."""
        return [build_snowflake_schema_target(self._table_ref_cached, self._table_ddl(), dialect=self._dialect)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        database, schema, table = split_snowflake_table_name(table_name)
        for segment in (database, schema, table):
            if segment is None:
                continue
            if len(segment) > MAX_TABLE_NAME_LENGTH or not VALID_TABLE_NAME_PATTERN.fullmatch(segment):
                msg = f"Invalid Snowflake session table identifier segment: {segment!r}"
                raise ValueError(msg)

    def _resolve_table_ref(self) -> str:
        return qualify_snowflake_table(self._config, self._table_name)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._table_ref_cached} ("
            "session_id VARCHAR NOT NULL, "
            "data BINARY NOT NULL, "
            "expires_at TIMESTAMP_TZ, "
            "PRIMARY KEY (session_id)"
            ")"
        )

    def _drop_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {self._table_ref_cached}"]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_snowflake_table_missing(exc)

    @staticmethod
    def _row_value(row: object, key: str, index: int) -> Any:
        return snowflake_row_value(row, key, index)

    @staticmethod
    def _decode_binary(value: Any, *, decode_hex_str: bool = False) -> bytes:
        """Decode Snowflake ``BINARY`` payloads returned as raw bytes or hexadecimal strings."""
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
        return SnowflakeLitestarStore._decode_binary(value, decode_hex_str=decode_hex_str)

    def _encode_set_data(self, data: bytes) -> str:
        return data.hex()

    def _encode_expires_at(self, expires_at: datetime | None) -> datetime | None:
        return None if expires_at is None else ensure_utc(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else ensure_utc(raw)
