"""Apache DataFusion Litestar session store supporting both sync and async Vertebra configs."""

from datetime import datetime, timedelta
from typing import Any, ClassVar, Final

from sqlspec.extensions.litestar.store import MAX_TABLE_NAME_LENGTH, VALID_TABLE_NAME_PATTERN, CompanionIndex
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.text import split_qualified_identifier

from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    datafusion_ensure_utc,
    is_datafusion_table_missing,
    quote_datafusion_identifier,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore

__all__ = ("DataFusionLitestarStore",)

_MAX_TABLE_NAME_PARTS: Final[int] = 2


class DataFusionLitestarStore(AdapterLitestarStore):
    """DataFusion Litestar session store using index-free DDL and `$1` positional binds."""

    __slots__ = ()

    adapter_name = "vertebra_datafusion"
    _dialect: ClassVar[str] = "datafusion"
    _commit_after_write: ClassVar[bool] = False
    _create_uses_script: ClassVar[bool] = False
    _check_expiry_in_python: ClassVar[bool] = True
    _log_writes: ClassVar[bool] = False

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return `[]` because DataFusion does not support secondary B-tree indexes."""
        return []

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """No-op companion reconciliation because DataFusion has no secondary indexes."""

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """No-op async companion reconciliation because DataFusion has no secondary indexes."""

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Insert or replace a session record via delete-then-insert because DataFusion lacks `ON CONFLICT`."""
        if not self._is_async_config():
            await self._dispatch_sync(self._set_sync, key, value, expires_in)
            return
        data = self._value_to_bytes(value)
        encoded_exp = self._encode_expires_at(self._calculate_expires_at(expires_in))
        del_sql, del_params = self._delete_query(key)
        ins_sql, ins_params = self._set_query(key, data, encoded_exp)
        async with self._config.provide_session(**self._write_session_kwargs()) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(del_sql, *del_params)
            await driver.execute(ins_sql, *ins_params)

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        cleaned = table_name.strip()
        if not cleaned or cleaned != table_name:
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        parts = split_qualified_identifier(cleaned, quote_chars='"')
        if not parts or len(parts) > _MAX_TABLE_NAME_PARTS:
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        for segment in parts:
            if len(segment) > MAX_TABLE_NAME_LENGTH or not VALID_TABLE_NAME_PATTERN.fullmatch(segment):
                msg = f"Invalid table name: {table_name!r}"
                raise ValueError(msg)

    def _table_ref(self) -> str:
        return quote_datafusion_identifier(self._table_name)

    def _table_ddl(self) -> str:
        table_ref = self._table_ref()
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "session_id VARCHAR NOT NULL, "
            "data BYTEA NOT NULL, "
            "expires_at TIMESTAMP, "
            "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, "
            "updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
            ")"
        )

    def _drop_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {self._table_ref()}"]

    def _schema_target(self) -> SchemaTarget:
        if "." in self._table_name:
            schema_name, bare_table = split_schema_and_table(self._table_name)
            return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="postgres")
        bare_table = self._table_name.strip('"')
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), dialect="postgres")

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_datafusion_table_missing(exc)

    def _encode_expires_at(self, expires_at: datetime | None) -> str | None:
        return None if expires_at is None else datafusion_ensure_utc(expires_at).isoformat()

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else datafusion_ensure_utc(raw)

    def _set_sync(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        data = self._value_to_bytes(value)
        encoded_exp = self._encode_expires_at(self._calculate_expires_at(expires_in))
        del_sql, del_params = self._delete_query(key)
        ins_sql, ins_params = self._set_query(key, data, encoded_exp)
        with self._config.provide_session(**self._write_session_kwargs()) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(del_sql, *del_params)
            driver.execute(ins_sql, *ins_params)

    def _get_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return f"SELECT data, expires_at FROM {self._table_ref()} WHERE session_id = $1 LIMIT 1", (key,)

    def _renew_query(self, key: str, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"UPDATE {self._table_ref()} "
            "SET expires_at = CAST($1 AS TIMESTAMP), updated_at = CURRENT_TIMESTAMP "
            "WHERE session_id = $2"
        )
        return sql, (encoded_expires_at, key)

    def _set_query(self, key: str, data: bytes, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {self._table_ref()} (session_id, data, expires_at, created_at, updated_at) "
            "VALUES (CAST($1 AS VARCHAR), CAST($2 AS BYTEA), CAST($3 AS TIMESTAMP), "
            "CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        )
        return sql, (key, data, encoded_expires_at)

    def _delete_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return f"DELETE FROM {self._table_ref()} WHERE session_id = $1", (key,)

    def _delete_all_query(self) -> tuple[str, tuple[Any, ...]]:
        return f"DELETE FROM {self._table_ref()}", ()

    def _exists_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return f"SELECT expires_at FROM {self._table_ref()} WHERE session_id = $1 LIMIT 1", (key,)

    def _expires_in_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return f"SELECT expires_at FROM {self._table_ref()} WHERE session_id = $1 LIMIT 1", (key,)

    def _delete_expired_query(self, now: datetime) -> tuple[str, tuple[Any, ...]]:
        return (
            f"DELETE FROM {self._table_ref()} WHERE expires_at IS NOT NULL AND expires_at <= CAST($1 AS TIMESTAMP)",
            (datafusion_ensure_utc(now).isoformat(),),
        )
