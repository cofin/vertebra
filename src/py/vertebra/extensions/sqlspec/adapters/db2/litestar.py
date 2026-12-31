"""IBM Db2 LUW Litestar session store backed by ``BLOB(10M)`` and ``MERGE INTO``."""

from datetime import datetime
from typing import Any, ClassVar

from sqlspec.extensions.litestar.store import CompanionIndex
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_naive_utc,
    db2_row_value,
    db2_table_ref,
    escape_sql_literal,
    is_db2_table_missing,
    quote_db2_identifier,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.driver.helpers import ensure_utc
from vertebra.extensions.sqlspec.litestar import (
    AdapterLitestarStore,
    LitestarSQLTemplates,
    validate_qualified_table_name,
)

__all__ = ("DB2LitestarStore",)

_DB2_TEMPLATES = LitestarSQLTemplates(
    get_sql="SELECT data, expires_at FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)",
    renew_sql="UPDATE {table} SET expires_at = ?, updated_at = ? WHERE session_id = ?",
    set_sql=(
        "MERGE INTO {table} AS target "
        "USING (VALUES (CAST(? AS VARCHAR(255)), CAST(? AS BLOB(10M)), "
        "CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))) "
        "AS source (session_id, data, expires_at, updated_at) "
        "ON target.session_id = source.session_id "
        "WHEN MATCHED THEN UPDATE SET data = source.data, expires_at = source.expires_at, "
        "updated_at = source.updated_at "
        "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at, created_at, updated_at) "
        "VALUES (source.session_id, source.data, source.expires_at, source.updated_at, source.updated_at)"
    ),
    delete_sql="DELETE FROM {table} WHERE session_id = ?",
    delete_all_sql="DELETE FROM {table}",
    exists_sql=(
        "SELECT 1 AS present FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?) "
        "FETCH FIRST 1 ROWS ONLY"
    ),
    expires_in_sql="SELECT expires_at FROM {table} WHERE session_id = ? FETCH FIRST 1 ROWS ONLY",
    delete_expired_sql="DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?",
    delete_expired_param="encoded_now",
    pass_now_ts=True,
)


class DB2LitestarStore(AdapterLitestarStore):
    """IBM Db2 Litestar session store supporting both sync and async Vertebra DRDA drivers."""

    __slots__ = ()

    adapter_name = "vertebra_db2"
    _dialect: ClassVar[str] = "db2"
    _reconcile_after_create_table: ClassVar[bool] = True
    _templates: ClassVar[LitestarSQLTemplates | None] = _DB2_TEMPLATES

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the Db2 session expiration companion index metadata and DDL."""
        schema_name, bare_table = split_db2_table_name(self._table_name)
        raw_index_name = f"IX_{bare_table}_EXP"
        index_ref = (
            f"{quote_db2_identifier(schema_name)}.{quote_db2_identifier(raw_index_name)}"
            if schema_name is not None
            else quote_db2_identifier(raw_index_name)
        )
        ddl = f"CREATE INDEX {index_ref} ON {self._table_ref_cached} (expires_at)"
        return [CompanionIndex(name=raw_index_name, table=bare_table, schema=schema_name, ddl=ddl)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        validate_qualified_table_name(table_name, allow_bracket_quotes=False, strict_unwrap=True)

    def _resolve_table_ref(self) -> str:
        return db2_table_ref(self._table_name)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE {self._table_ref_cached} ("
            "session_id VARCHAR(255) NOT NULL PRIMARY KEY, "
            "data BLOB(10M) NOT NULL, "
            "expires_at TIMESTAMP, "
            "created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
            "updated_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP"
            ")"
        )

    def _create_table_statements(self) -> list[str]:
        ddl = self._table_ddl()
        return [
            (
                "BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END; "
                f"EXECUTE IMMEDIATE '{escape_sql_literal(ddl)}'; END"
            )
        ]

    def _drop_table_sql(self) -> list[str]:
        return [
            (
                "BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42704' BEGIN END; "
                f"EXECUTE IMMEDIATE 'DROP TABLE {escape_sql_literal(self._table_ref_cached)}'; END"
            )
        ]

    def _schema_target(self) -> SchemaTarget:
        schema_name, bare_table = split_db2_table_name(self._table_name)
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="db2")

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_db2_table_missing(exc)

    @staticmethod
    def _row_value(row: object, key: str, index: int) -> Any:
        return db2_row_value(row, key, index)

    def _encode_expires_at(self, expires_at: datetime | None) -> datetime | None:
        return None if expires_at is None else db2_naive_utc(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else ensure_utc(raw)
