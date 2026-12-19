"""IBM Db2 LUW Litestar session store backed by ``BLOB(10M)`` and ``MERGE INTO``."""

from datetime import UTC, datetime
from typing import Any, ClassVar, Final

from sqlspec.extensions.litestar.store import MAX_TABLE_NAME_LENGTH, VALID_TABLE_NAME_PATTERN, CompanionIndex
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.text import split_qualified_identifier

from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_ensure_utc,
    db2_naive_utc,
    db2_row_value,
    db2_table_ref,
    escape_sql_literal,
    is_db2_table_missing,
    quote_db2_identifier,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore

__all__ = ("DB2LitestarStore",)

_MAX_TABLE_NAME_PARTS: Final[int] = 2
_MIN_QUOTED_SEGMENT_LENGTH: Final[int] = 2


class DB2LitestarStore(AdapterLitestarStore):
    """IBM Db2 Litestar session store supporting both sync and async Vertebra DRDA drivers."""

    __slots__ = ()

    adapter_name = "vertebra_db2"
    _dialect: ClassVar[str] = "db2"
    _reconcile_after_create_table: ClassVar[bool] = True

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the Db2 session expiration companion index metadata and DDL."""
        schema_name, bare_table = split_db2_table_name(self._table_name)
        table_ref = db2_table_ref(self._table_name)
        raw_index_name = f"IX_{bare_table}_EXP"
        index_ref = (
            f"{quote_db2_identifier(schema_name)}.{quote_db2_identifier(raw_index_name)}"
            if schema_name is not None
            else quote_db2_identifier(raw_index_name)
        )
        ddl = f"CREATE INDEX {index_ref} ON {table_ref} (expires_at)"
        return [CompanionIndex(name=raw_index_name, table=bare_table, schema=schema_name, ddl=ddl)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        if not table_name or not table_name.strip():
            msg = "Table name must not be empty"
            raise ValueError(msg)
        if table_name != table_name.strip():
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        raw_segments = table_name.split(".")
        if len(raw_segments) > _MAX_TABLE_NAME_PARTS:
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        unwrapped: list[str] = []
        for raw_segment in raw_segments:
            segment = DB2LitestarStore._unwrap_db2_segment(raw_segment)
            if (
                segment is None
                or len(segment) > MAX_TABLE_NAME_LENGTH
                or not VALID_TABLE_NAME_PATTERN.fullmatch(segment)
            ):
                msg = f"Invalid table name: {table_name!r}"
                raise ValueError(msg)
            unwrapped.append(segment)
        parts = split_qualified_identifier(table_name, quote_chars='"')
        if parts != tuple(unwrapped):
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)

    def _table_ddl(self) -> str:
        table_ref = db2_table_ref(self._table_name)
        return (
            f"CREATE TABLE {table_ref} ("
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
        table_ref = db2_table_ref(self._table_name)
        return [
            (
                "BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42704' BEGIN END; "
                f"EXECUTE IMMEDIATE 'DROP TABLE {escape_sql_literal(table_ref)}'; END"
            )
        ]

    def _schema_target(self) -> SchemaTarget:
        schema_name, bare_table = split_db2_table_name(self._table_name)
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="db2")

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_db2_table_missing(exc)

    def _row_value(self, row: Any, column: str, index: int) -> Any:
        return db2_row_value(row, column, index)

    def _encode_expires_at(self, expires_at: datetime | None) -> datetime | None:
        return None if expires_at is None else db2_naive_utc(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else db2_ensure_utc(raw)

    def _get_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._table_name)
        now_ts = db2_naive_utc(datetime.now(UTC))
        sql = (
            f"SELECT data, expires_at FROM {table_ref} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)"
        )
        return sql, (key, now_ts)

    def _renew_query(self, key: str, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._table_name)
        now_ts = db2_naive_utc(datetime.now(UTC))
        return (
            f"UPDATE {table_ref} SET expires_at = ?, updated_at = ? WHERE session_id = ?",
            (encoded_expires_at, now_ts, key),
        )

    def _set_query(self, key: str, data: bytes, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._table_name)
        now_ts = db2_naive_utc(datetime.now(UTC))
        sql = (
            f"MERGE INTO {table_ref} AS target "
            "USING (VALUES (CAST(? AS VARCHAR(255)), CAST(? AS BLOB(10M)), "
            "CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))) "
            "AS source (session_id, data, expires_at, updated_at) "
            "ON target.session_id = source.session_id "
            "WHEN MATCHED THEN UPDATE SET data = source.data, expires_at = source.expires_at, "
            "updated_at = source.updated_at "
            "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at, created_at, updated_at) "
            "VALUES (source.session_id, source.data, source.expires_at, source.updated_at, source.updated_at)"
        )
        return sql, (key, data, encoded_expires_at, now_ts)

    def _delete_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return f"DELETE FROM {db2_table_ref(self._table_name)} WHERE session_id = ?", (key,)

    def _delete_all_query(self) -> tuple[str, tuple[Any, ...]]:
        return f"DELETE FROM {db2_table_ref(self._table_name)}", ()

    def _exists_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._table_name)
        now_ts = db2_naive_utc(datetime.now(UTC))
        sql = (
            f"SELECT 1 AS present FROM {table_ref} "
            "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?) "
            "FETCH FIRST 1 ROWS ONLY"
        )
        return sql, (key, now_ts)

    def _expires_in_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return (
            f"SELECT expires_at FROM {db2_table_ref(self._table_name)} WHERE session_id = ? FETCH FIRST 1 ROWS ONLY",
            (key,),
        )

    def _delete_expired_query(self, now: datetime) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._table_name)
        return f"DELETE FROM {table_ref} WHERE expires_at IS NOT NULL AND expires_at <= ?", (
            self._encode_expires_at(now),
        )

    @staticmethod
    def _unwrap_db2_segment(segment: str) -> str | None:
        if not segment or segment != segment.strip():
            return None
        if segment.startswith('"'):
            if len(segment) < _MIN_QUOTED_SEGMENT_LENGTH or not segment.endswith('"'):
                return None
            inner = segment[1:-1]
            if '"' in inner.replace('""', ""):
                return None
            return inner.replace('""', '"')
        return segment
