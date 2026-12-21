"""IBM Db2 LUW event queue store with SQLSTATE-guarded DDL."""

from typing import Any, ClassVar

from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_table_ref,
    escape_sql_literal,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("DB2EventQueueStore",)


class DB2EventQueueStore(AdapterEventQueueStore[Any]):
    """IBM Db2 event queue store with SQLSTATE ``42710``/``42704`` DDL guards."""

    __slots__ = ()

    adapter_name = "vertebra_db2"
    dialect: ClassVar[str] = "db2"
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP")
    _timestamp_default_spec: ClassVar[str] = "CURRENT TIMESTAMP"
    _check_index_existence: ClassVar[bool] = True
    _split_schema_target: ClassVar[bool] = True

    def _split_table_name(self) -> tuple[str | None, str]:
        return split_db2_table_name(self.table_name)

    def _table_ddl(self) -> str:
        """Return IBM Db2 ``CREATE TABLE`` DDL declaring ``event_id`` as ``NOT NULL PRIMARY KEY``."""
        payload_type, metadata_type, timestamp_type = self._column_types()
        table_ref = db2_table_ref(self.table_name)
        ts_default = self._timestamp_default()
        return (
            f"CREATE TABLE {table_ref} ("
            f"event_id {self._string_type(64)} NOT NULL PRIMARY KEY, "
            f"channel {self._string_type(128)} NOT NULL, "
            f"payload_json {payload_type} NOT NULL, "
            f"metadata_json {metadata_type}, "
            f"status {self._string_type(32)} NOT NULL DEFAULT 'pending', "
            f"available_at {timestamp_type} NOT NULL DEFAULT {ts_default}, "
            f"lease_expires_at {timestamp_type}, "
            f"attempts {self._integer_type()} NOT NULL DEFAULT 0, "
            f"created_at {timestamp_type} NOT NULL DEFAULT {ts_default}, "
            f"acknowledged_at {timestamp_type})"
        )

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        """Wrap Db2 table or index creation inside a SQLSTATE ``42710`` continue handler."""
        if object_type in {"table", "index"}:
            return (
                "BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END; "
                f"EXECUTE IMMEDIATE '{escape_sql_literal(statement)}'; END"
            )
        return statement

    def _wrap_drop_statement(self, statement: str) -> str:
        """Wrap Db2 ``DROP TABLE`` inside a SQLSTATE ``42704`` continue handler."""
        return (
            "BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42704' BEGIN END; "
            f"EXECUTE IMMEDIATE '{escape_sql_literal(statement)}'; END"
        )
