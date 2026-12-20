"""SAP ASE / Sybase event queue store with ``IF OBJECT_ID`` and ``dbo.sysindexes`` DDL guards."""

import hashlib
import re
from typing import Any, ClassVar, Final

from vertebra.extensions.sqlspec.adapters.sybase.core import (
    escape_sql_literal,
    split_schema_and_table,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("SybaseEventQueueStore",)

_MAX_INDEX_NAME_LENGTH: Final[int] = 28
_INVALID_INDEX_CHAR_PATTERN: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]")


class SybaseEventQueueStore(AdapterEventQueueStore[Any]):
    """SAP ASE / Sybase event queue store guarded by ``IF OBJECT_ID`` and ``dbo.sysindexes`` checks."""

    __slots__ = ()

    adapter_name = "vertebra_sybase"
    dialect: ClassVar[str] = "sybase"
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("TEXT", "TEXT", "BIGDATETIME")
    _string_max_type: ClassVar[tuple[int, str] | None] = (4000, "TEXT")
    _integer_type_spec: ClassVar[str] = "INT"
    _timestamp_default_spec: ClassVar[str] = "GETUTCDATE()"
    _check_index_existence: ClassVar[bool] = True
    _split_schema_target: ClassVar[bool] = True

    def _split_table_name(self) -> tuple[str | None, str]:
        return split_schema_and_table(self.table_name)

    def _schema_target_ddl(self) -> str:
        return self._table_ddl()

    def _table_ddl(self) -> str:
        """Build unwrapped SAP ASE ``CREATE TABLE`` DDL with ``DEFAULT`` before ``NOT NULL``."""
        payload_type, metadata_type, timestamp_type = self._column_types()
        ts_default = self._timestamp_default()
        table_ref = sybase_table_ref(self.table_name)
        return (
            f"CREATE TABLE {table_ref} ("
            f"event_id {self._string_type(64)} NOT NULL PRIMARY KEY, "
            f"channel {self._string_type(128)} NOT NULL, "
            f"payload_json {payload_type} NOT NULL, "
            f"metadata_json {metadata_type} NULL, "
            f"status {self._string_type(32)} DEFAULT 'pending' NOT NULL, "
            f"available_at {timestamp_type} DEFAULT {ts_default} NOT NULL, "
            f"lease_expires_at {timestamp_type} NULL, "
            f"attempts {self._integer_type()} DEFAULT 0 NOT NULL, "
            f"created_at {timestamp_type} DEFAULT {ts_default} NOT NULL, "
            f"acknowledged_at {timestamp_type} NULL"
            ")"
        )

    def _index_name(self) -> str:
        """Return a sanitized SAP ASE index name matching ``[A-Za-z_][A-Za-z0-9_]*`` within 28 characters."""
        raw_name = super()._index_name()
        sanitized = _INVALID_INDEX_CHAR_PATTERN.sub("_", raw_name)
        if not sanitized or sanitized[0].isdigit():
            sanitized = f"_{sanitized}"
        if sanitized == raw_name and len(sanitized) <= _MAX_INDEX_NAME_LENGTH:
            return sanitized
        digest = hashlib.sha256(raw_name.encode("utf-8")).hexdigest()[:6]
        return f"{sanitized[: _MAX_INDEX_NAME_LENGTH - 7]}_{digest}"

    def _index_ddl(self) -> str | None:
        """Build unwrapped SAP ASE ``CREATE INDEX`` SQL for queue polling."""
        return (
            f"CREATE INDEX {self._index_name()} ON {sybase_table_ref(self.table_name)}(channel, status, available_at)"
        )

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        """Wrap SAP ASE table or index creation inside idempotent ``EXECUTE`` guards."""
        object_name = escape_sql_literal(sybase_table_ref(self.table_name))
        escaped_stmt = escape_sql_literal(statement)
        if object_type == "table":
            return f"IF OBJECT_ID('{object_name}') IS NULL EXECUTE('{escaped_stmt}')"
        if object_type == "index":
            index_name = escape_sql_literal(self._index_name())
            return (
                "IF NOT EXISTS ("
                "SELECT 1 FROM dbo.sysindexes "
                f"WHERE id = OBJECT_ID('{object_name}') AND name = '{index_name}'"
                f") EXECUTE('{escaped_stmt}')"
            )
        return statement

    def _wrap_drop_statement(self, statement: str) -> str:
        """Wrap SAP ASE ``DROP TABLE`` inside an ``IF OBJECT_ID`` existence check."""
        _ = statement
        table_ref = sybase_table_ref(self.table_name)
        return f"IF OBJECT_ID('{escape_sql_literal(table_ref)}') IS NOT NULL DROP TABLE {table_ref}"
