"""SAP ASE / Sybase event queue store with ``IF OBJECT_ID`` and ``dbo.sysindexes`` DDL guards."""

import hashlib
import re
from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlspec.extensions.events import BaseEventQueueStore
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.sybase.core import (
    escape_sql_literal,
    split_schema_and_table,
    sybase_table_ref,
)

if TYPE_CHECKING:
    from sqlspec.migrations.schema import DropStatement

__all__ = ("SybaseEventQueueStore",)

_TEXT_THRESHOLD: Final[int] = 4000
_MAX_INDEX_NAME_LENGTH: Final[int] = 28
_INVALID_INDEX_CHAR_PATTERN: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]")


class SybaseEventQueueStore(BaseEventQueueStore[Any]):
    """SAP ASE / Sybase event queue store guarded by ``IF OBJECT_ID`` and ``dbo.sysindexes`` checks."""

    __slots__ = ()

    adapter_name = "vertebra_sybase"
    dialect: ClassVar[str] = "sybase"

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return ordered ``SchemaTarget`` definitions for the Sybase event queue table."""
        return super().get_schema_targets()

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create the Sybase companion queue index synchronously when absent in ``get_indexes()``."""
        super().reconcile_companion_objects_sync(driver)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create the Sybase companion queue index asynchronously when absent in ``get_indexes()``."""
        await super().reconcile_companion_objects_async(driver)

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return guarded Sybase ASE downgrade drop statements for the event queue table."""
        return super().downgrade_drops()

    def _schema_target(self) -> SchemaTarget:
        """Build a Sybase ``SchemaTarget`` from the unwrapped canonical event queue table DDL."""
        schema_name, bare_table = split_schema_and_table(self.table_name)
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="sybase")

    def _index_existence_target(self) -> tuple[str | None, str] | None:
        """Return ``(schema, table)`` target tuple for ``data_dictionary.get_indexes()`` inspection."""
        return split_schema_and_table(self.table_name)

    def _column_types(self) -> tuple[str, str, str]:
        """Return ``(payload_type, metadata_type, timestamp_type)`` for SAP ASE DDL."""
        return "TEXT", "TEXT", "BIGDATETIME"

    def _string_type(self, length: int) -> str:
        """Return ``TEXT`` for lengths at or above 4000 and ``VARCHAR(n)`` otherwise."""
        if length >= _TEXT_THRESHOLD:
            return "TEXT"
        return f"VARCHAR({length})"

    def _integer_type(self) -> str:
        """Return the SAP ASE integer type for queue attempt counters."""
        return "INT"

    def _timestamp_default(self) -> str:
        """Return the SAP ASE UTC timestamp default expression."""
        return "GETUTCDATE()"

    def _table_ddl(self) -> str:
        """Build unwrapped SAP ASE ``CREATE TABLE`` DDL with ``DEFAULT`` before ``NOT NULL``."""
        payload_type, metadata_type, timestamp_type = self._column_types()
        string_64 = self._string_type(64)
        string_128 = self._string_type(128)
        string_32 = self._string_type(32)
        integer_type = self._integer_type()
        ts_default = self._timestamp_default()
        table_ref = sybase_table_ref(self.table_name)
        return (
            f"CREATE TABLE {table_ref} ("
            f"event_id {string_64} NOT NULL PRIMARY KEY, "
            f"channel {string_128} NOT NULL, "
            f"payload_json {payload_type} NOT NULL, "
            f"metadata_json {metadata_type} NULL, "
            f"status {string_32} DEFAULT 'pending' NOT NULL, "
            f"available_at {timestamp_type} DEFAULT {ts_default} NOT NULL, "
            f"lease_expires_at {timestamp_type} NULL, "
            f"attempts {integer_type} DEFAULT 0 NOT NULL, "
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
        prefix_len = _MAX_INDEX_NAME_LENGTH - 7
        return f"{sanitized[:prefix_len]}_{digest}"

    def _index_ddl(self) -> str | None:
        """Build unwrapped SAP ASE ``CREATE INDEX`` SQL for queue polling."""
        index_name = self._index_name()
        table_ref = sybase_table_ref(self.table_name)
        return f"CREATE INDEX {index_name} ON {table_ref}(channel, status, available_at)"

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
