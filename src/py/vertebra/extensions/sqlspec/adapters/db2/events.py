"""IBM Db2 LUW event queue store with SQLSTATE-guarded DDL."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.extensions.events import BaseEventQueueStore
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_table_ref,
    escape_sql_literal,
    split_db2_table_name,
)

if TYPE_CHECKING:
    from sqlspec.migrations.schema import DropStatement

__all__ = ("DB2EventQueueStore",)


class DB2EventQueueStore(BaseEventQueueStore[Any]):
    """IBM Db2 event queue store with SQLSTATE ``42710``/``42704`` DDL guards."""

    __slots__ = ()

    adapter_name = "vertebra_db2"
    dialect: ClassVar[str] = "db2"

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return ordered ``SchemaTarget`` definitions for the IBM Db2 event queue table."""
        return super().get_schema_targets()

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create the Db2 companion queue index synchronously when absent in ``get_indexes()``."""
        super().reconcile_companion_objects_sync(driver)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create the Db2 companion queue index asynchronously when absent in ``get_indexes()``."""
        await super().reconcile_companion_objects_async(driver)

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return guarded Db2 downgrade drop statements for the event queue table."""
        return super().downgrade_drops()

    def _schema_target(self) -> SchemaTarget:
        """Build a Db2 ``SchemaTarget`` from the canonical event queue table DDL."""
        schema_name, bare_table = split_db2_table_name(self.table_name)
        return SchemaTarget.from_ddl(bare_table, self.create_statements()[0], schema=schema_name, dialect="db2")

    def _index_existence_target(self) -> tuple[str | None, str] | None:
        """Return ``(schema, table)`` target tuple for ``data_dictionary.get_indexes()`` inspection."""
        return split_db2_table_name(self.table_name)

    def _table_ddl(self) -> str:
        """Return IBM Db2 ``CREATE TABLE`` DDL declaring ``event_id`` as ``NOT NULL PRIMARY KEY``."""
        payload_type, metadata_type, timestamp_type = self._column_types()
        string_64 = self._string_type(64)
        string_128 = self._string_type(128)
        string_32 = self._string_type(32)
        integer_type = self._integer_type()
        ts_default = self._timestamp_default()
        table_ref = db2_table_ref(self.table_name)
        return (
            f"CREATE TABLE {table_ref} ("
            f"event_id {string_64} NOT NULL PRIMARY KEY, "
            f"channel {string_128} NOT NULL, "
            f"payload_json {payload_type} NOT NULL, "
            f"metadata_json {metadata_type}, "
            f"status {string_32} NOT NULL DEFAULT 'pending', "
            f"available_at {timestamp_type} NOT NULL DEFAULT {ts_default}, "
            f"lease_expires_at {timestamp_type}, "
            f"attempts {integer_type} NOT NULL DEFAULT 0, "
            f"created_at {timestamp_type} NOT NULL DEFAULT {ts_default}, "
            f"acknowledged_at {timestamp_type})"
        )

    def _column_types(self) -> tuple[str, str, str]:
        """Return ``(payload_type, metadata_type, timestamp_type)`` for IBM Db2 DDL."""
        return "VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP"

    def _string_type(self, length: int) -> str:
        """Return bounded ``VARCHAR(n)`` column type for IBM Db2."""
        return f"VARCHAR({length})"

    def _integer_type(self) -> str:
        """Return the IBM Db2 integer type for queue attempt counters."""
        return "INTEGER"

    def _timestamp_default(self) -> str:
        """Return the IBM Db2 current timestamp default expression."""
        return "CURRENT TIMESTAMP"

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
