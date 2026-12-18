"""Apache DataFusion event queue store over Vertebra `DataFusionSyncConfig` / `DataFusionAsyncConfig`."""

from typing import Any, ClassVar

from sqlspec.extensions.events import BaseEventQueueStore
from sqlspec.migrations.schema import DropStatement, SchemaTarget

from vertebra.extensions.sqlspec.adapters.datafusion.core import split_schema_and_table

__all__ = ("DataFusionEventQueueStore",)


class DataFusionEventQueueStore(BaseEventQueueStore[Any]):
    """DataFusion event queue store using index-free `VARCHAR` JSON payloads and `TIMESTAMP` ordering."""

    __slots__ = ()

    adapter_name = "vertebra_datafusion"
    dialect: ClassVar[str] = "datafusion"

    def companion_index_statement(self) -> str | None:
        """Return `None` because DataFusion does not support secondary B-tree indexes."""
        return None

    def get_companion_indexes(self) -> list[Any]:
        """Return `[]` because DataFusion does not support secondary B-tree indexes."""
        return []

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """No-op companion reconciliation because DataFusion has no secondary indexes."""

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """No-op async companion reconciliation because DataFusion has no secondary indexes."""

    def downgrade_drops(self) -> list[DropStatement]:
        """Return DataFusion `DROP TABLE IF EXISTS` downgrade statements for the event queue table."""
        return [DropStatement(f"DROP TABLE IF EXISTS {self.table_name}")]

    def _schema_target(self) -> SchemaTarget:
        """Build a DataFusion `SchemaTarget` parsed with SQLGlot `'postgres'` dialect."""
        if "." in self.table_name:
            schema_name, bare_table = split_schema_and_table(self.table_name)
            return SchemaTarget.from_ddl(
                bare_table, self.create_statements()[0], schema=schema_name, dialect="postgres"
            )
        bare_table = self.table_name.strip('"')
        return SchemaTarget.from_ddl(bare_table, self.create_statements()[0], dialect="postgres")

    def _column_types(self) -> tuple[str, str, str]:
        """Return `(payload_type, metadata_type, timestamp_type)` for DataFusion DDL."""
        return "VARCHAR", "VARCHAR", "TIMESTAMP"

    def _string_type(self, length: int) -> str:
        """Return the DataFusion variable-length `VARCHAR` type."""
        return "VARCHAR"

    def _integer_type(self) -> str:
        """Return the DataFusion `INTEGER` type."""
        return "INTEGER"

    def _timestamp_default(self) -> str:
        """Return the DataFusion `CURRENT_TIMESTAMP` expression."""
        return "CURRENT_TIMESTAMP"

    def _index_ddl(self) -> str | None:
        """Return `None` because DataFusion does not support `CREATE INDEX`."""
        return None
