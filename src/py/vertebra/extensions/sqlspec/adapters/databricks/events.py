"""Databricks SQL Delta Lake SQLSpec event queue store."""

from typing import Any, ClassVar

from sqlspec.extensions.events import BaseEventQueueStore
from sqlspec.migrations.schema import DropStatement, SchemaTarget

from vertebra.extensions.sqlspec.adapters.databricks.core import (
    build_databricks_schema_target,
    qualify_databricks_table,
)

__all__ = ("DatabricksEventQueueStore",)


class DatabricksEventQueueStore(BaseEventQueueStore[Any]):
    """Databricks Delta Lake event queue DDL store without secondary indexes."""

    __slots__ = ()

    adapter_name = "vertebra_databricks"
    dialect: ClassVar[str] = "databricks"

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return Unity Catalog-qualified ``SchemaTarget`` definitions for the event queue table."""
        return [build_databricks_schema_target(self._qualified_table(), self._table_ddl(), dialect=self.dialect)]

    def get_companion_indexes(self) -> list[Any]:
        """Return ``[]`` because Delta Lake tables do not create secondary B-tree indexes."""
        return []

    def companion_index_statement(self) -> str | None:
        """Return ``None`` because Delta Lake tables do not create secondary B-tree indexes."""
        return None

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """No-op companion reconciliation because Delta Lake tables omit secondary indexes."""
        _ = driver

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """No-op async companion reconciliation because Delta Lake tables omit secondary indexes."""
        _ = driver

    def downgrade_drops(self) -> list[DropStatement]:
        """Return Databricks ``DROP TABLE IF EXISTS`` downgrade statements for the event queue table."""
        return [DropStatement(statement) for statement in self.drop_statements()]

    def create_statements(self) -> list[str]:
        """Return idempotent Databricks Delta Lake ``CREATE TABLE`` DDL statements."""
        return [self._table_ddl()]

    def drop_statements(self) -> list[str]:
        """Return idempotent Databricks ``DROP TABLE IF EXISTS`` DDL statements."""
        return [f"DROP TABLE IF EXISTS {self._qualified_table()}"]

    def _qualified_table(self) -> str:
        return qualify_databricks_table(self._config, self.table_name)

    def _table_ddl(self) -> str:
        table_ref = self._qualified_table()
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "event_id STRING NOT NULL, "
            "channel STRING NOT NULL, "
            "payload_json STRING NOT NULL, "
            "metadata_json STRING, "
            "status STRING NOT NULL DEFAULT 'pending', "
            "available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "lease_expires_at TIMESTAMP, "
            "attempts INT NOT NULL DEFAULT 0, "
            "created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "acknowledged_at TIMESTAMP"
            ") TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"
        )

    def _index_ddl(self) -> str | None:
        """Return ``None`` because Delta Lake omits secondary B-tree indexes."""
        return None

    def _column_types(self) -> tuple[str, str, str]:
        """Return ``(payload_type, metadata_type, timestamp_type)`` for Databricks Delta Lake event tables."""
        return "STRING", "STRING", "TIMESTAMP"

    def _string_type(self, length: int) -> str:
        """Return the Databricks variable-length ``STRING`` type."""
        _ = length
        return "STRING"

    def _integer_type(self) -> str:
        """Return the Databricks 32-bit integer type."""
        return "INT"

    def _timestamp_default(self) -> str:
        """Return the Databricks UTC current timestamp expression."""
        return "CURRENT_TIMESTAMP()"

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        """Return table DDL unchanged for Databricks Delta Lake."""
        _ = object_type
        return statement
