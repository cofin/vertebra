"""Databricks SQL Delta Lake SQLSpec event queue store."""

from typing import Any, ClassVar

from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.databricks.core import (
    build_databricks_schema_target,
    qualify_databricks_table,
)
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("DatabricksEventQueueStore",)


class DatabricksEventQueueStore(AdapterEventQueueStore[Any]):
    """Databricks Delta Lake event queue DDL store without secondary indexes."""

    __slots__ = ()

    adapter_name = "vertebra_databricks"
    dialect: ClassVar[str] = "databricks"
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("STRING", "STRING", "TIMESTAMP")
    _string_type_spec: ClassVar[str] = "STRING"
    _integer_type_spec: ClassVar[str] = "INT"
    _timestamp_default_spec: ClassVar[str] = "CURRENT_TIMESTAMP()"
    _supports_secondary_index: ClassVar[bool] = False

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return Unity Catalog-qualified ``SchemaTarget`` definitions for the event queue table."""
        return [build_databricks_schema_target(self._qualified_table(), self._table_ddl(), dialect=self.dialect)]

    def create_statements(self) -> list[str]:
        """Return idempotent Databricks Delta Lake ``CREATE TABLE`` DDL statements."""
        return [self._table_ddl()]

    def drop_statements(self) -> list[str]:
        """Return idempotent Databricks ``DROP TABLE IF EXISTS`` DDL statements."""
        return [f"DROP TABLE IF EXISTS {self._qualified_table()}"]

    def _qualified_table(self) -> str:
        return qualify_databricks_table(self._config, self.table_name)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._qualified_table()} ("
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
