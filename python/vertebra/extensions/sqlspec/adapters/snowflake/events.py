"""Snowflake SQL SQLSpec event queue store."""

from typing import Any, ClassVar

from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.snowflake.core import (
    build_snowflake_schema_target,
    qualify_snowflake_table,
)
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("SnowflakeEventQueueStore",)


class SnowflakeEventQueueStore(AdapterEventQueueStore[Any]):
    """Snowflake event queue DDL store without secondary indexes."""

    __slots__ = ()

    adapter_name = "vertebra_snowflake"
    dialect: ClassVar[str] = "snowflake"
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("VARCHAR", "VARCHAR", "TIMESTAMP_TZ")
    _string_type_spec: ClassVar[str] = "VARCHAR"
    _integer_type_spec: ClassVar[str] = "INTEGER"
    _timestamp_default_spec: ClassVar[str] = "CURRENT_TIMESTAMP()"
    _supports_secondary_index: ClassVar[bool] = False

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return database/schema-qualified ``SchemaTarget`` definitions for the event queue table."""
        return [build_snowflake_schema_target(self._qualified_table(), self._table_ddl(), dialect=self.dialect)]

    def create_statements(self) -> list[str]:
        """Return idempotent Snowflake ``CREATE TABLE`` DDL statements."""
        return [self._table_ddl()]

    def drop_statements(self) -> list[str]:
        """Return idempotent Snowflake ``DROP TABLE IF EXISTS`` DDL statements."""
        return [f"DROP TABLE IF EXISTS {self._qualified_table()}"]

    def _qualified_table(self) -> str:
        return qualify_snowflake_table(self._config, self.table_name)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._qualified_table()} ("
            "event_id VARCHAR NOT NULL, "
            "channel VARCHAR NOT NULL, "
            "payload_json VARCHAR NOT NULL, "
            "metadata_json VARCHAR, "
            "status VARCHAR NOT NULL DEFAULT 'pending', "
            "available_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "lease_expires_at TIMESTAMP_TZ, "
            "attempts INTEGER NOT NULL DEFAULT 0, "
            "created_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "acknowledged_at TIMESTAMP_TZ"
            ")"
        )
