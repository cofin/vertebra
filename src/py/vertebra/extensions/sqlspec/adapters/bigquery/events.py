"""BigQuery partitioned and clustered SQLSpec event queue store."""

from typing import Any, ClassVar, NotRequired

from sqlspec.config import EventsConfig
from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    bigquery_partition_clauses,
    positive_int_or_none,
    qualify_store_table,
    quote_bigquery_table,
)
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = (
    "BigQueryEventQueueStore",
    "BigQueryEventsConfig",
)


class BigQueryEventsConfig(EventsConfig):
    """Typed extension configuration for BigQuery partitioned event queues."""

    with_partitioning: NotRequired[bool]
    """Enable BigQuery DATE partitioning on ``available_at``."""
    partition_expiration_days: NotRequired[int]
    """Partition retention window in days when partitioning is enabled."""
    require_partition_filter: NotRequired[bool]
    """Require partition filter predicates in generated event queue DDL."""


class BigQueryEventQueueStore(AdapterEventQueueStore[Any]):
    """GoogleSQL event queue DDL store using ``DATE(available_at)`` partitioning and clustering."""

    __slots__ = ()

    adapter_name = "vertebra_bigquery"
    dialect: ClassVar[str] = "bigquery"
    extension_config_options = AdapterEventQueueStore.extension_config_options | frozenset(
        {"partition_expiration_days", "require_partition_filter", "with_partitioning"}
    )
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("JSON", "JSON", "TIMESTAMP")
    _string_type_spec: ClassVar[str] = "STRING"
    _integer_type_spec: ClassVar[str] = "INT64"
    _timestamp_default_spec: ClassVar[str] = "CURRENT_TIMESTAMP()"
    _supports_secondary_index: ClassVar[bool] = False

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return dataset-qualified ``SchemaTarget`` definitions for the BigQuery event queue table."""
        return [SchemaTarget.from_ddl(self._qualified_table(), self.create_statements()[0], dialect=self.dialect)]

    def create_statements(self) -> list[str]:
        """Return idempotent BigQuery partitioned and clustered ``CREATE TABLE`` DDL statements."""
        cfg = self.settings
        partition_suffix, options_suffix = bigquery_partition_clauses(
            "available_at",
            enabled=bool(cfg.get("with_partitioning", True)),
            expiration_days=positive_int_or_none(cfg.get("partition_expiration_days"), "partition_expiration_days"),
            require_filter=bool(cfg.get("require_partition_filter", False)),
            cluster_by=("channel", "status", "available_at"),
        )
        table_ref = self._qualified_table()
        ddl = (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "event_id STRING NOT NULL, "
            "channel STRING NOT NULL, "
            "payload_json JSON NOT NULL, "
            "metadata_json JSON, "
            "status STRING NOT NULL DEFAULT 'pending', "
            "available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "lease_expires_at TIMESTAMP, "
            "attempts INT64 NOT NULL DEFAULT 0, "
            "created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            f"){partition_suffix}{options_suffix}"
        )
        return [ddl]

    def drop_statements(self) -> list[str]:
        """Return idempotent BigQuery ``DROP TABLE IF EXISTS`` DDL statements."""
        table_ref = (
            self._qualified_table()
            if getattr(self._config, "project_id", None) or getattr(self._config, "dataset_id", None)
            else quote_bigquery_table(self.table_name)
        )
        return [f"DROP TABLE IF EXISTS {table_ref}"]

    def _qualified_table(self) -> str:
        return qualify_store_table(self._config, self.table_name)
