"""DuckDB event queue store over Vertebra `DuckDBSyncConfig` / `DuckDBAsyncConfig`."""

from typing import Any, ClassVar

from vertebra.extensions.sqlspec.adapters.duckdb.core import split_schema_and_table
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("DuckDBEventQueueStore",)


class DuckDBEventQueueStore(AdapterEventQueueStore[Any]):
    """DuckDB event queue store using serialized JSON payloads and `TIMESTAMP` ordering."""

    __slots__ = ()

    adapter_name = "vertebra_duckdb"
    dialect: ClassVar[str] = "duckdb"
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("VARCHAR", "VARCHAR", "TIMESTAMP")
    _split_schema_target: ClassVar[bool] = True

    def _split_table_name(self) -> tuple[str | None, str]:
        if "." in self.table_name:
            return split_schema_and_table(self.table_name)
        return None, self.table_name.strip('"')
