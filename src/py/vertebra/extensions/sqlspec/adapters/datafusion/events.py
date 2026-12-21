"""Apache DataFusion event queue store over Vertebra `DataFusionSyncConfig` / `DataFusionAsyncConfig`."""

from typing import Any, ClassVar

from vertebra.extensions.sqlspec.adapters.datafusion.core import split_schema_and_table
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("DataFusionEventQueueStore",)


class DataFusionEventQueueStore(AdapterEventQueueStore[Any]):
    """DataFusion event queue store using index-free `VARCHAR` JSON payloads and `TIMESTAMP` ordering."""

    __slots__ = ()

    adapter_name = "vertebra_datafusion"
    dialect: ClassVar[str] = "datafusion"
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("VARCHAR", "VARCHAR", "TIMESTAMP")
    _string_type_spec: ClassVar[str] = "VARCHAR"
    _supports_secondary_index: ClassVar[bool] = False
    _split_schema_target: ClassVar[bool] = True
    _schema_target_dialect: ClassVar[str | None] = "postgres"

    def _split_table_name(self) -> tuple[str | None, str]:
        if "." in self.table_name:
            return split_schema_and_table(self.table_name)
        return None, self.table_name.strip('"')
