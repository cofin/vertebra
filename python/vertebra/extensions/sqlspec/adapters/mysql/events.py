"""MySQL event queue store implementing InnoDB DDL and companion index placement."""

from typing import Any, ClassVar, NotRequired

from sqlspec.config import EventsConfig

from vertebra.extensions.sqlspec.adapters.mysql.core import mysql_table_options
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore

__all__ = ("MySQLEventQueueStore", "MySQLEventsConfig")


class MySQLEventsConfig(EventsConfig):
    """MySQL-specific events extension settings inside `extension_config['events']`."""

    table_options: NotRequired[str]
    """Raw MySQL table options appended to DDL statements."""


class MySQLEventQueueStore(AdapterEventQueueStore[Any]):
    """MySQL and MariaDB event queue store with `DATETIME(6)` precision and `ALTER TABLE ADD INDEX`."""

    __slots__ = ()

    adapter_name = "vertebra_mysql"
    dialect: ClassVar[str] = "mysql"
    extension_config_options = AdapterEventQueueStore.extension_config_options | frozenset({"table_options"})
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("JSON", "JSON", "DATETIME(6)")
    _timestamp_default_spec: ClassVar[str] = "CURRENT_TIMESTAMP(6)"
    _check_index_existence: ClassVar[bool] = True

    def _table_clause(self) -> str:
        """Return optional MySQL table DDL options configured under `extension_config['events']`."""
        return mysql_table_options(self.settings)

    def _index_ddl(self) -> str | None:
        """Return non-idempotent `ALTER TABLE ... ADD INDEX` DDL guarded by `get_indexes()` inspection."""
        return f"ALTER TABLE {self.table_name} ADD INDEX {self._index_name()} (channel, status, available_at)"
