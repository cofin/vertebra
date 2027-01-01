"""SQLite Litestar session store backed by Vertebra native drivers."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any, ClassVar, NotRequired
from urllib.parse import parse_qsl, urlsplit
from weakref import WeakSet

from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import BaseSQLSpecStore

from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    apply_pragmas_async,
    apply_pragmas_sync,
    datetime_to_julian,
    extension_pragma_statements,
    julian_to_datetime,
)
from vertebra.extensions.sqlspec.litestar import AdapterLitestarStore, LitestarSQLTemplates

__all__ = ("SQLiteLitestarConfig", "SQLiteLitestarStore")

_SQLITE_TEMPLATES = LitestarSQLTemplates(
    get_sql=(
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > julianday('now'))"
    ),
    renew_sql="UPDATE {table} SET expires_at = ? WHERE session_id = ?",
    set_sql=(
        "INSERT INTO {table} (session_id, data, expires_at) VALUES (?, ?, ?) "
        "ON CONFLICT(session_id) DO UPDATE SET data = excluded.data, expires_at = excluded.expires_at"
    ),
    delete_sql="DELETE FROM {table} WHERE session_id = ?",
    delete_all_sql="DELETE FROM {table}",
    exists_sql="SELECT 1 FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > julianday('now'))",
    expires_in_sql="SELECT expires_at FROM {table} WHERE session_id = ?",
    delete_expired_sql="DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= julianday('now')",
)


class SQLiteLitestarConfig(LitestarConfig):
    """SQLite-specific Litestar configuration adding PRAGMA tuning controls."""

    pragma_profile: NotRequired[bool]
    """Apply the built-in SQLite extension PRAGMA profile when initializing connections."""

    pragma_overrides: NotRequired[dict[str, str | int | bool]]
    """Validated SQLite PRAGMA overrides applied during schema preparation."""


class SQLiteLitestarStore(AdapterLitestarStore):
    """Litestar server-side session store supporting both sync and async SQLite configs."""

    __slots__ = ("_configured_drivers", "_offload_sync", "_pragma_statements")

    adapter_name = "vertebra_sqlite"
    _dialect: ClassVar[str] = "sqlite"
    _reconcile_after_create_table: ClassVar[bool] = True
    _uses_select_value: ClassVar[bool] = True
    _templates: ClassVar[LitestarSQLTemplates | None] = _SQLITE_TEMPLATES
    extension_config_options = BaseSQLSpecStore.extension_config_options | frozenset(
        {"pragma_overrides", "pragma_profile"}
    )

    def __init__(self, config: Any) -> None:
        """Initialize the SQLite Litestar store from `SQLiteSyncConfig` or `SQLiteAsyncConfig`."""
        super().__init__(config)
        self._offload_sync: bool = _should_offload_sqlite_sync(config)
        self._pragma_statements = extension_pragma_statements(config, "litestar")
        self._configured_drivers: WeakSet[Any] = WeakSet()

    def prepare_schema_sync(self, driver: Any) -> None:
        """Apply configured SQLite PRAGMAs before migration DDL generation."""
        self._prepare_driver_sync(driver)

    async def prepare_schema_async(self, driver: Any) -> None:
        """Apply configured SQLite PRAGMAs asynchronously before migration DDL generation."""
        await self._prepare_driver_async(driver)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Apply PRAGMAs and ensure the SQLite partial expiration index exists."""
        self._prepare_driver_sync(driver)
        super().reconcile_companion_objects_sync(driver)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Apply PRAGMAs and ensure the SQLite partial expiration index exists asynchronously."""
        await self._prepare_driver_async(driver)
        await super().reconcile_companion_objects_async(driver)

    def _should_use_threadpool_for_sync(self) -> bool:
        return self._offload_sync

    def _is_driver_configured(self, driver: Any) -> bool:
        try:
            return driver in self._configured_drivers
        except TypeError:
            return False

    def _mark_driver_configured(self, driver: Any) -> None:
        try:
            self._configured_drivers.add(driver)
        except TypeError:
            return

    def _prepare_driver_sync(self, driver: Any) -> None:
        if self._pragma_statements and not self._is_driver_configured(driver):
            apply_pragmas_sync(driver, self._pragma_statements)
            self._mark_driver_configured(driver)

    async def _prepare_driver_async(self, driver: Any) -> None:
        if self._pragma_statements and not self._is_driver_configured(driver):
            await apply_pragmas_async(driver, self._pragma_statements)
            self._mark_driver_configured(driver)

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._table_name} ("
            "session_id TEXT PRIMARY KEY, "
            "data BLOB NOT NULL, "
            "expires_at REAL"
            ");\n"
            f"CREATE INDEX IF NOT EXISTS idx_{self._table_name}_expires_at "
            f"ON {self._table_name}(expires_at) WHERE expires_at IS NOT NULL;"
        )

    def _drop_table_sql(self) -> list[str]:
        return [
            f"DROP INDEX IF EXISTS idx_{self._table_name}_expires_at",
            f"DROP TABLE IF EXISTS {self._table_name}",
        ]

    def _encode_expires_at(self, expires_at: datetime | None) -> Any:
        return datetime_to_julian(expires_at)

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        return None if raw is None else julian_to_datetime(raw)


def _is_in_memory_sqlite_target(target: str) -> bool:
    """Return True when ``target`` identifies an in-memory SQLite database."""
    stripped = target.strip()
    if not stripped or stripped == ":memory:" or stripped.startswith("file::memory:"):
        return True
    if "mode=memory" in stripped:
        query = dict(parse_qsl(urlsplit(stripped).query))
        return query.get("mode") == "memory"
    if stripped.startswith("sqlite"):
        parsed = urlsplit(stripped)
        query = dict(parse_qsl(parsed.query))
        if query.get("mode") == "memory":
            return True
        return parsed.netloc == ":memory:" or (not parsed.netloc and parsed.path in ("", "/", "/:memory:", ":memory:"))
    return False


def _should_offload_sqlite_sync(config: Any) -> bool:
    """Offload file-backed SQLite sync stores and keep single-thread in-memory stores inline."""
    conn_cfg = getattr(config, "connection_config", None)
    check_same_thread = (
        conn_cfg.get("check_same_thread")
        if isinstance(conn_cfg, Mapping)
        else getattr(config, "check_same_thread", None)
    )
    if check_same_thread is False:
        return True

    target: str | None = None
    if isinstance(conn_cfg, Mapping):
        for key in ("database", "path", "url", "dsn"):
            value = conn_cfg.get(key)
            if value is not None:
                target = str(value)
                break
    if target is None:
        driver_cfg = getattr(config, "driver_config", None)
        if driver_cfg is not None:
            for attr in ("database", "path"):
                value = getattr(driver_cfg, attr, None)
                if value is not None:
                    target = str(value)
                    break
    if target is None:
        for attr in ("database", "path"):
            value = getattr(config, attr, None)
            if value is not None:
                target = str(value)
                break
    if target is None:
        return False
    return not _is_in_memory_sqlite_target(target)
