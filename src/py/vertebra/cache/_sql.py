"""Dialect-aware synchronous and asynchronous SQL cache backends over ``vertebra.db``."""

import asyncio
import inspect
import threading
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra._vertebra import IntegrityError
from vertebra.cache import keys as _keys
from vertebra.cache._types import CacheStats
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Sequence

__all__ = (
    "_AsyncSqlBackend",
    "_SqlAdapterSpec",
    "_SqlDialect",
    "_SyncSqlBackend",
    "_build_async_sql_from_sync",
    "_open_async_sql_driver",
    "_open_sync_sql_driver",
    "get_sql_dialect",
)

_BATCH_CHUNK_SIZE = 500
_INCR_MAX_RETRIES = 4
_ORACLE_IGNORED_DDL_CODES = ("ORA-00955", "00955", "ORA-01408", "01408")
_UNIQUE_ERROR_TOKENS = (
    "unique",
    "duplicate",
    "primary key",
    "constraint",
    "ora-00001",
    "23505",
    "2627",
    "2601",
)


class _SqlAdapterSpec(msgspec.Struct, frozen=True, gc=False):
    """Metadata mapping a SQL URL scheme to its lazy native module and adapter driver classes."""

    dialect: str
    native_module: str
    package: str
    extra: str
    adapter_module: str
    config_name: str
    sync_driver_name: str
    async_driver_name: str


_SQLITE_SPEC = _SqlAdapterSpec(
    dialect="sqlite",
    native_module="vertebra.db.adapters.sqlite._native",
    package="vertebra-core[sqlite]",
    extra="sqlite",
    adapter_module="vertebra.db.adapters.sqlite",
    config_name="SQLiteConfig",
    sync_driver_name="SyncSQLiteDriver",
    async_driver_name="AsyncSQLiteDriver",
)
_POSTGRES_SPEC = _SqlAdapterSpec(
    dialect="postgres",
    native_module="vertebra.db.adapters.postgres._native",
    package="vertebra-core[postgres]",
    extra="postgres",
    adapter_module="vertebra.db.adapters.postgres",
    config_name="PostgreSQLConfig",
    sync_driver_name="SyncPostgreSQLDriver",
    async_driver_name="AsyncPostgreSQLDriver",
)
_MYSQL_SPEC = _SqlAdapterSpec(
    dialect="mysql",
    native_module="vertebra.db.adapters.mysql._native",
    package="vertebra-core[mysql]",
    extra="mysql",
    adapter_module="vertebra.db.adapters.mysql",
    config_name="MySQLConfig",
    sync_driver_name="SyncMySQLDriver",
    async_driver_name="AsyncMySQLDriver",
)
_MSSQL_SPEC = _SqlAdapterSpec(
    dialect="mssql",
    native_module="vertebra.db.adapters.mssql._native",
    package="vertebra-core[mssql]",
    extra="mssql",
    adapter_module="vertebra.db.adapters.mssql",
    config_name="MSSQLConfig",
    sync_driver_name="SyncMSSQLDriver",
    async_driver_name="AsyncMSSQLDriver",
)
_ORACLE_SPEC = _SqlAdapterSpec(
    dialect="oracle",
    native_module="vertebra.db.adapters.oracle._native",
    package="vertebra-core[oracle]",
    extra="oracle",
    adapter_module="vertebra.db.adapters.oracle",
    config_name="OracleConfig",
    sync_driver_name="SyncOracleDriver",
    async_driver_name="AsyncOracleDriver",
)
_DUCKDB_SPEC = _SqlAdapterSpec(
    dialect="duckdb",
    native_module="vertebra.db.adapters.duckdb._native",
    package="vertebra-core[duckdb]",
    extra="duckdb",
    adapter_module="vertebra.db.adapters.duckdb",
    config_name="DuckDBConfig",
    sync_driver_name="SyncDuckDBDriver",
    async_driver_name="AsyncDuckDBDriver",
)

_SQL_ADAPTER_SPECS: dict[str, _SqlAdapterSpec] = {
    "sqlite": _SQLITE_SPEC,
    "sqlite3": _SQLITE_SPEC,
    "postgres": _POSTGRES_SPEC,
    "postgresql": _POSTGRES_SPEC,
    "mysql": _MYSQL_SPEC,
    "mariadb": _MYSQL_SPEC,
    "mssql": _MSSQL_SPEC,
    "oracle": _ORACLE_SPEC,
    "duckdb": _DUCKDB_SPEC,
}


class _SqlDialect(msgspec.Struct, frozen=True, gc=False):
    """Dialect-specific SQL builder for cache DDL, DML, locking, and placeholder syntax."""

    name: str
    placeholder_style: Literal["qmark", "dollar", "at", "colon"]
    key_type: str
    value_type: str
    expires_type: str
    int_type: str
    like_escape: str
    row_lock_mode: Literal["none", "for_update", "mssql_updlock"]
    ddl_style: Literal["standard", "mysql", "mssql", "oracle"]
    upsert_style: Literal["on_conflict", "mysql", "mssql", "oracle"]

    def p(self, index: int) -> str:
        """Render a 1-based positional parameter placeholder for this dialect."""
        if self.placeholder_style == "qmark":
            return "?"
        if self.placeholder_style == "dollar":
            return f"${index}"
        if self.placeholder_style == "at":
            return f"@P{index}"
        return f":{index}"

    def in_placeholders(self, start: int, count: int) -> str:
        """Render ``count`` comma-separated positional placeholders starting at ``start``."""
        return ", ".join(self.p(idx) for idx in range(start, start + count))

    def ddl_statements(self, table: str, meta_table: str, items_table: str) -> tuple[str, ...]:
        """Build idempotent DDL statements for the cache entries and capped log tables."""
        idx_kv = f"idx_{table}_expires"
        idx_meta = f"idx_{table}_capped_meta_expires"
        if self.ddl_style == "mysql":
            return (
                (
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    f"cache_key {self.key_type} PRIMARY KEY, "
                    f"cache_value {self.value_type} NOT NULL, "
                    f"expires_at {self.expires_type}, "
                    f"INDEX {idx_kv} (expires_at))"
                ),
                (
                    f"CREATE TABLE IF NOT EXISTS {meta_table} ("
                    f"cache_key {self.key_type} PRIMARY KEY, "
                    f"last_seq {self.int_type} NOT NULL, "
                    f"maxlen {self.int_type} NOT NULL, "
                    f"expires_at {self.expires_type}, "
                    f"INDEX {idx_meta} (expires_at))"
                ),
                (
                    f"CREATE TABLE IF NOT EXISTS {items_table} ("
                    f"cache_key {self.key_type} NOT NULL, "
                    f"seq {self.int_type} NOT NULL, "
                    f"item_value {self.value_type} NOT NULL, "
                    "PRIMARY KEY (cache_key, seq))"
                ),
            )
        if self.ddl_style == "mssql":
            return (
                (
                    f"IF OBJECT_ID(N'{table}', N'U') IS NULL CREATE TABLE {table} ("
                    f"cache_key {self.key_type} PRIMARY KEY, "
                    f"cache_value {self.value_type} NOT NULL, "
                    f"expires_at {self.expires_type})"
                ),
                (
                    f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{idx_kv}' "
                    f"AND object_id = OBJECT_ID(N'{table}')) CREATE INDEX {idx_kv} ON {table} (expires_at)"
                ),
                (
                    f"IF OBJECT_ID(N'{meta_table}', N'U') IS NULL CREATE TABLE {meta_table} ("
                    f"cache_key {self.key_type} PRIMARY KEY, "
                    f"last_seq {self.int_type} NOT NULL, "
                    f"maxlen {self.int_type} NOT NULL, "
                    f"expires_at {self.expires_type})"
                ),
                (
                    f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{idx_meta}' "
                    f"AND object_id = OBJECT_ID(N'{meta_table}')) "
                    f"CREATE INDEX {idx_meta} ON {meta_table} (expires_at)"
                ),
                (
                    f"IF OBJECT_ID(N'{items_table}', N'U') IS NULL CREATE TABLE {items_table} ("
                    f"cache_key {self.key_type} NOT NULL, "
                    f"seq {self.int_type} NOT NULL, "
                    f"item_value {self.value_type} NOT NULL, "
                    "PRIMARY KEY (cache_key, seq))"
                ),
            )
        if self.ddl_style == "oracle":
            return (
                (
                    f"CREATE TABLE {table} ("
                    f"cache_key {self.key_type} PRIMARY KEY, "
                    f"cache_value {self.value_type} NOT NULL, "
                    f"expires_at {self.expires_type})"
                ),
                f"CREATE INDEX {idx_kv} ON {table} (expires_at)",
                (
                    f"CREATE TABLE {meta_table} ("
                    f"cache_key {self.key_type} PRIMARY KEY, "
                    f"last_seq {self.int_type} NOT NULL, "
                    f"maxlen {self.int_type} NOT NULL, "
                    f"expires_at {self.expires_type})"
                ),
                f"CREATE INDEX {idx_meta} ON {meta_table} (expires_at)",
                (
                    f"CREATE TABLE {items_table} ("
                    f"cache_key {self.key_type} NOT NULL, "
                    f"seq {self.int_type} NOT NULL, "
                    f"item_value {self.value_type} NOT NULL, "
                    "PRIMARY KEY (cache_key, seq))"
                ),
            )
        return (
            (
                f"CREATE TABLE IF NOT EXISTS {table} ("
                f"cache_key {self.key_type} PRIMARY KEY, "
                f"cache_value {self.value_type} NOT NULL, "
                f"expires_at {self.expires_type})"
            ),
            f"CREATE INDEX IF NOT EXISTS {idx_kv} ON {table} (expires_at)",
            (
                f"CREATE TABLE IF NOT EXISTS {meta_table} ("
                f"cache_key {self.key_type} PRIMARY KEY, "
                f"last_seq {self.int_type} NOT NULL, "
                f"maxlen {self.int_type} NOT NULL, "
                f"expires_at {self.expires_type})"
            ),
            f"CREATE INDEX IF NOT EXISTS {idx_meta} ON {meta_table} (expires_at)",
            (
                f"CREATE TABLE IF NOT EXISTS {items_table} ("
                f"cache_key {self.key_type} NOT NULL, "
                f"seq {self.int_type} NOT NULL, "
                f"item_value {self.value_type} NOT NULL, "
                "PRIMARY KEY (cache_key, seq))"
            ),
        )

    def select_entry_sql(self, table: str, *, for_update: bool = False) -> str:
        """Return SQL selecting ``(cache_value, expires_at)`` for one key."""
        if for_update and self.row_lock_mode == "mssql_updlock":
            return f"SELECT cache_value, expires_at FROM {table} WITH (UPDLOCK, ROWLOCK) WHERE cache_key = {self.p(1)}"
        suffix = " FOR UPDATE" if (for_update and self.row_lock_mode == "for_update") else ""
        return f"SELECT cache_value, expires_at FROM {table} WHERE cache_key = {self.p(1)}{suffix}"

    def upsert_entry_sql(self, table: str) -> str:
        """Return dialect upsert SQL for ``(cache_key, cache_value, expires_at)``."""
        p1, p2, p3 = self.p(1), self.p(2), self.p(3)
        if self.upsert_style == "on_conflict":
            return (
                f"INSERT INTO {table} (cache_key, cache_value, expires_at) "
                f"VALUES ({p1}, {p2}, {p3}) "
                "ON CONFLICT (cache_key) DO UPDATE SET "
                "cache_value = EXCLUDED.cache_value, expires_at = EXCLUDED.expires_at"
            )
        if self.upsert_style == "mysql":
            return (
                f"INSERT INTO {table} (cache_key, cache_value, expires_at) "
                f"VALUES ({p1}, {p2}, {p3}) "
                "ON DUPLICATE KEY UPDATE "
                "cache_value = VALUES(cache_value), expires_at = VALUES(expires_at)"
            )
        if self.upsert_style == "mssql":
            return (
                f"MERGE INTO {table} AS target "
                f"USING (SELECT {p1} AS cache_key, {p2} AS cache_value, {p3} AS expires_at) AS src "
                "ON target.cache_key = src.cache_key "
                "WHEN MATCHED THEN UPDATE SET cache_value = src.cache_value, expires_at = src.expires_at "
                "WHEN NOT MATCHED THEN INSERT (cache_key, cache_value, expires_at) "
                "VALUES (src.cache_key, src.cache_value, src.expires_at);"
            )
        return (
            f"MERGE INTO {table} target "
            f"USING (SELECT {p1} AS cache_key, {p2} AS cache_value, {p3} AS expires_at FROM dual) src "
            "ON (target.cache_key = src.cache_key) "
            "WHEN MATCHED THEN UPDATE SET target.cache_value = src.cache_value, target.expires_at = src.expires_at "
            "WHEN NOT MATCHED THEN INSERT (cache_key, cache_value, expires_at) "
            "VALUES (src.cache_key, src.cache_value, src.expires_at)"
        )

    def insert_entry_sql(self, table: str) -> str:
        """Return SQL inserting a new ``(cache_key, cache_value, expires_at)`` row."""
        return (
            f"INSERT INTO {table} (cache_key, cache_value, expires_at) VALUES ({self.p(1)}, {self.p(2)}, {self.p(3)})"
        )

    def update_value_sql(self, table: str) -> str:
        """Return SQL updating ``cache_value`` for an existing key while preserving ``expires_at``."""
        return f"UPDATE {table} SET cache_value = {self.p(1)} WHERE cache_key = {self.p(2)}"

    def update_expiry_sql(self, table: str) -> str:
        """Return SQL updating ``expires_at`` for an existing key."""
        return f"UPDATE {table} SET expires_at = {self.p(1)} WHERE cache_key = {self.p(2)}"

    def delete_key_sql(self, table: str) -> str:
        """Return SQL deleting one key unconditionally."""
        return f"DELETE FROM {table} WHERE cache_key = {self.p(1)}"

    def delete_expired_key_sql(self, table: str) -> str:
        """Return SQL deleting one key only when its expiration timestamp has elapsed."""
        return (
            f"DELETE FROM {table} WHERE cache_key = {self.p(1)} "
            f"AND expires_at IS NOT NULL AND expires_at <= {self.p(2)}"
        )

    def select_many_sql(self, table: str, count: int) -> str:
        """Return SQL selecting ``(cache_key, cache_value, expires_at)`` for ``count`` keys."""
        placeholders = self.in_placeholders(1, count)
        return f"SELECT cache_key, cache_value, expires_at FROM {table} WHERE cache_key IN ({placeholders})"

    def delete_many_sql(self, table: str, count: int) -> str:
        """Return SQL deleting ``count`` keys unconditionally."""
        placeholders = self.in_placeholders(1, count)
        return f"DELETE FROM {table} WHERE cache_key IN ({placeholders})"

    def delete_many_expired_sql(self, table: str, count: int) -> str:
        """Return SQL deleting expired entries among ``count`` keys."""
        placeholders = self.in_placeholders(1, count)
        return (
            f"DELETE FROM {table} WHERE cache_key IN ({placeholders}) "
            f"AND expires_at IS NOT NULL AND expires_at <= {self.p(count + 1)}"
        )

    def delete_prefix_sql(self, table: str) -> str:
        """Return SQL deleting entries matching a ``LIKE ... ESCAPE`` prefix pattern."""
        return f"DELETE FROM {table} WHERE cache_key LIKE {self.p(1)} {self.like_escape}"

    def delete_prefix_expired_sql(self, table: str) -> str:
        """Return SQL deleting expired entries matching a ``LIKE ... ESCAPE`` prefix pattern."""
        return (
            f"DELETE FROM {table} WHERE cache_key LIKE {self.p(1)} {self.like_escape} "
            f"AND expires_at IS NOT NULL AND expires_at <= {self.p(2)}"
        )

    def count_live_sql(self, table: str) -> str:
        """Return SQL counting live entries matching a namespace ``LIKE ... ESCAPE`` pattern."""
        return (
            f"SELECT COUNT(*) FROM {table} WHERE cache_key LIKE {self.p(1)} {self.like_escape} "
            f"AND (expires_at IS NULL OR expires_at > {self.p(2)})"
        )

    def select_capped_meta_sql(self, meta_table: str, *, for_update: bool = False) -> str:
        """Return SQL selecting ``(last_seq, maxlen, expires_at)`` for a capped log."""
        if for_update and self.row_lock_mode == "mssql_updlock":
            return (
                f"SELECT last_seq, maxlen, expires_at FROM {meta_table} WITH (UPDLOCK, ROWLOCK) "
                f"WHERE cache_key = {self.p(1)}"
            )
        suffix = " FOR UPDATE" if (for_update and self.row_lock_mode == "for_update") else ""
        return f"SELECT last_seq, maxlen, expires_at FROM {meta_table} WHERE cache_key = {self.p(1)}{suffix}"

    def insert_capped_meta_sql(self, meta_table: str) -> str:
        """Return SQL inserting a capped log metadata row."""
        return (
            f"INSERT INTO {meta_table} (cache_key, last_seq, maxlen, expires_at) "
            f"VALUES ({self.p(1)}, {self.p(2)}, {self.p(3)}, {self.p(4)})"
        )

    def update_capped_meta_sql(self, meta_table: str) -> str:
        """Return SQL updating ``last_seq``, ``maxlen``, and ``expires_at`` for a capped log."""
        return (
            f"UPDATE {meta_table} SET last_seq = {self.p(1)}, maxlen = {self.p(2)}, "
            f"expires_at = {self.p(3)} WHERE cache_key = {self.p(4)}"
        )

    def delete_capped_meta_sql(self, meta_table: str) -> str:
        """Return SQL deleting one capped log metadata row."""
        return f"DELETE FROM {meta_table} WHERE cache_key = {self.p(1)}"

    def delete_capped_meta_prefix_sql(self, meta_table: str) -> str:
        """Return SQL deleting capped log metadata rows matching a namespace prefix pattern."""
        return f"DELETE FROM {meta_table} WHERE cache_key LIKE {self.p(1)} {self.like_escape}"

    def insert_capped_item_sql(self, items_table: str) -> str:
        """Return SQL inserting one capped log item row."""
        return f"INSERT INTO {items_table} (cache_key, seq, item_value) VALUES ({self.p(1)}, {self.p(2)}, {self.p(3)})"

    def select_capped_items_sql(self, items_table: str) -> str:
        """Return SQL selecting retained capped log items ordered oldest-first."""
        return f"SELECT item_value FROM {items_table} WHERE cache_key = {self.p(1)} ORDER BY seq ASC"

    def trim_capped_items_sql(self, items_table: str) -> str:
        """Return SQL deleting capped log items older than ``seq <= cutoff``."""
        return f"DELETE FROM {items_table} WHERE cache_key = {self.p(1)} AND seq <= {self.p(2)}"

    def delete_capped_items_sql(self, items_table: str) -> str:
        """Return SQL deleting all items belonging to one capped log."""
        return f"DELETE FROM {items_table} WHERE cache_key = {self.p(1)}"

    def delete_capped_items_prefix_sql(self, items_table: str) -> str:
        """Return SQL deleting capped log items matching a namespace prefix pattern."""
        return f"DELETE FROM {items_table} WHERE cache_key LIKE {self.p(1)} {self.like_escape}"


_DIALECTS: dict[str, _SqlDialect] = {
    "sqlite": _SqlDialect(
        name="sqlite",
        placeholder_style="qmark",
        key_type="TEXT",
        value_type="BLOB",
        expires_type="DOUBLE PRECISION",
        int_type="INTEGER",
        like_escape="ESCAPE '\\'",
        row_lock_mode="none",
        ddl_style="standard",
        upsert_style="on_conflict",
    ),
    "postgres": _SqlDialect(
        name="postgres",
        placeholder_style="dollar",
        key_type="TEXT",
        value_type="BYTEA",
        expires_type="DOUBLE PRECISION",
        int_type="BIGINT",
        like_escape="ESCAPE '\\'",
        row_lock_mode="for_update",
        ddl_style="standard",
        upsert_style="on_conflict",
    ),
    "duckdb": _SqlDialect(
        name="duckdb",
        placeholder_style="qmark",
        key_type="VARCHAR",
        value_type="BLOB",
        expires_type="DOUBLE PRECISION",
        int_type="BIGINT",
        like_escape="ESCAPE '\\'",
        row_lock_mode="none",
        ddl_style="standard",
        upsert_style="on_conflict",
    ),
    "mysql": _SqlDialect(
        name="mysql",
        placeholder_style="qmark",
        key_type="VARCHAR(512)",
        value_type="LONGBLOB",
        expires_type="DOUBLE PRECISION",
        int_type="BIGINT",
        like_escape="ESCAPE '\\\\'",
        row_lock_mode="for_update",
        ddl_style="mysql",
        upsert_style="mysql",
    ),
    "mssql": _SqlDialect(
        name="mssql",
        placeholder_style="at",
        key_type="NVARCHAR(450)",
        value_type="VARBINARY(MAX)",
        expires_type="FLOAT",
        int_type="BIGINT",
        like_escape="ESCAPE N'\\'",
        row_lock_mode="mssql_updlock",
        ddl_style="mssql",
        upsert_style="mssql",
    ),
    "oracle": _SqlDialect(
        name="oracle",
        placeholder_style="colon",
        key_type="VARCHAR2(512)",
        value_type="BLOB",
        expires_type="BINARY_DOUBLE",
        int_type="NUMBER(19)",
        like_escape="ESCAPE '\\'",
        row_lock_mode="for_update",
        ddl_style="oracle",
        upsert_style="oracle",
    ),
}

_DIALECT_ALIASES: dict[str, str] = {
    "sqlite": "sqlite",
    "sqlite3": "sqlite",
    "postgres": "postgres",
    "postgresql": "postgres",
    "mysql": "mysql",
    "mariadb": "mysql",
    "mssql": "mssql",
    "oracle": "oracle",
    "duckdb": "duckdb",
}


def get_sql_dialect(name: str) -> _SqlDialect:
    """Resolve a SQL dialect or URL scheme name into its ``_SqlDialect`` descriptor."""
    canonical = _DIALECT_ALIASES.get(name.lower())
    if canonical is None:
        msg = f"Unsupported SQL cache dialect: {name!r}"
        raise ValueError(msg)
    return _DIALECTS[canonical]


def _open_sync_sql_driver(scheme: str, url: str) -> tuple[Any, _SqlDialect, str]:
    """Lazily import the adapter for ``scheme`` and construct a synchronous SQL driver."""
    driver_url, table = _keys._parse_sql_url(url)
    spec = _SQL_ADAPTER_SPECS[scheme]
    ensure_module(spec.native_module, package=spec.package, extra=spec.extra)
    mod = import_optional(spec.adapter_module)
    if mod is None:
        msg = f"Failed to import {spec.adapter_module}"
        raise ImportError(msg)
    config = getattr(mod, spec.config_name).from_url(driver_url)
    driver = getattr(mod, spec.sync_driver_name)(config)
    return driver, get_sql_dialect(spec.dialect), table


def _open_async_sql_driver(scheme: str, url: str) -> tuple[Any, _SqlDialect, str]:
    """Lazily import the adapter for ``scheme`` and construct an asynchronous SQL driver."""
    driver_url, table = _keys._parse_sql_url(url)
    spec = _SQL_ADAPTER_SPECS[scheme]
    ensure_module(spec.native_module, package=spec.package, extra=spec.extra)
    mod = import_optional(spec.adapter_module)
    if mod is None:
        msg = f"Failed to import {spec.adapter_module}"
        raise ImportError(msg)
    config = getattr(mod, spec.config_name).from_url(driver_url)
    driver = getattr(mod, spec.async_driver_name)(config)
    return driver, get_sql_dialect(spec.dialect), table


def _to_bytes(raw: Any) -> bytes:
    """Normalize a database binary column value into ``bytes``."""
    if isinstance(raw, bytes):
        return raw
    if isinstance(raw, (bytearray, memoryview)):
        return bytes(raw)
    if isinstance(raw, str):
        return raw.encode("utf-8")
    return bytes(raw)


def _is_unique_violation(exc: Exception) -> bool:
    """Return True when ``exc`` reports a primary-key or unique constraint violation."""
    if isinstance(exc, IntegrityError):
        return True
    detail = str(exc).lower()
    return any(token in detail for token in _UNIQUE_ERROR_TOKENS)


def _is_ignored_ddl_error(exc: Exception) -> bool:
    """Return True when an Oracle DDL exception represents an already-existing object."""
    detail = str(exc)
    return any(code in detail for code in _ORACLE_IGNORED_DDL_CODES)


class _BaseSqlBackend:
    """Shared SQL query building, TTL math, and counter state for sync and async SQL backends."""

    __slots__ = (
        "_capacity",
        "_clock",
        "_default_ttl",
        "_dialect",
        "_driver",
        "_expirations",
        "_hits",
        "_items_table",
        "_key_prefix",
        "_meta_table",
        "_misses",
        "_owns_driver",
        "_schema_ready",
        "_table",
    )

    def __init__(
        self,
        driver: Any,
        *,
        dialect: _SqlDialect,
        table: str,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
        clock: "Callable[[], float]",
        owns_driver: bool = True,
    ) -> None:
        validated_table = _keys._validate_sql_table(table)
        self._driver = driver
        self._dialect = dialect
        self._table = validated_table
        self._meta_table = f"{validated_table}_capped_meta"
        self._items_table = f"{validated_table}_capped_items"
        self._key_prefix = key_prefix
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._clock = clock
        self._owns_driver = owns_driver
        self._hits = 0
        self._misses = 0
        self._expirations = 0
        self._schema_ready = False

    @property
    def driver(self) -> Any:
        """Return the underlying synchronous or asynchronous SQL driver."""
        return self._driver

    @property
    def dialect(self) -> _SqlDialect:
        """Return the active ``_SqlDialect`` descriptor."""
        return self._dialect

    @property
    def table(self) -> str:
        """Return the primary cache entries table name."""
        return self._table

    def record_hit(self) -> None:
        """Record an L1 hit against this backend's hit counter."""
        self._hits += 1

    def _stats_snapshot(self, size: int) -> CacheStats:
        return CacheStats(
            hits=self._hits,
            misses=self._misses,
            evictions=0,
            expirations=self._expirations,
            size=size,
            capacity=self._capacity,
        )

    def _driver_key(self, key: str) -> str:
        return f"{self._key_prefix}{key}"

    def _like_pattern(self, prefix: str) -> str:
        return f"{_keys._escape_sql_like(self._driver_key(prefix))}%"

    def _deadline_for_ttl(self, effective_ttl: float | None, now: float) -> float | None:
        return (now + effective_ttl) if effective_ttl is not None else None

    def _remaining_ttl(self, expires_at: float | None, now: float) -> float | None:
        return max(0.0, expires_at - now) if expires_at is not None else None


class _SyncSqlBackend(_BaseSqlBackend):
    """Synchronous SQL cache backend delegating to a ``SyncDatabaseDriver``."""

    __slots__ = ("_schema_lock",)

    def __init__(
        self,
        driver: Any,
        *,
        dialect: _SqlDialect,
        table: str = _keys._DEFAULT_SQL_TABLE,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
        clock: "Callable[[], float]",
        owns_driver: bool = True,
    ) -> None:
        super().__init__(
            driver,
            dialect=dialect,
            table=table,
            key_prefix=key_prefix,
            default_ttl=default_ttl,
            capacity=capacity,
            clock=clock,
            owns_driver=owns_driver,
        )
        self._schema_lock = threading.Lock()

    def _ensure_schema(self) -> None:
        if not self._schema_ready:
            self._ensure_schema_locked()

    def _ensure_schema_locked(self) -> None:
        with self._schema_lock:
            if self._schema_ready:
                return
            if self._owns_driver:
                connect_fn = getattr(self._driver, "connect", None)
                if callable(connect_fn):
                    connect_fn()
            for stmt in self._dialect.ddl_statements(self._table, self._meta_table, self._items_table):
                try:
                    self._driver.execute(stmt)
                except Exception as exc:
                    if self._dialect.ddl_style == "oracle" and _is_ignored_ddl_error(exc):
                        continue
                    raise
            self._schema_ready = True

    def _fetch_live(self, key: str) -> tuple[bytes, float | None] | None:
        self._ensure_schema()
        dkey = self._driver_key(key)
        rows = self._driver.execute_tuples(self._dialect.select_entry_sql(self._table), (dkey,))
        if not rows:
            return None
        raw_val, raw_exp = rows[0]
        expires_at = float(raw_exp) if raw_exp is not None else None
        now = self._clock()
        if expires_at is not None and now >= expires_at:
            self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now))
            self._expirations += 1
            return None
        return _to_bytes(raw_val), expires_at

    def get(self, key: str) -> bytes | None:
        """Retrieve live cached bytes for ``key`` from SQL storage."""
        hit = self._fetch_live(key)
        if hit is None:
            self._misses += 1
            return None
        self._hits += 1
        return hit[0]

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve ``(value, remaining_ttl)`` for ``key`` from SQL storage."""
        hit = self._fetch_live(key)
        if hit is None:
            self._misses += 1
            return None
        self._hits += 1
        value, expires_at = hit
        return value, self._remaining_ttl(expires_at, self._clock())

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Upsert ``value`` under ``key`` with optional TTL."""
        self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            self.delete(key)
            return
        now = self._clock()
        expires_at = self._deadline_for_ttl(effective_ttl, now)
        self._driver.execute(self._dialect.upsert_entry_sql(self._table), (self._driver_key(key), value, expires_at))

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Atomically insert ``value`` only when ``key`` is absent or expired."""
        self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            return not self.has(key)
        dkey = self._driver_key(key)
        now = self._clock()
        expires_at = self._deadline_for_ttl(effective_ttl, now)
        expired_removed = 0
        try:
            with self._driver.transaction():
                expired_removed = int(
                    self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now))
                )
                self._driver.execute(self._dialect.insert_entry_sql(self._table), (dkey, value, expires_at))
        except Exception as exc:
            if _is_unique_violation(exc):
                return False
            raise
        if expired_removed > 0:
            self._expirations += expired_removed
        return True

    def delete(self, key: str) -> bool:
        """Delete ``key``, returning True only when a live entry was removed."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        with self._driver.transaction():
            expired = int(self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            return int(self._driver.execute(self._dialect.delete_key_sql(self._table), (dkey,))) > 0

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists in SQL storage and has not expired."""
        return self._fetch_live(key) is not None

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or clear the expiration timestamp for a live entry at ``key``."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        with self._driver.transaction():
            expired = int(self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            if effective_ttl is not None and effective_ttl <= 0:
                return int(self._driver.execute(self._dialect.delete_key_sql(self._table), (dkey,))) > 0
            new_expires_at = self._deadline_for_ttl(effective_ttl, now)
            return int(self._driver.execute(self._dialect.update_expiry_sql(self._table), (new_expires_at, dkey))) > 0

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Atomically increment integer bytes at ``key`` and return ``(new_val, remaining_ttl)``."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        for attempt in range(_INCR_MAX_RETRIES):
            now = self._clock()
            try:
                with self._driver.transaction():
                    rows = self._driver.execute_tuples(
                        self._dialect.select_entry_sql(self._table, for_update=True),
                        (dkey,),
                    )
                    if rows:
                        raw_val, raw_exp = rows[0]
                        expires_at = float(raw_exp) if raw_exp is not None else None
                        if expires_at is not None and now >= expires_at:
                            self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now))
                            self._expirations += 1
                            rows = []
                        else:
                            cur = _keys._parse_int_bytes(_to_bytes(raw_val), key)
                            new_val = cur + delta
                            self._driver.execute(
                                self._dialect.update_value_sql(self._table),
                                (str(new_val).encode("utf-8"), dkey),
                            )
                            return new_val, self._remaining_ttl(expires_at, now)
                    if self._default_ttl is not None and self._default_ttl <= 0:
                        return delta, None
                    new_expires_at = self._deadline_for_ttl(self._default_ttl, now)
                    self._driver.execute(
                        self._dialect.insert_entry_sql(self._table),
                        (dkey, str(delta).encode("utf-8"), new_expires_at),
                    )
                    return delta, self._remaining_ttl(new_expires_at, now)
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        msg = f"Failed to increment key {key!r} after {_INCR_MAX_RETRIES} retries"
        raise RuntimeError(msg)

    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys`` in batched SQL queries."""
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return {}
        self._ensure_schema()
        now = self._clock()
        found_map: dict[str, tuple[bytes, float | None]] = {}
        dkeys = [self._driver_key(key) for key in unique_keys]
        for start in range(0, len(dkeys), _BATCH_CHUNK_SIZE):
            chunk = dkeys[start : start + _BATCH_CHUNK_SIZE]
            rows = self._driver.execute_tuples(
                self._dialect.select_many_sql(self._table, len(chunk)),
                tuple(chunk),
            )
            for row_key, row_val, row_exp in rows:
                expires_at = float(row_exp) if row_exp is not None else None
                found_map[str(row_key)] = (_to_bytes(row_val), expires_at)

        result: dict[str, bytes] = {}
        expired_dkeys: list[str] = []
        for key, dkey in zip(unique_keys, dkeys, strict=True):
            entry = found_map.get(dkey)
            if entry is None:
                self._misses += 1
                continue
            val, expires_at = entry
            if expires_at is not None and now >= expires_at:
                expired_dkeys.append(dkey)
                self._expirations += 1
                self._misses += 1
                continue
            self._hits += 1
            result[key] = val

        for start in range(0, len(expired_dkeys), _BATCH_CHUNK_SIZE):
            chunk = expired_dkeys[start : start + _BATCH_CHUNK_SIZE]
            self._driver.execute(
                self._dialect.delete_many_expired_sql(self._table, len(chunk)),
                (*chunk, now),
            )
        return result

    def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` and return the count of live keys removed."""
        if not unique_keys:
            return 0
        self._ensure_schema()
        now = self._clock()
        dkeys = [self._driver_key(key) for key in unique_keys]
        removed = 0
        with self._driver.transaction():
            for start in range(0, len(dkeys), _BATCH_CHUNK_SIZE):
                chunk = dkeys[start : start + _BATCH_CHUNK_SIZE]
                expired = int(
                    self._driver.execute(
                        self._dialect.delete_many_expired_sql(self._table, len(chunk)),
                        (*chunk, now),
                    )
                )
                self._expirations += expired
                removed += int(
                    self._driver.execute(
                        self._dialect.delete_many_sql(self._table, len(chunk)),
                        tuple(chunk),
                    )
                )
        return removed

    def delete_prefix(self, prefix: str) -> int:
        """Delete all live entries matching ``key_prefix + prefix`` and return the count removed."""
        self._ensure_schema()
        pattern = self._like_pattern(prefix)
        now = self._clock()
        with self._driver.transaction():
            expired = int(self._driver.execute(self._dialect.delete_prefix_expired_sql(self._table), (pattern, now)))
            self._expirations += expired
            return int(self._driver.execute(self._dialect.delete_prefix_sql(self._table), (pattern,)))

    def clear(self) -> None:
        """Delete all KV entries and capped logs within this store's ``key_prefix`` namespace."""
        self._ensure_schema()
        pattern = self._like_pattern("")
        with self._driver.transaction():
            self._driver.execute(self._dialect.delete_prefix_sql(self._table), (pattern,))
            self._driver.execute(self._dialect.delete_capped_items_prefix_sql(self._items_table), (pattern,))
            self._driver.execute(self._dialect.delete_capped_meta_prefix_sql(self._meta_table), (pattern,))

    def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded SQL log at ``key`` and return its 1-based sequence."""
        del channel
        self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        dkey = self._driver_key(key)
        for attempt in range(_INCR_MAX_RETRIES):
            now = self._clock()
            expires_at = self._deadline_for_ttl(effective_ttl, now)
            try:
                with self._driver.transaction():
                    rows = self._driver.execute_tuples(
                        self._dialect.select_capped_meta_sql(self._meta_table, for_update=True),
                        (dkey,),
                    )
                    if rows:
                        _last_seq, _old_maxlen, raw_exp = rows[0]
                        row_exp = float(raw_exp) if raw_exp is not None else None
                        if row_exp is not None and now >= row_exp:
                            self._driver.execute(self._dialect.delete_capped_items_sql(self._items_table), (dkey,))
                            self._driver.execute(self._dialect.delete_capped_meta_sql(self._meta_table), (dkey,))
                            rows = []
                    if not rows:
                        new_seq = 1
                        self._driver.execute(
                            self._dialect.insert_capped_meta_sql(self._meta_table),
                            (dkey, new_seq, maxlen, expires_at),
                        )
                    else:
                        new_seq = int(rows[0][0]) + 1
                        self._driver.execute(
                            self._dialect.update_capped_meta_sql(self._meta_table),
                            (new_seq, maxlen, expires_at, dkey),
                        )
                    self._driver.execute(
                        self._dialect.insert_capped_item_sql(self._items_table),
                        (dkey, new_seq, value),
                    )
                    cutoff = new_seq - maxlen
                    if cutoff >= 1:
                        self._driver.execute(
                            self._dialect.trim_capped_items_sql(self._items_table),
                            (dkey, cutoff),
                        )
                    return new_seq
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        msg = f"Failed to append capped log {key!r} after {_INCR_MAX_RETRIES} retries"
        raise RuntimeError(msg)

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded SQL log at ``key``."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        rows = self._driver.execute_tuples(
            self._dialect.select_capped_meta_sql(self._meta_table),
            (dkey,),
        )
        if not rows:
            return 0, []
        last_seq, _maxlen, raw_exp = rows[0]
        row_exp = float(raw_exp) if raw_exp is not None else None
        if row_exp is not None and self._clock() >= row_exp:
            with self._driver.transaction():
                self._driver.execute(self._dialect.delete_capped_items_sql(self._items_table), (dkey,))
                self._driver.execute(self._dialect.delete_capped_meta_sql(self._meta_table), (dkey,))
            return 0, []
        item_rows = self._driver.execute_tuples(
            self._dialect.select_capped_items_sql(self._items_table),
            (dkey,),
        )
        return int(last_seq), [_to_bytes(row[0]) for row in item_rows]

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded SQL log at ``key`` and return whether a live log existed."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        with self._driver.transaction():
            rows = self._driver.execute_tuples(
                self._dialect.select_capped_meta_sql(self._meta_table, for_update=True),
                (dkey,),
            )
            if not rows:
                return False
            raw_exp = rows[0][2]
            row_exp = float(raw_exp) if raw_exp is not None else None
            was_live = row_exp is None or now < row_exp
            self._driver.execute(self._dialect.delete_capped_items_sql(self._items_table), (dkey,))
            self._driver.execute(self._dialect.delete_capped_meta_sql(self._meta_table), (dkey,))
            return was_live

    def stats(self) -> CacheStats:
        """Return a snapshot of SQL cache counters including live namespace entry count."""
        self._ensure_schema()
        rows = self._driver.execute_tuples(
            self._dialect.count_live_sql(self._table),
            (self._like_pattern(""), self._clock()),
        )
        size = int(rows[0][0]) if rows else 0
        return self._stats_snapshot(size)

    def close(self) -> None:
        """Close the owned SQL driver connection or pool."""
        if self._owns_driver:
            self._driver.close()


class _AsyncSqlBackend(_BaseSqlBackend):
    """Asynchronous SQL cache backend delegating to an ``AsyncDatabaseDriver``."""

    __slots__ = ("_schema_lock",)

    def __init__(
        self,
        driver: Any,
        *,
        dialect: _SqlDialect,
        table: str = _keys._DEFAULT_SQL_TABLE,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
        clock: "Callable[[], float]",
        owns_driver: bool = True,
    ) -> None:
        super().__init__(
            driver,
            dialect=dialect,
            table=table,
            key_prefix=key_prefix,
            default_ttl=default_ttl,
            capacity=capacity,
            clock=clock,
            owns_driver=owns_driver,
        )
        self._schema_lock: asyncio.Lock | None = None

    async def _ensure_schema(self) -> None:
        if not self._schema_ready:
            await self._ensure_schema_locked()

    async def _ensure_schema_locked(self) -> None:
        if self._schema_lock is None:
            self._schema_lock = asyncio.Lock()
        async with self._schema_lock:
            if self._schema_ready:
                return
            if self._owns_driver:
                connect_fn = getattr(self._driver, "connect", None)
                if callable(connect_fn):
                    res = connect_fn()
                    if inspect.isawaitable(res):
                        await res
            for stmt in self._dialect.ddl_statements(self._table, self._meta_table, self._items_table):
                try:
                    await self._driver.execute(stmt)
                except Exception as exc:
                    if self._dialect.ddl_style == "oracle" and _is_ignored_ddl_error(exc):
                        continue
                    raise
            self._schema_ready = True

    async def _fetch_live(self, key: str) -> tuple[bytes, float | None] | None:
        await self._ensure_schema()
        dkey = self._driver_key(key)
        rows = await self._driver.execute_tuples(self._dialect.select_entry_sql(self._table), (dkey,))
        if not rows:
            return None
        raw_val, raw_exp = rows[0]
        expires_at = float(raw_exp) if raw_exp is not None else None
        now = self._clock()
        if expires_at is not None and now >= expires_at:
            await self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now))
            self._expirations += 1
            return None
        return _to_bytes(raw_val), expires_at

    async def remaining_ttl(self, key: str) -> float | None:
        """Return the remaining lifetime in seconds for ``key`` without updating hit/miss stats."""
        hit = await self._fetch_live(key)
        if hit is None:
            return None
        return self._remaining_ttl(hit[1], self._clock())

    async def get(self, key: str) -> bytes | None:
        """Retrieve live cached bytes for ``key`` from SQL storage."""
        hit = await self._fetch_live(key)
        if hit is None:
            self._misses += 1
            return None
        self._hits += 1
        return hit[0]

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve ``(value, remaining_ttl)`` for ``key`` from SQL storage."""
        hit = await self._fetch_live(key)
        if hit is None:
            self._misses += 1
            return None
        self._hits += 1
        value, expires_at = hit
        return value, self._remaining_ttl(expires_at, self._clock())

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Upsert ``value`` under ``key`` with optional TTL."""
        await self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            await self.delete(key)
            return
        now = self._clock()
        expires_at = self._deadline_for_ttl(effective_ttl, now)
        await self._driver.execute(
            self._dialect.upsert_entry_sql(self._table),
            (self._driver_key(key), value, expires_at),
        )

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Atomically insert ``value`` only when ``key`` is absent or expired."""
        await self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            return not await self.has(key)
        dkey = self._driver_key(key)
        now = self._clock()
        expires_at = self._deadline_for_ttl(effective_ttl, now)
        expired_removed = 0
        try:
            async with self._driver.transaction():
                expired_removed = int(
                    await self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now))
                )
                await self._driver.execute(self._dialect.insert_entry_sql(self._table), (dkey, value, expires_at))
        except Exception as exc:
            if _is_unique_violation(exc):
                return False
            raise
        if expired_removed > 0:
            self._expirations += expired_removed
        return True

    async def delete(self, key: str) -> bool:
        """Delete ``key``, returning True only when a live entry was removed."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        async with self._driver.transaction():
            expired = int(await self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            return int(await self._driver.execute(self._dialect.delete_key_sql(self._table), (dkey,))) > 0

    async def has(self, key: str) -> bool:
        """Return True if ``key`` exists in SQL storage and has not expired."""
        return await self._fetch_live(key) is not None

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or clear the expiration timestamp for a live entry at ``key``."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        async with self._driver.transaction():
            expired = int(await self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            if effective_ttl is not None and effective_ttl <= 0:
                return int(await self._driver.execute(self._dialect.delete_key_sql(self._table), (dkey,))) > 0
            new_expires_at = self._deadline_for_ttl(effective_ttl, now)
            return (
                int(await self._driver.execute(self._dialect.update_expiry_sql(self._table), (new_expires_at, dkey)))
                > 0
            )

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Atomically increment integer bytes at ``key`` and return ``(new_val, remaining_ttl)``."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        for attempt in range(_INCR_MAX_RETRIES):
            now = self._clock()
            try:
                async with self._driver.transaction():
                    rows = await self._driver.execute_tuples(
                        self._dialect.select_entry_sql(self._table, for_update=True),
                        (dkey,),
                    )
                    if rows:
                        raw_val, raw_exp = rows[0]
                        expires_at = float(raw_exp) if raw_exp is not None else None
                        if expires_at is not None and now >= expires_at:
                            await self._driver.execute(self._dialect.delete_expired_key_sql(self._table), (dkey, now))
                            self._expirations += 1
                            rows = []
                        else:
                            cur = _keys._parse_int_bytes(_to_bytes(raw_val), key)
                            new_val = cur + delta
                            await self._driver.execute(
                                self._dialect.update_value_sql(self._table),
                                (str(new_val).encode("utf-8"), dkey),
                            )
                            return new_val, self._remaining_ttl(expires_at, now)
                    if self._default_ttl is not None and self._default_ttl <= 0:
                        return delta, None
                    new_expires_at = self._deadline_for_ttl(self._default_ttl, now)
                    await self._driver.execute(
                        self._dialect.insert_entry_sql(self._table),
                        (dkey, str(delta).encode("utf-8"), new_expires_at),
                    )
                    return delta, self._remaining_ttl(new_expires_at, now)
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        msg = f"Failed to increment key {key!r} after {_INCR_MAX_RETRIES} retries"
        raise RuntimeError(msg)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys`` in batched SQL queries."""
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return {}
        await self._ensure_schema()
        now = self._clock()
        found_map: dict[str, tuple[bytes, float | None]] = {}
        dkeys = [self._driver_key(key) for key in unique_keys]
        for start in range(0, len(dkeys), _BATCH_CHUNK_SIZE):
            chunk = dkeys[start : start + _BATCH_CHUNK_SIZE]
            rows = await self._driver.execute_tuples(
                self._dialect.select_many_sql(self._table, len(chunk)),
                tuple(chunk),
            )
            for row_key, row_val, row_exp in rows:
                expires_at = float(row_exp) if row_exp is not None else None
                found_map[str(row_key)] = (_to_bytes(row_val), expires_at)

        result: dict[str, bytes] = {}
        expired_dkeys: list[str] = []
        for key, dkey in zip(unique_keys, dkeys, strict=True):
            entry = found_map.get(dkey)
            if entry is None:
                self._misses += 1
                continue
            val, expires_at = entry
            if expires_at is not None and now >= expires_at:
                expired_dkeys.append(dkey)
                self._expirations += 1
                self._misses += 1
                continue
            self._hits += 1
            result[key] = val

        for start in range(0, len(expired_dkeys), _BATCH_CHUNK_SIZE):
            chunk = expired_dkeys[start : start + _BATCH_CHUNK_SIZE]
            await self._driver.execute(
                self._dialect.delete_many_expired_sql(self._table, len(chunk)),
                (*chunk, now),
            )
        return result

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` and return the count of live keys removed."""
        if not unique_keys:
            return 0
        await self._ensure_schema()
        now = self._clock()
        dkeys = [self._driver_key(key) for key in unique_keys]
        removed = 0
        async with self._driver.transaction():
            for start in range(0, len(dkeys), _BATCH_CHUNK_SIZE):
                chunk = dkeys[start : start + _BATCH_CHUNK_SIZE]
                expired = int(
                    await self._driver.execute(
                        self._dialect.delete_many_expired_sql(self._table, len(chunk)),
                        (*chunk, now),
                    )
                )
                self._expirations += expired
                removed += int(
                    await self._driver.execute(
                        self._dialect.delete_many_sql(self._table, len(chunk)),
                        tuple(chunk),
                    )
                )
        return removed

    async def delete_prefix(self, prefix: str) -> int:
        """Delete all live entries matching ``key_prefix + prefix`` and return the count removed."""
        await self._ensure_schema()
        pattern = self._like_pattern(prefix)
        now = self._clock()
        async with self._driver.transaction():
            expired = int(
                await self._driver.execute(self._dialect.delete_prefix_expired_sql(self._table), (pattern, now))
            )
            self._expirations += expired
            return int(await self._driver.execute(self._dialect.delete_prefix_sql(self._table), (pattern,)))

    async def clear(self) -> None:
        """Delete all KV entries and capped logs within this store's ``key_prefix`` namespace."""
        await self._ensure_schema()
        pattern = self._like_pattern("")
        async with self._driver.transaction():
            await self._driver.execute(self._dialect.delete_prefix_sql(self._table), (pattern,))
            await self._driver.execute(self._dialect.delete_capped_items_prefix_sql(self._items_table), (pattern,))
            await self._driver.execute(self._dialect.delete_capped_meta_prefix_sql(self._meta_table), (pattern,))

    async def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded SQL log at ``key`` and return its 1-based sequence."""
        del channel
        await self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        dkey = self._driver_key(key)
        for attempt in range(_INCR_MAX_RETRIES):
            now = self._clock()
            expires_at = self._deadline_for_ttl(effective_ttl, now)
            try:
                async with self._driver.transaction():
                    rows = await self._driver.execute_tuples(
                        self._dialect.select_capped_meta_sql(self._meta_table, for_update=True),
                        (dkey,),
                    )
                    if rows:
                        _last_seq, _old_maxlen, raw_exp = rows[0]
                        row_exp = float(raw_exp) if raw_exp is not None else None
                        if row_exp is not None and now >= row_exp:
                            await self._driver.execute(
                                self._dialect.delete_capped_items_sql(self._items_table), (dkey,)
                            )
                            await self._driver.execute(self._dialect.delete_capped_meta_sql(self._meta_table), (dkey,))
                            rows = []
                    if not rows:
                        new_seq = 1
                        await self._driver.execute(
                            self._dialect.insert_capped_meta_sql(self._meta_table),
                            (dkey, new_seq, maxlen, expires_at),
                        )
                    else:
                        new_seq = int(rows[0][0]) + 1
                        await self._driver.execute(
                            self._dialect.update_capped_meta_sql(self._meta_table),
                            (new_seq, maxlen, expires_at, dkey),
                        )
                    await self._driver.execute(
                        self._dialect.insert_capped_item_sql(self._items_table),
                        (dkey, new_seq, value),
                    )
                    cutoff = new_seq - maxlen
                    if cutoff >= 1:
                        await self._driver.execute(
                            self._dialect.trim_capped_items_sql(self._items_table),
                            (dkey, cutoff),
                        )
                    return new_seq
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        msg = f"Failed to append capped log {key!r} after {_INCR_MAX_RETRIES} retries"
        raise RuntimeError(msg)

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded SQL log at ``key``."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        rows = await self._driver.execute_tuples(
            self._dialect.select_capped_meta_sql(self._meta_table),
            (dkey,),
        )
        if not rows:
            return 0, []
        last_seq, _maxlen, raw_exp = rows[0]
        row_exp = float(raw_exp) if raw_exp is not None else None
        if row_exp is not None and self._clock() >= row_exp:
            async with self._driver.transaction():
                await self._driver.execute(self._dialect.delete_capped_items_sql(self._items_table), (dkey,))
                await self._driver.execute(self._dialect.delete_capped_meta_sql(self._meta_table), (dkey,))
            return 0, []
        item_rows = await self._driver.execute_tuples(
            self._dialect.select_capped_items_sql(self._items_table),
            (dkey,),
        )
        return int(last_seq), [_to_bytes(row[0]) for row in item_rows]

    async def delete_capped(self, key: str) -> bool:
        """Delete the bounded SQL log at ``key`` and return whether a live log existed."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        async with self._driver.transaction():
            rows = await self._driver.execute_tuples(
                self._dialect.select_capped_meta_sql(self._meta_table, for_update=True),
                (dkey,),
            )
            if not rows:
                return False
            raw_exp = rows[0][2]
            row_exp = float(raw_exp) if raw_exp is not None else None
            was_live = row_exp is None or now < row_exp
            await self._driver.execute(self._dialect.delete_capped_items_sql(self._items_table), (dkey,))
            await self._driver.execute(self._dialect.delete_capped_meta_sql(self._meta_table), (dkey,))
            return was_live

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        """Reject relay subscriptions on SQL cache stores."""
        del pattern
        raise ValueError("relay_listener requires a redis or valkey cache URL")

    def stats(self) -> CacheStats:
        """Return locally tracked SQL cache counters without performing asynchronous I/O."""
        return self._stats_snapshot(0)

    async def astats(self) -> CacheStats:
        """Return SQL cache counters including the live namespace entry count."""
        await self._ensure_schema()
        rows = await self._driver.execute_tuples(
            self._dialect.count_live_sql(self._table),
            (self._like_pattern(""), self._clock()),
        )
        size = int(rows[0][0]) if rows else 0
        return self._stats_snapshot(size)

    async def aclose(self) -> None:
        """Asynchronously close the owned SQL driver connection or pool."""
        if not self._owns_driver:
            return
        close_fn = getattr(self._driver, "aclose", None) or self._driver.close
        outcome = close_fn()
        if inspect.isawaitable(outcome):
            await outcome


def _build_async_sql_from_sync(
    sync_backend: _SyncSqlBackend,
    *,
    key_prefix: str,
    default_ttl: float | None,
    capacity: int,
    clock: "Callable[[], float]",
) -> _AsyncSqlBackend:
    """Create an ``_AsyncSqlBackend`` sharing or mirroring ``sync_backend``."""
    dialect = sync_backend.dialect
    sync_driver = sync_backend.driver
    owns_driver = True
    if dialect.name == "sqlite" and getattr(sync_driver, "is_in_memory", False):
        native_client = getattr(sync_driver, "_client", None)
        if native_client is not None:
            sqlite_mod = import_optional("vertebra.db.adapters.sqlite")
            if sqlite_mod is None:
                msg = "Failed to import vertebra.db.adapters.sqlite"
                raise ImportError(msg)
            async_driver = sqlite_mod.AsyncSQLiteDriver(sync_driver.config, _client=native_client.to_async())
            owns_driver = False
            return _AsyncSqlBackend(
                async_driver,
                dialect=dialect,
                table=sync_backend.table,
                key_prefix=key_prefix,
                default_ttl=default_ttl,
                capacity=capacity,
                clock=clock,
                owns_driver=owns_driver,
            )
    if dialect.name == "duckdb" and hasattr(sync_driver, "config") and sync_driver.config.resolved_path() == ":memory:":
        native_client = getattr(sync_driver, "_client", None)
        if native_client is not None:
            duckdb_mod = import_optional("vertebra.db.adapters.duckdb")
            if duckdb_mod is None:
                msg = "Failed to import vertebra.db.adapters.duckdb"
                raise ImportError(msg)
            async_driver = duckdb_mod.AsyncDuckDBDriver(sync_driver.config, _client=native_client.to_async())
            owns_driver = False
            return _AsyncSqlBackend(
                async_driver,
                dialect=dialect,
                table=sync_backend.table,
                key_prefix=key_prefix,
                default_ttl=default_ttl,
                capacity=capacity,
                clock=clock,
                owns_driver=owns_driver,
            )
    if not hasattr(sync_driver, "config"):
        msg = "Cannot derive an async SQL store from a sync SQL driver without config"
        raise ValueError(msg)
    spec = _SQL_ADAPTER_SPECS[dialect.name]
    mod = import_optional(spec.adapter_module)
    if mod is None:
        msg = f"Failed to import {spec.adapter_module}"
        raise ImportError(msg)
    async_driver = getattr(mod, spec.async_driver_name)(sync_driver.config)
    return _AsyncSqlBackend(
        async_driver,
        dialect=dialect,
        table=sync_backend.table,
        key_prefix=key_prefix,
        default_ttl=default_ttl,
        capacity=capacity,
        clock=clock,
        owns_driver=owns_driver,
    )
