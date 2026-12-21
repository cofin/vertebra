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
    "_open_sql_driver",
    "get_sql_dialect",
)

_BATCH_CHUNK_SIZE = 500
_INCR_MAX_RETRIES = 4
_ORACLE_IGNORED_DDL_CODES = ("ORA-00955", "00955", "ORA-01408", "01408")
_UNIQUE_ERROR_TOKENS = ("unique", "duplicate", "primary key", "constraint", "ora-00001", "23505", "2627", "2601")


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


def _adapter_spec(dialect: str, prefix: str) -> _SqlAdapterSpec:
    return _SqlAdapterSpec(
        dialect=dialect,
        native_module=f"vertebra.db.adapters.{dialect}._native",
        package=f"vertebra-core[{dialect}]",
        extra=dialect,
        adapter_module=f"vertebra.db.adapters.{dialect}",
        config_name=f"{prefix}Config",
        sync_driver_name=f"Sync{prefix}Driver",
        async_driver_name=f"Async{prefix}Driver",
    )


_SQLITE_SPEC = _adapter_spec("sqlite", "SQLite")
_POSTGRES_SPEC = _adapter_spec("postgres", "PostgreSQL")
_MYSQL_SPEC = _adapter_spec("mysql", "MySQL")
_MSSQL_SPEC = _adapter_spec("mssql", "MSSQL")
_ORACLE_SPEC = _adapter_spec("oracle", "Oracle")
_DUCKDB_SPEC = _adapter_spec("duckdb", "DuckDB")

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
        kv_cols = f"cache_key {self.key_type} PRIMARY KEY, cache_value {self.value_type} NOT NULL, expires_at {self.expires_type}"
        meta_cols = (
            f"cache_key {self.key_type} PRIMARY KEY, last_seq {self.int_type} NOT NULL, "
            f"maxlen {self.int_type} NOT NULL, expires_at {self.expires_type}"
        )
        items_cols = (
            f"cache_key {self.key_type} NOT NULL, seq {self.int_type} NOT NULL, "
            f"item_value {self.value_type} NOT NULL, PRIMARY KEY (cache_key, seq)"
        )
        if self.ddl_style == "mysql":
            return (
                f"CREATE TABLE IF NOT EXISTS {table} ({kv_cols}, INDEX {idx_kv} (expires_at))",
                f"CREATE TABLE IF NOT EXISTS {meta_table} ({meta_cols}, INDEX {idx_meta} (expires_at))",
                f"CREATE TABLE IF NOT EXISTS {items_table} ({items_cols})",
            )
        if self.ddl_style == "mssql":
            return (
                f"IF OBJECT_ID(N'{table}', N'U') IS NULL CREATE TABLE {table} ({kv_cols})",
                (
                    f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{idx_kv}' "
                    f"AND object_id = OBJECT_ID(N'{table}')) CREATE INDEX {idx_kv} ON {table} (expires_at)"
                ),
                f"IF OBJECT_ID(N'{meta_table}', N'U') IS NULL CREATE TABLE {meta_table} ({meta_cols})",
                (
                    f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{idx_meta}' "
                    f"AND object_id = OBJECT_ID(N'{meta_table}')) CREATE INDEX {idx_meta} ON {meta_table} (expires_at)"
                ),
                f"IF OBJECT_ID(N'{items_table}', N'U') IS NULL CREATE TABLE {items_table} ({items_cols})",
            )
        if self.ddl_style == "oracle":
            return (
                f"CREATE TABLE {table} ({kv_cols})",
                f"CREATE INDEX {idx_kv} ON {table} (expires_at)",
                f"CREATE TABLE {meta_table} ({meta_cols})",
                f"CREATE INDEX {idx_meta} ON {meta_table} (expires_at)",
                f"CREATE TABLE {items_table} ({items_cols})",
            )
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ({kv_cols})",
            f"CREATE INDEX IF NOT EXISTS {idx_kv} ON {table} (expires_at)",
            f"CREATE TABLE IF NOT EXISTS {meta_table} ({meta_cols})",
            f"CREATE INDEX IF NOT EXISTS {idx_meta} ON {meta_table} (expires_at)",
            f"CREATE TABLE IF NOT EXISTS {items_table} ({items_cols})",
        )

    def select_entry_sql(self, table: str, *, for_update: bool = False) -> str:
        """Return SQL selecting ``(cache_value, expires_at)`` for one key."""
        return self._select_locked_sql("cache_value, expires_at", table, for_update=for_update)

    def upsert_entry_sql(self, table: str) -> str:
        """Return dialect upsert SQL for ``(cache_key, cache_value, expires_at)``."""
        p1, p2, p3 = self.p(1), self.p(2), self.p(3)
        if self.upsert_style == "on_conflict":
            return (
                f"INSERT INTO {table} (cache_key, cache_value, expires_at) VALUES ({p1}, {p2}, {p3}) "
                "ON CONFLICT (cache_key) DO UPDATE SET "
                "cache_value = EXCLUDED.cache_value, expires_at = EXCLUDED.expires_at"
            )
        if self.upsert_style == "mysql":
            return (
                f"INSERT INTO {table} (cache_key, cache_value, expires_at) VALUES ({p1}, {p2}, {p3}) "
                "ON DUPLICATE KEY UPDATE cache_value = VALUES(cache_value), expires_at = VALUES(expires_at)"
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

    def delete_prefix_sql(self, table: str) -> str:
        """Return SQL deleting entries matching a ``LIKE ... ESCAPE`` prefix pattern."""
        return f"DELETE FROM {table} WHERE cache_key LIKE {self.p(1)} {self.like_escape}"

    def select_many_sql(self, table: str, count: int) -> str:
        return f"SELECT cache_key, cache_value, expires_at FROM {table} WHERE cache_key IN ({self.in_placeholders(1, count)})"

    def delete_many_sql(self, table: str, count: int) -> str:
        return f"DELETE FROM {table} WHERE cache_key IN ({self.in_placeholders(1, count)})"

    def delete_many_expired_sql(self, table: str, count: int) -> str:
        return (
            f"DELETE FROM {table} WHERE cache_key IN ({self.in_placeholders(1, count)}) "
            f"AND expires_at IS NOT NULL AND expires_at <= {self.p(count + 1)}"
        )

    def _select_locked_sql(self, cols: str, table: str, *, for_update: bool) -> str:
        if for_update and self.row_lock_mode == "mssql_updlock":
            return f"SELECT {cols} FROM {table} WITH (UPDLOCK, ROWLOCK) WHERE cache_key = {self.p(1)}"
        suffix = " FOR UPDATE" if (for_update and self.row_lock_mode == "for_update") else ""
        return f"SELECT {cols} FROM {table} WHERE cache_key = {self.p(1)}{suffix}"


_DIALECTS: dict[str, _SqlDialect] = {
    "sqlite": _SqlDialect(
        "sqlite",
        "qmark",
        "TEXT",
        "BLOB",
        "DOUBLE PRECISION",
        "INTEGER",
        "ESCAPE '\\'",
        "none",
        "standard",
        "on_conflict",
    ),
    "postgres": _SqlDialect(
        "postgres",
        "dollar",
        "TEXT",
        "BYTEA",
        "DOUBLE PRECISION",
        "BIGINT",
        "ESCAPE '\\'",
        "for_update",
        "standard",
        "on_conflict",
    ),
    "duckdb": _SqlDialect(
        "duckdb",
        "qmark",
        "VARCHAR",
        "BLOB",
        "DOUBLE PRECISION",
        "BIGINT",
        "ESCAPE '\\'",
        "none",
        "standard",
        "on_conflict",
    ),
    "mysql": _SqlDialect(
        "mysql",
        "qmark",
        "VARCHAR(512)",
        "LONGBLOB",
        "DOUBLE PRECISION",
        "BIGINT",
        "ESCAPE '\\\\'",
        "for_update",
        "mysql",
        "mysql",
    ),
    "mssql": _SqlDialect(
        "mssql",
        "at",
        "NVARCHAR(450)",
        "VARBINARY(MAX)",
        "FLOAT",
        "BIGINT",
        "ESCAPE N'\\'",
        "mssql_updlock",
        "mssql",
        "mssql",
    ),
    "oracle": _SqlDialect(
        "oracle",
        "colon",
        "VARCHAR2(512)",
        "BLOB",
        "BINARY_DOUBLE",
        "NUMBER(19)",
        "ESCAPE '\\'",
        "for_update",
        "oracle",
        "oracle",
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
        raise ValueError(f"Unsupported SQL cache dialect: {name!r}")
    return _DIALECTS[canonical]


def _open_sql_driver(scheme: str, url: str, *, is_async: bool) -> tuple[Any, _SqlDialect, str]:
    driver_url, table = _keys._parse_sql_url(url)
    spec = _SQL_ADAPTER_SPECS[scheme]
    ensure_module(spec.native_module, package=spec.package, extra=spec.extra)
    mod = import_optional(spec.adapter_module)
    if mod is None:
        raise ImportError(f"Failed to import {spec.adapter_module}")
    config = getattr(mod, spec.config_name).from_url(driver_url)
    driver_cls = getattr(mod, spec.async_driver_name if is_async else spec.sync_driver_name)
    return driver_cls(config), get_sql_dialect(spec.dialect), table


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
        "_sql_count_live",
        "_sql_del_expired",
        "_sql_del_items",
        "_sql_del_items_prefix",
        "_sql_del_key",
        "_sql_del_meta",
        "_sql_del_meta_prefix",
        "_sql_del_prefix",
        "_sql_del_prefix_expired",
        "_sql_ins_entry",
        "_sql_ins_item",
        "_sql_ins_meta",
        "_sql_sel_entry",
        "_sql_sel_entry_upd",
        "_sql_sel_items",
        "_sql_sel_meta",
        "_sql_sel_meta_upd",
        "_sql_trim_items",
        "_sql_upd_expiry",
        "_sql_upd_meta",
        "_sql_upd_value",
        "_sql_upd_value_live",
        "_sql_upsert",
        "_table",
    )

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
        validated_table = _keys._validate_sql_table(table)
        meta_table = f"{validated_table}_capped_meta"
        items_table = f"{validated_table}_capped_items"
        self._driver = driver
        self._dialect = dialect
        self._table = validated_table
        self._meta_table = meta_table
        self._items_table = items_table
        self._key_prefix = key_prefix
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._clock = clock
        self._owns_driver = owns_driver
        self._hits = 0
        self._misses = 0
        self._expirations = 0
        self._schema_ready = False
        p1, p2, p3, p4 = dialect.p(1), dialect.p(2), dialect.p(3), dialect.p(4)
        esc = dialect.like_escape
        self._sql_sel_entry = dialect.select_entry_sql(validated_table)
        self._sql_sel_entry_upd = dialect.select_entry_sql(validated_table, for_update=True)
        self._sql_upsert = dialect.upsert_entry_sql(validated_table)
        self._sql_ins_entry = (
            f"INSERT INTO {validated_table} (cache_key, cache_value, expires_at) VALUES ({p1}, {p2}, {p3})"
        )
        self._sql_upd_value = f"UPDATE {validated_table} SET cache_value = {p1} WHERE cache_key = {p2}"
        live_where = f"WHERE cache_key = {p2} AND (expires_at IS NULL OR expires_at > {p3})"
        if dialect.row_lock_mode == "none":
            self._sql_upd_value_live = (
                f"UPDATE {validated_table} SET cache_value = {p1} {live_where} AND cache_value = {p4}"
            )
        else:
            self._sql_upd_value_live = f"UPDATE {validated_table} SET cache_value = {p1} {live_where}"
        self._sql_upd_expiry = f"UPDATE {validated_table} SET expires_at = {p1} WHERE cache_key = {p2}"
        self._sql_del_key = f"DELETE FROM {validated_table} WHERE cache_key = {p1}"
        self._sql_del_expired = (
            f"DELETE FROM {validated_table} WHERE cache_key = {p1} AND expires_at IS NOT NULL AND expires_at <= {p2}"
        )
        self._sql_del_prefix = dialect.delete_prefix_sql(validated_table)
        self._sql_del_prefix_expired = f"{self._sql_del_prefix} AND expires_at IS NOT NULL AND expires_at <= {p2}"
        self._sql_count_live = f"SELECT COUNT(*) FROM {validated_table} WHERE cache_key LIKE {p1} {esc} AND (expires_at IS NULL OR expires_at > {p2})"
        self._sql_sel_meta = dialect._select_locked_sql("last_seq, maxlen, expires_at", meta_table, for_update=False)
        self._sql_sel_meta_upd = dialect._select_locked_sql("last_seq, maxlen, expires_at", meta_table, for_update=True)
        self._sql_ins_meta = (
            f"INSERT INTO {meta_table} (cache_key, last_seq, maxlen, expires_at) VALUES ({p1}, {p2}, {p3}, {p4})"
        )
        self._sql_upd_meta = (
            f"UPDATE {meta_table} SET last_seq = {p1}, maxlen = {p2}, expires_at = {p3} WHERE cache_key = {p4}"
        )
        self._sql_del_meta = f"DELETE FROM {meta_table} WHERE cache_key = {p1}"
        self._sql_del_meta_prefix = dialect.delete_prefix_sql(meta_table)
        self._sql_ins_item = f"INSERT INTO {items_table} (cache_key, seq, item_value) VALUES ({p1}, {p2}, {p3})"
        self._sql_sel_items = f"SELECT item_value FROM {items_table} WHERE cache_key = {p1} ORDER BY seq ASC"
        self._sql_trim_items = f"DELETE FROM {items_table} WHERE cache_key = {p1} AND seq <= {p2}"
        self._sql_del_items = f"DELETE FROM {items_table} WHERE cache_key = {p1}"
        self._sql_del_items_prefix = dialect.delete_prefix_sql(items_table)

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

    def _record_get(self, hit: tuple[bytes, float | None] | None) -> bytes | None:
        if hit is None:
            self._misses += 1
            return None
        self._hits += 1
        return hit[0]

    def _record_get_with_ttl(self, hit: tuple[bytes, float | None] | None) -> tuple[bytes, float | None] | None:
        if hit is None:
            self._misses += 1
            return None
        self._hits += 1
        return hit[0], self._remaining_ttl(hit[1], self._clock())

    def _partition_get_many(
        self,
        unique_keys: list[str],
        dkeys: list[str],
        found_map: dict[str, tuple[bytes, float | None]],
        now: float,
    ) -> tuple[dict[str, bytes], list[str]]:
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
        return result, expired_dkeys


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

    def get(self, key: str) -> bytes | None:
        """Retrieve live cached bytes for ``key`` from SQL storage."""
        return self._record_get(self._fetch_live(key))

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve ``(value, remaining_ttl)`` for ``key`` from SQL storage."""
        return self._record_get_with_ttl(self._fetch_live(key))

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Upsert ``value`` under ``key`` with optional TTL."""
        self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            self.delete(key)
            return
        expires_at = self._deadline_for_ttl(effective_ttl, self._clock())
        self._driver.execute(self._sql_upsert, (self._driver_key(key), value, expires_at))

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Atomically insert ``value`` only when ``key`` is absent or expired."""
        self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            return not self.has(key)
        dkey = self._driver_key(key)
        now = self._clock()
        expires_at = self._deadline_for_ttl(effective_ttl, now)
        try:
            with self._driver.transaction():
                expired_removed = int(self._driver.execute(self._sql_del_expired, (dkey, now)))
                self._driver.execute(self._sql_ins_entry, (dkey, value, expires_at))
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
            expired = int(self._driver.execute(self._sql_del_expired, (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            return int(self._driver.execute(self._sql_del_key, (dkey,))) > 0

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists in SQL storage and has not expired."""
        return self._fetch_live(key) is not None

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or clear the expiration timestamp for a live entry at ``key``."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        with self._driver.transaction():
            expired = int(self._driver.execute(self._sql_del_expired, (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            if effective_ttl is not None and effective_ttl <= 0:
                return int(self._driver.execute(self._sql_del_key, (dkey,))) > 0
            return (
                int(self._driver.execute(self._sql_upd_expiry, (self._deadline_for_ttl(effective_ttl, now), dkey))) > 0
            )

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Atomically increment integer bytes at ``key`` and return ``(new_val, remaining_ttl)``."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        for attempt in range(_INCR_MAX_RETRIES):
            now = self._clock()
            try:
                with self._driver.transaction():
                    rows = self._driver.execute_tuples(self._sql_sel_entry_upd, (dkey,))
                    if rows:
                        raw_val, raw_exp = rows[0]
                        expires_at = float(raw_exp) if raw_exp is not None else None
                        if expires_at is not None and now >= expires_at:
                            self._driver.execute(self._sql_del_expired, (dkey, now))
                            self._expirations += 1
                        else:
                            new_val = _keys._parse_int_bytes(_to_bytes(raw_val), key) + delta
                            self._driver.execute(self._sql_upd_value, (str(new_val).encode("utf-8"), dkey))
                            return new_val, self._remaining_ttl(expires_at, now)
                    if self._default_ttl is not None and self._default_ttl <= 0:
                        return delta, None
                    new_expires_at = self._deadline_for_ttl(self._default_ttl, now)
                    self._driver.execute(self._sql_ins_entry, (dkey, str(delta).encode("utf-8"), new_expires_at))
                    return delta, self._remaining_ttl(new_expires_at, now)
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        raise RuntimeError(f"Failed to increment key {key!r} after {_INCR_MAX_RETRIES} retries")

    def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        """Atomically increment an existing live integer entry at ``key`` without inserting missing keys."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        use_cas = self._dialect.row_lock_mode == "none"
        for _ in range(_INCR_MAX_RETRIES):
            now = self._clock()
            with self._driver.transaction():
                if use_cas and delta != 0:
                    expired = int(self._driver.execute(self._sql_del_expired, (dkey, now)))
                    if expired > 0:
                        self._expirations += expired
                        return None
                rows = self._driver.execute_tuples(self._sql_sel_entry_upd, (dkey,))
                if not rows:
                    return None
                raw_val, raw_exp = rows[0]
                expires_at = float(raw_exp) if raw_exp is not None else None
                if expires_at is not None and now >= expires_at:
                    expired = int(self._driver.execute(self._sql_del_expired, (dkey, now)))
                    if expired > 0:
                        self._expirations += expired
                    return None
                raw_bytes = _to_bytes(raw_val)
                current = _keys._parse_int_bytes(raw_bytes, key)
                if delta == 0:
                    return current, self._remaining_ttl(expires_at, now)
                new_val = current + delta
                encoded = str(new_val).encode("utf-8")
                params: tuple[Any, ...] = (encoded, dkey, now, raw_bytes) if use_cas else (encoded, dkey, now)
                updated = int(self._driver.execute(self._sql_upd_value_live, params))
                if updated == 0:
                    if use_cas:
                        continue
                    return None
                return new_val, self._remaining_ttl(expires_at, now)
        raise RuntimeError(f"Failed to increment key {key!r} after {_INCR_MAX_RETRIES} retries")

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
            rows = self._driver.execute_tuples(self._dialect.select_many_sql(self._table, len(chunk)), tuple(chunk))
            for row_key, row_val, row_exp in rows:
                found_map[str(row_key)] = (_to_bytes(row_val), float(row_exp) if row_exp is not None else None)
        result, expired_dkeys = self._partition_get_many(unique_keys, dkeys, found_map, now)
        for start in range(0, len(expired_dkeys), _BATCH_CHUNK_SIZE):
            chunk = expired_dkeys[start : start + _BATCH_CHUNK_SIZE]
            self._driver.execute(self._dialect.delete_many_expired_sql(self._table, len(chunk)), (*chunk, now))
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
                    self._driver.execute(self._dialect.delete_many_expired_sql(self._table, len(chunk)), (*chunk, now))
                )
                if expired > 0:
                    self._expirations += expired
                removed += int(
                    self._driver.execute(self._dialect.delete_many_sql(self._table, len(chunk)), tuple(chunk))
                )
        return removed

    def delete_prefix(self, prefix: str) -> int:
        """Delete all live entries matching ``key_prefix + prefix`` and return the count removed."""
        self._ensure_schema()
        pattern = self._like_pattern(prefix)
        now = self._clock()
        with self._driver.transaction():
            expired = int(self._driver.execute(self._sql_del_prefix_expired, (pattern, now)))
            if expired > 0:
                self._expirations += expired
            return int(self._driver.execute(self._sql_del_prefix, (pattern,)))

    def clear(self) -> None:
        """Delete all KV entries and capped logs within this store's ``key_prefix`` namespace."""
        self._ensure_schema()
        pattern = self._like_pattern("")
        with self._driver.transaction():
            self._driver.execute(self._sql_del_prefix, (pattern,))
            self._driver.execute(self._sql_del_items_prefix, (pattern,))
            self._driver.execute(self._sql_del_meta_prefix, (pattern,))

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
                    rows = self._driver.execute_tuples(self._sql_sel_meta_upd, (dkey,))
                    if rows:
                        raw_exp = rows[0][2]
                        if raw_exp is not None and now >= float(raw_exp):
                            self._driver.execute(self._sql_del_items, (dkey,))
                            self._driver.execute(self._sql_del_meta, (dkey,))
                            rows = []
                    if not rows:
                        new_seq = 1
                        self._driver.execute(self._sql_ins_meta, (dkey, new_seq, maxlen, expires_at))
                    else:
                        new_seq = int(rows[0][0]) + 1
                        self._driver.execute(self._sql_upd_meta, (new_seq, maxlen, expires_at, dkey))
                    self._driver.execute(self._sql_ins_item, (dkey, new_seq, value))
                    if (cutoff := new_seq - maxlen) >= 1:
                        self._driver.execute(self._sql_trim_items, (dkey, cutoff))
                    return new_seq
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        raise RuntimeError(f"Failed to append capped log {key!r} after {_INCR_MAX_RETRIES} retries")

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded SQL log at ``key``."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        rows = self._driver.execute_tuples(self._sql_sel_meta, (dkey,))
        if not rows:
            return 0, []
        last_seq, _maxlen, raw_exp = rows[0]
        if raw_exp is not None and self._clock() >= float(raw_exp):
            with self._driver.transaction():
                self._driver.execute(self._sql_del_items, (dkey,))
                self._driver.execute(self._sql_del_meta, (dkey,))
            return 0, []
        item_rows = self._driver.execute_tuples(self._sql_sel_items, (dkey,))
        return int(last_seq), [_to_bytes(row[0]) for row in item_rows]

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded SQL log at ``key`` and return whether a live log existed."""
        self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        with self._driver.transaction():
            rows = self._driver.execute_tuples(self._sql_sel_meta_upd, (dkey,))
            if not rows:
                return False
            raw_exp = rows[0][2]
            was_live = raw_exp is None or now < float(raw_exp)
            self._driver.execute(self._sql_del_items, (dkey,))
            self._driver.execute(self._sql_del_meta, (dkey,))
            return was_live

    def stats(self) -> CacheStats:
        """Return a snapshot of SQL cache counters including live namespace entry count."""
        self._ensure_schema()
        rows = self._driver.execute_tuples(self._sql_count_live, (self._like_pattern(""), self._clock()))
        return self._stats_snapshot(int(rows[0][0]) if rows else 0)

    def close(self) -> None:
        """Close the owned SQL driver connection or pool."""
        if self._owns_driver:
            self._driver.close()

    def _ensure_schema(self) -> None:
        if not self._schema_ready:
            self._ensure_schema_locked()

    def _ensure_schema_locked(self) -> None:
        with self._schema_lock:
            if self._schema_ready:
                return
            if self._owns_driver and callable(connect_fn := getattr(self._driver, "connect", None)):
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
        rows = self._driver.execute_tuples(self._sql_sel_entry, (dkey,))
        if not rows:
            return None
        raw_val, raw_exp = rows[0]
        expires_at = float(raw_exp) if raw_exp is not None else None
        now = self._clock()
        if expires_at is not None and now >= expires_at:
            self._driver.execute(self._sql_del_expired, (dkey, now))
            self._expirations += 1
            return None
        return _to_bytes(raw_val), expires_at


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

    async def remaining_ttl(self, key: str) -> float | None:
        """Return the remaining lifetime in seconds for ``key`` without updating hit/miss stats."""
        hit = await self._fetch_live(key)
        return None if hit is None else self._remaining_ttl(hit[1], self._clock())

    async def get(self, key: str) -> bytes | None:
        """Retrieve live cached bytes for ``key`` from SQL storage."""
        return self._record_get(await self._fetch_live(key))

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve ``(value, remaining_ttl)`` for ``key`` from SQL storage."""
        return self._record_get_with_ttl(await self._fetch_live(key))

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Upsert ``value`` under ``key`` with optional TTL."""
        await self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            await self.delete(key)
            return
        expires_at = self._deadline_for_ttl(effective_ttl, self._clock())
        await self._driver.execute(self._sql_upsert, (self._driver_key(key), value, expires_at))

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Atomically insert ``value`` only when ``key`` is absent or expired."""
        await self._ensure_schema()
        if effective_ttl is not None and effective_ttl <= 0:
            return not await self.has(key)
        dkey = self._driver_key(key)
        now = self._clock()
        expires_at = self._deadline_for_ttl(effective_ttl, now)
        try:
            async with self._driver.transaction():
                expired_removed = int(await self._driver.execute(self._sql_del_expired, (dkey, now)))
                await self._driver.execute(self._sql_ins_entry, (dkey, value, expires_at))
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
            expired = int(await self._driver.execute(self._sql_del_expired, (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            return int(await self._driver.execute(self._sql_del_key, (dkey,))) > 0

    async def has(self, key: str) -> bool:
        """Return True if ``key`` exists in SQL storage and has not expired."""
        return await self._fetch_live(key) is not None

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or clear the expiration timestamp for a live entry at ``key``."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        async with self._driver.transaction():
            expired = int(await self._driver.execute(self._sql_del_expired, (dkey, now)))
            if expired > 0:
                self._expirations += expired
                return False
            if effective_ttl is not None and effective_ttl <= 0:
                return int(await self._driver.execute(self._sql_del_key, (dkey,))) > 0
            return (
                int(
                    await self._driver.execute(self._sql_upd_expiry, (self._deadline_for_ttl(effective_ttl, now), dkey))
                )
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
                    rows = await self._driver.execute_tuples(self._sql_sel_entry_upd, (dkey,))
                    if rows:
                        raw_val, raw_exp = rows[0]
                        expires_at = float(raw_exp) if raw_exp is not None else None
                        if expires_at is not None and now >= expires_at:
                            await self._driver.execute(self._sql_del_expired, (dkey, now))
                            self._expirations += 1
                        else:
                            new_val = _keys._parse_int_bytes(_to_bytes(raw_val), key) + delta
                            await self._driver.execute(self._sql_upd_value, (str(new_val).encode("utf-8"), dkey))
                            return new_val, self._remaining_ttl(expires_at, now)
                    if self._default_ttl is not None and self._default_ttl <= 0:
                        return delta, None
                    new_expires_at = self._deadline_for_ttl(self._default_ttl, now)
                    await self._driver.execute(self._sql_ins_entry, (dkey, str(delta).encode("utf-8"), new_expires_at))
                    return delta, self._remaining_ttl(new_expires_at, now)
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        raise RuntimeError(f"Failed to increment key {key!r} after {_INCR_MAX_RETRIES} retries")

    async def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        """Atomically increment an existing live integer entry at ``key`` without inserting missing keys."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        use_cas = self._dialect.row_lock_mode == "none"
        for _ in range(_INCR_MAX_RETRIES):
            now = self._clock()
            async with self._driver.transaction():
                if use_cas and delta != 0:
                    expired = int(await self._driver.execute(self._sql_del_expired, (dkey, now)))
                    if expired > 0:
                        self._expirations += expired
                        return None
                rows = await self._driver.execute_tuples(self._sql_sel_entry_upd, (dkey,))
                if not rows:
                    return None
                raw_val, raw_exp = rows[0]
                expires_at = float(raw_exp) if raw_exp is not None else None
                if expires_at is not None and now >= expires_at:
                    expired = int(await self._driver.execute(self._sql_del_expired, (dkey, now)))
                    if expired > 0:
                        self._expirations += expired
                    return None
                raw_bytes = _to_bytes(raw_val)
                current = _keys._parse_int_bytes(raw_bytes, key)
                if delta == 0:
                    return current, self._remaining_ttl(expires_at, now)
                new_val = current + delta
                encoded = str(new_val).encode("utf-8")
                params: tuple[Any, ...] = (encoded, dkey, now, raw_bytes) if use_cas else (encoded, dkey, now)
                updated = int(await self._driver.execute(self._sql_upd_value_live, params))
                if updated == 0:
                    if use_cas:
                        continue
                    return None
                return new_val, self._remaining_ttl(expires_at, now)
        raise RuntimeError(f"Failed to increment key {key!r} after {_INCR_MAX_RETRIES} retries")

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
                self._dialect.select_many_sql(self._table, len(chunk)), tuple(chunk)
            )
            for row_key, row_val, row_exp in rows:
                found_map[str(row_key)] = (_to_bytes(row_val), float(row_exp) if row_exp is not None else None)
        result, expired_dkeys = self._partition_get_many(unique_keys, dkeys, found_map, now)
        for start in range(0, len(expired_dkeys), _BATCH_CHUNK_SIZE):
            chunk = expired_dkeys[start : start + _BATCH_CHUNK_SIZE]
            await self._driver.execute(self._dialect.delete_many_expired_sql(self._table, len(chunk)), (*chunk, now))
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
                        self._dialect.delete_many_expired_sql(self._table, len(chunk)), (*chunk, now)
                    )
                )
                if expired > 0:
                    self._expirations += expired
                removed += int(
                    await self._driver.execute(self._dialect.delete_many_sql(self._table, len(chunk)), tuple(chunk))
                )
        return removed

    async def delete_prefix(self, prefix: str) -> int:
        """Delete all live entries matching ``key_prefix + prefix`` and return the count removed."""
        await self._ensure_schema()
        pattern = self._like_pattern(prefix)
        now = self._clock()
        async with self._driver.transaction():
            expired = int(await self._driver.execute(self._sql_del_prefix_expired, (pattern, now)))
            if expired > 0:
                self._expirations += expired
            return int(await self._driver.execute(self._sql_del_prefix, (pattern,)))

    async def clear(self) -> None:
        """Delete all KV entries and capped logs within this store's ``key_prefix`` namespace."""
        await self._ensure_schema()
        pattern = self._like_pattern("")
        async with self._driver.transaction():
            await self._driver.execute(self._sql_del_prefix, (pattern,))
            await self._driver.execute(self._sql_del_items_prefix, (pattern,))
            await self._driver.execute(self._sql_del_meta_prefix, (pattern,))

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
                    rows = await self._driver.execute_tuples(self._sql_sel_meta_upd, (dkey,))
                    if rows:
                        raw_exp = rows[0][2]
                        if raw_exp is not None and now >= float(raw_exp):
                            await self._driver.execute(self._sql_del_items, (dkey,))
                            await self._driver.execute(self._sql_del_meta, (dkey,))
                            rows = []
                    if not rows:
                        new_seq = 1
                        await self._driver.execute(self._sql_ins_meta, (dkey, new_seq, maxlen, expires_at))
                    else:
                        new_seq = int(rows[0][0]) + 1
                        await self._driver.execute(self._sql_upd_meta, (new_seq, maxlen, expires_at, dkey))
                    await self._driver.execute(self._sql_ins_item, (dkey, new_seq, value))
                    if (cutoff := new_seq - maxlen) >= 1:
                        await self._driver.execute(self._sql_trim_items, (dkey, cutoff))
                    return new_seq
            except Exception as exc:
                if _is_unique_violation(exc) and attempt + 1 < _INCR_MAX_RETRIES:
                    continue
                raise
        raise RuntimeError(f"Failed to append capped log {key!r} after {_INCR_MAX_RETRIES} retries")

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded SQL log at ``key``."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        rows = await self._driver.execute_tuples(self._sql_sel_meta, (dkey,))
        if not rows:
            return 0, []
        last_seq, _maxlen, raw_exp = rows[0]
        if raw_exp is not None and self._clock() >= float(raw_exp):
            async with self._driver.transaction():
                await self._driver.execute(self._sql_del_items, (dkey,))
                await self._driver.execute(self._sql_del_meta, (dkey,))
            return 0, []
        item_rows = await self._driver.execute_tuples(self._sql_sel_items, (dkey,))
        return int(last_seq), [_to_bytes(row[0]) for row in item_rows]

    async def delete_capped(self, key: str) -> bool:
        """Delete the bounded SQL log at ``key`` and return whether a live log existed."""
        await self._ensure_schema()
        dkey = self._driver_key(key)
        now = self._clock()
        async with self._driver.transaction():
            rows = await self._driver.execute_tuples(self._sql_sel_meta_upd, (dkey,))
            if not rows:
                return False
            raw_exp = rows[0][2]
            was_live = raw_exp is None or now < float(raw_exp)
            await self._driver.execute(self._sql_del_items, (dkey,))
            await self._driver.execute(self._sql_del_meta, (dkey,))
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
        rows = await self._driver.execute_tuples(self._sql_count_live, (self._like_pattern(""), self._clock()))
        return self._stats_snapshot(int(rows[0][0]) if rows else 0)

    async def aclose(self) -> None:
        """Asynchronously close the owned SQL driver connection or pool."""
        if not self._owns_driver:
            return
        close_fn = getattr(self._driver, "aclose", None) or self._driver.close
        outcome = close_fn()
        if inspect.isawaitable(outcome):
            await outcome

    async def _ensure_schema(self) -> None:
        if not self._schema_ready:
            await self._ensure_schema_locked()

    async def _ensure_schema_locked(self) -> None:
        if self._schema_lock is None:
            self._schema_lock = asyncio.Lock()
        async with self._schema_lock:
            if self._schema_ready:
                return
            if self._owns_driver and callable(connect_fn := getattr(self._driver, "connect", None)):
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
        rows = await self._driver.execute_tuples(self._sql_sel_entry, (dkey,))
        if not rows:
            return None
        raw_val, raw_exp = rows[0]
        expires_at = float(raw_exp) if raw_exp is not None else None
        now = self._clock()
        if expires_at is not None and now >= expires_at:
            await self._driver.execute(self._sql_del_expired, (dkey, now))
            self._expirations += 1
            return None
        return _to_bytes(raw_val), expires_at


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
    spec = _SQL_ADAPTER_SPECS[dialect.name]
    is_shared_memory = (dialect.name == "sqlite" and getattr(sync_driver, "is_in_memory", False)) or (
        dialect.name == "duckdb" and hasattr(sync_driver, "config") and sync_driver.config.resolved_path() == ":memory:"
    )
    native_client = getattr(sync_driver, "_client", None) if is_shared_memory else None
    if native_client is None and not hasattr(sync_driver, "config"):
        raise ValueError("Cannot derive an async SQL store from a sync SQL driver without config")
    mod = import_optional(spec.adapter_module)
    if mod is None:
        raise ImportError(f"Failed to import {spec.adapter_module}")
    async_driver_cls = getattr(mod, spec.async_driver_name)
    if native_client is not None:
        async_driver = async_driver_cls(sync_driver.config, _client=native_client.to_async())
        owns_driver = False
    else:
        async_driver = async_driver_cls(sync_driver.config)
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
