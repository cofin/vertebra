"""Standalone SQLSpec-backed key-value store with dialect-aware DDL and TTL expiration."""

import functools
import inspect
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Self

import anyio

from vertebra.framework.store_utils import (
    calculate_expires_at,
    coerce_bytes,
    ensure_utc,
    register_with_litestar_store,
    validate_ttl_seconds,
    value_to_bytes,
)
from vertebra.framework.stores import register_store_factory
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import validate_identifier

__all__ = ("SQLSpecStore",)

type SQLSpecStoreDialect = Literal["sqlite", "postgres", "oracle", "spanner", "spangres", "mysql", "standard"]


class SQLSpecStore:
    """Standalone key-value store executing over any sync or async SQLSpec config without Litestar."""

    __slots__ = ("_config", "_dialect", "_is_async", "_supports_spanner_session_kwargs", "_table_name")

    def __init__(self, config: Any, *, table_name: str = "vertebra_kv_store") -> None:
        """Initialize the SQLSpec key-value store for a sync or async SQLSpec configuration."""
        ensure_module("sqlspec", package="sqlspec", install_package="sqlspec")
        register_with_litestar_store(SQLSpecStore)
        self._table_name = validate_identifier(table_name, "table_name", allow_dots=True, allow_hyphens=False)
        self._config = config
        self._is_async = bool(getattr(config, "is_async", False))
        self._dialect: SQLSpecStoreDialect = _resolve_dialect(config)
        self._supports_spanner_session_kwargs = self._dialect in {"spanner", "spangres"} and _accepts_session_kwargs(
            config
        )

    @property
    def config(self) -> Any:
        """Underlying SQLSpec configuration instance."""
        return self._config

    @property
    def table_name(self) -> str:
        """Validated SQL table name storing key-value entries."""
        return self._table_name

    @property
    def dialect(self) -> SQLSpecStoreDialect:
        """Normalized SQL dialect used for DDL and query generation."""
        return self._dialect

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return the store instance."""
        return self

    async def __aexit__(
        self,
        exc_type: object,
        exc_val: object,
        exc_tb: object,
    ) -> None:
        """Exit the async context manager and release store hooks."""
        _ = (exc_type, exc_val, exc_tb)
        await self.aclose()

    def ddl(self) -> tuple[str, ...]:
        """Return idempotent CREATE TABLE and index DDL statements for the resolved dialect."""
        table = self._table_name
        idx = self._index_name()
        if self._dialect == "sqlite":
            qualified_idx = self._qualified_index_name()
            bare_table = table.rpartition(".")[2] if "." in table else table
            return (
                f'CREATE TABLE IF NOT EXISTS {table} ("key" TEXT PRIMARY KEY, value BLOB NOT NULL, expires_at REAL)',
                f"CREATE INDEX IF NOT EXISTS {qualified_idx} ON {bare_table} (expires_at) WHERE expires_at IS NOT NULL",
            )
        if self._dialect == "postgres":
            return (
                f"CREATE TABLE IF NOT EXISTS {table} (key VARCHAR(255) PRIMARY KEY, value BYTEA NOT NULL, expires_at TIMESTAMPTZ)",
                f"CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at) WHERE expires_at IS NOT NULL",
            )
        if self._dialect == "oracle":
            table_sql = _escape_oracle_literal(
                f"CREATE TABLE {table} (key VARCHAR2(255) PRIMARY KEY, value BLOB NOT NULL, expires_at TIMESTAMP WITH TIME ZONE)"
            )
            index_sql = _escape_oracle_literal(f"CREATE INDEX {idx} ON {table} (expires_at)")
            return (
                (
                    "BEGIN\n"
                    f"    EXECUTE IMMEDIATE '{table_sql}';\n"
                    "EXCEPTION\n"
                    "    WHEN OTHERS THEN IF SQLCODE != -955 THEN RAISE; END IF;\n"
                    "END;"
                ),
                (
                    "BEGIN\n"
                    f"    EXECUTE IMMEDIATE '{index_sql}';\n"
                    "EXCEPTION\n"
                    "    WHEN OTHERS THEN IF SQLCODE NOT IN (-955, -1408) THEN RAISE; END IF;\n"
                    "END;"
                ),
            )
        if self._dialect == "spanner":
            return (
                (
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    "key STRING(255) NOT NULL, "
                    "value BYTES(MAX) NOT NULL, "
                    "expires_at TIMESTAMP"
                    ") PRIMARY KEY (key), "
                    "ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 0 DAY))"
                ),
                f"CREATE NULL_FILTERED INDEX IF NOT EXISTS {idx} ON {table} (expires_at)",
            )
        if self._dialect == "spangres":
            return (
                (
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    "key VARCHAR(255) NOT NULL, "
                    "value BYTEA NOT NULL, "
                    "expires_at TIMESTAMPTZ, "
                    "PRIMARY KEY (key)"
                    ") TTL INTERVAL '0 days' ON expires_at"
                ),
                f"CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at) WHERE expires_at IS NOT NULL",
            )
        if self._dialect == "mysql":
            return (
                (
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    "`key` VARCHAR(255) PRIMARY KEY, "
                    "value LONGBLOB NOT NULL, "
                    "expires_at DATETIME(6), "
                    f"INDEX {idx} (expires_at)"
                    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
                ),
            )
        return (
            f'CREATE TABLE IF NOT EXISTS {table} ("key" VARCHAR(255) PRIMARY KEY, value BLOB NOT NULL, expires_at TIMESTAMP)',
            f"CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at)",
        )

    def drop_ddl(self) -> tuple[str, ...]:
        """Return idempotent DROP INDEX and DROP TABLE statements for the resolved dialect."""
        table = self._table_name
        idx = self._qualified_index_name()
        if self._dialect == "oracle":
            idx_sql = _escape_oracle_literal(f"DROP INDEX {idx}")
            table_sql = _escape_oracle_literal(f"DROP TABLE {table}")
            return (
                (
                    "BEGIN\n"
                    f"    EXECUTE IMMEDIATE '{idx_sql}';\n"
                    "EXCEPTION\n"
                    "    WHEN OTHERS THEN IF SQLCODE != -1418 THEN RAISE; END IF;\n"
                    "END;"
                ),
                (
                    "BEGIN\n"
                    f"    EXECUTE IMMEDIATE '{table_sql}';\n"
                    "EXCEPTION\n"
                    "    WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF;\n"
                    "END;"
                ),
            )
        if self._dialect == "mysql":
            return (f"DROP TABLE IF EXISTS {table}",)
        return (
            f"DROP INDEX IF EXISTS {idx}",
            f"DROP TABLE IF EXISTS {table}",
        )

    async def create_table(self) -> None:
        """Execute dialect DDL statements to create the key-value table and expiration index."""
        if not self._is_async:
            await anyio.to_thread.run_sync(self._create_table_sync)
            return
        async with self._config.provide_session(**self._ddl_session_kwargs()) as driver:
            for statement in self.ddl():
                await driver.execute(statement)
            await self._commit_async(driver)

    async def drop_table(self) -> None:
        """Execute dialect DDL statements to drop the expiration index and key-value table."""
        if not self._is_async:
            await anyio.to_thread.run_sync(self._drop_table_sync)
            return
        async with self._config.provide_session(**self._ddl_session_kwargs()) as driver:
            for statement in self.drop_ddl():
                await driver.execute(statement)
            await self._commit_async(driver)

    async def get(self, key: str, renew_for: int | float | timedelta | None = None) -> bytes | None:
        """Retrieve value bytes for an unexpired key, optionally sliding its expiration timestamp."""
        if renew_for is not None:
            validate_ttl_seconds(renew_for, param_name="renew_for")
        if not self._is_async:
            return await anyio.to_thread.run_sync(self._get_sync, key, renew_for)
        now = datetime.now(UTC)
        select_sql, select_params = self._get_query(key, now)
        session_kwargs = self._write_session_kwargs() if renew_for is not None else self._read_session_kwargs()
        async with self._config.provide_session(**session_kwargs) as driver:
            row = await driver.select_one_or_none(select_sql, *select_params)
            if row is None:
                return None
            expires_dt = ensure_utc(_row_value(row, "expires_at", 1))
            if expires_dt is not None and expires_dt <= now:
                return None
            if renew_for is not None:
                new_expires = calculate_expires_at(renew_for, now, param_name="renew_for")
                renew_sql, renew_params = self._renew_query(key, self._encode_expires_at(new_expires), now)
                await driver.execute(renew_sql, *renew_params)
                await self._commit_async(driver)
            return coerce_bytes(_row_value(row, "value", 0))

    async def set(self, key: str, value: str | bytes, expires_in: int | float | timedelta | None = None) -> None:
        """Insert or update a key-value entry with optional TTL expiration."""
        payload = value_to_bytes(value)
        expires_at = self._encode_expires_at(calculate_expires_at(expires_in))
        if not self._is_async:
            await anyio.to_thread.run_sync(self._set_sync, key, payload, expires_at)
            return
        sql, params = self._set_query(key, payload, expires_at)
        async with self._config.provide_session(**self._write_session_kwargs()) as driver:
            await driver.execute(sql, *params)
            await self._commit_async(driver)

    async def set_if_absent(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | float | timedelta | None = None,
    ) -> bool:
        """Atomically insert or replace an expired key-value entry, returning True when claimed.

        Args:
            key: Logical key within the table.
            value: String or byte payload to store.
            expires_in: Optional positive TTL duration in seconds or as a ``timedelta``.

        Returns:
            True if the key was absent or expired and the value was stored, False otherwise.
        """
        payload = value_to_bytes(value)
        now = datetime.now(UTC)
        expires_at = self._encode_expires_at(calculate_expires_at(expires_in, now))
        if not self._is_async:
            return await anyio.to_thread.run_sync(self._set_if_absent_sync, key, payload, expires_at, now)
        statements = self._set_if_absent_queries(key, payload, expires_at, now)
        async with self._config.provide_session(**self._write_session_kwargs()) as driver:
            result: Any = None
            for sql, params in statements:
                result = await driver.execute(sql, *params)
            await self._commit_async(driver)
        return _extract_row_count(result) > 0

    async def delete(self, key: str) -> None:
        """Delete the entry associated with ``key`` if present."""
        if not self._is_async:
            await anyio.to_thread.run_sync(self._delete_sync, key)
            return
        sql, params = self._delete_query(key)
        async with self._config.provide_session(**self._write_session_kwargs()) as driver:
            await driver.execute(sql, *params)
            await self._commit_async(driver)

    async def delete_all(self) -> None:
        """Delete all entries stored in this table."""
        if not self._is_async:
            await anyio.to_thread.run_sync(self._delete_all_sync)
            return
        sql, params = self._delete_all_query()
        async with self._config.provide_session(**self._write_session_kwargs()) as driver:
            await driver.execute(sql, *params)
            await self._commit_async(driver)

    async def exists(self, key: str) -> bool:
        """Return True when ``key`` exists and has not expired."""
        if not self._is_async:
            return await anyio.to_thread.run_sync(self._exists_sync, key)
        now = datetime.now(UTC)
        sql, params = self._exists_query(key, now)
        async with self._config.provide_session(**self._read_session_kwargs()) as driver:
            row = await driver.select_one_or_none(sql, *params)
        if row is None:
            return False
        expires_dt = ensure_utc(_row_value(row, "expires_at", 0))
        return expires_dt is None or expires_dt > now

    async def expires_in(self, key: str) -> int | None:
        """Return remaining lifetime in whole seconds (>= 0), or None when absent, expired, or permanent."""
        if not self._is_async:
            return await anyio.to_thread.run_sync(self._expires_in_sync, key)
        now = datetime.now(UTC)
        sql, params = self._expires_in_query(key, now)
        async with self._config.provide_session(**self._read_session_kwargs()) as driver:
            row = await driver.select_one_or_none(sql, *params)
        if row is None:
            return None
        expires_dt = ensure_utc(_row_value(row, "expires_at", 0))
        if expires_dt is None:
            return None
        remaining = (expires_dt - datetime.now(UTC)).total_seconds()
        if remaining <= 0:
            return None
        return int(remaining)

    async def delete_expired(self) -> int:
        """Delete all expired rows and return the number of rows removed."""
        if not self._is_async:
            return await anyio.to_thread.run_sync(self._delete_expired_sync)
        sql, params = self._delete_expired_query(datetime.now(UTC))
        async with self._config.provide_session(**self._write_session_kwargs()) as driver:
            result = await driver.execute(sql, *params)
            await self._commit_async(driver)
        return _extract_row_count(result)

    async def aclose(self) -> None:
        """No-op close hook because the caller owns the underlying SQLSpec config lifecycle."""

    async def close(self) -> None:
        """Alias for ``aclose()``."""
        await self.aclose()

    def _index_name(self) -> str:
        """Build an unqualified index identifier for ``expires_at``."""
        bare = self._table_name.replace(".", "_")
        return f"idx_{bare}_expires_at"

    def _qualified_index_name(self) -> str:
        """Build a schema-qualified index identifier when ``table_name`` includes a schema."""
        idx = self._index_name()
        if "." in self._table_name:
            schema, _dot, _bare = self._table_name.rpartition(".")
            return f"{schema}.{idx}"
        return idx

    def _ddl_session_kwargs(self) -> dict[str, Any]:
        if self._supports_spanner_session_kwargs:
            return {"transaction": False}
        return {}

    def _read_session_kwargs(self) -> dict[str, Any]:
        if self._supports_spanner_session_kwargs:
            return {"transaction": False, "read_only": True}
        return {}

    def _write_session_kwargs(self) -> dict[str, Any]:
        if self._supports_spanner_session_kwargs:
            return {"transaction": True}
        return {}

    def _encode_expires_at(self, expires_at: datetime | None) -> Any:
        if expires_at is None:
            return None
        utc_dt = expires_at.astimezone(UTC) if expires_at.tzinfo is not None else expires_at.replace(tzinfo=UTC)
        if self._dialect == "sqlite":
            return utc_dt.timestamp()
        if self._dialect == "mysql":
            return utc_dt.replace(tzinfo=None)
        if self._dialect in {"spanner", "spangres"}:
            return utc_dt.isoformat()
        return utc_dt

    def _get_query(self, key: str, now: datetime) -> tuple[str, tuple[Any, ...]]:
        table = self._table_name
        if self._dialect == "sqlite":
            return (
                f'SELECT value, expires_at FROM {table} WHERE "key" = ? AND (expires_at IS NULL OR expires_at > ?)',
                (key, now.timestamp()),
            )
        if self._dialect == "postgres":
            return (
                f"SELECT value, expires_at FROM {table} WHERE key = $1 AND (expires_at IS NULL OR expires_at > $2)",
                (key, now),
            )
        if self._dialect == "oracle":
            return (
                f"SELECT value, expires_at FROM {table} WHERE key = :key AND (expires_at IS NULL OR expires_at > :now)",
                ({"key": key, "now": now},),
            )
        if self._dialect in {"spanner", "spangres"}:
            return (
                f"SELECT value, expires_at FROM {table} WHERE key = @key AND (expires_at IS NULL OR expires_at > @now)",
                ({"key": key, "now": now.isoformat()},),
            )
        if self._dialect == "mysql":
            return (
                f"SELECT value, expires_at FROM {table} WHERE `key` = ? AND (expires_at IS NULL OR expires_at > ?)",
                (key, now.replace(tzinfo=None)),
            )
        return (
            f'SELECT value, expires_at FROM {table} WHERE "key" = ? AND (expires_at IS NULL OR expires_at > ?)',
            (key, now),
        )

    def _renew_query(self, key: str, encoded_expires_at: Any, now: datetime) -> tuple[str, tuple[Any, ...]]:
        table = self._table_name
        if self._dialect == "sqlite":
            return (
                f'UPDATE {table} SET expires_at = ? WHERE "key" = ? AND (expires_at IS NULL OR expires_at > ?)',
                (encoded_expires_at, key, now.timestamp()),
            )
        if self._dialect == "postgres":
            return (
                f"UPDATE {table} SET expires_at = $1 WHERE key = $2 AND (expires_at IS NULL OR expires_at > $3)",
                (encoded_expires_at, key, now),
            )
        if self._dialect == "oracle":
            return (
                f"UPDATE {table} SET expires_at = :expires_at WHERE key = :key AND (expires_at IS NULL OR expires_at > :now)",
                ({"expires_at": encoded_expires_at, "key": key, "now": now},),
            )
        if self._dialect in {"spanner", "spangres"}:
            return (
                f"UPDATE {table} SET expires_at = @expires_at WHERE key = @key AND (expires_at IS NULL OR expires_at > @now)",
                ({"expires_at": encoded_expires_at, "key": key, "now": now.isoformat()},),
            )
        if self._dialect == "mysql":
            return (
                f"UPDATE {table} SET expires_at = ? WHERE `key` = ? AND (expires_at IS NULL OR expires_at > ?)",
                (encoded_expires_at, key, now.replace(tzinfo=None)),
            )
        return (
            f'UPDATE {table} SET expires_at = ? WHERE "key" = ? AND (expires_at IS NULL OR expires_at > ?)',
            (encoded_expires_at, key, now),
        )

    def _set_query(self, key: str, value: bytes, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        table = self._table_name
        if self._dialect == "sqlite":
            return (
                (
                    f'INSERT INTO {table} ("key", value, expires_at) VALUES (?, ?, ?) '
                    'ON CONFLICT("key") DO UPDATE SET value = excluded.value, expires_at = excluded.expires_at'
                ),
                (key, value, encoded_expires_at),
            )
        if self._dialect == "postgres":
            return (
                (
                    f"INSERT INTO {table} (key, value, expires_at) VALUES ($1, $2, $3) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at"
                ),
                (key, value, encoded_expires_at),
            )
        if self._dialect == "oracle":
            return (
                (
                    f"MERGE INTO {table} target "
                    "USING (SELECT :key AS key, :value AS value, :expires_at AS expires_at FROM DUAL) src "
                    "ON (target.key = src.key) "
                    "WHEN MATCHED THEN UPDATE SET target.value = src.value, target.expires_at = src.expires_at "
                    "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) VALUES (src.key, src.value, src.expires_at)"
                ),
                ({"key": key, "value": value, "expires_at": encoded_expires_at},),
            )
        if self._dialect == "spanner":
            return (
                (
                    f"MERGE INTO {table} AS target "
                    "USING (SELECT @key AS key, @value AS value, @expires_at AS expires_at) AS source "
                    "ON target.key = source.key "
                    "WHEN MATCHED THEN UPDATE SET value = source.value, expires_at = source.expires_at "
                    "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) "
                    "VALUES (source.key, source.value, source.expires_at)"
                ),
                ({"key": key, "value": value, "expires_at": encoded_expires_at},),
            )
        if self._dialect == "spangres":
            return (
                (
                    f"INSERT INTO {table} (key, value, expires_at) VALUES (@key, @value, @expires_at) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at"
                ),
                ({"key": key, "value": value, "expires_at": encoded_expires_at},),
            )
        if self._dialect == "mysql":
            return (
                (
                    f"INSERT INTO {table} (`key`, value, expires_at) VALUES (?, ?, ?) "
                    "ON DUPLICATE KEY UPDATE value = VALUES(value), expires_at = VALUES(expires_at)"
                ),
                (key, value, encoded_expires_at),
            )
        return (
            (
                f'INSERT INTO {table} ("key", value, expires_at) VALUES (?, ?, ?) '
                'ON CONFLICT ("key") DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at'
            ),
            (key, value, encoded_expires_at),
        )

    def _set_if_absent_queries(
        self,
        key: str,
        value: bytes,
        encoded_expires_at: Any,
        now: datetime,
    ) -> tuple[tuple[str, tuple[Any, ...]], ...]:
        """Build dialect-specific atomic insert-if-absent-or-expired SQL statement sequences."""
        table = self._table_name
        if self._dialect == "sqlite":
            return (
                (
                    (
                        f'INSERT INTO {table} AS target ("key", value, expires_at) VALUES (?, ?, ?) '
                        'ON CONFLICT("key") DO UPDATE SET value = excluded.value, expires_at = excluded.expires_at '
                        "WHERE target.expires_at IS NOT NULL AND target.expires_at <= ?"
                    ),
                    (key, value, encoded_expires_at, now.timestamp()),
                ),
            )
        if self._dialect == "postgres":
            return (
                (
                    (
                        f"INSERT INTO {table} AS target (key, value, expires_at) VALUES ($1, $2, $3) "
                        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at "
                        "WHERE target.expires_at IS NOT NULL AND target.expires_at <= $4"
                    ),
                    (key, value, encoded_expires_at, now),
                ),
            )
        if self._dialect == "oracle":
            return (
                (
                    (
                        f"MERGE INTO {table} target "
                        "USING (SELECT :key AS key, :value AS value, :expires_at AS expires_at, :now AS now_ts FROM DUAL) src "
                        "ON (target.key = src.key) "
                        "WHEN MATCHED THEN UPDATE SET target.value = src.value, target.expires_at = src.expires_at "
                        "WHERE target.expires_at IS NOT NULL AND target.expires_at <= src.now_ts "
                        "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) VALUES (src.key, src.value, src.expires_at)"
                    ),
                    ({"key": key, "value": value, "expires_at": encoded_expires_at, "now": now},),
                ),
            )
        if self._dialect == "spanner":
            return (
                (
                    (
                        f"MERGE INTO {table} AS target "
                        "USING (SELECT @key AS key, @value AS value, @expires_at AS expires_at, @now AS now_ts) AS source "
                        "ON target.key = source.key "
                        "WHEN MATCHED AND target.expires_at IS NOT NULL AND target.expires_at <= source.now_ts THEN "
                        "UPDATE SET value = source.value, expires_at = source.expires_at "
                        "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) "
                        "VALUES (source.key, source.value, source.expires_at)"
                    ),
                    ({"key": key, "value": value, "expires_at": encoded_expires_at, "now": now.isoformat()},),
                ),
            )
        if self._dialect == "spangres":
            return (
                (
                    f"DELETE FROM {table} WHERE key = @key AND expires_at IS NOT NULL AND expires_at <= @now",
                    ({"key": key, "now": now.isoformat()},),
                ),
                (
                    (
                        f"INSERT INTO {table} (key, value, expires_at) VALUES (@key, @value, @expires_at) "
                        "ON CONFLICT (key) DO NOTHING"
                    ),
                    ({"key": key, "value": value, "expires_at": encoded_expires_at},),
                ),
            )
        if self._dialect == "mysql":
            return (
                (
                    f"DELETE FROM {table} WHERE `key` = ? AND expires_at IS NOT NULL AND expires_at <= ?",
                    (key, now.replace(tzinfo=None)),
                ),
                (
                    f"INSERT IGNORE INTO {table} (`key`, value, expires_at) VALUES (?, ?, ?)",
                    (key, value, encoded_expires_at),
                ),
            )
        return (
            (
                (
                    f'INSERT INTO {table} AS target ("key", value, expires_at) VALUES (?, ?, ?) '
                    'ON CONFLICT ("key") DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at '
                    "WHERE target.expires_at IS NOT NULL AND target.expires_at <= ?"
                ),
                (key, value, encoded_expires_at, now),
            ),
        )

    def _delete_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        table = self._table_name
        if self._dialect == "postgres":
            return f"DELETE FROM {table} WHERE key = $1", (key,)
        if self._dialect == "oracle":
            return f"DELETE FROM {table} WHERE key = :key", ({"key": key},)
        if self._dialect in {"spanner", "spangres"}:
            return f"DELETE FROM {table} WHERE key = @key", ({"key": key},)
        if self._dialect == "mysql":
            return f"DELETE FROM {table} WHERE `key` = ?", (key,)
        return f'DELETE FROM {table} WHERE "key" = ?', (key,)

    def _delete_all_query(self) -> tuple[str, tuple[Any, ...]]:
        table = self._table_name
        if self._dialect in {"spanner", "spangres"}:
            return f"DELETE FROM {table} WHERE TRUE", ()
        return f"DELETE FROM {table}", ()

    def _exists_query(self, key: str, now: datetime) -> tuple[str, tuple[Any, ...]]:
        return self._expires_in_query(key, now)

    def _expires_in_query(self, key: str, now: datetime) -> tuple[str, tuple[Any, ...]]:
        table = self._table_name
        if self._dialect == "sqlite":
            return (
                f'SELECT expires_at FROM {table} WHERE "key" = ? AND (expires_at IS NULL OR expires_at > ?)',
                (key, now.timestamp()),
            )
        if self._dialect == "postgres":
            return (
                f"SELECT expires_at FROM {table} WHERE key = $1 AND (expires_at IS NULL OR expires_at > $2)",
                (key, now),
            )
        if self._dialect == "oracle":
            return (
                f"SELECT expires_at FROM {table} WHERE key = :key AND (expires_at IS NULL OR expires_at > :now)",
                ({"key": key, "now": now},),
            )
        if self._dialect in {"spanner", "spangres"}:
            return (
                f"SELECT expires_at FROM {table} WHERE key = @key AND (expires_at IS NULL OR expires_at > @now)",
                ({"key": key, "now": now.isoformat()},),
            )
        if self._dialect == "mysql":
            return (
                f"SELECT expires_at FROM {table} WHERE `key` = ? AND (expires_at IS NULL OR expires_at > ?)",
                (key, now.replace(tzinfo=None)),
            )
        return (
            f'SELECT expires_at FROM {table} WHERE "key" = ? AND (expires_at IS NULL OR expires_at > ?)',
            (key, now),
        )

    def _delete_expired_query(self, now: datetime) -> tuple[str, tuple[Any, ...]]:
        table = self._table_name
        if self._dialect == "sqlite":
            return f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?", (now.timestamp(),)
        if self._dialect == "postgres":
            return f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= $1", (now,)
        if self._dialect == "oracle":
            return f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= :now", ({"now": now},)
        if self._dialect in {"spanner", "spangres"}:
            return (
                f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= @now",
                ({"now": now.isoformat()},),
            )
        if self._dialect == "mysql":
            return (
                f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?",
                (now.replace(tzinfo=None),),
            )
        return f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?", (now,)

    async def _commit_async(self, driver: Any) -> None:
        if self._dialect in {"spanner", "spangres"}:
            return
        commit_fn = getattr(driver, "commit", None)
        if callable(commit_fn):
            result = commit_fn()
            if inspect.isawaitable(result):
                await result

    def _commit_sync(self, driver: Any) -> None:
        if self._dialect in {"spanner", "spangres"}:
            return
        commit_fn = getattr(driver, "commit", None)
        if callable(commit_fn):
            commit_fn()

    def _create_table_sync(self) -> None:
        with self._config.provide_session(**self._ddl_session_kwargs()) as driver:
            for statement in self.ddl():
                driver.execute(statement)
            self._commit_sync(driver)

    def _drop_table_sync(self) -> None:
        with self._config.provide_session(**self._ddl_session_kwargs()) as driver:
            for statement in self.drop_ddl():
                driver.execute(statement)
            self._commit_sync(driver)

    def _get_sync(self, key: str, renew_for: int | float | timedelta | None = None) -> bytes | None:
        if renew_for is not None:
            validate_ttl_seconds(renew_for, param_name="renew_for")
        now = datetime.now(UTC)
        select_sql, select_params = self._get_query(key, now)
        session_kwargs = self._write_session_kwargs() if renew_for is not None else self._read_session_kwargs()
        with self._config.provide_session(**session_kwargs) as driver:
            row = driver.select_one_or_none(select_sql, *select_params)
            if row is None:
                return None
            expires_dt = ensure_utc(_row_value(row, "expires_at", 1))
            if expires_dt is not None and expires_dt <= now:
                return None
            if renew_for is not None:
                new_expires = calculate_expires_at(renew_for, now, param_name="renew_for")
                renew_sql, renew_params = self._renew_query(key, self._encode_expires_at(new_expires), now)
                driver.execute(renew_sql, *renew_params)
                self._commit_sync(driver)
            return coerce_bytes(_row_value(row, "value", 0))

    def _set_sync(self, key: str, payload: bytes, expires_at: Any) -> None:
        sql, params = self._set_query(key, payload, expires_at)
        with self._config.provide_session(**self._write_session_kwargs()) as driver:
            driver.execute(sql, *params)
            self._commit_sync(driver)

    def _set_if_absent_sync(self, key: str, payload: bytes, expires_at: Any, now: datetime) -> bool:
        statements = self._set_if_absent_queries(key, payload, expires_at, now)
        with self._config.provide_session(**self._write_session_kwargs()) as driver:
            result: Any = None
            for sql, params in statements:
                result = driver.execute(sql, *params)
            self._commit_sync(driver)
        return _extract_row_count(result) > 0

    def _delete_sync(self, key: str) -> None:
        sql, params = self._delete_query(key)
        with self._config.provide_session(**self._write_session_kwargs()) as driver:
            driver.execute(sql, *params)
            self._commit_sync(driver)

    def _delete_all_sync(self) -> None:
        sql, params = self._delete_all_query()
        with self._config.provide_session(**self._write_session_kwargs()) as driver:
            driver.execute(sql, *params)
            self._commit_sync(driver)

    def _exists_sync(self, key: str) -> bool:
        now = datetime.now(UTC)
        sql, params = self._exists_query(key, now)
        with self._config.provide_session(**self._read_session_kwargs()) as driver:
            row = driver.select_one_or_none(sql, *params)
        if row is None:
            return False
        expires_dt = ensure_utc(_row_value(row, "expires_at", 0))
        return expires_dt is None or expires_dt > now

    def _expires_in_sync(self, key: str) -> int | None:
        now = datetime.now(UTC)
        sql, params = self._expires_in_query(key, now)
        with self._config.provide_session(**self._read_session_kwargs()) as driver:
            row = driver.select_one_or_none(sql, *params)
        if row is None:
            return None
        expires_dt = ensure_utc(_row_value(row, "expires_at", 0))
        if expires_dt is None:
            return None
        remaining = (expires_dt - datetime.now(UTC)).total_seconds()
        if remaining <= 0:
            return None
        return int(remaining)

    def _delete_expired_sync(self) -> int:
        sql, params = self._delete_expired_query(datetime.now(UTC))
        with self._config.provide_session(**self._write_session_kwargs()) as driver:
            result = driver.execute(sql, *params)
            self._commit_sync(driver)
        return _extract_row_count(result)


_DIALECT_ALIASES: dict[str, SQLSpecStoreDialect] = {
    "sqlite": "sqlite",
    "sqlite3": "sqlite",
    "aiosqlite": "sqlite",
    "postgres": "postgres",
    "postgresql": "postgres",
    "pg": "postgres",
    "psql": "postgres",
    "psycopg": "postgres",
    "asyncpg": "postgres",
    "cockroachdb": "postgres",
    "alloydb": "postgres",
    "oracle": "oracle",
    "oracledb": "oracle",
    "spanner": "spanner",
    "googlesql": "spanner",
    "google_standard_sql": "spanner",
    "spangres": "spangres",
    "spanner_postgresql": "spangres",
    "spanner-postgresql": "spangres",
    "mysql": "mysql",
    "mariadb": "mysql",
    "pymysql": "mysql",
    "aiomysql": "mysql",
    "asyncmy": "mysql",
}


def _normalize_dialect(raw: str) -> SQLSpecStoreDialect:
    """Normalize a raw dialect string into a canonical ``SQLSpecStoreDialect`` value."""
    cleaned = raw.strip().lower()
    if cleaned in _DIALECT_ALIASES:
        return _DIALECT_ALIASES[cleaned]
    if "spangres" in cleaned:
        return "spangres"
    if "spanner" in cleaned:
        return "spanner"
    if "postgres" in cleaned or "psql" in cleaned or "psycopg" in cleaned or "asyncpg" in cleaned:
        return "postgres"
    if "sqlite" in cleaned:
        return "sqlite"
    if "oracle" in cleaned:
        return "oracle"
    if "mysql" in cleaned or "mariadb" in cleaned:
        return "mysql"
    return "standard"


def _resolve_dialect(config: Any) -> SQLSpecStoreDialect:
    """Determine the target SQL dialect from a SQLSpec configuration object."""
    spanner_dialect = getattr(config, "spanner_dialect", None)
    if isinstance(spanner_dialect, str) and spanner_dialect.strip():
        lowered = spanner_dialect.strip().lower()
        return "spangres" if lowered in {"spangres", "postgresql", "postgres"} else "spanner"

    for candidate in (
        getattr(config, "dialect", None),
        getattr(getattr(config, "statement_config", None), "dialect", None),
        getattr(getattr(config, "driver_type", None), "dialect", None),
    ):
        if isinstance(candidate, str) and candidate.strip():
            return _normalize_dialect(candidate)

    return _normalize_dialect(type(config).__name__)


def _accepts_session_kwargs(config: Any) -> bool:
    """Return True when ``config.provide_session`` accepts Spanner ``transaction`` and ``read_only`` arguments."""
    provide_session = getattr(config, "provide_session", None)
    if not callable(provide_session):
        return False
    key = getattr(provide_session, "__func__", provide_session)
    try:
        return _fn_accepts_session_kwargs(key)
    except TypeError:
        try:
            params = inspect.signature(provide_session).parameters
        except (TypeError, ValueError):
            return False
        return "transaction" in params and "read_only" in params


@functools.lru_cache(maxsize=128)
def _fn_accepts_session_kwargs(func: Any) -> bool:
    """Cached signature probe for Spanner ``transaction`` and ``read_only`` session kwargs."""
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return False
    return "transaction" in params and "read_only" in params


def _escape_oracle_literal(statement: str) -> str:
    """Escape single quotes for embedding a DDL statement inside Oracle ``EXECUTE IMMEDIATE``."""
    return statement.replace("'", "''")


def _row_value(row: Any, column: str, index: int) -> Any:
    """Extract a column from either a mapping or positional sequence row."""
    if isinstance(row, Mapping):
        if column in row:
            return row[column]
        upper = column.upper()
        if upper in row:
            return row[upper]
        return None
    return row[index]


def _extract_row_count(result: Any) -> int:
    """Extract a non-negative affected row count from a SQLSpec execution result."""
    raw = getattr(result, "rows_affected", None)
    if raw is None or raw < 0:
        raw = getattr(result, "num_rows", 0)
    if raw is None or raw < 0:
        return 0
    return int(raw)


register_with_litestar_store(SQLSpecStore)
register_store_factory("sqlspec", SQLSpecStore)
