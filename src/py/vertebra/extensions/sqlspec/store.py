"""Standalone SQLSpec-backed key-value store with dialect-aware DDL and TTL expiration."""

import functools
import inspect
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Self

from vertebra.framework.store_utils import (
    calculate_expires_at,
    coerce_bytes,
    ensure_utc,
    register_with_litestar_store,
    validate_ttl_seconds,
    value_to_bytes,
)
from vertebra.framework.stores import register_store_factory
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import validate_identifier

__all__ = ("SQLSpecStore",)

type SQLSpecStoreDialect = Literal["sqlite", "postgres", "oracle", "spanner", "spangres", "mysql", "standard"]
type _TimestampMode = Literal["timestamp", "naive_utc", "iso", "utc"]


@dataclass(frozen=True, slots=True)
class _DialectSpec:
    """Declarative SQL templates and parameter conventions for one SQLSpecStore dialect."""

    named_params: bool
    timestamp_mode: _TimestampMode
    key_col: str
    ddl_templates: tuple[str, ...]
    drop_templates: tuple[str, ...]
    set_sql: str
    set_if_absent_sql: tuple[str, ...]
    p_key: str = "?"
    p_now_2: str = "?"
    p_now_1: str = "?"
    p_renew_exp: str = "?"
    p_renew_key: str = "?"
    p_renew_now: str = "?"
    delete_all_where_true: bool = False


@dataclass(frozen=True, slots=True)
class _PreparedStoreSQL:
    """Table-bound SQL strings pre-formatted once during ``SQLSpecStore.__init__``."""

    ddl: tuple[str, ...]
    drop_ddl: tuple[str, ...]
    get: str
    renew: str
    set: str
    set_if_absent: tuple[str, ...]
    delete: str
    delete_all: str
    expires_in: str
    delete_expired: str


def _compile_store_sql(spec: _DialectSpec, table_name: str) -> _PreparedStoreSQL:
    bare_table = table_name.rpartition(".")[2] if "." in table_name else table_name
    idx = f"idx_{table_name.replace('.', '_')}_expires_at"
    qualified_idx = f"{table_name.rpartition('.')[0]}.{idx}" if "." in table_name else idx
    fmt = {
        "table": table_name,
        "bare_table": bare_table,
        "idx": idx,
        "qualified_idx": qualified_idx,
        "esc_table": table_name.replace("'", "''"),
        "esc_idx": idx.replace("'", "''"),
        "esc_qualified_idx": qualified_idx.replace("'", "''"),
    }
    key_col = spec.key_col
    where_live = f"WHERE {key_col} = {spec.p_key} AND (expires_at IS NULL OR expires_at > {spec.p_now_2})"
    return _PreparedStoreSQL(
        ddl=tuple(stmt.format(**fmt) for stmt in spec.ddl_templates),
        drop_ddl=tuple(stmt.format(**fmt) for stmt in spec.drop_templates),
        get=f"SELECT value, expires_at FROM {table_name} {where_live}",
        renew=(
            f"UPDATE {table_name} SET expires_at = {spec.p_renew_exp} "
            f"WHERE {key_col} = {spec.p_renew_key} AND (expires_at IS NULL OR expires_at > {spec.p_renew_now})"
        ),
        set=spec.set_sql.format(**fmt),
        set_if_absent=tuple(stmt.format(**fmt) for stmt in spec.set_if_absent_sql),
        delete=f"DELETE FROM {table_name} WHERE {key_col} = {spec.p_key}",
        delete_all=f"DELETE FROM {table_name} WHERE TRUE"
        if spec.delete_all_where_true
        else f"DELETE FROM {table_name}",
        expires_in=f"SELECT expires_at FROM {table_name} {where_live}",
        delete_expired=f"DELETE FROM {table_name} WHERE expires_at IS NOT NULL AND expires_at <= {spec.p_now_1}",
    )


class SQLSpecStore:
    """Standalone key-value store executing over any sync or async SQLSpec config without Litestar."""

    __slots__ = (
        "_config",
        "_dialect",
        "_is_async",
        "_spec",
        "_sql",
        "_supports_spanner_session_kwargs",
        "_table_name",
    )

    def __init__(self, config: Any, *, table_name: str = "vertebra_kv_store") -> None:
        """Initialize the SQLSpec key-value store for a sync or async SQLSpec configuration."""
        ensure_module("sqlspec", package="sqlspec", install_package="sqlspec")
        register_with_litestar_store(SQLSpecStore)
        self._table_name = validate_identifier(table_name, "table_name", allow_dots=True, allow_hyphens=False)
        self._config = config
        self._is_async = bool(getattr(config, "is_async", False))
        self._dialect: SQLSpecStoreDialect = _resolve_dialect(config)
        self._spec = _DIALECT_SPECS[self._dialect]
        self._sql = _compile_store_sql(self._spec, self._table_name)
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

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Exit the async context manager and release store hooks."""
        _ = (exc_type, exc_val, exc_tb)
        await self.aclose()

    def ddl(self) -> tuple[str, ...]:
        """Return idempotent CREATE TABLE and index DDL statements for the resolved dialect."""
        return self._sql.ddl

    def drop_ddl(self) -> tuple[str, ...]:
        """Return idempotent DROP INDEX and DROP TABLE statements for the resolved dialect."""
        return self._sql.drop_ddl

    async def create_table(self) -> None:
        """Execute dialect DDL statements to create the key-value table and expiration index."""
        await self._run_statements(tuple((stmt, ()) for stmt in self._sql.ddl), self._ddl_session_kwargs())

    async def drop_table(self) -> None:
        """Execute dialect DDL statements to drop the expiration index and key-value table."""
        await self._run_statements(tuple((stmt, ()) for stmt in self._sql.drop_ddl), self._ddl_session_kwargs())

    async def get(self, key: str, renew_for: int | float | timedelta | None = None) -> bytes | None:
        """Retrieve value bytes for an unexpired key, optionally sliding its expiration timestamp."""
        if renew_for is not None:
            validate_ttl_seconds(renew_for, param_name="renew_for")
        if not self._is_async:
            return await run_sync(self._get_sync, key, renew_for)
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
        await self._run_statements((self._set_query(key, payload, expires_at),), self._write_session_kwargs())

    async def set_if_absent(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | float | timedelta | None = None,
    ) -> bool:
        """Atomically insert or replace an expired key-value entry, returning True when claimed."""
        payload = value_to_bytes(value)
        now = datetime.now(UTC)
        expires_at = self._encode_expires_at(calculate_expires_at(expires_in, now))
        statements = self._set_if_absent_queries(key, payload, expires_at, now)
        return _extract_row_count(await self._run_statements(statements, self._write_session_kwargs())) > 0

    async def delete(self, key: str) -> None:
        """Delete the entry associated with ``key`` if present."""
        await self._run_statements((self._delete_query(key),), self._write_session_kwargs())

    async def delete_all(self) -> None:
        """Delete all entries stored in this table."""
        await self._run_statements((self._delete_all_query(),), self._write_session_kwargs())

    async def exists(self, key: str) -> bool:
        """Return True when ``key`` exists and has not expired."""
        now = datetime.now(UTC)
        row = await self._select_one_or_none(*self._exists_query(key, now))
        if row is None:
            return False
        expires_dt = ensure_utc(_row_value(row, "expires_at", 0))
        return expires_dt is None or expires_dt > now

    async def expires_in(self, key: str) -> int | None:
        """Return remaining lifetime in whole seconds (>= 0), or None when absent, expired, or permanent."""
        row = await self._select_one_or_none(*self._expires_in_query(key, datetime.now(UTC)))
        return _remaining_seconds(row)

    async def delete_expired(self) -> int:
        """Delete all expired rows and return the number of rows removed."""
        result = await self._run_statements(
            (self._delete_expired_query(datetime.now(UTC)),), self._write_session_kwargs()
        )
        return _extract_row_count(result)

    async def aclose(self) -> None:
        """No-op close hook because the caller owns the underlying SQLSpec config lifecycle."""

    async def close(self) -> None:
        """Alias for ``aclose()``."""
        await self.aclose()

    def _ddl_session_kwargs(self) -> dict[str, Any]:
        return {"transaction": False} if self._supports_spanner_session_kwargs else {}

    def _read_session_kwargs(self) -> dict[str, Any]:
        return {"transaction": False, "read_only": True} if self._supports_spanner_session_kwargs else {}

    def _write_session_kwargs(self) -> dict[str, Any]:
        return {"transaction": True} if self._supports_spanner_session_kwargs else {}

    def _encode_expires_at(self, expires_at: datetime | None) -> Any:
        if expires_at is None:
            return None
        utc_dt = expires_at.astimezone(UTC) if expires_at.tzinfo is not None else expires_at.replace(tzinfo=UTC)
        mode = self._spec.timestamp_mode
        if mode == "timestamp":
            return utc_dt.timestamp()
        if mode == "naive_utc":
            return utc_dt.replace(tzinfo=None)
        if mode == "iso":
            return utc_dt.isoformat()
        return utc_dt

    def _get_query(self, key: str, now: datetime) -> tuple[str, tuple[Any, ...]]:
        encoded_now = self._encode_expires_at(now)
        params: tuple[Any, ...] = ({"key": key, "now": encoded_now},) if self._spec.named_params else (key, encoded_now)
        return self._sql.get, params

    def _renew_query(self, key: str, encoded_expires_at: Any, now: datetime) -> tuple[str, tuple[Any, ...]]:
        encoded_now = self._encode_expires_at(now)
        params: tuple[Any, ...] = (
            ({"expires_at": encoded_expires_at, "key": key, "now": encoded_now},)
            if self._spec.named_params
            else (encoded_expires_at, key, encoded_now)
        )
        return self._sql.renew, params

    def _set_query(self, key: str, value: bytes, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        params: tuple[Any, ...] = (
            ({"key": key, "value": value, "expires_at": encoded_expires_at},)
            if self._spec.named_params
            else (key, value, encoded_expires_at)
        )
        return self._sql.set, params

    def _set_if_absent_queries(
        self,
        key: str,
        value: bytes,
        encoded_expires_at: Any,
        now: datetime,
    ) -> tuple[tuple[str, tuple[Any, ...]], ...]:
        """Build dialect-specific atomic insert-if-absent-or-expired SQL statement sequences."""
        encoded_now = self._encode_expires_at(now)
        statements = self._sql.set_if_absent
        if len(statements) == 2:
            if self._spec.named_params:
                return (
                    (statements[0], ({"key": key, "now": encoded_now},)),
                    (statements[1], ({"key": key, "value": value, "expires_at": encoded_expires_at},)),
                )
            return (
                (statements[0], (key, encoded_now)),
                (statements[1], (key, value, encoded_expires_at)),
            )
        params: tuple[Any, ...] = (
            ({"key": key, "value": value, "expires_at": encoded_expires_at, "now": encoded_now},)
            if self._spec.named_params
            else (key, value, encoded_expires_at, encoded_now)
        )
        return ((statements[0], params),)

    def _delete_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        params: tuple[Any, ...] = ({"key": key},) if self._spec.named_params else (key,)
        return self._sql.delete, params

    def _delete_all_query(self) -> tuple[str, tuple[Any, ...]]:
        return self._sql.delete_all, ()

    def _exists_query(self, key: str, now: datetime) -> tuple[str, tuple[Any, ...]]:
        return self._expires_in_query(key, now)

    def _expires_in_query(self, key: str, now: datetime) -> tuple[str, tuple[Any, ...]]:
        encoded_now = self._encode_expires_at(now)
        params: tuple[Any, ...] = ({"key": key, "now": encoded_now},) if self._spec.named_params else (key, encoded_now)
        return self._sql.expires_in, params

    def _delete_expired_query(self, now: datetime) -> tuple[str, tuple[Any, ...]]:
        encoded_now = self._encode_expires_at(now)
        params: tuple[Any, ...] = ({"now": encoded_now},) if self._spec.named_params else (encoded_now,)
        return self._sql.delete_expired, params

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

    async def _run_statements(
        self,
        statements: tuple[tuple[str, tuple[Any, ...]], ...],
        session_kwargs: dict[str, Any],
    ) -> Any:
        if not self._is_async:
            return await run_sync(self._run_statements_sync, statements, session_kwargs)
        result: Any = None
        async with self._config.provide_session(**session_kwargs) as driver:
            for sql, params in statements:
                result = await driver.execute(sql, *params)
            await self._commit_async(driver)
        return result

    def _run_statements_sync(
        self,
        statements: tuple[tuple[str, tuple[Any, ...]], ...],
        session_kwargs: dict[str, Any],
    ) -> Any:
        result: Any = None
        with self._config.provide_session(**session_kwargs) as driver:
            for sql, params in statements:
                result = driver.execute(sql, *params)
            self._commit_sync(driver)
        return result

    async def _select_one_or_none(self, sql: str, params: tuple[Any, ...]) -> Any:
        if not self._is_async:
            return await run_sync(self._select_one_or_none_sync, sql, params)
        async with self._config.provide_session(**self._read_session_kwargs()) as driver:
            return await driver.select_one_or_none(sql, *params)

    def _select_one_or_none_sync(self, sql: str, params: tuple[Any, ...]) -> Any:
        with self._config.provide_session(**self._read_session_kwargs()) as driver:
            return driver.select_one_or_none(sql, *params)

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


_STANDARD_DROP_DDL: tuple[str, ...] = ("DROP INDEX IF EXISTS {qualified_idx}", "DROP TABLE IF EXISTS {table}")

_DIALECT_SPECS: dict[SQLSpecStoreDialect, _DialectSpec] = {
    "sqlite": _DialectSpec(
        named_params=False,
        timestamp_mode="timestamp",
        key_col='"key"',
        ddl_templates=(
            'CREATE TABLE IF NOT EXISTS {table} ("key" TEXT PRIMARY KEY, value BLOB NOT NULL, expires_at REAL)',
            "CREATE INDEX IF NOT EXISTS {qualified_idx} ON {bare_table} (expires_at) WHERE expires_at IS NOT NULL",
        ),
        drop_templates=_STANDARD_DROP_DDL,
        set_sql=(
            'INSERT INTO {table} ("key", value, expires_at) VALUES (?, ?, ?) '
            'ON CONFLICT("key") DO UPDATE SET value = excluded.value, expires_at = excluded.expires_at'
        ),
        set_if_absent_sql=(
            (
                'INSERT INTO {table} AS target ("key", value, expires_at) VALUES (?, ?, ?) '
                'ON CONFLICT("key") DO UPDATE SET value = excluded.value, expires_at = excluded.expires_at '
                "WHERE target.expires_at IS NOT NULL AND target.expires_at <= ?"
            ),
        ),
    ),
    "postgres": _DialectSpec(
        named_params=False,
        timestamp_mode="utc",
        key_col="key",
        ddl_templates=(
            "CREATE TABLE IF NOT EXISTS {table} (key VARCHAR(255) PRIMARY KEY, value BYTEA NOT NULL, expires_at TIMESTAMPTZ)",
            "CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at) WHERE expires_at IS NOT NULL",
        ),
        drop_templates=_STANDARD_DROP_DDL,
        set_sql=(
            "INSERT INTO {table} (key, value, expires_at) VALUES ($1, $2, $3) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at"
        ),
        set_if_absent_sql=(
            (
                "INSERT INTO {table} AS target (key, value, expires_at) VALUES ($1, $2, $3) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at "
                "WHERE target.expires_at IS NOT NULL AND target.expires_at <= $4"
            ),
        ),
        p_key="$1",
        p_now_2="$2",
        p_now_1="$1",
        p_renew_exp="$1",
        p_renew_key="$2",
        p_renew_now="$3",
    ),
    "oracle": _DialectSpec(
        named_params=True,
        timestamp_mode="utc",
        key_col="key",
        ddl_templates=(
            (
                "BEGIN\n"
                "    EXECUTE IMMEDIATE 'CREATE TABLE {esc_table} (key VARCHAR2(255) PRIMARY KEY, "
                "value BLOB NOT NULL, expires_at TIMESTAMP WITH TIME ZONE)';\n"
                "EXCEPTION\n"
                "    WHEN OTHERS THEN IF SQLCODE != -955 THEN RAISE; END IF;\n"
                "END;"
            ),
            (
                "BEGIN\n"
                "    EXECUTE IMMEDIATE 'CREATE INDEX {esc_idx} ON {esc_table} (expires_at)';\n"
                "EXCEPTION\n"
                "    WHEN OTHERS THEN IF SQLCODE NOT IN (-955, -1408) THEN RAISE; END IF;\n"
                "END;"
            ),
        ),
        drop_templates=(
            (
                "BEGIN\n"
                "    EXECUTE IMMEDIATE 'DROP INDEX {esc_qualified_idx}';\n"
                "EXCEPTION\n"
                "    WHEN OTHERS THEN IF SQLCODE != -1418 THEN RAISE; END IF;\n"
                "END;"
            ),
            (
                "BEGIN\n"
                "    EXECUTE IMMEDIATE 'DROP TABLE {esc_table}';\n"
                "EXCEPTION\n"
                "    WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF;\n"
                "END;"
            ),
        ),
        set_sql=(
            "MERGE INTO {table} target "
            "USING (SELECT :key AS key, :value AS value, :expires_at AS expires_at FROM DUAL) src "
            "ON (target.key = src.key) "
            "WHEN MATCHED THEN UPDATE SET target.value = src.value, target.expires_at = src.expires_at "
            "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) VALUES (src.key, src.value, src.expires_at)"
        ),
        set_if_absent_sql=(
            (
                "MERGE INTO {table} target "
                "USING (SELECT :key AS key, :value AS value, :expires_at AS expires_at, :now AS now_ts FROM DUAL) src "
                "ON (target.key = src.key) "
                "WHEN MATCHED THEN UPDATE SET target.value = src.value, target.expires_at = src.expires_at "
                "WHERE target.expires_at IS NOT NULL AND target.expires_at <= src.now_ts "
                "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) VALUES (src.key, src.value, src.expires_at)"
            ),
        ),
        p_key=":key",
        p_now_2=":now",
        p_now_1=":now",
        p_renew_exp=":expires_at",
        p_renew_key=":key",
        p_renew_now=":now",
    ),
    "spanner": _DialectSpec(
        named_params=True,
        timestamp_mode="iso",
        key_col="key",
        ddl_templates=(
            (
                "CREATE TABLE IF NOT EXISTS {table} ("
                "key STRING(255) NOT NULL, value BYTES(MAX) NOT NULL, expires_at TIMESTAMP"
                ") PRIMARY KEY (key), ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 0 DAY))"
            ),
            "CREATE NULL_FILTERED INDEX IF NOT EXISTS {idx} ON {table} (expires_at)",
        ),
        drop_templates=_STANDARD_DROP_DDL,
        set_sql=(
            "MERGE INTO {table} AS target "
            "USING (SELECT @key AS key, @value AS value, @expires_at AS expires_at) AS source "
            "ON target.key = source.key "
            "WHEN MATCHED THEN UPDATE SET value = source.value, expires_at = source.expires_at "
            "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) VALUES (source.key, source.value, source.expires_at)"
        ),
        set_if_absent_sql=(
            (
                "MERGE INTO {table} AS target "
                "USING (SELECT @key AS key, @value AS value, @expires_at AS expires_at, @now AS now_ts) AS source "
                "ON target.key = source.key "
                "WHEN MATCHED AND target.expires_at IS NOT NULL AND target.expires_at <= source.now_ts THEN "
                "UPDATE SET value = source.value, expires_at = source.expires_at "
                "WHEN NOT MATCHED THEN INSERT (key, value, expires_at) VALUES (source.key, source.value, source.expires_at)"
            ),
        ),
        p_key="@key",
        p_now_2="@now",
        p_now_1="@now",
        p_renew_exp="@expires_at",
        p_renew_key="@key",
        p_renew_now="@now",
        delete_all_where_true=True,
    ),
    "spangres": _DialectSpec(
        named_params=True,
        timestamp_mode="iso",
        key_col="key",
        ddl_templates=(
            (
                "CREATE TABLE IF NOT EXISTS {table} ("
                "key VARCHAR(255) NOT NULL, value BYTEA NOT NULL, expires_at TIMESTAMPTZ, PRIMARY KEY (key)"
                ") TTL INTERVAL '0 days' ON expires_at"
            ),
            "CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at) WHERE expires_at IS NOT NULL",
        ),
        drop_templates=_STANDARD_DROP_DDL,
        set_sql=(
            "INSERT INTO {table} (key, value, expires_at) VALUES (@key, @value, @expires_at) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at"
        ),
        set_if_absent_sql=(
            "DELETE FROM {table} WHERE key = @key AND expires_at IS NOT NULL AND expires_at <= @now",
            "INSERT INTO {table} (key, value, expires_at) VALUES (@key, @value, @expires_at) ON CONFLICT (key) DO NOTHING",
        ),
        p_key="@key",
        p_now_2="@now",
        p_now_1="@now",
        p_renew_exp="@expires_at",
        p_renew_key="@key",
        p_renew_now="@now",
        delete_all_where_true=True,
    ),
    "mysql": _DialectSpec(
        named_params=False,
        timestamp_mode="naive_utc",
        key_col="`key`",
        ddl_templates=(
            (
                "CREATE TABLE IF NOT EXISTS {table} ("
                "`key` VARCHAR(255) PRIMARY KEY, value LONGBLOB NOT NULL, expires_at DATETIME(6), "
                "INDEX {idx} (expires_at)"
                ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            ),
        ),
        drop_templates=("DROP TABLE IF EXISTS {table}",),
        set_sql=(
            "INSERT INTO {table} (`key`, value, expires_at) VALUES (?, ?, ?) "
            "ON DUPLICATE KEY UPDATE value = VALUES(value), expires_at = VALUES(expires_at)"
        ),
        set_if_absent_sql=(
            "DELETE FROM {table} WHERE `key` = ? AND expires_at IS NOT NULL AND expires_at <= ?",
            "INSERT IGNORE INTO {table} (`key`, value, expires_at) VALUES (?, ?, ?)",
        ),
    ),
    "standard": _DialectSpec(
        named_params=False,
        timestamp_mode="utc",
        key_col='"key"',
        ddl_templates=(
            'CREATE TABLE IF NOT EXISTS {table} ("key" VARCHAR(255) PRIMARY KEY, value BLOB NOT NULL, expires_at TIMESTAMP)',
            "CREATE INDEX IF NOT EXISTS {idx} ON {table} (expires_at)",
        ),
        drop_templates=_STANDARD_DROP_DDL,
        set_sql=(
            'INSERT INTO {table} ("key", value, expires_at) VALUES (?, ?, ?) '
            'ON CONFLICT ("key") DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at'
        ),
        set_if_absent_sql=(
            (
                'INSERT INTO {table} AS target ("key", value, expires_at) VALUES (?, ?, ?) '
                'ON CONFLICT ("key") DO UPDATE SET value = EXCLUDED.value, expires_at = EXCLUDED.expires_at '
                "WHERE target.expires_at IS NOT NULL AND target.expires_at <= ?"
            ),
        ),
    ),
}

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
        return _inspect_session_kwargs(provide_session)


def _inspect_session_kwargs(fn: Any) -> bool:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    return "transaction" in params and "read_only" in params


@functools.lru_cache(maxsize=128)
def _fn_accepts_session_kwargs(func: Any) -> bool:
    """Cached signature probe for Spanner ``transaction`` and ``read_only`` session kwargs."""
    return _inspect_session_kwargs(func)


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


def _remaining_seconds(row: Any) -> int | None:
    if row is None:
        return None
    expires_dt = ensure_utc(_row_value(row, "expires_at", 0))
    if expires_dt is None:
        return None
    remaining = (expires_dt - datetime.now(UTC)).total_seconds()
    return int(remaining) if remaining > 0 else None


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
