"""Shared SQLSpec Litestar session store base for Vertebra adapters."""

from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Final, Literal, cast

import msgspec
from sqlspec.extensions.litestar.store import (
    MAX_TABLE_NAME_LENGTH,
    VALID_TABLE_NAME_PATTERN,
    BaseSQLSpecStore,
    CompanionIndex,
)
from sqlspec.migrations.schema import DropStatement
from sqlspec.utils.sync_tools import async_
from sqlspec.utils.text import split_qualified_identifier

__all__ = ("AdapterLitestarStore", "LitestarSQLTemplates", "validate_qualified_table_name")

_MAX_TABLE_NAME_PARTS: Final[int] = 2
_MIN_QUOTED_SEGMENT_LENGTH: Final[int] = 2


class LitestarSQLTemplates(msgspec.Struct, frozen=True):
    """Declarative SQL templates formatted once in ``AdapterLitestarStore.__init__``."""

    get_sql: str
    renew_sql: str
    set_sql: str
    delete_sql: str
    delete_all_sql: str
    exists_sql: str
    expires_in_sql: str
    delete_expired_sql: str
    param_style: Literal["positional", "named", "sharded"] = "positional"
    delete_expired_param: Literal["none", "encoded_now", "iso_now"] = "none"
    delete_before_set: bool = False
    pass_now_ts: bool = False


def validate_qualified_table_name(
    table_name: str,
    *,
    allow_bracket_quotes: bool = False,
    strict_unwrap: bool = True,
) -> None:
    """Validate an optionally schema-qualified session table identifier."""
    if not table_name or not table_name.strip():
        msg = "Table name must not be empty" if strict_unwrap else f"Invalid table name: {table_name!r}"
        raise ValueError(msg)
    if table_name != table_name.strip():
        msg = f"Invalid table name: {table_name!r}"
        raise ValueError(msg)
    if not strict_unwrap:
        parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=allow_bracket_quotes)
        if not parts or len(parts) > _MAX_TABLE_NAME_PARTS:
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        for segment in parts:
            if len(segment) > MAX_TABLE_NAME_LENGTH or not VALID_TABLE_NAME_PATTERN.fullmatch(segment):
                msg = f"Invalid table name: {table_name!r}"
                raise ValueError(msg)
        return
    raw_segments = table_name.split(".")
    if len(raw_segments) > _MAX_TABLE_NAME_PARTS:
        msg = f"Invalid table name: {table_name!r}"
        raise ValueError(msg)
    unwrapped: list[str] = []
    for raw_segment in raw_segments:
        unwrapped_seg = _unwrap_quoted_segment(raw_segment, allow_bracket_quotes=allow_bracket_quotes)
        if (
            unwrapped_seg is None
            or len(unwrapped_seg) > MAX_TABLE_NAME_LENGTH
            or not VALID_TABLE_NAME_PATTERN.fullmatch(unwrapped_seg)
        ):
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        unwrapped.append(unwrapped_seg)
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=allow_bracket_quotes)
    if parts != tuple(unwrapped):
        msg = f"Invalid table name: {table_name!r}"
        raise ValueError(msg)


class AdapterLitestarStore(BaseSQLSpecStore[Any]):
    """Uniform Litestar session store executing sync and async configs via ``provide_session()``."""

    __slots__ = ("_sql", "_table_ref_cached")

    _use_threadpool_for_sync: ClassVar[bool] = True
    _commit_after_write: ClassVar[bool] = True
    _create_uses_script: ClassVar[bool] = True
    _check_create_schema_enabled: ClassVar[bool] = True
    _reconcile_after_create_table: ClassVar[bool] = False
    _check_expiry_in_python: ClassVar[bool] = False
    _separate_write_session_on_get: ClassVar[bool] = False
    _delete_expired_uses_select: ClassVar[bool] = False
    _uses_select_value: ClassVar[bool] = False
    _log_writes: ClassVar[bool] = True
    _has_companion_indexes: ClassVar[bool] = True
    _templates: ClassVar[LitestarSQLTemplates | None] = None

    def __init__(self, config: Any) -> None:
        """Initialize the Litestar store and pre-format static SQL templates once."""
        super().__init__(config)
        self._table_ref_cached: str = self._resolve_table_ref()
        templates = self._sql_templates()
        self._sql: _CompiledLitestarSQL | None = (
            _compile_litestar_sql(templates, self._table_ref_cached) if templates is not None else None
        )

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return companion index definitions unless disabled for the dialect."""
        if not self._has_companion_indexes:
            return []
        return super().get_companion_indexes()

    def downgrade_drops(self) -> list[DropStatement]:
        """Return ordered downgrade drop statements for the session store."""
        return [DropStatement(statement) for statement in self._drop_table_sql()]

    async def create_table(self) -> None:
        """Create the Litestar session table when schema creation is enabled."""
        if self._check_create_schema_enabled and not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        if self._is_async_config():
            statements = self._create_table_statements()
            async with self._open_session_async(self._ddl_session_kwargs()) as (driver, owned):
                await self._prepare_driver_async(driver)
                for stmt in statements:
                    await (driver.execute_script(stmt) if self._create_uses_script else driver.execute(stmt))
                if owned and self._commit_after_write:
                    await driver.commit()
            if self._log_writes:
                self._log_table_created()
        else:
            await self._dispatch_sync(self._create_table_sync)
        if self._reconcile_after_create_table:
            await self.reconcile_schema(assume_existing=True)

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Retrieve session payload bytes by key, optionally sliding its expiration timestamp."""
        if not self._is_async_config():
            return await self._dispatch_sync(self._get_sync, key, renew_for)
        now = datetime.now(UTC)
        select_sql, select_params = self._get_query(key)
        try:
            if self._separate_write_session_on_get:
                async with self._open_session_async(self._read_session_kwargs()) as (driver, _):
                    await self._prepare_driver_async(driver)
                    row = await driver.select_one_or_none(select_sql, *select_params)
                return await self._finalize_get_async(key, row, renew_for, now, active_driver=None, owned=False)
            async with self._open_session_async(self._read_session_kwargs()) as (driver, owned):
                await self._prepare_driver_async(driver)
                row = await driver.select_one_or_none(select_sql, *select_params)
                return await self._finalize_get_async(key, row, renew_for, now, active_driver=driver, owned=owned)
        except Exception as exc:
            if self._is_table_missing(exc):
                return None
            raise

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Insert or update a session record."""
        if not self._is_async_config():
            await self._dispatch_sync(self._set_sync, key, value, expires_in)
            return
        data = self._value_to_bytes(value)
        encoded_exp = self._encode_expires_at(self._calculate_expires_at(expires_in))
        sql, params = self._set_query(key, data, encoded_exp)
        delete_first = self._sql is not None and self._sql.templates.delete_before_set
        async with self._open_session_async(self._write_session_kwargs()) as (driver, owned):
            await self._prepare_driver_async(driver)
            if delete_first:
                del_sql, del_params = self._delete_query(key)
                await driver.execute(del_sql, *del_params)
            await driver.execute(sql, *params)
            if owned and self._commit_after_write:
                await driver.commit()

    async def delete(self, key: str) -> None:
        """Delete a single session row by key."""
        if not self._is_async_config():
            await self._dispatch_sync(self._delete_sync, key)
            return
        sql, params = self._delete_query(key)
        try:
            async with self._open_session_async(self._write_session_kwargs()) as (driver, owned):
                await self._prepare_driver_async(driver)
                await driver.execute(sql, *params)
                if owned and self._commit_after_write:
                    await driver.commit()
        except Exception as exc:
            if self._is_table_missing(exc):
                return
            raise

    async def delete_all(self) -> None:
        """Delete all stored session rows."""
        if not self._is_async_config():
            await self._dispatch_sync(self._delete_all_sync)
            return
        sql, params = self._delete_all_query()
        try:
            async with self._open_session_async(self._write_session_kwargs()) as (driver, owned):
                await self._prepare_driver_async(driver)
                await driver.execute(sql, *params)
                if owned and self._commit_after_write:
                    await driver.commit()
            if self._log_writes:
                self._log_delete_all()
        except Exception as exc:
            if self._is_table_missing(exc):
                return
            raise

    async def exists(self, key: str) -> bool:
        """Return True when an unexpired session exists for key."""
        if not self._is_async_config():
            return await self._dispatch_sync(self._exists_sync, key)
        sql, params = self._exists_query(key)
        now = datetime.now(UTC)
        try:
            async with self._open_session_async(self._read_session_kwargs()) as (driver, _):
                await self._prepare_driver_async(driver)
                if self._uses_select_value:
                    return await driver.select_value_or_none(sql, *params) is not None
                row = await driver.select_one_or_none(sql, *params)
        except Exception as exc:
            if self._is_table_missing(exc):
                return False
            raise
        return self._evaluate_exists_row(row, now)

    async def expires_in(self, key: str) -> int | None:
        """Return remaining lifetime in seconds for key, or None when absent or permanent."""
        if not self._is_async_config():
            return await self._dispatch_sync(self._expires_in_sync, key)
        sql, params = self._expires_in_query(key)
        try:
            async with self._open_session_async(self._read_session_kwargs()) as (driver, _):
                await self._prepare_driver_async(driver)
                if self._uses_select_value:
                    raw = await driver.select_value_or_none(sql, *params)
                else:
                    row = await driver.select_one_or_none(sql, *params)
                    raw = None if row is None else self._row_value(row, "expires_at", 0)
        except Exception as exc:
            if self._is_table_missing(exc):
                return None
            raise
        return self._remaining_ttl_seconds(raw)

    async def delete_expired(self) -> int:
        """Delete all expired session rows and return the affected row count."""
        if not self._is_async_config():
            return await self._dispatch_sync(self._delete_expired_sync)
        sql, params = self._delete_expired_query(datetime.now(UTC))
        try:
            async with self._open_session_async(self._write_session_kwargs()) as (driver, owned):
                await self._prepare_driver_async(driver)
                if self._delete_expired_uses_select:
                    count = len(await driver.select(sql, *params))
                else:
                    count = _extract_affected_count(await driver.execute(sql, *params))
                if owned and self._commit_after_write:
                    await driver.commit()
        except Exception as exc:
            if self._is_table_missing(exc):
                return 0
            raise
        if count > 0 and self._log_writes:
            self._log_delete_expired(count)
        return count

    def _resolve_table_ref(self) -> str:
        return self._table_name

    def _sql_templates(self) -> LitestarSQLTemplates | None:
        return self._templates

    def _point_params(self, key: str) -> dict[str, Any]:
        return {"session_id": key}

    def _encode_set_data(self, data: bytes) -> Any:
        return data

    def _now_ts(self) -> Any:
        return self._encode_expires_at(datetime.now(UTC))

    def _set_params(self, key: str, data: bytes, encoded_expires_at: Any) -> tuple[Any, ...]:
        compiled = self._require_compiled_sql()
        encoded_data = self._encode_set_data(data)
        style = compiled.templates.param_style
        if style == "sharded":
            return ({**self._point_params(key), "data": encoded_data, "expires_at": encoded_expires_at},)
        if style == "named":
            return ({"session_id": key, "data": encoded_data, "expires_at": encoded_expires_at},)
        if compiled.templates.pass_now_ts:
            return (key, encoded_data, encoded_expires_at, self._now_ts())
        return (key, encoded_data, encoded_expires_at)

    def _require_compiled_sql(self) -> "_CompiledLitestarSQL":
        if self._sql is None:
            raise NotImplementedError
        return self._sql

    def _is_async_config(self) -> bool:
        return bool(getattr(self._config, "is_async", False))

    def _ddl_session_kwargs(self) -> dict[str, Any]:
        return {}

    def _read_session_kwargs(self) -> dict[str, Any]:
        return {}

    def _write_session_kwargs(self) -> dict[str, Any]:
        return {}

    def _prepare_driver_sync(self, driver: Any) -> None:
        """Prepare a synchronous driver before executing store queries."""

    async def _prepare_driver_async(self, driver: Any) -> None:
        """Prepare an asynchronous driver before executing store queries."""

    def _is_table_missing(self, exc: Exception) -> bool:
        return False

    def _encode_expires_at(self, expires_at: datetime | None) -> Any:
        return expires_at

    def _decode_expires_at(self, raw: Any) -> datetime | None:
        if raw is None:
            return None
        if isinstance(raw, datetime):
            return raw.replace(tzinfo=UTC) if raw.tzinfo is None else raw.astimezone(UTC)
        dt = datetime.fromisoformat(str(raw))
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)

    def _create_table_statements(self) -> list[str]:
        return [self._table_ddl()]

    def _key_params(self, key: str, *, include_now: bool = False) -> tuple[Any, ...]:
        compiled = self._require_compiled_sql()
        style = compiled.templates.param_style
        if style == "sharded":
            return (self._point_params(key),)
        if style == "named":
            return ({"session_id": key},)
        if include_now and compiled.templates.pass_now_ts:
            return (key, self._now_ts())
        return (key,)

    def _get_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return self._require_compiled_sql().get, self._key_params(key, include_now=True)

    def _renew_query(self, key: str, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        compiled = self._require_compiled_sql()
        style = compiled.templates.param_style
        if style == "sharded":
            return compiled.renew, ({**self._point_params(key), "expires_at": encoded_expires_at},)
        if style == "named":
            return compiled.renew, ({"expires_at": encoded_expires_at, "session_id": key},)
        if compiled.templates.pass_now_ts:
            return compiled.renew, (encoded_expires_at, self._now_ts(), key)
        return compiled.renew, (encoded_expires_at, key)

    def _set_query(self, key: str, data: bytes, encoded_expires_at: Any) -> tuple[str, tuple[Any, ...]]:
        return self._require_compiled_sql().set, self._set_params(key, data, encoded_expires_at)

    def _delete_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return self._require_compiled_sql().delete, self._key_params(key)

    def _delete_all_query(self) -> tuple[str, tuple[Any, ...]]:
        return self._require_compiled_sql().delete_all, ()

    def _exists_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return self._require_compiled_sql().exists, self._key_params(key, include_now=True)

    def _expires_in_query(self, key: str) -> tuple[str, tuple[Any, ...]]:
        return self._require_compiled_sql().expires_in, self._key_params(key)

    def _delete_expired_query(self, now: datetime) -> tuple[str, tuple[Any, ...]]:
        compiled = self._require_compiled_sql()
        mode = compiled.templates.delete_expired_param
        if mode == "iso_now":
            return compiled.delete_expired, ({"now": now.isoformat()},)
        if mode == "encoded_now":
            return compiled.delete_expired, (self._encode_expires_at(now),)
        return compiled.delete_expired, ()

    def _should_use_threadpool_for_sync(self) -> bool:
        """Return whether synchronous store operations should run on a worker thread."""
        return self._use_threadpool_for_sync

    @asynccontextmanager
    async def _open_session_async(self, session_kwargs: dict[str, Any]) -> AsyncGenerator[tuple[Any, bool]]:
        store_session = getattr(self, "_store_session", None)
        if not session_kwargs and store_session is not None:
            open_fn = cast("Callable[[], Any]", store_session)
            async with open_fn() as leased:
                yield leased.session, bool(leased.owned)
            return
        async with self._config.provide_session(**session_kwargs) as driver:
            yield driver, True

    @contextmanager
    def _open_session_sync(self, session_kwargs: dict[str, Any]) -> Generator[tuple[Any, bool]]:
        store_session = getattr(self, "_store_session_sync", None)
        if not session_kwargs and store_session is not None:
            open_fn = cast("Callable[[], Any]", store_session)
            with open_fn() as leased:
                yield leased.session, bool(leased.owned)
            return
        with self._config.provide_session(**session_kwargs) as driver:
            yield driver, True

    async def _dispatch_sync[T](self, fn: Callable[..., T], *args: Any) -> T:
        if self._should_use_threadpool_for_sync():
            run_sync_fn = getattr(self, "_run_sync", None)
            if run_sync_fn is not None:
                runner = cast("Callable[..., Any]", run_sync_fn)
                return cast("T", await runner(fn, *args))
            return await async_(fn)(*args)
        return fn(*args)

    def _evaluate_exists_row(self, row: Any, now: datetime) -> bool:
        if row is None:
            return False
        if self._check_expiry_in_python:
            expires_raw = self._row_value(row, "expires_at", 0)
            if expires_raw is None:
                return True
            expires_dt = self._decode_expires_at(expires_raw)
            return expires_dt is None or expires_dt > now
        return True

    def _remaining_ttl_seconds(self, raw: Any) -> int | None:
        expires_dt = self._decode_expires_at(raw)
        if expires_dt is None:
            return None
        return max(0, int((expires_dt - datetime.now(UTC)).total_seconds()))

    async def _execute_write_async(
        self,
        driver: Any | None,
        sql: str,
        params: tuple[Any, ...],
        *,
        owned: bool = True,
    ) -> None:
        if driver is not None:
            await driver.execute(sql, *params)
            if owned and self._commit_after_write:
                await driver.commit()
            return
        async with self._open_session_async(self._write_session_kwargs()) as (w_driver, w_owned):
            await self._prepare_driver_async(w_driver)
            await w_driver.execute(sql, *params)
            if w_owned and self._commit_after_write:
                await w_driver.commit()

    def _execute_write_sync(
        self,
        driver: Any | None,
        sql: str,
        params: tuple[Any, ...],
        *,
        owned: bool = True,
    ) -> None:
        if driver is not None:
            driver.execute(sql, *params)
            if owned and self._commit_after_write:
                driver.commit()
            return
        with self._open_session_sync(self._write_session_kwargs()) as (w_driver, w_owned):
            self._prepare_driver_sync(w_driver)
            w_driver.execute(sql, *params)
            if w_owned and self._commit_after_write:
                w_driver.commit()

    async def _finalize_get_async(
        self,
        key: str,
        row: Any,
        renew_for: int | timedelta | None,
        now: datetime,
        *,
        active_driver: Any | None,
        owned: bool = True,
    ) -> bytes | None:
        if row is None:
            return None
        expires_raw = self._row_value(row, "expires_at", 1)
        if self._check_expiry_in_python and expires_raw is not None:
            expires_dt = self._decode_expires_at(expires_raw)
            if expires_dt is not None and expires_dt <= now:
                del_sql, del_params = self._delete_query(key)
                await self._execute_write_async(active_driver, del_sql, del_params, owned=owned)
                return None
        if renew_for is not None and expires_raw is not None:
            new_exp = self._calculate_expires_at(renew_for)
            if new_exp is not None:
                upd_sql, upd_params = self._renew_query(key, self._encode_expires_at(new_exp))
                await self._execute_write_async(active_driver, upd_sql, upd_params, owned=owned)
        return self._coerce_bytes(self._row_value(row, "data", 0))

    def _finalize_get_sync(
        self,
        key: str,
        row: Any,
        renew_for: int | timedelta | None,
        now: datetime,
        *,
        active_driver: Any | None,
        owned: bool = True,
    ) -> bytes | None:
        if row is None:
            return None
        expires_raw = self._row_value(row, "expires_at", 1)
        if self._check_expiry_in_python and expires_raw is not None:
            expires_dt = self._decode_expires_at(expires_raw)
            if expires_dt is not None and expires_dt <= now:
                del_sql, del_params = self._delete_query(key)
                self._execute_write_sync(active_driver, del_sql, del_params, owned=owned)
                return None
        if renew_for is not None and expires_raw is not None:
            new_exp = self._calculate_expires_at(renew_for)
            if new_exp is not None:
                upd_sql, upd_params = self._renew_query(key, self._encode_expires_at(new_exp))
                self._execute_write_sync(active_driver, upd_sql, upd_params, owned=owned)
        return self._coerce_bytes(self._row_value(row, "data", 0))

    def _create_table_sync(self) -> None:
        statements = self._create_table_statements()
        with self._open_session_sync(self._ddl_session_kwargs()) as (driver, owned):
            self._prepare_driver_sync(driver)
            for stmt in statements:
                if self._create_uses_script:
                    driver.execute_script(stmt)
                else:
                    driver.execute(stmt)
            if owned and self._commit_after_write:
                driver.commit()
        if self._log_writes:
            self._log_table_created()

    def _get_sync(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        now = datetime.now(UTC)
        select_sql, select_params = self._get_query(key)
        try:
            if self._separate_write_session_on_get:
                with self._open_session_sync(self._read_session_kwargs()) as (driver, _):
                    self._prepare_driver_sync(driver)
                    row = driver.select_one_or_none(select_sql, *select_params)
                return self._finalize_get_sync(key, row, renew_for, now, active_driver=None, owned=False)
            with self._open_session_sync(self._read_session_kwargs()) as (driver, owned):
                self._prepare_driver_sync(driver)
                row = driver.select_one_or_none(select_sql, *select_params)
                return self._finalize_get_sync(key, row, renew_for, now, active_driver=driver, owned=owned)
        except Exception as exc:
            if self._is_table_missing(exc):
                return None
            raise

    def _set_sync(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        data = self._value_to_bytes(value)
        encoded_exp = self._encode_expires_at(self._calculate_expires_at(expires_in))
        sql, params = self._set_query(key, data, encoded_exp)
        delete_first = self._sql is not None and self._sql.templates.delete_before_set
        with self._open_session_sync(self._write_session_kwargs()) as (driver, owned):
            self._prepare_driver_sync(driver)
            if delete_first:
                del_sql, del_params = self._delete_query(key)
                driver.execute(del_sql, *del_params)
            driver.execute(sql, *params)
            if owned and self._commit_after_write:
                driver.commit()

    def _delete_sync(self, key: str) -> None:
        sql, params = self._delete_query(key)
        try:
            with self._open_session_sync(self._write_session_kwargs()) as (driver, owned):
                self._prepare_driver_sync(driver)
                driver.execute(sql, *params)
                if owned and self._commit_after_write:
                    driver.commit()
        except Exception as exc:
            if self._is_table_missing(exc):
                return
            raise

    def _delete_all_sync(self) -> None:
        sql, params = self._delete_all_query()
        try:
            with self._open_session_sync(self._write_session_kwargs()) as (driver, owned):
                self._prepare_driver_sync(driver)
                driver.execute(sql, *params)
                if owned and self._commit_after_write:
                    driver.commit()
            if self._log_writes:
                self._log_delete_all()
        except Exception as exc:
            if self._is_table_missing(exc):
                return
            raise

    def _exists_sync(self, key: str) -> bool:
        sql, params = self._exists_query(key)
        now = datetime.now(UTC)
        try:
            with self._open_session_sync(self._read_session_kwargs()) as (driver, _):
                self._prepare_driver_sync(driver)
                if self._uses_select_value:
                    return driver.select_value_or_none(sql, *params) is not None
                row = driver.select_one_or_none(sql, *params)
        except Exception as exc:
            if self._is_table_missing(exc):
                return False
            raise
        return self._evaluate_exists_row(row, now)

    def _expires_in_sync(self, key: str) -> int | None:
        sql, params = self._expires_in_query(key)
        try:
            with self._open_session_sync(self._read_session_kwargs()) as (driver, _):
                self._prepare_driver_sync(driver)
                if self._uses_select_value:
                    raw = driver.select_value_or_none(sql, *params)
                else:
                    row = driver.select_one_or_none(sql, *params)
                    raw = None if row is None else self._row_value(row, "expires_at", 0)
        except Exception as exc:
            if self._is_table_missing(exc):
                return None
            raise
        return self._remaining_ttl_seconds(raw)

    def _delete_expired_sync(self) -> int:
        sql, params = self._delete_expired_query(datetime.now(UTC))
        try:
            with self._open_session_sync(self._write_session_kwargs()) as (driver, owned):
                self._prepare_driver_sync(driver)
                if self._delete_expired_uses_select:
                    count = len(driver.select(sql, *params))
                else:
                    count = _extract_affected_count(driver.execute(sql, *params))
                if owned and self._commit_after_write:
                    driver.commit()
        except Exception as exc:
            if self._is_table_missing(exc):
                return 0
            raise
        if count > 0 and self._log_writes:
            self._log_delete_expired(count)
        return count


class _CompiledLitestarSQL(msgspec.Struct, frozen=True):
    """Pre-formatted Litestar session store SQL strings bound to a validated table reference."""

    templates: LitestarSQLTemplates
    get: str
    renew: str
    set: str
    delete: str
    delete_all: str
    exists: str
    expires_in: str
    delete_expired: str


def _compile_litestar_sql(templates: LitestarSQLTemplates, table_ref: str) -> _CompiledLitestarSQL:
    return _CompiledLitestarSQL(
        templates=templates,
        get=templates.get_sql.format(table=table_ref),
        renew=templates.renew_sql.format(table=table_ref),
        set=templates.set_sql.format(table=table_ref),
        delete=templates.delete_sql.format(table=table_ref),
        delete_all=templates.delete_all_sql.format(table=table_ref),
        exists=templates.exists_sql.format(table=table_ref),
        expires_in=templates.expires_in_sql.format(table=table_ref),
        delete_expired=templates.delete_expired_sql.format(table=table_ref),
    )


def _unwrap_quoted_segment(segment: str, *, allow_bracket_quotes: bool) -> str | None:
    if not segment or segment != segment.strip():
        return None
    if allow_bracket_quotes and segment.startswith("["):
        if len(segment) < _MIN_QUOTED_SEGMENT_LENGTH or not segment.endswith("]"):
            return None
        inner = segment[1:-1]
        if "[" in inner or "]" in inner.replace("]]", ""):
            return None
        return inner.replace("]]", "]")
    if segment.startswith('"'):
        if len(segment) < _MIN_QUOTED_SEGMENT_LENGTH or not segment.endswith('"'):
            return None
        inner = segment[1:-1]
        if '"' in inner.replace('""', ""):
            return None
        return inner.replace('""', '"')
    return segment


def _extract_affected_count(result: Any) -> int:
    raw_count = getattr(result, "rows_affected", 0) or getattr(result, "num_rows", 0) or 0
    return int(raw_count) if raw_count > 0 else 0
