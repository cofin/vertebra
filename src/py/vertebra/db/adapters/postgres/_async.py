"""Native asynchronous PostgreSQL driver backed by ``vertebra._postgres``."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from operator import attrgetter
from typing import TYPE_CHECKING, Any, Literal

from anyio import CancelScope

from vertebra._vertebra import InterfaceError, RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.postgres._base import _maybe_await, _PostgresDriverBase
from vertebra.db.adapters.postgres.arrow import load_arrow_async
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.core import PostgreSQLCore
from vertebra.db.adapters.postgres.notify import AsyncPostgresNotificationSource, PostgresNotifyConfig
from vertebra.db.adapters.postgres.options import build_native_client_options, is_postgres_auth_rejection
from vertebra.db.adapters.postgres.pipeline import AsyncPostgresPipeline
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.rls import TenantScopeConfig
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.schema import to_value_type

if TYPE_CHECKING:
    from vertebra._postgres import (
        AsyncPostgresArrowStream,
        AsyncPostgresClient,
        AsyncPostgresCopyIn,
        AsyncPostgresCopyOut,
        AsyncPostgresCursor,
        AsyncPostgresPool,
    )
    from vertebra.db.adapters.postgres.types import (
        PostgresArrowResult,
        PostgresPipelineOperation,
        PostgresPipelineOutcome,
        PostgresValue,
    )
    from vertebra.db.cdc import ChangeFeed

__all__ = ("AsyncPostgreSQLDriver",)

_logger = logging.getLogger(__name__)


class AsyncPostgreSQLDriver(
    _PostgresDriverBase["AsyncPostgresPool", "AsyncPostgresClient"],
    AsyncDatabaseDriver[PostgreSQLConfig],
):
    """Asynchronous PostgreSQL driver directly wrapping ``AsyncPostgresPool`` and ``AsyncPostgresClient``."""

    __slots__ = (
        "_active_client",
        "_client_factory",
        "_dialer",
        "_events",
        "_fast_pool",
        "_in_transaction",
        "_lease_at_checkout",
        "_next_savepoint_token",
        "_owns_pool",
        "_pool",
        "_pool_token",
        "_pool_validated",
        "_savepoint_tokens",
        "_session_context",
        "_tenant_conn",
        "_tx_conn",
        "_tx_owns_conn",
    )

    async def connect(self) -> AsyncPostgreSQLDriver:
        """Initialize or reopen the asynchronous connection pool."""
        self._closed = False
        await self._ensure_pool_async()
        return self

    async def begin(self) -> None:
        """Begin an explicit async transaction on a pinned pooled connection."""
        self._ensure_open()
        if self._tx_conn is not None:
            return
        if self._tenant_conn is not None:
            client = self._tenant_conn
            owns_conn = False
        else:
            client = await self._acquire_pool_client()
            owns_conn = True
        try:
            await client.begin()
        except BaseException:
            if owns_conn:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await self._release_pooled_client(client, evict=True)
            raise
        self._tx_conn = client
        self._tx_owns_conn = owns_conn
        self._in_transaction = True

    async def commit(self) -> None:
        """Commit the active async transaction and release its pinned pooled lease."""
        self._savepoint_tokens.clear()
        client = self._tx_conn
        owns_conn = self._tx_owns_conn
        self._tx_conn = None
        self._tx_owns_conn = False
        self._in_transaction = False
        if client is None:
            return
        try:
            await client.commit()
        except BaseException:
            if owns_conn:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await self._release_pooled_client(client, evict=True)
            raise
        if owns_conn:
            with CancelScope(shield=True):
                await self._release_pooled_client(client, evict=False)

    async def rollback(self) -> None:
        """Roll back the active async transaction, shielding eviction if cancelled or reset fails."""
        self._savepoint_tokens.clear()
        client = self._tx_conn
        owns_conn = self._tx_owns_conn
        self._tx_conn = None
        self._tx_owns_conn = False
        self._in_transaction = False
        if client is None:
            return
        with CancelScope(shield=True):
            try:
                await client.rollback()
            except BaseException:
                if owns_conn:
                    with contextlib.suppress(Exception):
                        await self._release_pooled_client(client, evict=True)
                else:
                    await self._evict_pinned_connections()
                raise
            if owns_conn:
                await self._release_pooled_client(client, evict=False)

    async def savepoint(self, token: int | None = None) -> int:
        """Create a numeric savepoint inside the active async transaction."""
        self._ensure_open()
        if not self._in_transaction or self._tx_conn is None:
            msg = "Savepoints require an active PostgreSQL transaction"
            raise InterfaceError(msg)
        resolved = PostgreSQLCore.validate_savepoint_token(token, self._next_token)
        await self._tx_conn.savepoint(resolved)
        self._savepoint_tokens.append(resolved)
        return resolved

    async def release_savepoint(self, token: int) -> None:
        """Release an active numeric savepoint inside the active async transaction."""
        self._ensure_open()
        if not self._in_transaction or self._tx_conn is None:
            msg = "Savepoints require an active PostgreSQL transaction"
            raise InterfaceError(msg)
        resolved = PostgreSQLCore.validate_savepoint_token(token, self._next_token)
        await self._tx_conn.release_savepoint(resolved)
        with contextlib.suppress(ValueError):
            self._savepoint_tokens.remove(resolved)

    async def rollback_to_savepoint(self, token: int) -> None:
        """Roll back the active async transaction state to numeric savepoint ``token``."""
        self._ensure_open()
        if not self._in_transaction or self._tx_conn is None:
            msg = "Savepoints require an active PostgreSQL transaction"
            raise InterfaceError(msg)
        resolved = PostgreSQLCore.validate_savepoint_token(token, self._next_token)
        await self._tx_conn.rollback_to_savepoint(resolved)

    async def enter_tenant_scope(
        self,
        tenant_value: str,
        config: TenantScopeConfig = PostgreSQLCore.DEFAULT_TENANT_SCOPE,
    ) -> str:
        """Pin an async session and bind ``config.setting_name`` via parameterized ``set_config``."""
        self._ensure_open()
        tenant_str = str(tenant_value)
        sql, params = PostgreSQLCore.build_session_guc_sql(
            tenant_str,
            config,
            is_local=self._tx_conn is not None,
        )
        setting_name = params[0]
        if self._tx_conn is not None:
            await self.execute(sql, params)
            self._session_context[setting_name] = tenant_str
            return tenant_str
        if self._tenant_conn is None:
            self._tenant_conn = await self._acquire_pool_client()
        try:
            await self.execute(sql, params)
        except BaseException:
            with CancelScope(shield=True):
                await self.evict_connection()
            raise
        self._session_context[setting_name] = tenant_str
        return tenant_str

    async def exit_tenant_scope(self, config: TenantScopeConfig = PostgreSQLCore.DEFAULT_TENANT_SCOPE) -> None:
        """Reset the tenant session setting asynchronously, evicting tainted connections on error."""
        sql, params = PostgreSQLCore.build_session_guc_sql(
            "",
            config,
            is_local=self._tx_conn is not None,
        )
        self._session_context.pop(params[0], None)
        if self._tx_conn is not None:
            try:
                await self.execute(sql, params)
            except BaseException:
                with CancelScope(shield=True):
                    await self.evict_connection()
                raise
            return
        tenant_conn = self._tenant_conn
        if tenant_conn is None:
            return
        try:
            await self.execute(sql, params)
        except BaseException:
            with CancelScope(shield=True):
                await self.evict_connection()
            raise
        if not self._session_context:
            self._tenant_conn = None
            with CancelScope(shield=True):
                await self._release_pooled_client(tenant_conn, evict=False)

    async def evict_connection(self) -> None:
        """Clear session tenant context and discard any pinned physical connection."""
        self._session_context.clear()
        with CancelScope(shield=True):
            await self._evict_pinned_connections()

    async def cancel(self) -> None:
        """Interrupt an active async query or pinned transaction client idempotently."""
        target = self._active_client or self._tx_conn or self._tenant_conn
        if target is None:
            return
        await target.cancel()

    async def close(self) -> None:
        """Roll back open transactions, close tracked event sessions, and drain the pool."""
        was_in_tx = self._in_transaction
        tx_error: BaseException | None = None
        events_error: BaseException | None = None
        pool_error: BaseException | None = None
        self._closed = True
        self._fast_pool = None
        self._pool_validated = False
        with CancelScope(shield=True):
            if was_in_tx:
                try:
                    await self.rollback()
                except BaseException as exc:
                    _logger.debug("Async PostgreSQL close rollback failed", exc_info=True)
                    tx_error = exc
            await self._evict_pinned_connections()
            try:
                await self._events.close_all()
            except BaseException as exc:
                _logger.debug("Async PostgreSQL event registry close failed", exc_info=True)
                events_error = exc
            pool = self._pool
            if pool is not None:
                try:
                    if not getattr(pool, "closed", False):
                        await _maybe_await(pool.close())
                except BaseException as exc:
                    _logger.debug("Async PostgreSQL pool close failed", exc_info=True)
                    pool_error = exc
                finally:
                    if self._owns_pool:
                        self._pool = None
                        self._pool_token = None
        first_error = tx_error or events_error or pool_error
        if first_error is not None:
            raise first_error

    def cursor(self, *, lazy_begin: bool = False) -> AsyncPostgresCursor:
        """Return a native asynchronous cursor on the pinned session or pool without acquiring a lease."""
        self._ensure_open()
        if self._tx_conn is not None:
            tx_cursor: AsyncPostgresCursor = self._tx_conn.cursor(lazy_begin=lazy_begin)
            return tx_cursor
        if self._tenant_conn is not None:
            tenant_cursor: AsyncPostgresCursor = self._tenant_conn.cursor(lazy_begin=lazy_begin)
            return tenant_cursor
        if lazy_begin:
            msg = "lazy_begin needs a session; this driver is pooled"
            raise InterfaceError(msg)
        pool_cursor: AsyncPostgresCursor = self._ensure_pool_sync().cursor()
        return pool_cursor

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Asynchronously execute a DML or DDL statement and return affected row count."""
        rowcount: int
        rowcount, _ = await self._single_call(_EXECUTE_DML, sql, parameters, kwargs)
        return rowcount

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Execute a statement and return its row count and last row id."""
        outcome: tuple[int, Any] = await self._single_call(_EXECUTE_DML, sql, parameters, kwargs)
        return outcome

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Asynchronously execute a query returning projected tuple rows and ordered column names."""
        options = {"json_decode_mode": json_decode_mode} if json_decode_mode != "decode" else None
        result: tuple[list[tuple[Any, ...]], tuple[str, ...]] = await self._single_call(
            _FETCH_ROWS, sql, parameters, kwargs, options
        )
        return result

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Asynchronously execute a query and return unboxed tuple rows."""
        options = {"json_decode_mode": json_decode_mode} if json_decode_mode != "decode" else None
        rows: list[tuple[Any, ...]]
        rows, _ = await self._single_call(_FETCH_ROWS, sql, parameters, kwargs, options)
        return rows

    async def fetch_json_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse:
        """Return a JSON array of row objects encoded by PostgreSQL's native driver."""
        result: RawJsonResponse = await self._single_call(
            _FETCH_JSON_BYTES, sql, parameters, kwargs, {"status": status}
        )
        return result

    async def fetch_msgpack_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
        **kwargs: Any,
    ) -> RawMsgPackResponse:
        """Return a MessagePack array of row maps encoded by the native driver."""
        result: RawMsgPackResponse = await self._single_call(
            _FETCH_MSGPACK_BYTES, sql, parameters, kwargs, {"status": status}
        )
        return result

    async def fetch_raw_json_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse | None:
        """Return the sole JSON value, or None for an empty result. SQL NULL yields JSON null."""
        result: RawJsonResponse | None = await self._single_call(
            _FETCH_RAW_JSON_VALUE, sql, parameters, kwargs, {"status": status}
        )
        return result

    async def fetch_structs[T](
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[T],
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> list[T]:
        """Hydrate msgspec structs directly from the projected PostgreSQL rows."""
        result: list[T] = await self._single_call(
            _FETCH_STRUCTS, sql, parameters, kwargs, {"schema_type": schema_type, "json_decode_mode": json_decode_mode}
        )
        return result

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Asynchronously execute a `SELECT` query and hydrate rows into dictionaries or `schema_type` instances."""
        if schema_type is None or schema_type is dict:
            dict_rows: list[Any] = await self._single_call(_FETCH_DICTS, sql, parameters, kwargs)
            return dict_rows
        rows, names = await self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
        return self.hydrate_rows(rows, names, schema_type)

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Asynchronously execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        value = await self._single_call(_FETCH_VALUE, sql, parameters, kwargs)
        if value_type is not None and value is not None and type(value) is not value_type:
            return to_value_type(value, value_type)
        return value

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Asynchronously execute ``sql`` across all parameter sets using one leased session."""
        self._ensure_open()
        if not parameter_sets:
            return 0
        kwargs.pop("timeout", None)
        kwargs.pop("parameter_oids", None)
        annotated_sql = self._annotate_sql(sql, **kwargs)
        client: AsyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = await self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                cursor: AsyncPostgresCursor = client.cursor()
                await cursor.executemany(annotated_sql, parameter_sets)
            finally:
                self._active_client = prev_active
        except BaseException:
            if owns_client and client is not None:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await self._release_pooled_client(client, evict=True)
            raise
        else:
            if owns_client:
                with CancelScope(shield=True):
                    await self._release_pooled_client(client, evict=False)
            return max(cursor.rowcount, 0)

    def pipeline(self) -> AsyncPostgresPipeline:
        """Open an asynchronous pipeline bound to the active transaction or a single pooled lease."""
        self._ensure_open()
        pinned = self._tx_conn or self._tenant_conn
        if pinned is not None:
            return AsyncPostgresPipeline(pinned, prepare=PostgreSQLCore.prepare_query, release=None)
        lease = _AsyncPipelineLease(
            self._acquire_pool_client,
            lambda client, evict: self._release_pooled_client(client, evict=evict),
        )
        return AsyncPostgresPipeline(
            lease,
            prepare=PostgreSQLCore.prepare_query,
            release=lease.release,
        )

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        max_result_bytes: int = PostgreSQLCore.DEFAULT_ARROW_MAX_RESULT_BYTES,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query directly into inline Arrow IPC bytes or a ``VTBARROW`` SHM cursor."""
        timeout = kwargs.pop("timeout", None)
        parameter_oids = kwargs.pop("parameter_oids", None)
        compiled_sql, compiled_params = PostgreSQLCore.prepare_query(sql, parameters)
        annotated_sql = self._annotate_sql(compiled_sql, **kwargs)
        client: AsyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = await self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                result: PostgresArrowResult = await client.select_to_arrow(
                    annotated_sql,
                    compiled_params or None,
                    parameter_oids=parameter_oids,
                    timeout=timeout,
                    threshold_rows=threshold_rows,
                    max_result_bytes=max_result_bytes,
                )
            finally:
                self._active_client = prev_active
        except BaseException:
            if owns_client and client is not None:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await self._release_pooled_client(client, evict=True)
            raise
        else:
            if owns_client:
                with CancelScope(shield=True):
                    await self._release_pooled_client(client, evict=False)
            return PostgreSQLCore.arrow_result_to_cursor(result)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> AsyncGenerator[ArrowCursor, None]:
        """Stream server-portal Arrow SHM batches asynchronously while pinning any leased client."""
        parameter_oids = kwargs.pop("parameter_oids", None)
        compiled_sql, compiled_params = PostgreSQLCore.prepare_query(sql, parameters)
        annotated_sql = self._annotate_sql(compiled_sql, **kwargs)
        self._ensure_open()

        async def _aiterate() -> AsyncGenerator[ArrowCursor, None]:
            client: AsyncPostgresClient | None = None
            owns_client = False
            stream: AsyncPostgresArrowStream | None = None
            completed = False
            try:
                client, owns_client = await self._acquire_session_client()
                stream = client.stream_arrow_batches(
                    annotated_sql,
                    compiled_params or None,
                    parameter_oids=parameter_oids,
                    batch_size=batch_size,
                    columns=columns,
                )
                async for native_cursor in stream:
                    cursor_cols: Sequence[str] = columns if columns is not None else tuple(native_cursor.columns)
                    yield ArrowCursor(
                        native_cursor,
                        columns=cursor_cols,
                        used_shm=True,
                        shm_cursor=native_cursor,
                        row_count=native_cursor.row_count,
                    )
                completed = True
            finally:
                with CancelScope(shield=True):
                    if stream is not None:
                        with contextlib.suppress(Exception):
                            await stream.aclose()
                    if owns_client and client is not None:
                        with contextlib.suppress(Exception):
                            await self._release_pooled_client(client, evict=not completed)

        return _aiterate()

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an Arrow source or sequence into ``table_name`` over async binary COPY."""
        self._ensure_open()
        PostgreSQLCore.validate_arrow_target_identifiers(table_name, columns=columns, schema_name=schema_name)
        source = PostgreSQLCore.coerce_arrow_source(data, columns)
        if source is None:
            return 0
        client: AsyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = await self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                inserted = await load_arrow_async(
                    client,
                    table_name,
                    source,
                    columns=columns,
                    schema_name=schema_name,
                )
            finally:
                self._active_client = prev_active
        except BaseException:
            if owns_client and client is not None:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await self._release_pooled_client(client, evict=True)
            raise
        else:
            if owns_client:
                with CancelScope(shield=True):
                    await self._release_pooled_client(client, evict=False)
            return inserted

    @asynccontextmanager
    async def copy_to(self, sql: str) -> AsyncGenerator[AsyncPostgresCopyOut]:
        """Open an asynchronous binary ``COPY ... TO STDOUT`` row stream over a pinned lease."""
        self._ensure_open()
        client, owns_client = await self._acquire_session_client()
        stream: AsyncPostgresCopyOut | None = None
        failed = False
        try:
            stream = await client.copy_to(sql)
            async with stream as entered_stream:
                yield entered_stream
        except BaseException:
            failed = True
            raise
        finally:
            with CancelScope(shield=True):
                if stream is not None:
                    with contextlib.suppress(Exception):
                        await stream.aclose()
                if owns_client:
                    with contextlib.suppress(Exception):
                        await self._release_pooled_client(client, evict=failed)

    async def copy_from(
        self,
        sql: str,
        rows: Iterable[Sequence[PostgresValue]] | AsyncIterable[Sequence[PostgresValue]],
        column_oids: Sequence[int] = (),
        *,
        batch_size: int = 1024,
    ) -> int:
        """Stream normalized binary rows into PostgreSQL ``COPY ... FROM STDIN`` asynchronously."""
        self._ensure_open()
        client, owns_client = await self._acquire_session_client()
        copy_in: AsyncPostgresCopyIn | None = None
        failed = False
        chunk_limit = max(1, int(batch_size))
        try:
            copy_in = await client.copy_from(sql)
            if isinstance(rows, AsyncIterable):
                buf: list[Sequence[PostgresValue]] = []
                async for item in rows:
                    buf.append(item)
                    if len(buf) >= chunk_limit:
                        await copy_in.write(buf, column_oids)
                        buf = []
                if buf:
                    await copy_in.write(buf, column_oids)
            else:
                for chunk in PostgreSQLCore.chunk_iterable(rows, chunk_limit):
                    await copy_in.write(chunk, column_oids)
            return int(await copy_in.finish())
        except BaseException:
            failed = True
            if copy_in is not None:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await copy_in.aclose()
            raise
        finally:
            if owns_client:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await self._release_pooled_client(client, evict=failed)

    def listen_notifications(
        self,
        config: PostgresNotifyConfig | None = None,
        *,
        change_feed: ChangeFeed | None = None,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> AsyncPostgresNotificationSource:
        """Create an AsyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        self._ensure_open()
        PostgreSQLCore.validate_direct_session_config(self.config, feature="LISTEN/NOTIFY")
        return AsyncPostgresNotificationSource(
            self,
            config,
            change_feed=change_feed,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def notification_source(
        self,
        config: PostgresNotifyConfig | None = None,
        *,
        change_feed: ChangeFeed | None = None,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> AsyncPostgresNotificationSource:
        """Create an AsyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        return self.listen_notifications(
            config,
            change_feed=change_feed,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def _ensure_pool_sync(self) -> AsyncPostgresPool:
        """Lazily construct and cache the native ``AsyncPostgresPool`` when not injected."""
        if self._pool is not None:
            if not callable(getattr(self._pool, "acquire", None)):
                msg = "Injected PostgreSQL pool must provide an acquire() method"
                raise ImproperConfigurationError(msg)
            self._publish_fast_pool()
            return self._pool
        pg_mod = PostgreSQLCore.resolve_native_module()
        token = self.config.resolve_iam_password_sync() if self.config.token_provider is not None else None
        overrides: dict[str, Any] = {"password": token} if token is not None else {}
        pool_kwargs = build_native_client_options(self.config, **overrides).to_pool_kwargs()
        pool: AsyncPostgresPool = pg_mod.AsyncPostgresPool(**pool_kwargs)
        self._pool = pool
        self._pool_token = token
        self._owns_pool = True
        self._publish_fast_pool()
        return pool

    async def _ensure_pool_async(self, *, force_refresh: bool = False) -> AsyncPostgresPool:
        """Lazily construct and cache ``AsyncPostgresPool``, rotating IAM tokens asynchronously."""
        if self._pool is not None:
            if not callable(getattr(self._pool, "acquire", None)):
                msg = "Injected PostgreSQL pool must provide an acquire() method"
                raise ImproperConfigurationError(msg)
            if self._owns_pool and self.config.token_provider is not None:
                token = await self.config.resolve_iam_password_async(force_refresh=force_refresh)
                if not force_refresh and token == self._pool_token:
                    self._publish_fast_pool()
                    return self._pool
                stale_pool = self._pool
                self._pool = None
                self._fast_pool = None
                self._pool_validated = False
                self._pool_token = None
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await _maybe_await(stale_pool.close())
            else:
                self._publish_fast_pool()
                return self._pool
        else:
            token = (
                await self.config.resolve_iam_password_async(force_refresh=force_refresh)
                if self.config.token_provider is not None
                else None
            )
        pg_mod = PostgreSQLCore.resolve_native_module()
        overrides: dict[str, Any] = {"password": token} if token is not None else {}
        pool_kwargs = build_native_client_options(self.config, **overrides).to_pool_kwargs()
        pool: AsyncPostgresPool = pg_mod.AsyncPostgresPool(**pool_kwargs)
        self._pool = pool
        self._pool_token = token
        self._owns_pool = True
        self._publish_fast_pool()
        return pool

    async def _acquire_pool_client(self) -> AsyncPostgresClient:
        """Acquire a pooled async client, refreshing IAM tokens once on authentication rejection."""
        pool = await self._ensure_pool_async()
        try:
            client = await pool.acquire()
        except Exception as exc:
            if self.config.token_provider is None or not is_postgres_auth_rejection(exc):
                raise
            invalidate_fn = getattr(self.config.token_provider, "invalidate", None)
            if callable(invalidate_fn):
                invalidate_fn()
            if self._owns_pool:
                refreshed_pool = await self._ensure_pool_async(force_refresh=True)
                client = await refreshed_pool.acquire()
            else:
                await self.config.resolve_iam_password_async(force_refresh=True)
                client = await pool.acquire()
        if self._lease_at_checkout:
            try:
                await self._attach_checkout_lease_async(client)
            except BaseException:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await self._release_pooled_client(client, evict=False)
                raise
        return client

    async def _acquire_session_client(self) -> tuple[AsyncPostgresClient, bool]:
        """Return ``(client, owns_lease)`` pinning active transaction or tenant sessions."""
        self._ensure_open()
        if self._tx_conn is not None:
            return self._tx_conn, False
        if self._tenant_conn is not None:
            return self._tenant_conn, False
        return await self._acquire_pool_client(), True

    async def _release_pooled_client(self, client: AsyncPostgresClient, *, evict: bool = False) -> None:
        """Return ``client`` to the pool or evict it when state cannot be trusted."""
        with contextlib.suppress(Exception):
            client.release_lease()
        if evict and self._pool is not None:
            evict_fn = getattr(self._pool, "evict", None)
            if callable(evict_fn):
                await _maybe_await(evict_fn(client))
                return
        await client.close()

    async def _evict_pinned_connections(self) -> None:
        """Evict any pinned async transaction or tenant-scoped session from the pool."""
        tx_conn = self._tx_conn
        tenant_conn = self._tenant_conn
        self._tx_conn = None
        self._tx_owns_conn = False
        self._tenant_conn = None
        self._in_transaction = False
        self._savepoint_tokens.clear()
        if tx_conn is not None:
            with contextlib.suppress(Exception):
                await self._release_pooled_client(tx_conn, evict=True)
        if tenant_conn is not None and tenant_conn is not tx_conn:
            with contextlib.suppress(Exception):
                await self._release_pooled_client(tenant_conn, evict=True)

    def _single_call(
        self,
        pick: Callable[[Any], Callable[..., Awaitable[Any]]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        kwargs: dict[str, Any],
        options: dict[str, Any] | None = None,
    ) -> Awaitable[Any]:
        """Return the awaitable of one native single-call method for one statement."""
        timeout = kwargs.pop("timeout", None)
        parameter_oids = kwargs.pop("parameter_oids", None)
        annotated_sql = self._annotate_sql(sql, **kwargs)
        params: Sequence[Any] | Mapping[str, Any] = parameters or ()
        target = self._tx_conn or self._tenant_conn or self._fast_pool
        if target is not None and options is None:
            return pick(target)(annotated_sql, params, parameter_oids=parameter_oids, timeout=timeout)
        if options is None:
            options = {}
        options["parameter_oids"] = parameter_oids
        options["timeout"] = timeout
        if target is not None:
            return pick(target)(annotated_sql, params, **options)
        return self._single_call_checked(pick, annotated_sql, params, options)

    async def _single_call_checked(
        self,
        pick: Callable[[Any], Callable[..., Awaitable[Any]]],
        sql: str,
        params: Sequence[Any] | Mapping[str, Any],
        options: dict[str, Any],
    ) -> Any:
        """Run one statement on a custom client, or on the pool with optional broker lease and IAM token refresh."""
        self._ensure_open()
        if self._client_factory is not None:
            client: AsyncPostgresClient | None = None
            owns_client = False
            failed = False
            try:
                client, owns_client = await self._acquire_session_client()
                prev_active = self._active_client
                self._active_client = client
                try:
                    return await pick(client)(sql, params, **options)
                finally:
                    self._active_client = prev_active
            except BaseException:
                failed = True
                raise
            finally:
                if owns_client and client is not None:
                    with CancelScope(shield=True):
                        if failed:
                            with contextlib.suppress(Exception):
                                await self._release_pooled_client(client, evict=True)
                        else:
                            await self._release_pooled_client(client, evict=False)
        lease = await self._acquire_broker_lease_async() if self._lease_at_checkout else None
        try:
            pool = (
                self._pool
                if self._pool is not None and self._pool_validated and self.config.token_provider is None
                else await self._ensure_pool_async()
            )
            try:
                return await pick(pool)(sql, params, **options)
            except Exception as exc:
                if self.config.token_provider is None or not is_postgres_auth_rejection(exc):
                    raise
                invalidate_fn = getattr(self.config.token_provider, "invalidate", None)
                if callable(invalidate_fn):
                    invalidate_fn()
                if self._owns_pool:
                    pool = await self._ensure_pool_async(force_refresh=True)
                else:
                    await self.config.resolve_iam_password_async(force_refresh=True)
                    pool = await self._ensure_pool_async()
                return await pick(pool)(sql, params, **options)
        finally:
            if lease is not None:
                self._release_pid_lease(lease)

    async def _publish_notification(self, channel: str, payload: str) -> None:
        """Asynchronously publish a parameterized PostgreSQL ``pg_notify`` message natively."""
        await self.execute("SELECT pg_notify($1, $2)", (channel, payload))


_FETCH_JSON_BYTES = attrgetter("fetch_json_bytes")
_FETCH_MSGPACK_BYTES = attrgetter("fetch_msgpack_bytes")
_FETCH_RAW_JSON_VALUE = attrgetter("fetch_raw_json_value")
_FETCH_STRUCTS = attrgetter("fetch_structs")
_FETCH_ROWS = attrgetter("fetch_rows")
_FETCH_DICTS = attrgetter("fetch_dicts")
_FETCH_VALUE = attrgetter("fetch_value")
_EXECUTE_DML = attrgetter("execute_dml")


class _AsyncPipelineLease:
    """Lazy asynchronous pooled client adapter binding ``AsyncPostgresPipeline`` to one lease."""

    __slots__ = ("_acquire", "_client", "_release")

    def __init__(
        self,
        acquire: Callable[[], Awaitable[AsyncPostgresClient]],
        release: Callable[[AsyncPostgresClient, bool], Awaitable[None]],
    ) -> None:
        self._acquire = acquire
        self._release = release
        self._client: AsyncPostgresClient | None = None

    async def pipeline_begin(self) -> int:
        """Acquire a pooled client when entering the pipeline and open its retained scope."""
        client = await self._acquire()
        self._client = client
        try:
            return int(await client.pipeline_begin())
        except BaseException:
            with CancelScope(shield=True):
                await self.release(evict=True)
            raise

    async def pipeline_results(
        self,
        scope_id: int,
        operations: Sequence[PostgresPipelineOperation],
    ) -> tuple[PostgresPipelineOutcome, ...]:
        """Submit batched pipeline operations asynchronously on the leased client."""
        client = self._client
        if client is None:
            msg = "PostgreSQL pipeline lease is not active"
            raise InterfaceError(msg)
        outcomes: tuple[PostgresPipelineOutcome, ...] = tuple(await client.pipeline_results(scope_id, operations))
        return outcomes

    async def pipeline_finish(self, scope_id: int, success: bool) -> None:
        """Finish the async pipeline scope and evict the client if completion fails."""
        client = self._client
        if client is None:
            msg = "PostgreSQL pipeline lease is not active"
            raise InterfaceError(msg)
        try:
            await client.pipeline_finish(scope_id, success)
        except BaseException:
            with CancelScope(shield=True):
                await self.release(evict=True)
            raise

    async def release(self, *, evict: bool = False) -> None:
        """Return or evict the leased pooled client at most once."""
        client = self._client
        self._client = None
        if client is not None:
            await _maybe_await(self._release(client, evict))
