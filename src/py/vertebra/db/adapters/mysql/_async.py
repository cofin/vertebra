"""Asynchronous native MySQL 8.4/9 and MariaDB driver backed by `vertebra._mysql`."""

from __future__ import annotations

import contextlib
import inspect
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Self

from anyio import CancelScope

from vertebra.db.adapters.mysql._base import _MySQLDriverBase
from vertebra.db.adapters.mysql.config import (
    MySQLConfig,
    build_mysql_client_kwargs,
    is_mysql_auth_rejection,
)
from vertebra.db.adapters.mysql.core import MySQLCore
from vertebra.db.adapters.mysql.pipeline import AsyncMySQLPipeline
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver import (
    AsyncDatabaseDriver,
    DatabaseError,
    NotFoundError,
    OperationalError,
)

if TYPE_CHECKING:
    from vertebra._mysql import AsyncMySQLClient, AsyncMySQLCursor

__all__ = (
    "AsyncMySQLDriver",
    "AsyncMySQLPipeline",
    "MySQLConfig",
)


class AsyncMySQLDriver(_MySQLDriverBase["AsyncMySQLClient"], AsyncDatabaseDriver[MySQLConfig]):
    """Asynchronous MySQL 8.4/9 and MariaDB driver backed by `vertebra._mysql.AsyncMySQLClient`."""

    _client: AsyncMySQLClient | None

    @property
    def raw_client(self) -> AsyncMySQLClient:
        """Return the underlying native MySQL client instance."""
        return self._get_client_sync()

    def cursor(self, *, lazy_begin: bool = False) -> AsyncMySQLCursor:
        """Return a native `AsyncMySQLCursor` bound to this driver's client."""
        self._ensure_open()
        return self._get_client_sync().cursor(lazy_begin=lazy_begin)

    async def connect(self) -> Self:
        """Initialize the underlying native MySQL client and return `self`."""
        self._closed = False
        await self._get_client_async()
        return self

    async def close(self) -> None:
        """Close the underlying native MySQL pool and connections."""
        if self._closed:
            return
        self._closed = True
        client = self._client
        if self._owns_client or (client is not None and client.is_closed):
            self._client = None
            self._client_token = None
        if client is not None:
            if self._has_broker:
                client.release_lease()
            await client.close()

    async def begin(
        self,
        isolation_level: str | None = None,
        *,
        readonly: bool = False,
    ) -> None:
        """Start an explicit transaction on a pinned connection."""

        async def _op(client: AsyncMySQLClient) -> None:
            try:
                await client.begin(isolation_level, readonly)
            except TypeError:
                await client.begin()

        await self._run_with_client(_op)

    async def commit(self) -> None:
        """Commit the active transaction and return the connection to the pool."""
        await self._run_with_client(lambda client: client.commit())

    async def rollback(self) -> None:
        """Roll back the active transaction and return the connection to the pool."""
        await self._run_with_client(lambda client: client.rollback())

    async def savepoint(self, name: str | None = None) -> str:
        """Create a `SAVEPOINT` inside the current transaction and return its identifier."""
        self._ensure_open()
        if name is None:
            self._savepoint_seq += 1
            name = f"vtb_sp_{self._savepoint_seq}"
        sp = await self._run_with_client(lambda client: client.savepoint(name))
        return str(sp)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back changes to savepoint `name`."""
        await self._run_with_client(lambda client: client.rollback_to_savepoint(name))

    async def release_savepoint(self, name: str) -> None:
        """Release savepoint `name`."""
        await self._run_with_client(lambda client: client.release_savepoint(name))

    @asynccontextmanager
    async def transaction(
        self,
        isolation_level: str | None = None,
        *,
        readonly: bool = False,
    ) -> AsyncGenerator[Self]:
        """Async context manager for transactions with shielded rollback and nested `SAVEPOINT` support."""
        await self._get_client_async()
        if self.in_transaction:
            sp_name = await self.savepoint()
            try:
                yield self
            except BaseException:
                with CancelScope(shield=True):
                    await self.rollback_to_savepoint(sp_name)
                    await self.release_savepoint(sp_name)
                raise
            else:
                await self.release_savepoint(sp_name)
        else:
            await self.begin(isolation_level=isolation_level, readonly=readonly)
            try:
                yield self
            except BaseException:
                with CancelScope(shield=True):
                    await self.rollback()
                raise
            else:
                await self.commit()

    def pipeline(self) -> AsyncMySQLPipeline:
        """Return an `AsyncMySQLPipeline` context manager for batched transaction execution."""
        self._ensure_open()
        if self.config.token_provider is None:
            self._get_client_sync()
        return AsyncMySQLPipeline(self)

    async def ping(self) -> bool:
        """Issue a MySQL `COM_PING` health check."""
        if self._closed:
            return False
        return bool(await self._run_with_client(lambda client: client.ping()))

    async def cancel_query(self, connection_id: int | None = None) -> bool:
        """Issue an out-of-band `KILL QUERY <conn_id>` and return whether a target was signalled."""
        if self._closed or self._client is None:
            return False
        try:
            if connection_id is not None:
                return bool(await self._client.cancel_query(int(connection_id)))
            return bool(await self._client.cancel())
        except Exception as exc:
            if isinstance(exc, DatabaseError):
                raise
            raise MySQLCore.map_exception(exc) from exc

    async def cancel(self, connection_id: int | None = None) -> None:
        """Issue an out-of-band `KILL QUERY <conn_id>` on a separate control socket."""
        await self.cancel_query(connection_id=connection_id)

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        cur = await self._execute_cursor(sql, parameters)
        return max(int(cur.rowcount), 0)

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Return the affected row count and this statement's generated ID, if any."""
        result = await self._run_with_client(lambda client: client.execute_dml(sql, parameters or ()), map_errors=False)
        self._lastrowid = result[1]
        return result

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement repeatedly across `parameter_sets` and return total affected rows."""
        self._ensure_open()
        if not parameter_sets:
            return 0
        cur = await self._run_with_client(
            lambda client: client.cursor().executemany(sql, parameter_sets),
            map_errors=False,
        )
        self._lastrowid = cur.lastrowid
        return max(int(cur.rowcount), 0)

    async def execute_script(self, sql: str) -> int:
        """Execute a semicolon-delimited SQL script via `COM_QUERY` multi-statement mode."""
        return int(await self._run_with_client(lambda client: client.execute_script(sql)))

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return positional row tuples."""
        cur = await self._execute_cursor(sql, parameters)
        if cur.description is None:
            return []
        rows: list[tuple[Any, ...]] = await cur.fetchall()
        return rows

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a statement and return `(tuple_rows, column_names)` preserving empty-result columns."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return [], ()
        names = tuple(col[0] for col in description)
        rows: list[tuple[Any, ...]] = await cur.fetchall()
        return rows, names

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return rows as `list[dict[str, Any]]` or hydrated `schema_type`."""
        rows, names = await self.execute_with_description(sql, parameters, **kwargs)
        return self.hydrate_rows(rows, names, schema_type)

    async def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first row or raise `NotFoundError`."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        row = await cur.fetchone() if description is not None else None
        if row is None or description is None:
            err = NotFoundError("Expected at least one row, got 0")
            err.sqlstate = "02000"
            raise err
        names = tuple(col[0] for col in description)
        return self.hydrate_rows((row,), names, schema_type)[0]

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a `SELECT` query and return the first row or `None` when empty."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        row = await cur.fetchone() if description is not None else None
        if row is None or description is None:
            return None
        names = tuple(col[0] for col in description)
        return self.hydrate_rows((row,), names, schema_type)[0]

    async def select_many(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        size: int = 100,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return at most `size` rows."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return []
        rows = await cur.fetchmany(size)
        names = tuple(col[0] for col in description)
        return self.hydrate_rows(rows, names, schema_type)

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first scalar value or raise `NotFoundError`."""
        cur = await self._execute_cursor(sql, parameters)
        row = await cur.fetchone() if cur.description is not None else None
        if row is None:
            err = NotFoundError("Expected at least one row, got 0")
            err.sqlstate = "02000"
            raise err
        val = row[0] if row else None
        return MySQLCore.coerce_scalar_value(val, value_type)

    async def select_value_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first scalar value or `None` when empty."""
        cur = await self._execute_cursor(sql, parameters)
        row = await cur.fetchone() if cur.description is not None else None
        if row is None:
            return None
        val = row[0] if row else None
        return MySQLCore.coerce_scalar_value(val, value_type)

    async def select_with_total(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[Any], int]:
        """Execute a `SELECT` query and return `(rows, total_count)`."""
        rows = await self.select(sql, parameters, schema_type=schema_type, **kwargs)
        cleaned = sql.strip().rstrip(";")
        upper = cleaned.upper()
        if " LIMIT " in upper:
            limit_idx = upper.rfind(" LIMIT ")
            base_sql = cleaned[:limit_idx]
            count_sql = f"SELECT COUNT(*) AS total FROM ({base_sql}) AS _vtb_count_subq"
            total_val = await self.select_value(count_sql, parameters)
            return rows, int(total_val or 0)
        return rows, len(rows)

    async def fetch_all_sets(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[list[dict[str, Any]]]:
        """Execute a multi-result query or `CALL` procedure and return all result sets."""
        self._ensure_open()
        compiled_sql, params = MySQLCore.compile_for_driver(sql, parameters)
        bound = params or None
        sets = await self._run_with_client(lambda client: client.fetch_all_sets(compiled_sql, bound))
        return [[dict(r) for r in rs] for rs in sets]

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a `SELECT` query and materialize results into a `VTBARROW` `ArrowCursor`."""
        self._ensure_open()
        compiled_sql, params = MySQLCore.compile_for_driver(sql, parameters)
        bound = params or None
        native_cursor: Any = await self._run_with_client(
            lambda client: client.select_to_arrow(compiled_sql, bound, batch_size=batch_size)
        )
        if isinstance(native_cursor, ArrowCursor):
            return native_cursor
        return ArrowCursor(native_cursor, used_shm=True, shm_cursor=native_cursor)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[ArrowCursor]:
        """Stream a `SELECT` query as bounded `VTBARROW` `ArrowCursor` chunks."""
        self._ensure_open()
        compiled_sql, params = MySQLCore.compile_for_driver(sql, parameters)
        bound = params or None
        batches: Any = await self._run_with_client(
            lambda client: client.stream_arrow_batches(compiled_sql, bound, batch_size=batch_size)
        )
        for batch in batches:
            if isinstance(batch, ArrowCursor):
                yield batch
            else:
                yield ArrowCursor(batch, used_shm=True, shm_cursor=batch)

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        batch_size: int = 1000,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an `ArrowCursor`, PyArrow Table/RecordBatch, or `__arrow_c_stream__` into `table_name`."""
        self._ensure_open()
        source = data._shm_cursor if isinstance(data, ArrowCursor) and data._shm_cursor is not None else data
        col_list = list(columns) if columns is not None else None
        return int(
            await self._run_with_client(
                lambda client: client.load_from_arrow(
                    table_name,
                    source,
                    columns=col_list,
                    batch_size=batch_size,
                )
            )
        )

    async def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> AsyncMySQLCursor:
        self._ensure_open()
        bound = parameters or ()
        cur = await self._run_with_client(
            lambda client: client.cursor().execute(sql, bound),
            map_errors=False,
        )
        self._lastrowid = cur.lastrowid
        return cur

    def _discard_unleased_client(self, client: AsyncMySQLClient) -> None:
        """Forget a client whose checkout lease was refused so the next ``connect`` opens a fresh one."""
        if self._client is client:
            self._client = None
            self._client_token = None

    def _create_native_client(self, token: str | None, *, skip_iam_sync: bool = False) -> AsyncMySQLClient:
        mod = MySQLCore.require_native_module()
        connect_kwargs = build_mysql_client_kwargs(self.config, token, skip_iam_sync=skip_iam_sync)
        client: AsyncMySQLClient = mod.AsyncMySQLClient(**connect_kwargs)
        self._client = client
        self._client_token = token
        self._owns_client = True
        return client

    def _get_client_sync(self, *, force_refresh: bool = False) -> AsyncMySQLClient:
        self._ensure_open()
        token: str | None = None
        if self._client is not None:
            if self._owns_client and self.config.token_provider is not None and not self.in_transaction:
                token = self.config.resolve_iam_password_sync(force_refresh=force_refresh)
                if not force_refresh and token == self._client_token:
                    return self._client
                stale = self._client
                self._client = None
                self._client_token = None
                if self._has_broker:
                    stale.release_lease()
                res = stale.close()
                if inspect.isawaitable(res):
                    close_coro: Callable[[], Any] | None = getattr(res, "close", None)
                    if callable(close_coro):
                        close_coro()
            else:
                return self._client
        elif self.config.token_provider is not None:
            token = self.config.resolve_iam_password_sync(force_refresh=force_refresh)
        client = self._create_native_client(token)
        if self._has_broker:
            try:
                self._attach_checkout_lease(client)
            except BaseException:
                self._discard_unleased_client(client)
                raise
        return client

    async def _close_owned_client(self) -> None:
        client = self._client
        if self._owns_client:
            self._client = None
            self._client_token = None
        if client is not None:
            if self._has_broker:
                client.release_lease()
            with CancelScope(shield=True):
                await client.close()

    async def _get_client_async(self, *, force_refresh: bool = False) -> AsyncMySQLClient:
        self._ensure_open()
        token: str | None = None
        if self._client is not None:
            if self._owns_client and self.config.token_provider is not None and not self.in_transaction:
                token = await self.config.resolve_iam_password_async(force_refresh=force_refresh)
                if not force_refresh and token == self._client_token:
                    return self._client
                await self._close_owned_client()
            else:
                return self._client
        elif self.config.token_provider is not None or self.config.enable_iam_auth:
            token = await self.config.resolve_iam_password_async(force_refresh=force_refresh)
        client = self._create_native_client(token, skip_iam_sync=True)
        if self._has_broker:
            try:
                await self._attach_checkout_lease_async(client)
            except BaseException:
                self._discard_unleased_client(client)
                with contextlib.suppress(Exception):
                    await client.close()
                raise
        return client

    async def _refresh_client_after_auth_error(self) -> None:
        invalidate_fn: Callable[[], Any] | None = getattr(self.config.token_provider, "invalidate", None)
        if callable(invalidate_fn):
            invalidate_fn()
        if self._owns_client:
            client = self._client
            if self._has_broker and client is not None:
                client.release_lease()
            await self._get_client_async(force_refresh=True)
        else:
            await self.config.resolve_iam_password_async(force_refresh=True)

    async def _run_with_client[T](
        self,
        op: Callable[[AsyncMySQLClient], Awaitable[T]],
        *,
        map_errors: bool = True,
    ) -> T:
        for attempt in (0, 1):
            client = await self._get_client_async()
            try:
                return await op(client)
            except Exception as exc:
                if (
                    attempt == 0
                    and self.config.token_provider is not None
                    and not self.in_transaction
                    and is_mysql_auth_rejection(exc)
                ):
                    await self._refresh_client_after_auth_error()
                    continue
                if not map_errors or isinstance(exc, DatabaseError):
                    raise
                raise MySQLCore.map_exception(exc) from exc
        msg = "MySQL authentication retry exhausted"
        raise OperationalError(msg)
