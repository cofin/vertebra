"""Synchronous and asynchronous pure-Rust SQL Server (TDS 7.4) drivers."""

import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, Self, cast

from vertebra._vertebra import NotFoundError, OperationalError
from vertebra.db.adapters.mssql.change_stream import (
    AsyncMSSQLChangeStreamSource,
    MSSQLChangeConfig,
    MSSQLCheckpointStore,
    SyncMSSQLChangeStreamSource,
)
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mssql.core import MSSQL_DIALECT_TAG, MSSQLCore
from vertebra.db.adapters.mssql.pipeline import AsyncMSSQLPipeline, SyncMSSQLPipeline
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.cdc import ChangeFeed
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.mssql._native import AsyncMSSQLClient, AsyncMSSQLCursor, SyncMSSQLClient, SyncMSSQLCursor
    from vertebra.db.cloud.gcp import AsyncCloudSQLDialer, SyncCloudSQLDialer
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncMSSQLDriver",
    "SyncMSSQLDriver",
)


class _MSSQLClientShape(Protocol):
    """Minimal native SQL Server client attributes and telemetry methods inspected by `_MSSQLDriverBase`."""

    @property
    def closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the native client."""
        ...

    @property
    def routing_destination(self) -> tuple[str, int] | None:
        """Return the latest `(host, port)` received via TDS `ENVCHANGE` routing."""
        ...

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        ...

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return broker statement cache telemetry counters."""
        ...


class _MSSQLDriverBase[ClientT: _MSSQLClientShape, DialerT](CommonDriverMixin[MSSQLConfig]):
    """Shared dialect metadata, state properties, and telemetry accessors for MSSQL drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "mssql"
    dialect_tag: ClassVar[int] = MSSQL_DIALECT_TAG

    _client: ClientT | None
    _client_token: str | None
    _dialer: DialerT | None
    _in_transaction: bool

    @property
    def dialer(self) -> DialerT | None:
        """Return the attached Cloud SQL dialer if present."""
        return self._dialer

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently open."""
        if self._in_transaction:
            return True
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    @property
    def routing_destination(self) -> tuple[str, int] | None:
        """Return the latest `(host, port)` received via TDS `ENVCHANGE` routing."""
        if self._client is None:
            return None
        return self._client.routing_destination

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        return dict(self._require_client().lease_stats())

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return broker statement cache telemetry counters."""
        stats = self._require_client().statement_cache_stats()
        return dict(stats) if stats is not None else None

    @staticmethod
    def _validate_load_identifiers(table_name: str, columns: Sequence[str] | None) -> None:
        """Validate target table and optional column identifiers for Arrow bulk loads."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        if columns is not None:
            for col in columns:
                validate_identifier(str(col), "column", allow_dots=False)

    def _ensure_open(self) -> ClientT:
        """Return the open native client or raise `OperationalError` if the driver is closed."""
        client = self._client
        if self._closed or client is None or client.closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client

    def _require_client(self) -> ClientT:
        """Return the attached native client or raise `OperationalError` if detached."""
        client = self._client
        if client is None:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client


class SyncMSSQLDriver(_MSSQLDriverBase["SyncMSSQLClient", "SyncCloudSQLDialer"], SyncDatabaseDriver[MSSQLConfig]):
    """Synchronous SQL Server TDS 7.4 driver backed by `vertebra.db.adapters.mssql._native.SyncMSSQLClient`."""

    __slots__ = (
        "_client",
        "_client_token",
        "_dialer",
        "_in_transaction",
    )

    _client: "SyncMSSQLClient | None"
    _client_token: str | None
    _dialer: "SyncCloudSQLDialer | None"
    _in_transaction: bool

    def __init__(
        self,
        config: MSSQLConfig | str | None = None,
        *,
        dialer: "SyncCloudSQLDialer | None" = None,
        broker: Any = None,
        client: "SyncMSSQLClient | None" = None,
        **overrides: Any,
    ) -> None:
        resolved = MSSQLConfig._resolve_driver_config(config, overrides, dialer)
        super().__init__(resolved, broker=broker)
        self._dialer = dialer
        if client is not None:
            self._client = client
            self._client_token = None
        else:
            token = resolved.resolve_aad_token_sync()
            self._client = MSSQLCore.create_sync_rust_client(resolved, dialer=dialer, aad_token=token)
            self._client_token = token
        self._in_transaction = False

    def cursor(self, *, lazy_begin: bool = False) -> "SyncMSSQLCursor":
        """Return a native `SyncMSSQLCursor` bound to this driver's client."""
        client = self._ensure_open()
        if self.config.token_provider is not None and not self.in_transaction:
            self._refresh_aad_token()
        return client.cursor(lazy_begin=lazy_begin)

    def pipeline(self) -> SyncMSSQLPipeline:
        """Create a synchronous transactional query pipeline bound to this driver."""
        return SyncMSSQLPipeline(self)

    def open_change_stream(
        self,
        config: MSSQLChangeConfig,
        checkpoint_store: MSSQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> SyncMSSQLChangeStreamSource:
        """Create a synchronous SQL Server Change Tracking stream bound to this driver."""
        self._ensure_open()
        return SyncMSSQLChangeStreamSource(
            self,
            config,
            checkpoint_store=checkpoint_store,
            feed=feed,
            store=store,
        )

    def connect(self) -> Self:
        """Ensure the underlying native `SyncMSSQLClient` is ready with a fresh Entra token if configured.

        Raises:
            PoolExhaustedError: If no shared connection lease frees in time; a client opened by this
                call is closed first.
        """
        created = self._client is None or self._client.closed
        if created:
            token = self.config.resolve_aad_token_sync()
            self._client = MSSQLCore.create_sync_rust_client(self.config, dialer=self._dialer, aad_token=token)
            self._client_token = token
        else:
            self._refresh_aad_token()
        if self._broker is not None:
            try:
                self._attach_checkout_lease(self._client)
            except BaseException:
                opened = self._client
                if created and opened is not None:
                    with contextlib.suppress(Exception):
                        opened.close()
                    self._client = None
                raise
        self._closed = False
        return self

    def ping(self) -> bool:
        """Execute a lightweight health check against the SQL Server session."""
        if self.config.token_provider is None:
            return bool(self._require_client().ping())
        return bool(self._run_with_client(lambda client: client.ping()))

    def begin(self, isolation_level: str | None = None) -> None:
        """Begin an explicit SQL Server transaction."""
        if self.config.token_provider is None:
            client = self._require_client()
            if isolation_level is not None:
                client.begin(isolation_level)
            else:
                client.begin()
        else:

            def _op(client: "SyncMSSQLClient") -> None:
                if isolation_level is not None:
                    client.begin(isolation_level)
                else:
                    client.begin()

            self._run_with_client(_op)
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active SQL Server transaction."""
        try:
            self._require_client().commit()
        finally:
            self._in_transaction = False

    def rollback(self) -> None:
        """Roll back the active SQL Server transaction."""
        try:
            self._require_client().rollback()
        finally:
            self._in_transaction = False

    def savepoint(self, name: str) -> None:
        """Create a transaction savepoint (`SAVE TRANSACTION`)."""
        validate_identifier(name, "savepoint")
        self._require_client().savepoint(name)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a transaction savepoint (`ROLLBACK TRANSACTION <name>`)."""
        validate_identifier(name, "savepoint")
        self._require_client().rollback_to_savepoint(name)

    def release_savepoint(self, name: str) -> None:
        """Validate a savepoint identifier (no-op on T-SQL)."""
        validate_identifier(name, "savepoint")
        self._require_client().release_savepoint(name)

    def cancel(self) -> None:
        """Send an out-of-band TDS `ATTENTION` (`0x06`) packet to interrupt an in-flight query."""
        if not self._closed and self._client is not None:
            self._client.cancel()

    def reset_session(self) -> None:
        """Reset TDS session state (`RESETCONNECTION` on the next query) and clear transaction tracking."""
        client = self._ensure_open()
        try:
            client.reset_session()
        finally:
            self._in_transaction = False

    def close(self) -> None:
        """Close the pooled TDS sessions and release driver resources."""
        self._closed = True
        self._in_transaction = False
        client = self._client
        self._client = None
        if client is not None:
            if self._broker is not None:
                client.release_lease()
            client.close()

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return affected row count."""
        cur = self._execute_cursor(sql, parameters)
        return max(int(cur.rowcount), 0)

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Return the affected row count. TDS exposes inserted IDs only in result sets."""
        client = self._ensure_open()
        bound = parameters or ()
        if self.config.token_provider is None:
            count = client.execute(sql, bound)
        else:
            count = self._run_with_client(lambda c: c.execute(sql, bound))
        return max(0, count), None

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets and return total affected rows."""
        client = self._ensure_open()
        if not parameter_sets:
            return 0
        if self.config.token_provider is None:
            cur = client.cursor().executemany(sql, parameter_sets)
        else:
            cur = self._run_with_client(lambda c: c.cursor().executemany(sql, parameter_sets))
        return max(int(cur.rowcount), 0)

    def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return positional tuples."""
        cur = self._execute_cursor(sql, parameters)
        if cur.description is None:
            return []
        return cur.fetchall()

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute SQL and return `(rows, column_names)`."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return [], ()
        names = tuple(col[0] for col in description)
        return cur.fetchall(), names

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return rows as dictionaries or hydrated `schema_type` instances."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return []
        names = tuple(col[0] for col in description)
        rows = cur.fetchall()
        return self.hydrate_rows(rows, names, schema_type)

    def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        row = cur.fetchone() if description is not None else None
        if row is None or description is None:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        names = tuple(col[0] for col in description)
        return self.hydrate_rows((row,), names, schema_type)[0]

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        row = cur.fetchone() if description is not None else None
        if row is None or description is None:
            return None
        names = tuple(col[0] for col in description)
        return self.hydrate_rows((row,), names, schema_type)[0]

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        cur = self._execute_cursor(sql, parameters)
        row = cur.fetchone() if cur.description is not None else None
        if row is None:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        val = row[0] if row else None
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    def select_with_total(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[Any], int]:
        """Execute a query and return `(rows, total_count)`."""
        rows = self.select(sql, parameters, schema_type=schema_type, **kwargs)
        return rows, len(rows)

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and materialize the result set as a zero-copy `VTBARROW` `ArrowCursor`."""
        if self.config.token_provider is None:
            raw_cursor: Any = self._require_client().select_to_arrow(sql, parameters)
        else:
            raw_cursor = self._run_with_client(lambda client: client.select_to_arrow(sql, parameters))
        if isinstance(raw_cursor, ArrowCursor):
            return raw_cursor
        return ArrowCursor(raw_cursor)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> Iterator[ArrowCursor]:
        """Execute a query and yield `VTBARROW` `ArrowCursor` chunks of at most `batch_size` rows."""
        chunk = max(1, int(batch_size))
        if self.config.token_provider is None:
            raw_batches: Any = self._require_client().stream_arrow_batches(sql, parameters, chunk)
        else:
            raw_batches = self._run_with_client(lambda client: client.stream_arrow_batches(sql, parameters, chunk))
        for item in raw_batches:
            yield item if isinstance(item, ArrowCursor) else ArrowCursor(item)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-ingest an Arrow Table, `ArrowCursor`, IPC stream, or row sequence into `table_name` via TDS `BulkLoad`."""
        self._validate_load_identifiers(table_name, columns)
        source, col_list = MSSQLCore.coerce_arrow_source(data, columns)
        if source is None:
            return 0
        if self.config.token_provider is None:
            return int(self._require_client().load_from_arrow(table_name, source, col_list))
        return int(self._run_with_client(lambda client: client.load_from_arrow(table_name, source, col_list)))

    def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> "SyncMSSQLCursor":
        client = self._ensure_open()
        bound = parameters or ()
        if self.config.token_provider is None:
            return client.cursor().execute(sql, bound)
        return self._run_with_client(lambda c: c.cursor().execute(sql, bound))

    def _refresh_aad_token(self, *, force_refresh: bool = False) -> None:
        if self.config.token_provider is None or self._client is None:
            return
        token = self.config.resolve_aad_token_sync(force_refresh=force_refresh)
        if token != self._client_token:
            self._client.set_aad_token(token)
            self._client_token = token

    def _run_with_client[T](self, op: "Callable[[SyncMSSQLClient], T]") -> T:
        client = self._client
        if client is None:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        for attempt in (0, 1):
            if self.config.token_provider is not None and not self.in_transaction:
                self._refresh_aad_token()
            try:
                return op(client)
            except Exception as exc:
                if (
                    attempt == 0
                    and self.config.token_provider is not None
                    and not self.in_transaction
                    and MSSQLCore.is_auth_rejection(exc)
                ):
                    invalidate_fn = getattr(self.config.token_provider, "invalidate", None)
                    if callable(invalidate_fn):
                        invalidate_fn()
                    self._refresh_aad_token(force_refresh=True)
                    continue
                raise
        msg = "MSSQL authentication retry exhausted"
        raise OperationalError(msg)


class AsyncMSSQLDriver(_MSSQLDriverBase["AsyncMSSQLClient", "AsyncCloudSQLDialer"], AsyncDatabaseDriver[MSSQLConfig]):
    """Asynchronous SQL Server TDS 7.4 driver backed by `vertebra.db.adapters.mssql._native.AsyncMSSQLClient`."""

    __slots__ = (
        "_client",
        "_client_token",
        "_dialer",
        "_in_transaction",
    )

    _client: "AsyncMSSQLClient | None"
    _client_token: str | None
    _dialer: "AsyncCloudSQLDialer | None"
    _in_transaction: bool

    def __init__(
        self,
        config: MSSQLConfig | str | None = None,
        *,
        dialer: "AsyncCloudSQLDialer | None" = None,
        broker: Any = None,
        client: "AsyncMSSQLClient | None" = None,
        **overrides: Any,
    ) -> None:
        resolved = MSSQLConfig._resolve_driver_config(config, overrides, dialer)
        super().__init__(resolved, broker=broker)
        self._dialer = dialer
        self._client = (
            client
            if client is not None
            else MSSQLCore.create_async_rust_client(
                resolved,
                dialer=dialer,
                resolve_token=(resolved.token_provider is None),
            )
        )
        self._client_token = None
        self._in_transaction = False

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncMSSQLCursor":
        """Return an asynchronous cursor bound to this driver's client.

        When `token_provider` is configured, wraps the native cursor so initial Entra ID token
        resolution (and single-retry refresh on auth rejection) runs before cursor execution even
        when `connect()` has not yet been awaited.
        """
        client = self._ensure_open()
        cur = client.cursor(lazy_begin=lazy_begin)
        if self.config.token_provider is not None:
            return cast("AsyncMSSQLCursor", _AsyncMSSQLTokenCursor(self, cur))
        return cur

    def pipeline(self) -> AsyncMSSQLPipeline:
        """Create an asynchronous transactional query pipeline bound to this driver."""
        return AsyncMSSQLPipeline(self)

    def open_change_stream(
        self,
        config: MSSQLChangeConfig,
        checkpoint_store: MSSQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> AsyncMSSQLChangeStreamSource:
        """Create an asynchronous SQL Server Change Tracking stream bound to this driver."""
        self._ensure_open()
        return AsyncMSSQLChangeStreamSource(
            self,
            config,
            checkpoint_store=checkpoint_store,
            feed=feed,
            store=store,
        )

    async def connect(self) -> Self:
        """Ensure the underlying native `AsyncMSSQLClient` is ready with a fresh Entra token if configured."""
        created = self._client is None or self._client.closed
        if created:
            token = await self.config.resolve_aad_token_async()
            self._client = MSSQLCore.create_async_rust_client(
                self.config,
                dialer=self._dialer,
                aad_token=token,
                resolve_token=False,
            )
            self._client_token = token
        else:
            await self._refresh_aad_token()
        if self._broker is not None:
            try:
                await self._attach_checkout_lease_async(self._client)
            except BaseException:
                opened = self._client
                if created and opened is not None:
                    with contextlib.suppress(Exception):
                        await opened.close()
                    self._client = None
                raise
        self._closed = False
        return self

    async def ping(self) -> bool:
        """Execute an asynchronous health check against the SQL Server session."""
        if self.config.token_provider is None:
            return bool(await self._require_client().ping())
        return bool(await self._run_with_client(lambda client: client.ping()))

    async def begin(self, isolation_level: str | None = None) -> None:
        """Begin an explicit SQL Server transaction."""
        if self.config.token_provider is None:
            client = self._require_client()
            if isolation_level is not None:
                await client.begin(isolation_level)
            else:
                await client.begin()
        else:

            async def _op(client: "AsyncMSSQLClient") -> None:
                if isolation_level is not None:
                    await client.begin(isolation_level)
                else:
                    await client.begin()

            await self._run_with_client(_op)
        self._in_transaction = True

    async def commit(self) -> None:
        """Commit the active SQL Server transaction."""
        try:
            await self._require_client().commit()
        finally:
            self._in_transaction = False

    async def rollback(self) -> None:
        """Roll back the active SQL Server transaction."""
        try:
            await self._require_client().rollback()
        finally:
            self._in_transaction = False

    async def savepoint(self, name: str) -> None:
        """Create a transaction savepoint (`SAVE TRANSACTION`)."""
        validate_identifier(name, "savepoint")
        await self._require_client().savepoint(name)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a transaction savepoint (`ROLLBACK TRANSACTION <name>`)."""
        validate_identifier(name, "savepoint")
        await self._require_client().rollback_to_savepoint(name)

    async def release_savepoint(self, name: str) -> None:
        """Validate a savepoint identifier (no-op on T-SQL)."""
        validate_identifier(name, "savepoint")
        await self._require_client().release_savepoint(name)

    async def cancel(self) -> None:
        """Send an out-of-band TDS `ATTENTION` (`0x06`) packet to interrupt an in-flight query."""
        if not self._closed and self._client is not None:
            await self._client.cancel()

    async def reset_session(self) -> None:
        """Reset TDS session state (`RESETCONNECTION` on the next query) and clear transaction tracking."""
        client = self._ensure_open()
        try:
            await client.reset_session()
        finally:
            self._in_transaction = False

    async def close(self) -> None:
        """Close the pooled TDS sessions and release driver resources."""
        self._closed = True
        self._in_transaction = False
        client = self._client
        self._client = None
        if client is not None:
            if self._broker is not None:
                client.release_lease()
            await client.close()

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement asynchronously and return affected row count."""
        cur = await self._execute_cursor(sql, parameters)
        return max(int(cur.rowcount), 0)

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Return the affected row count. TDS exposes inserted IDs only in result sets."""
        client = self._ensure_open()
        bound = parameters or ()
        if self.config.token_provider is None:
            count = await client.execute(sql, bound)
        else:
            count = await self._run_with_client(lambda c: c.execute(sql, bound))
        return max(0, count), None

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets asynchronously."""
        client = self._ensure_open()
        if not parameter_sets:
            return 0
        if self.config.token_provider is None:
            cur = await client.cursor().executemany(sql, parameter_sets)
        else:
            cur = await self._run_with_client(lambda c: c.cursor().executemany(sql, parameter_sets))
        return max(int(cur.rowcount), 0)

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query asynchronously and return positional tuples."""
        cur = await self._execute_cursor(sql, parameters)
        if cur.description is None:
            return []
        return await cur.fetchall()

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute SQL asynchronously and return `(rows, column_names)`."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return [], ()
        names = tuple(col[0] for col in description)
        return await cur.fetchall(), names

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query asynchronously and return rows as dictionaries or `schema_type` instances."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return []
        names = tuple(col[0] for col in description)
        rows = await cur.fetchall()
        return self.hydrate_rows(rows, names, schema_type)

    async def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query asynchronously and return the first row, raising `NotFoundError` when 0 rows match."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        row = await cur.fetchone() if description is not None else None
        if row is None or description is None:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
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
        """Execute a query asynchronously and return the first row or `None` when empty."""
        cur = await self._execute_cursor(sql, parameters)
        description = cur.description
        row = await cur.fetchone() if description is not None else None
        if row is None or description is None:
            return None
        names = tuple(col[0] for col in description)
        return self.hydrate_rows((row,), names, schema_type)[0]

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query asynchronously and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        cur = await self._execute_cursor(sql, parameters)
        row = await cur.fetchone() if cur.description is not None else None
        if row is None:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        val = row[0] if row else None
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    async def select_with_total(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[Any], int]:
        """Execute a query asynchronously and return `(rows, total_count)`."""
        rows = await self.select(sql, parameters, schema_type=schema_type, **kwargs)
        return rows, len(rows)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query asynchronously and materialize the result set as a zero-copy `VTBARROW` `ArrowCursor`."""
        if self.config.token_provider is None:
            raw_cursor: Any = await self._require_client().select_to_arrow(sql, parameters)
        else:
            raw_cursor = await self._run_with_client(lambda client: client.select_to_arrow(sql, parameters))
        if isinstance(raw_cursor, ArrowCursor):
            return raw_cursor
        return ArrowCursor(raw_cursor)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[ArrowCursor]:
        """Execute a query asynchronously and yield `VTBARROW` `ArrowCursor` chunks."""
        chunk = max(1, int(batch_size))
        if self.config.token_provider is None:
            raw_batches: Any = await self._require_client().stream_arrow_batches(sql, parameters, chunk)
        else:
            raw_batches = await self._run_with_client(
                lambda client: client.stream_arrow_batches(sql, parameters, chunk)
            )
        if hasattr(raw_batches, "__aiter__"):
            async for item in raw_batches:
                yield item if isinstance(item, ArrowCursor) else ArrowCursor(item)
            return
        for item in raw_batches:
            yield item if isinstance(item, ArrowCursor) else ArrowCursor(item)

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-ingest an Arrow Table, `ArrowCursor`, IPC stream, or row sequence into `table_name` via TDS `BulkLoad`."""
        self._validate_load_identifiers(table_name, columns)
        source, col_list = MSSQLCore.coerce_arrow_source(data, columns)
        if source is None:
            return 0
        if self.config.token_provider is None:
            return int(await self._require_client().load_from_arrow(table_name, source, col_list))
        return int(await self._run_with_client(lambda client: client.load_from_arrow(table_name, source, col_list)))

    async def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> "AsyncMSSQLCursor":
        client = self._ensure_open()
        bound = parameters or ()
        if self.config.token_provider is None:
            return await client.cursor().execute(sql, bound)
        return await self._run_with_client(lambda c: c.cursor().execute(sql, bound))

    async def _refresh_aad_token(self, *, force_refresh: bool = False) -> None:
        if self.config.token_provider is None or self._client is None:
            return
        token = await self.config.resolve_aad_token_async(force_refresh=force_refresh)
        if token != self._client_token:
            self._client.set_aad_token(token)
            self._client_token = token

    async def _run_with_client[T](self, op: "Callable[[AsyncMSSQLClient], Awaitable[T]]") -> T:
        client = self._client
        if client is None:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        for attempt in (0, 1):
            if self.config.token_provider is not None and not self.in_transaction:
                await self._refresh_aad_token()
            try:
                return await op(client)
            except Exception as exc:
                if (
                    attempt == 0
                    and self.config.token_provider is not None
                    and not self.in_transaction
                    and MSSQLCore.is_auth_rejection(exc)
                ):
                    invalidate_fn = getattr(self.config.token_provider, "invalidate", None)
                    if callable(invalidate_fn):
                        invalidate_fn()
                    await self._refresh_aad_token(force_refresh=True)
                    continue
                raise
        msg = "MSSQL authentication retry exhausted"
        raise OperationalError(msg)


class _AsyncMSSQLTokenCursor:
    """Thin async cursor wrapper ensuring Entra tokens are resolved before direct cursor execution."""

    __slots__ = ("__weakref__", "_cursor", "_driver")

    def __init__(self, driver: AsyncMSSQLDriver, cursor: "AsyncMSSQLCursor") -> None:
        self._driver = driver
        self._cursor = cursor

    @property
    def arraysize(self) -> int:
        """Return the underlying cursor's `arraysize`."""
        return int(self._cursor.arraysize)

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._cursor.arraysize = value

    @property
    def description(self) -> tuple[tuple[str, str | None, None, None, None, None, None], ...] | None:
        """Return DB-API column description metadata from the underlying cursor."""
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        """Return the affected row count from the underlying cursor."""
        return int(self._cursor.rowcount)

    @property
    def lastrowid(self) -> Any:
        """Return the last inserted row identifier from the underlying cursor."""
        return self._cursor.lastrowid

    async def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Self:
        """Resolve or refresh the Entra token if needed and execute `sql` on the native cursor."""

        async def _op(_client: "AsyncMSSQLClient") -> Any:
            if params is None:
                return await self._cursor.execute(sql)
            return await self._cursor.execute(sql, params)

        await self._driver._run_with_client(_op)
        return self

    async def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> Self:
        """Resolve or refresh the Entra token if needed and execute `sql` over `seq_of_params`."""
        await self._driver._run_with_client(lambda _client: self._cursor.executemany(sql, seq_of_params))
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Fetch the next row from the underlying cursor."""
        return await self._cursor.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Fetch up to `size` rows from the underlying cursor."""
        if size is None:
            return await self._cursor.fetchmany()
        return await self._cursor.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Fetch all remaining rows from the underlying cursor."""
        return await self._cursor.fetchall()

    async def nextset(self) -> bool:
        """Advance to the next result set from the underlying cursor."""
        return await self._cursor.nextset()

    async def close(self) -> None:
        """Close the underlying native cursor."""
        await self._cursor.close()

    async def __aenter__(self) -> Self:
        """Ensure the initial Entra token is resolved on async context entry."""
        if self._driver.config.token_provider is not None and not self._driver.in_transaction:
            await self._driver._refresh_aad_token()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the underlying native cursor on async context exit."""
        await self.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)
