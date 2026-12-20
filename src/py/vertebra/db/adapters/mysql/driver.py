"""Synchronous and asynchronous MySQL and MariaDB drivers."""

import asyncio
import contextlib
import inspect
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, Self

import msgspec

from vertebra.db.adapters.mysql.change_stream import (
    AsyncMySQLChangeStreamSource,
    MySQLChangeConfig,
    MySQLCheckpointStore,
    SyncMySQLChangeStreamSource,
)
from vertebra.db.adapters.mysql.config import (
    MySQLConfig,
    build_mysql_client_kwargs,
    is_mysql_auth_rejection,
)
from vertebra.db.adapters.mysql.core import MySQLCore
from vertebra.db.adapters.mysql.pipeline import AsyncMySQLPipeline, SyncMySQLPipeline
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.cdc import ChangeFeed
from vertebra.db.cloud import AZURE_MYSQL_SCOPE, AzureEntraTokenProvider
from vertebra.db.driver import (
    AsyncDatabaseDriver,
    DatabaseError,
    NotFoundError,
    OperationalError,
    SyncDatabaseDriver,
)
from vertebra.db.driver._common import MYSQL_DIALECT_TAG, CommonDriverMixin
from vertebra.utils.concurrency import shield_cleanup

if TYPE_CHECKING:
    from vertebra.db.adapters.mysql._native import (
        AsyncMySQLClient,
        AsyncMySQLCursor,
        SyncMySQLClient,
        SyncMySQLCursor,
    )
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncMySQLDriver",
    "AsyncMySQLPipeline",
    "SyncMySQLDriver",
    "SyncMySQLPipeline",
)


async def _drain_async_close(awaitable: Awaitable[Any]) -> None:
    """Await a detached client close coroutine while suppressing teardown errors."""
    with contextlib.suppress(Exception):
        await awaitable


class _MySQLClientShape(Protocol):
    """Minimal native MySQL client attributes inspected by `_MySQLDriverBase`."""

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the client."""
        ...

    @property
    def is_closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def connection_id(self) -> int | None:
        """Return the active MySQL server `CONNECTION_ID()` when connected."""
        ...

    def statement_cache_len(self) -> int:
        """Return the number of binary prepared statements cached in the session LRU."""
        ...


class _MySQLDriverBase[ClientT: _MySQLClientShape](CommonDriverMixin[MySQLConfig]):
    """Shared configuration, state inspection, and no-I/O helpers for MySQL drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "mysql"
    dialect_tag: ClassVar[int] = MYSQL_DIALECT_TAG

    _client: ClientT | None
    _owns_client: bool
    _client_token: str | None
    _dialer: Any
    _savepoint_seq: int
    _lastrowid: int | None
    _has_broker: bool
    _pending_close_tasks: set[asyncio.Task[Any]] | None

    def __init__(
        self,
        config: MySQLConfig | None = None,
        *,
        client: ClientT | None = None,
        dialer: Any = None,
        broker: Any = None,
        **kwargs: Any,
    ) -> None:
        """Initialize a MySQL driver instance with merged configuration and optional client handle."""
        if config is None:
            config = MySQLConfig(**kwargs) if kwargs else MySQLConfig()
        elif kwargs:
            merged = {f: getattr(config, f) for f in config.__struct_fields__}
            merged.update(kwargs)
            config = MySQLConfig(**merged)

        if isinstance(config.token_provider, AzureEntraTokenProvider):
            config = msgspec.structs.replace(
                config,
                token_provider=config.token_provider.with_default_scope(AZURE_MYSQL_SCOPE),
            )

        super().__init__(config, broker=broker)
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_owns_client", client is None)
        object.__setattr__(self, "_client_token", None)
        object.__setattr__(self, "_dialer", dialer)
        object.__setattr__(self, "_savepoint_seq", 0)
        object.__setattr__(self, "_lastrowid", None)
        object.__setattr__(self, "_has_broker", self._broker is not None)
        object.__setattr__(self, "_pending_close_tasks", None)

    @property
    def dialer(self) -> Any:
        """Return the optional Cloud SQL dialer attached to this driver."""
        return self._dialer

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on this client."""
        if self._client is None:
            return False
        return bool(self._client.in_transaction)

    @property
    def connection_id(self) -> int | None:
        """Return the active MySQL server `CONNECTION_ID()` when connected."""
        if self._client is None:
            return None
        cid = self._client.connection_id
        return int(cid) if cid is not None else None

    @property
    def lastrowid(self) -> int | None:
        """Return the `AUTO_INCREMENT` ID from the most recent `INSERT` statement."""
        return self._lastrowid

    def __repr__(self) -> str:
        """Return a redacted representation of the driver."""
        provider_name = type(self.config.token_provider).__name__ if self.config.token_provider is not None else None
        return (
            f"{type(self).__name__}(host={self.config.host!r}, port={self.config.port}, "
            f"user={self.config.user!r}, database={self.config.database!r}, "
            f"ssl_mode={self.config.canonical_ssl_mode!r}, password='***', "
            f"token_provider={provider_name!r})"
        )

    def statement_cache_len(self) -> int:
        """Return the number of binary prepared statements cached in the session LRU."""
        if self._client is None:
            return 0
        return self._client.statement_cache_len()

    def _ensure_open(self) -> None:
        """Raise `OperationalError` if this driver or its active client is closed."""
        if self._closed or (self._client is not None and self._client.is_closed):
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)

    @staticmethod
    def _build_limit_count_sql(sql: str) -> str | None:
        """Return a `SELECT COUNT(*)` wrapper when `sql` contains a top-level `LIMIT` clause."""
        cleaned = sql.strip().rstrip(";")
        upper = cleaned.upper()
        if " LIMIT " not in upper:
            return None
        base_sql = cleaned[: upper.rfind(" LIMIT ")]
        return f"SELECT COUNT(*) AS total FROM ({base_sql}) AS _vtb_count_subq"


class SyncMySQLDriver(_MySQLDriverBase["SyncMySQLClient"], SyncDatabaseDriver[MySQLConfig]):
    """Synchronous MySQL 8.4/9 and MariaDB driver backed by `vertebra.db.adapters.mysql._native.SyncMySQLClient`."""

    _client: "SyncMySQLClient | None"

    @property
    def raw_client(self) -> "SyncMySQLClient":
        """Return the underlying native MySQL client instance."""
        return self._get_client()

    def cursor(self, *, lazy_begin: bool = False) -> "SyncMySQLCursor":
        """Return a native `SyncMySQLCursor` bound to this driver's client."""
        self._ensure_open()
        return self._get_client().cursor(lazy_begin=lazy_begin)

    def open_change_stream(
        self,
        config: MySQLChangeConfig | None = None,
        checkpoint_store: MySQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> SyncMySQLChangeStreamSource:
        """Create a synchronous MySQL binary-log change stream bound to this driver."""
        self._ensure_open()
        return SyncMySQLChangeStreamSource(
            self,
            config or MySQLChangeConfig(),
            checkpoint_store=checkpoint_store,
            feed=feed,
            store=store,
        )

    def connect(self) -> Self:
        """Initialize the underlying native MySQL client and return `self`."""
        self._closed = False
        self._get_client()
        return self

    def close(self) -> None:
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
            client.close()

    def begin(
        self,
        isolation_level: str | None = None,
        *,
        readonly: bool = False,
    ) -> None:
        """Start an explicit transaction on a pinned connection."""

        def _op(client: "SyncMySQLClient") -> None:
            try:
                client.begin(isolation_level, readonly)
            except TypeError:
                client.begin()

        self._run_with_client(_op)

    def commit(self) -> None:
        """Commit the active transaction and return the connection to the pool."""
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                client.commit()
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
        self._run_with_client(lambda client: client.commit())

    def rollback(self) -> None:
        """Roll back the active transaction and return the connection to the pool."""
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                client.rollback()
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
        self._run_with_client(lambda client: client.rollback())

    def savepoint(self, name: str | None = None) -> str:
        """Create a `SAVEPOINT` inside the current transaction and return its identifier."""
        self._ensure_open()
        if name is None:
            self._savepoint_seq += 1
            name = f"vtb_sp_{self._savepoint_seq}"
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                return str(client.savepoint(name))
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        return str(self._run_with_client(lambda client: client.savepoint(name)))

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back changes to savepoint `name`."""
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                client.rollback_to_savepoint(name)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
        self._run_with_client(lambda client: client.rollback_to_savepoint(name))

    def release_savepoint(self, name: str) -> None:
        """Release savepoint `name`."""
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                client.release_savepoint(name)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
        self._run_with_client(lambda client: client.release_savepoint(name))

    @contextmanager
    def transaction(
        self,
        isolation_level: str | None = None,
        *,
        readonly: bool = False,
    ) -> Generator[Self]:
        """Context manager for transactions with automatic nested `SAVEPOINT` support."""
        self._get_client()
        if self.in_transaction:
            sp_name = self.savepoint()
            try:
                yield self
            except BaseException:
                self.rollback_to_savepoint(sp_name)
                self.release_savepoint(sp_name)
                raise
            else:
                self.release_savepoint(sp_name)
        else:
            self.begin(isolation_level=isolation_level, readonly=readonly)
            try:
                yield self
            except BaseException:
                self.rollback()
                raise
            else:
                self.commit()

    def pipeline(self) -> SyncMySQLPipeline:
        """Return a `SyncMySQLPipeline` context manager for batched transaction execution."""
        self._get_client()
        return SyncMySQLPipeline(self)

    def ping(self) -> bool:
        """Issue a MySQL `COM_PING` health check."""
        if self._closed:
            return False
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                return bool(client.ping())
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        return bool(self._run_with_client(lambda client: client.ping()))

    def cancel_query(self, connection_id: int | None = None) -> bool:
        """Issue an out-of-band `KILL QUERY <conn_id>` and return whether a target was signalled."""
        if self._closed or self._client is None:
            return False
        try:
            if connection_id is not None:
                return bool(self._client.cancel_query(int(connection_id)))
            return bool(self._client.cancel())
        except Exception as exc:
            if isinstance(exc, DatabaseError):
                raise
            raise MySQLCore.map_exception(exc) from exc

    def cancel(self, connection_id: int | None = None) -> None:
        """Issue an out-of-band `KILL QUERY <conn_id>` on a separate control socket."""
        self.cancel_query(connection_id=connection_id)

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        cur = self._execute_cursor(sql, parameters)
        return max(int(cur.rowcount), 0)

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Return the affected row count and this statement's generated ID, if any."""
        bound = parameters or ()
        if self.config.token_provider is None:
            result = self._direct_client().execute_dml(sql, bound)
        else:
            result = self._run_with_client(lambda client: client.execute_dml(sql, bound), map_errors=False)
        self._lastrowid = result[1]
        return result

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement repeatedly across `parameter_sets` and return total affected rows."""
        self._ensure_open()
        if not parameter_sets:
            return 0
        if self.config.token_provider is None:
            cur = self._direct_client().cursor().executemany(sql, parameter_sets)
        else:
            cur = self._run_with_client(
                lambda client: client.cursor().executemany(sql, parameter_sets),
                map_errors=False,
            )
        self._lastrowid = cur.lastrowid
        return max(int(cur.rowcount), 0)

    def execute_script(self, sql: str) -> int:
        """Execute a semicolon-delimited SQL script via `COM_QUERY` multi-statement mode."""
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                return int(client.execute_script(sql))
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        return int(self._run_with_client(lambda client: client.execute_script(sql)))

    def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return positional row tuples."""
        cur = self._execute_cursor(sql, parameters)
        if cur.description is None:
            return []
        rows: list[tuple[Any, ...]] = cur.fetchall()
        return rows

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a statement and return `(tuple_rows, column_names)` preserving empty-result columns."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return [], ()
        names = tuple(col[0] for col in description)
        rows: list[tuple[Any, ...]] = cur.fetchall()
        return rows, names

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return rows as `list[dict[str, Any]]` or hydrated `schema_type`."""
        rows, names = self.execute_with_description(sql, parameters, **kwargs)
        return self.hydrate_rows(rows, names, schema_type)

    def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first row or raise `NotFoundError`."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        row = cur.fetchone() if description is not None else None
        if row is None or description is None:
            err = NotFoundError("Expected at least one row, got 0")
            err.sqlstate = "02000"
            raise err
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
        """Execute a `SELECT` query and return the first row or `None` when empty."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        row = cur.fetchone() if description is not None else None
        if row is None or description is None:
            return None
        names = tuple(col[0] for col in description)
        return self.hydrate_rows((row,), names, schema_type)[0]

    def select_many(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        size: int = 100,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return at most `size` rows."""
        cur = self._execute_cursor(sql, parameters)
        description = cur.description
        if description is None:
            return []
        rows = cur.fetchmany(size)
        names = tuple(col[0] for col in description)
        return self.hydrate_rows(rows, names, schema_type)

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first scalar value or raise `NotFoundError`."""
        cur = self._execute_cursor(sql, parameters)
        row = cur.fetchone() if cur.description is not None else None
        if row is None:
            err = NotFoundError("Expected at least one row, got 0")
            err.sqlstate = "02000"
            raise err
        val = row[0] if row else None
        return MySQLCore.coerce_scalar_value(val, value_type)

    def select_value_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first scalar value or `None` when empty."""
        cur = self._execute_cursor(sql, parameters)
        row = cur.fetchone() if cur.description is not None else None
        if row is None:
            return None
        val = row[0] if row else None
        return MySQLCore.coerce_scalar_value(val, value_type)

    def select_with_total(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[Any], int]:
        """Execute a `SELECT` query and return `(rows, total_count)`."""
        rows = self.select(sql, parameters, schema_type=schema_type, **kwargs)
        count_sql = self._build_limit_count_sql(sql)
        if count_sql is not None:
            total_val = self.select_value(count_sql, parameters)
            return rows, int(total_val or 0)
        return rows, len(rows)

    def fetch_all_sets(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[list[dict[str, Any]]]:
        """Execute a multi-result query or `CALL` procedure and return all result sets."""
        self._ensure_open()
        compiled_sql, params = MySQLCore.compile_for_driver(sql, parameters)
        bound = params or None
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                sets = client.fetch_all_sets(compiled_sql, bound)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        else:
            sets = self._run_with_client(lambda client: client.fetch_all_sets(compiled_sql, bound))
        return [[dict(r) for r in rs] for rs in sets]

    def select_to_arrow(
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
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                native_cursor: Any = client.select_to_arrow(compiled_sql, bound, batch_size=batch_size)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        else:
            native_cursor = self._run_with_client(
                lambda client: client.select_to_arrow(compiled_sql, bound, batch_size=batch_size)
            )
        if isinstance(native_cursor, ArrowCursor):
            return native_cursor
        return ArrowCursor(native_cursor, used_shm=True, shm_cursor=native_cursor)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> Iterator[ArrowCursor]:
        """Stream a `SELECT` query as bounded `VTBARROW` `ArrowCursor` chunks."""
        self._ensure_open()
        compiled_sql, params = MySQLCore.compile_for_driver(sql, parameters)
        bound = params or None
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                batches: Any = client.stream_arrow_batches(compiled_sql, bound, batch_size=batch_size)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        else:
            batches = self._run_with_client(
                lambda client: client.stream_arrow_batches(compiled_sql, bound, batch_size=batch_size)
            )
        for batch in batches:
            if isinstance(batch, ArrowCursor):
                yield batch
            else:
                yield ArrowCursor(batch, used_shm=True, shm_cursor=batch)

    def load_from_arrow(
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
        if self.config.token_provider is None:
            client = self._direct_client()
            try:
                return int(client.load_from_arrow(table_name, source, columns=col_list, batch_size=batch_size))
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        return int(
            self._run_with_client(
                lambda client: client.load_from_arrow(
                    table_name,
                    source,
                    columns=col_list,
                    batch_size=batch_size,
                )
            )
        )

    def _direct_client(self) -> "SyncMySQLClient":
        self._ensure_open()
        client = self._client
        return client if client is not None else self._get_client()

    def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> "SyncMySQLCursor":
        self._ensure_open()
        bound = parameters or ()
        if self.config.token_provider is None:
            cur = self._direct_client().cursor().execute(sql, bound)
        else:
            cur = self._run_with_client(
                lambda client: client.cursor().execute(sql, bound),
                map_errors=False,
            )
        self._lastrowid = cur.lastrowid
        return cur

    def _close_owned_client(self) -> None:
        client = self._client
        if self._owns_client:
            self._client = None
            self._client_token = None
        if client is not None:
            if self._has_broker:
                client.release_lease()
            client.close()

    def _get_client(self, *, force_refresh: bool = False) -> "SyncMySQLClient":
        self._ensure_open()
        token: str | None = None
        if self._client is not None:
            if self._owns_client and self.config.token_provider is not None and not self.in_transaction:
                token = self.config.resolve_iam_password_sync(force_refresh=force_refresh)
                if not force_refresh and token == self._client_token:
                    return self._client
                self._close_owned_client()
            else:
                return self._client
        elif self.config.token_provider is not None:
            token = self.config.resolve_iam_password_sync(force_refresh=force_refresh)

        mod = MySQLCore.require_native_module()
        connect_kwargs = build_mysql_client_kwargs(self.config, token)
        client: SyncMySQLClient = mod.SyncMySQLClient(**connect_kwargs)
        if self._has_broker:
            try:
                self._attach_checkout_lease(client)
            except BaseException:
                with contextlib.suppress(Exception):
                    client.close()
                raise
        self._client = client
        self._client_token = token
        self._owns_client = True
        return client

    def _refresh_client_after_auth_error(self) -> None:
        invalidate_fn: Callable[[], Any] | None = getattr(self.config.token_provider, "invalidate", None)
        if callable(invalidate_fn):
            invalidate_fn()
        if self._owns_client:
            self._get_client(force_refresh=True)
        else:
            self.config.resolve_iam_password_sync(force_refresh=True)

    def _run_with_client[T](
        self,
        op: "Callable[[SyncMySQLClient], T]",
        *,
        map_errors: bool = True,
    ) -> T:
        for attempt in (0, 1):
            client = self._get_client()
            try:
                return op(client)
            except Exception as exc:
                if (
                    attempt == 0
                    and self.config.token_provider is not None
                    and not self.in_transaction
                    and is_mysql_auth_rejection(exc)
                ):
                    self._refresh_client_after_auth_error()
                    continue
                if not map_errors or isinstance(exc, DatabaseError):
                    raise
                raise MySQLCore.map_exception(exc) from exc
        msg = "MySQL authentication retry exhausted"
        raise OperationalError(msg)


class AsyncMySQLDriver(_MySQLDriverBase["AsyncMySQLClient"], AsyncDatabaseDriver[MySQLConfig]):
    """Asynchronous MySQL 8.4/9 and MariaDB driver backed by `vertebra.db.adapters.mysql._native.AsyncMySQLClient`."""

    _client: "AsyncMySQLClient | None"

    @property
    def raw_client(self) -> "AsyncMySQLClient":
        """Return the underlying native MySQL client instance."""
        return self._get_client_sync()

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncMySQLCursor":
        """Return a native `AsyncMySQLCursor` bound to this driver's client."""
        self._ensure_open()
        return self._get_client_sync().cursor(lazy_begin=lazy_begin)

    def open_change_stream(
        self,
        config: MySQLChangeConfig | None = None,
        checkpoint_store: MySQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> AsyncMySQLChangeStreamSource:
        """Create an asynchronous MySQL binary-log change stream bound to this driver."""
        self._ensure_open()
        return AsyncMySQLChangeStreamSource(
            self,
            config or MySQLChangeConfig(),
            checkpoint_store=checkpoint_store,
            feed=feed,
            store=store,
        )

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
        tasks = self._pending_close_tasks
        if tasks:
            pending = tuple(tasks)
            await asyncio.gather(*pending, return_exceptions=True)

    async def begin(
        self,
        isolation_level: str | None = None,
        *,
        readonly: bool = False,
    ) -> None:
        """Start an explicit transaction on a pinned connection."""

        async def _op(client: "AsyncMySQLClient") -> None:
            try:
                await client.begin(isolation_level, readonly)
            except TypeError:
                await client.begin()

        await self._run_with_client(_op)

    async def commit(self) -> None:
        """Commit the active transaction and return the connection to the pool."""
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                await client.commit()
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
        await self._run_with_client(lambda client: client.commit())

    async def rollback(self) -> None:
        """Roll back the active transaction and return the connection to the pool."""
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                await client.rollback()
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
        await self._run_with_client(lambda client: client.rollback())

    async def savepoint(self, name: str | None = None) -> str:
        """Create a `SAVEPOINT` inside the current transaction and return its identifier."""
        self._ensure_open()
        if name is None:
            self._savepoint_seq += 1
            name = f"vtb_sp_{self._savepoint_seq}"
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                sp = await client.savepoint(name)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return str(sp)
        sp = await self._run_with_client(lambda client: client.savepoint(name))
        return str(sp)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back changes to savepoint `name`."""
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                await client.rollback_to_savepoint(name)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
        await self._run_with_client(lambda client: client.rollback_to_savepoint(name))

    async def release_savepoint(self, name: str) -> None:
        """Release savepoint `name`."""
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                await client.release_savepoint(name)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
            return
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

                async def _rollback_sp() -> None:
                    await self.rollback_to_savepoint(sp_name)
                    await self.release_savepoint(sp_name)

                await shield_cleanup(_rollback_sp())
                raise
            else:
                await self.release_savepoint(sp_name)
        else:
            await self.begin(isolation_level=isolation_level, readonly=readonly)
            try:
                yield self
            except BaseException:
                await shield_cleanup(self.rollback())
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
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                return bool(await client.ping())
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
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
        bound = parameters or ()
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            result = await client.execute_dml(sql, bound)
        else:
            result = await self._run_with_client(lambda client: client.execute_dml(sql, bound), map_errors=False)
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
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            cur = await client.cursor().executemany(sql, parameter_sets)
        else:
            cur = await self._run_with_client(
                lambda client: client.cursor().executemany(sql, parameter_sets),
                map_errors=False,
            )
        self._lastrowid = cur.lastrowid
        return max(int(cur.rowcount), 0)

    async def execute_script(self, sql: str) -> int:
        """Execute a semicolon-delimited SQL script via `COM_QUERY` multi-statement mode."""
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                return int(await client.execute_script(sql))
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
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
        count_sql = self._build_limit_count_sql(sql)
        if count_sql is not None:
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
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                sets = await client.fetch_all_sets(compiled_sql, bound)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        else:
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
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                native_cursor: Any = await client.select_to_arrow(compiled_sql, bound, batch_size=batch_size)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        else:
            native_cursor = await self._run_with_client(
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
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                batches: Any = await client.stream_arrow_batches(compiled_sql, bound, batch_size=batch_size)
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
        else:
            batches = await self._run_with_client(
                lambda client: client.stream_arrow_batches(compiled_sql, bound, batch_size=batch_size)
            )
        if hasattr(batches, "__aiter__"):
            async for batch in batches:
                if isinstance(batch, ArrowCursor):
                    yield batch
                else:
                    yield ArrowCursor(batch, used_shm=True, shm_cursor=batch)
            return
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
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            try:
                return int(await client.load_from_arrow(table_name, source, columns=col_list, batch_size=batch_size))
            except DatabaseError:
                raise
            except Exception as exc:
                raise MySQLCore.map_exception(exc) from exc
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

    async def _direct_client_async(self) -> "AsyncMySQLClient":
        self._ensure_open()
        client = self._client
        return client if client is not None else await self._get_client_async()

    async def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> "AsyncMySQLCursor":
        self._ensure_open()
        bound = parameters or ()
        if self.config.token_provider is None:
            client = await self._direct_client_async()
            cur = await client.cursor().execute(sql, bound)
        else:
            cur = await self._run_with_client(
                lambda client: client.cursor().execute(sql, bound),
                map_errors=False,
            )
        self._lastrowid = cur.lastrowid
        return cur

    def _discard_unleased_client(self, client: "AsyncMySQLClient") -> None:
        """Forget a client whose checkout lease was refused so the next ``connect`` opens a fresh one."""
        if self._client is client:
            self._client = None
            self._client_token = None

    def _create_native_client(self, token: str | None, *, skip_iam_sync: bool = False) -> "AsyncMySQLClient":
        mod = MySQLCore.require_native_module()
        connect_kwargs = build_mysql_client_kwargs(self.config, token, skip_iam_sync=skip_iam_sync)
        client: AsyncMySQLClient = mod.AsyncMySQLClient(**connect_kwargs)
        self._client = client
        self._client_token = token
        self._owns_client = True
        return client

    def _get_client_sync(self, *, force_refresh: bool = False) -> "AsyncMySQLClient":
        self._ensure_open()
        token: str | None = None
        if self._client is not None:
            if self._owns_client and self.config.token_provider is not None and not self.in_transaction:
                token = self.config.resolve_iam_password_sync(force_refresh=force_refresh)
                if not force_refresh and token == self._client_token:
                    return self._client
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError as exc:
                    msg = (
                        "Cannot synchronously rotate IAM credentials on an active AsyncMySQLDriver "
                        "without a running event loop; await connect() or use async driver methods"
                    )
                    raise OperationalError(msg) from exc
                stale = self._client
                self._client = None
                self._client_token = None
                if self._has_broker:
                    stale.release_lease()
                res = stale.close()
                if inspect.isawaitable(res):
                    tasks = self._pending_close_tasks
                    if tasks is None:
                        tasks = set()
                        self._pending_close_tasks = tasks
                    task = loop.create_task(_drain_async_close(res))
                    tasks.add(task)
                    task.add_done_callback(tasks.discard)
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
            await shield_cleanup(client.close())

    async def _get_client_async(self, *, force_refresh: bool = False) -> "AsyncMySQLClient":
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
            await self._get_client_async(force_refresh=True)
        else:
            await self.config.resolve_iam_password_async(force_refresh=True)

    async def _run_with_client[T](
        self,
        op: "Callable[[AsyncMySQLClient], Awaitable[T]]",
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
