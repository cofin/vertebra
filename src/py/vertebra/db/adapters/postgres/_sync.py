"""Native synchronous PostgreSQL driver backed by ``vertebra._postgres``."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from operator import attrgetter
from typing import TYPE_CHECKING, Any, Literal

from vertebra._vertebra import InterfaceError, RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.postgres._base import _PostgresDriverBase
from vertebra.db.adapters.postgres.arrow import load_arrow_sync
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.core import PostgreSQLCore
from vertebra.db.adapters.postgres.notify import PostgresNotifyConfig, SyncPostgresNotificationSource
from vertebra.db.adapters.postgres.options import build_native_client_options, is_postgres_auth_rejection
from vertebra.db.adapters.postgres.pipeline import SyncPostgresPipeline
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.db.rls import TenantScopeConfig
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.schema import to_value_type

if TYPE_CHECKING:
    from vertebra._postgres import (
        SyncPostgresArrowStream,
        SyncPostgresClient,
        SyncPostgresCopyIn,
        SyncPostgresCopyOut,
        SyncPostgresCursor,
        SyncPostgresListener,
        SyncPostgresPool,
    )
    from vertebra.db.adapters.postgres.types import (
        PostgresArrowResult,
        PostgresPipelineOperation,
        PostgresPipelineOutcome,
        PostgresValue,
    )
    from vertebra.db.cdc import ChangeFeed

__all__ = ("SyncPostgreSQLDriver",)

_logger = logging.getLogger(__name__)


class SyncPostgreSQLDriver(
    _PostgresDriverBase["SyncPostgresPool", "SyncPostgresClient"],
    SyncDatabaseDriver[PostgreSQLConfig],
):
    """Synchronous PostgreSQL driver directly wrapping ``SyncPostgresPool`` and ``SyncPostgresClient``."""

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

    def connect(self) -> SyncPostgreSQLDriver:
        """Initialize or reopen the synchronous connection pool."""
        self._closed = False
        self._ensure_pool()
        return self

    def begin(self) -> None:
        """Begin an explicit transaction on a pinned pooled connection."""
        self._ensure_open()
        if self._tx_conn is not None:
            return
        if self._tenant_conn is not None:
            client = self._tenant_conn
            owns_conn = False
        else:
            client = self._acquire_pool_client()
            owns_conn = True
        try:
            client.begin()
        except BaseException:
            if owns_conn:
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
            raise
        self._tx_conn = client
        self._tx_owns_conn = owns_conn
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active transaction and release its pinned pooled lease."""
        self._savepoint_tokens.clear()
        client = self._tx_conn
        owns_conn = self._tx_owns_conn
        self._tx_conn = None
        self._tx_owns_conn = False
        self._in_transaction = False
        if client is None:
            return
        try:
            client.commit()
        except BaseException:
            if owns_conn:
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
            raise
        if owns_conn:
            self._release_pooled_client(client, evict=False)

    def rollback(self) -> None:
        """Roll back the active transaction, evicting tainted sessions if rollback fails."""
        self._savepoint_tokens.clear()
        client = self._tx_conn
        owns_conn = self._tx_owns_conn
        self._tx_conn = None
        self._tx_owns_conn = False
        self._in_transaction = False
        if client is None:
            return
        try:
            client.rollback()
        except BaseException:
            if owns_conn:
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
            else:
                self._evict_pinned_connections()
            raise
        if owns_conn:
            self._release_pooled_client(client, evict=False)

    def savepoint(self, token: int | None = None) -> int:
        """Create a numeric savepoint inside the active transaction."""
        self._ensure_open()
        if not self._in_transaction or self._tx_conn is None:
            msg = "Savepoints require an active PostgreSQL transaction"
            raise InterfaceError(msg)
        resolved = PostgreSQLCore.validate_savepoint_token(token, self._next_token)
        self._tx_conn.savepoint(resolved)
        self._savepoint_tokens.append(resolved)
        return resolved

    def release_savepoint(self, token: int) -> None:
        """Release an active numeric savepoint inside the active transaction."""
        self._ensure_open()
        if not self._in_transaction or self._tx_conn is None:
            msg = "Savepoints require an active PostgreSQL transaction"
            raise InterfaceError(msg)
        resolved = PostgreSQLCore.validate_savepoint_token(token, self._next_token)
        self._tx_conn.release_savepoint(resolved)
        with contextlib.suppress(ValueError):
            self._savepoint_tokens.remove(resolved)

    def rollback_to_savepoint(self, token: int) -> None:
        """Roll back the active transaction state to numeric savepoint ``token``."""
        self._ensure_open()
        if not self._in_transaction or self._tx_conn is None:
            msg = "Savepoints require an active PostgreSQL transaction"
            raise InterfaceError(msg)
        resolved = PostgreSQLCore.validate_savepoint_token(token, self._next_token)
        self._tx_conn.rollback_to_savepoint(resolved)

    def enter_tenant_scope(
        self,
        tenant_value: str,
        config: TenantScopeConfig = PostgreSQLCore.DEFAULT_TENANT_SCOPE,
    ) -> str:
        """Pin a session and bind ``config.setting_name`` via parameterized ``set_config``."""
        self._ensure_open()
        tenant_str = str(tenant_value)
        sql, params = PostgreSQLCore.build_session_guc_sql(
            tenant_str,
            config,
            is_local=self._tx_conn is not None,
        )
        setting_name = params[0]
        if self._tx_conn is not None:
            self.execute(sql, params)
            self._session_context[setting_name] = tenant_str
            return tenant_str
        if self._tenant_conn is None:
            self._tenant_conn = self._acquire_pool_client()
        try:
            self.execute(sql, params)
        except BaseException:
            self.evict_connection()
            raise
        self._session_context[setting_name] = tenant_str
        return tenant_str

    def exit_tenant_scope(self, config: TenantScopeConfig = PostgreSQLCore.DEFAULT_TENANT_SCOPE) -> None:
        """Reset the tenant session setting, evicting the physical session on reset failure."""
        sql, params = PostgreSQLCore.build_session_guc_sql(
            "",
            config,
            is_local=self._tx_conn is not None,
        )
        self._session_context.pop(params[0], None)
        if self._tx_conn is not None:
            try:
                self.execute(sql, params)
            except BaseException:
                self.evict_connection()
                raise
            return
        tenant_conn = self._tenant_conn
        if tenant_conn is None:
            return
        try:
            self.execute(sql, params)
        except BaseException:
            self.evict_connection()
            raise
        if not self._session_context:
            self._tenant_conn = None
            self._release_pooled_client(tenant_conn, evict=False)

    def evict_connection(self) -> None:
        """Clear session tenant context and discard any pinned physical connection."""
        self._session_context.clear()
        self._evict_pinned_connections()

    def cancel(self) -> None:
        """Interrupt an active query or pinned transaction client idempotently."""
        target = self._active_client or self._tx_conn or self._tenant_conn
        if target is None:
            return
        target.cancel()

    def close(self) -> None:
        """Roll back open transactions, close tracked event sessions, and drain the pool."""
        was_in_tx = self._in_transaction
        tx_error: BaseException | None = None
        events_error: BaseException | None = None
        pool_error: BaseException | None = None
        self._closed = True
        self._fast_pool = None
        self._pool_validated = False
        if was_in_tx:
            try:
                self.rollback()
            except BaseException as exc:
                _logger.debug("Sync PostgreSQL close rollback failed", exc_info=True)
                tx_error = exc
        self._evict_pinned_connections()
        try:
            self._close_events()
        except BaseException as exc:
            _logger.debug("Sync PostgreSQL event close failed", exc_info=True)
            events_error = exc
        pool = self._pool
        if pool is not None:
            try:
                if not getattr(pool, "closed", False):
                    pool.close()
            except BaseException as exc:
                _logger.debug("Sync PostgreSQL pool close failed", exc_info=True)
                pool_error = exc
            finally:
                if self._owns_pool:
                    self._pool = None
                    self._pool_token = None
        first_error = tx_error or events_error or pool_error
        if first_error is not None:
            raise first_error

    def cursor(self, *, lazy_begin: bool = False) -> SyncPostgresCursor:
        """Return a native synchronous cursor on the pinned session or pool without acquiring a lease."""
        self._ensure_open()
        if self._tx_conn is not None:
            tx_cursor: SyncPostgresCursor = self._tx_conn.cursor(lazy_begin=lazy_begin)
            return tx_cursor
        if self._tenant_conn is not None:
            tenant_cursor: SyncPostgresCursor = self._tenant_conn.cursor(lazy_begin=lazy_begin)
            return tenant_cursor
        if lazy_begin:
            msg = "lazy_begin needs a session; this driver is pooled"
            raise InterfaceError(msg)
        pool_cursor: SyncPostgresCursor = self._ensure_pool().cursor()
        return pool_cursor

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return affected row count."""
        rowcount: int = self._single_call(_EXECUTE_DML, sql, parameters, kwargs)[0]
        return rowcount

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Execute a statement and return its row count and last row id."""
        outcome: tuple[int, Any] = self._single_call(_EXECUTE_DML, sql, parameters, kwargs)
        return outcome

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query returning projected tuple rows and ordered column names."""
        options = {"json_decode_mode": json_decode_mode} if json_decode_mode != "decode" else None
        result: tuple[list[tuple[Any, ...]], tuple[str, ...]] = self._single_call(
            _FETCH_ROWS, sql, parameters, kwargs, options
        )
        return result

    def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return unboxed tuple rows."""
        options = {"json_decode_mode": json_decode_mode} if json_decode_mode != "decode" else None
        rows: list[tuple[Any, ...]] = self._single_call(_FETCH_ROWS, sql, parameters, kwargs, options)[0]
        return rows

    def fetch_json_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse:
        """Return a JSON array of row objects encoded by PostgreSQL's native driver."""
        result: RawJsonResponse = self._single_call(_FETCH_JSON_BYTES, sql, parameters, kwargs, {"status": status})
        return result

    def fetch_msgpack_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
        **kwargs: Any,
    ) -> RawMsgPackResponse:
        """Return a MessagePack array of row maps encoded by the native driver."""
        result: RawMsgPackResponse = self._single_call(
            _FETCH_MSGPACK_BYTES, sql, parameters, kwargs, {"status": status}
        )
        return result

    def fetch_raw_json_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse | None:
        """Return the sole JSON value, or None for an empty result. SQL NULL yields JSON null."""
        result: RawJsonResponse | None = self._single_call(
            _FETCH_RAW_JSON_VALUE, sql, parameters, kwargs, {"status": status}
        )
        return result

    def fetch_structs[T](
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[T],
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> list[T]:
        """Hydrate msgspec structs directly from the projected PostgreSQL rows."""
        result: list[T] = self._single_call(
            _FETCH_STRUCTS, sql, parameters, kwargs, {"schema_type": schema_type, "json_decode_mode": json_decode_mode}
        )
        return result

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and hydrate rows into dictionaries or `schema_type` instances."""
        if schema_type is None or schema_type is dict:
            dict_rows: list[Any] = self._single_call(_FETCH_DICTS, sql, parameters, kwargs)
            return dict_rows
        rows, names = self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
        return self.hydrate_rows(rows, names, schema_type)

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        value = self._single_call(_FETCH_VALUE, sql, parameters, kwargs)
        if value_type is not None and value is not None:
            return to_value_type(value, value_type)
        return value

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute ``sql`` across all parameter sets using one leased session."""
        self._ensure_open()
        if not parameter_sets:
            return 0
        kwargs.pop("timeout", None)
        kwargs.pop("parameter_oids", None)
        annotated_sql = self._annotate_sql(sql, **kwargs)
        client: SyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                cursor: SyncPostgresCursor = client.cursor()
                cursor.executemany(annotated_sql, parameter_sets)
            finally:
                self._active_client = prev_active
        except BaseException:
            if owns_client and client is not None:
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
            raise
        else:
            if owns_client:
                self._release_pooled_client(client, evict=False)
            return max(cursor.rowcount, 0)

    def pipeline(self) -> SyncPostgresPipeline:
        """Open a synchronous pipeline bound to the active transaction or a single pooled lease."""
        self._ensure_open()
        pinned = self._tx_conn or self._tenant_conn
        if pinned is not None:
            return SyncPostgresPipeline(pinned, prepare=PostgreSQLCore.prepare_query, release=None)
        lease = _SyncPipelineLease(
            self._acquire_pool_client,
            lambda client, evict: self._release_pooled_client(client, evict=evict),
        )
        return SyncPostgresPipeline(
            lease,
            prepare=PostgreSQLCore.prepare_query,
            release=lease.release,
        )

    def select_to_arrow(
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
        client: SyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                result: PostgresArrowResult = client.select_to_arrow(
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
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
            raise
        else:
            if owns_client:
                self._release_pooled_client(client, evict=False)
            return PostgreSQLCore.arrow_result_to_cursor(result)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> Generator[ArrowCursor, None, None]:
        """Stream server-portal Arrow SHM batches cleanly while pinning any leased client."""
        parameter_oids = kwargs.pop("parameter_oids", None)
        compiled_sql, compiled_params = PostgreSQLCore.prepare_query(sql, parameters)
        annotated_sql = self._annotate_sql(compiled_sql, **kwargs)
        self._ensure_open()

        def _iterate() -> Generator[ArrowCursor, None, None]:
            client: SyncPostgresClient | None = None
            owns_client = False
            stream: SyncPostgresArrowStream | None = None
            completed = False
            try:
                client, owns_client = self._acquire_session_client()
                stream = client.stream_arrow_batches(
                    annotated_sql,
                    compiled_params or None,
                    parameter_oids=parameter_oids,
                    batch_size=batch_size,
                    columns=columns,
                )
                for native_cursor in stream:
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
                if stream is not None:
                    with contextlib.suppress(Exception):
                        stream.close()
                if owns_client and client is not None:
                    with contextlib.suppress(Exception):
                        self._release_pooled_client(client, evict=not completed)

        return _iterate()

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an Arrow source or sequence into ``table_name`` over native binary COPY."""
        self._ensure_open()
        PostgreSQLCore.validate_arrow_target_identifiers(table_name, columns=columns, schema_name=schema_name)
        source = PostgreSQLCore.coerce_arrow_source(data, columns)
        if source is None:
            return 0
        client: SyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                inserted = load_arrow_sync(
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
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
            raise
        else:
            if owns_client:
                self._release_pooled_client(client, evict=False)
            return inserted

    @contextmanager
    def copy_to(self, sql: str) -> Generator[SyncPostgresCopyOut]:
        """Open a synchronous binary ``COPY ... TO STDOUT`` row stream over a pinned lease."""
        self._ensure_open()
        client, owns_client = self._acquire_session_client()
        stream: SyncPostgresCopyOut | None = None
        failed = False
        try:
            stream = client.copy_to(sql)
            with stream as entered_stream:
                yield entered_stream
        except BaseException:
            failed = True
            raise
        finally:
            if stream is not None:
                with contextlib.suppress(Exception):
                    stream.close()
            if owns_client:
                self._release_pooled_client(client, evict=failed)

    def copy_from(
        self,
        sql: str,
        rows: Iterable[Sequence[PostgresValue]],
        column_oids: Sequence[int] = (),
        *,
        batch_size: int = 1024,
    ) -> int:
        """Stream normalized binary rows into PostgreSQL ``COPY ... FROM STDIN`` cleanly."""
        self._ensure_open()
        client, owns_client = self._acquire_session_client()
        copy_in: SyncPostgresCopyIn | None = None
        failed = False
        try:
            copy_in = client.copy_from(sql)
            for chunk in PostgreSQLCore.chunk_iterable(rows, batch_size):
                copy_in.write(chunk, column_oids)
            return int(copy_in.finish())
        except BaseException:
            failed = True
            if copy_in is not None:
                with contextlib.suppress(Exception):
                    copy_in.close()
            raise
        finally:
            if owns_client:
                self._release_pooled_client(client, evict=failed)

    def listen_notifications(
        self,
        config: PostgresNotifyConfig | None = None,
        *,
        change_feed: ChangeFeed | None = None,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> SyncPostgresNotificationSource:
        """Create a SyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        self._ensure_open()
        PostgreSQLCore.validate_direct_session_config(self.config, feature="LISTEN/NOTIFY")
        return SyncPostgresNotificationSource(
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
    ) -> SyncPostgresNotificationSource:
        """Create a SyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        return self.listen_notifications(
            config,
            change_feed=change_feed,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def _ensure_pool(self, *, force_refresh: bool = False) -> SyncPostgresPool:
        """Lazily construct and cache the native ``SyncPostgresPool``, rotating IAM tokens on expiry."""
        if self._pool is not None:
            if not callable(getattr(self._pool, "acquire", None)):
                msg = "Injected PostgreSQL pool must provide an acquire() method"
                raise ImproperConfigurationError(msg)
            if self._owns_pool and self.config.token_provider is not None:
                token = self.config.resolve_iam_password_sync(force_refresh=force_refresh)
                if not force_refresh and token == self._pool_token:
                    self._publish_fast_pool()
                    return self._pool
                with contextlib.suppress(Exception):
                    self._pool.close()
                self._pool = None
                self._fast_pool = None
                self._pool_validated = False
                self._pool_token = None
            else:
                self._publish_fast_pool()
                return self._pool
        else:
            token = (
                self.config.resolve_iam_password_sync(force_refresh=force_refresh)
                if self.config.token_provider is not None
                else None
            )
        pg_mod = PostgreSQLCore.resolve_native_module()
        overrides: dict[str, Any] = {"password": token} if token is not None else {}
        pool_kwargs = build_native_client_options(self.config, **overrides).to_pool_kwargs()
        pool: SyncPostgresPool = pg_mod.SyncPostgresPool(**pool_kwargs)
        self._pool = pool
        self._pool_token = token
        self._owns_pool = True
        self._publish_fast_pool()
        return pool

    def _acquire_pool_client(self) -> SyncPostgresClient:
        """Acquire a pooled client, refreshing IAM tokens once on authentication rejection."""
        pool = self._ensure_pool()
        try:
            client = pool.acquire()
        except Exception as exc:
            if self.config.token_provider is None or not is_postgres_auth_rejection(exc):
                raise
            invalidate_fn = getattr(self.config.token_provider, "invalidate", None)
            if callable(invalidate_fn):
                invalidate_fn()
            if self._owns_pool:
                refreshed_pool = self._ensure_pool(force_refresh=True)
                client = refreshed_pool.acquire()
            else:
                self.config.resolve_iam_password_sync(force_refresh=True)
                client = pool.acquire()
        if self._lease_at_checkout:
            try:
                self._attach_checkout_lease(client)
            except BaseException:
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=False)
                raise
        return client

    def _acquire_session_client(self) -> tuple[SyncPostgresClient, bool]:
        """Return ``(client, owns_lease)`` pinning active transaction or tenant sessions."""
        self._ensure_open()
        if self._tx_conn is not None:
            return self._tx_conn, False
        if self._tenant_conn is not None:
            return self._tenant_conn, False
        return self._acquire_pool_client(), True

    def _release_pooled_client(self, client: SyncPostgresClient, *, evict: bool = False) -> None:
        """Return ``client`` to the pool or evict it when state cannot be trusted."""
        with contextlib.suppress(Exception):
            client.release_lease()
        if evict and self._pool is not None:
            evict_fn = getattr(self._pool, "evict", None)
            if callable(evict_fn):
                evict_fn(client)
                return
        client.close()

    def _evict_pinned_connections(self) -> None:
        """Evict any pinned transaction or tenant-scoped session from the pool."""
        tx_conn = self._tx_conn
        tenant_conn = self._tenant_conn
        self._tx_conn = None
        self._tx_owns_conn = False
        self._tenant_conn = None
        self._in_transaction = False
        self._savepoint_tokens.clear()
        if tx_conn is not None:
            with contextlib.suppress(Exception):
                self._release_pooled_client(tx_conn, evict=True)
        if tenant_conn is not None and tenant_conn is not tx_conn:
            with contextlib.suppress(Exception):
                self._release_pooled_client(tenant_conn, evict=True)

    def _close_events(self) -> None:
        """Close all tracked event sessions synchronously without masking driver teardown."""
        if not len(self._events):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(self._events.close_all())
            return
        loop.create_task(self._events.close_all())

    def _single_call(
        self,
        pick: Callable[[Any], Callable[..., Any]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        kwargs: dict[str, Any],
        options: dict[str, Any] | None = None,
    ) -> Any:
        """Run one statement through one native single-call method and return its result."""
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

    def _single_call_checked(
        self,
        pick: Callable[[Any], Callable[..., Any]],
        sql: str,
        params: Sequence[Any] | Mapping[str, Any],
        options: dict[str, Any],
    ) -> Any:
        """Run one statement on a custom client, or on the pool with optional broker lease and IAM token refresh."""
        self._ensure_open()
        if self._client_factory is not None:
            client: SyncPostgresClient | None = None
            owns_client = False
            failed = False
            try:
                client, owns_client = self._acquire_session_client()
                prev_active = self._active_client
                self._active_client = client
                try:
                    return pick(client)(sql, params, **options)
                finally:
                    self._active_client = prev_active
            except BaseException:
                failed = True
                raise
            finally:
                if owns_client and client is not None:
                    if failed:
                        with contextlib.suppress(Exception):
                            self._release_pooled_client(client, evict=True)
                    else:
                        self._release_pooled_client(client, evict=False)
        lease = self._acquire_broker_lease() if self._lease_at_checkout else None
        try:
            pool = (
                self._pool
                if self._pool is not None and self._pool_validated and self.config.token_provider is None
                else self._ensure_pool()
            )
            try:
                return pick(pool)(sql, params, **options)
            except Exception as exc:
                if self.config.token_provider is None or not is_postgres_auth_rejection(exc):
                    raise
                invalidate_fn = getattr(self.config.token_provider, "invalidate", None)
                if callable(invalidate_fn):
                    invalidate_fn()
                if self._owns_pool:
                    pool = self._ensure_pool(force_refresh=True)
                else:
                    self.config.resolve_iam_password_sync(force_refresh=True)
                    pool = self._ensure_pool()
                return pick(pool)(sql, params, **options)
        finally:
            if lease is not None:
                self._release_pid_lease(lease)

    def _open_direct_sync_client(self, feature: str = "operation") -> SyncPostgresClient:
        """Open a dedicated non-pooled direct sync client."""
        self._ensure_open()
        direct_cfg = PostgreSQLCore.validate_direct_session_config(self.config, feature=feature)
        pg_mod = PostgreSQLCore.resolve_native_module()
        for attempt in range(2):
            token = (
                direct_cfg.resolve_iam_password_sync(force_refresh=attempt > 0)
                if direct_cfg.token_provider is not None
                else None
            )
            overrides: dict[str, Any] = {"password": token} if token is not None else {}
            client_kwargs = build_native_client_options(direct_cfg, **overrides).to_client_kwargs()
            client: SyncPostgresClient = pg_mod.SyncPostgresClient(**client_kwargs)
            try:
                client.connect()
            except Exception as exc:
                with contextlib.suppress(Exception):
                    client.close()
                if attempt == 0 and direct_cfg.token_provider is not None and is_postgres_auth_rejection(exc):
                    invalidate_fn = getattr(direct_cfg.token_provider, "invalidate", None)
                    if callable(invalidate_fn):
                        invalidate_fn()
                    continue
                raise
            else:
                return client
        msg = "Failed to open direct synchronous PostgreSQL client"
        raise InterfaceError(msg)

    def _open_sync_notification_listener(
        self,
        channels: Sequence[str],
        *,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> SyncPostgresListener:
        """Open a dedicated non-pooled listener synchronously and register it for cleanup."""
        client = self._open_direct_sync_client(feature="LISTEN/NOTIFY")
        try:
            listener: SyncPostgresListener = client.open_sync_listener(
                channels,
                queue_capacity=queue_capacity,
                reconnect=reconnect,
            )
        except BaseException:
            with contextlib.suppress(Exception):
                client.close()
            raise
        self._events.register(listener, client)
        return listener

    def _publish_notification_sync(self, channel: str, payload: str) -> None:
        """Publish a parameterized PostgreSQL pg_notify message synchronously."""
        self.execute("SELECT pg_notify($1, $2)", (channel, payload))

    async def _publish_notification(self, channel: str, payload: str) -> None:
        """Publish a parameterized PostgreSQL ``pg_notify`` message off the event loop."""
        await asyncio.to_thread(self.execute, "SELECT pg_notify($1, $2)", (channel, payload))


_FETCH_JSON_BYTES = attrgetter("fetch_json_bytes")
_FETCH_MSGPACK_BYTES = attrgetter("fetch_msgpack_bytes")
_FETCH_RAW_JSON_VALUE = attrgetter("fetch_raw_json_value")
_FETCH_STRUCTS = attrgetter("fetch_structs")
_FETCH_ROWS = attrgetter("fetch_rows")
_FETCH_DICTS = attrgetter("fetch_dicts")
_FETCH_VALUE = attrgetter("fetch_value")
_EXECUTE_DML = attrgetter("execute_dml")


class _SyncPipelineLease:
    """Lazy pooled client adapter binding ``SyncPostgresPipeline`` to one released lease."""

    __slots__ = ("_acquire", "_client", "_release")

    def __init__(
        self,
        acquire: Callable[[], SyncPostgresClient],
        release: Callable[[SyncPostgresClient, bool], None],
    ) -> None:
        self._acquire = acquire
        self._release = release
        self._client: SyncPostgresClient | None = None

    def pipeline_begin(self) -> int:
        """Acquire a pooled client when entering the pipeline and open its retained scope."""
        client = self._acquire()
        self._client = client
        try:
            return int(client.pipeline_begin())
        except BaseException:
            self.release(evict=True)
            raise

    def pipeline_results(
        self,
        scope_id: int,
        operations: Sequence[PostgresPipelineOperation],
    ) -> tuple[PostgresPipelineOutcome, ...]:
        """Submit batched pipeline operations on the leased client."""
        client = self._client
        if client is None:
            msg = "PostgreSQL pipeline lease is not active"
            raise InterfaceError(msg)
        outcomes: tuple[PostgresPipelineOutcome, ...] = tuple(client.pipeline_results(scope_id, operations))
        return outcomes

    def pipeline_finish(self, scope_id: int, success: bool) -> None:
        """Finish the pipeline scope and evict the client if completion fails."""
        client = self._client
        if client is None:
            msg = "PostgreSQL pipeline lease is not active"
            raise InterfaceError(msg)
        try:
            client.pipeline_finish(scope_id, success)
        except BaseException:
            self.release(evict=True)
            raise

    def release(self, *, evict: bool = False) -> None:
        """Return or evict the leased pooled client at most once."""
        client = self._client
        self._client = None
        if client is not None:
            self._release(client, evict)
