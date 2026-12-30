"""Synchronous and asynchronous PostgreSQL drivers backed by ``vertebra.db.adapters.postgres._native``."""

import asyncio
import contextlib
import inspect
import logging
import math
import threading
import weakref
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from operator import attrgetter
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Self, cast, overload

import msgspec

from vertebra._vertebra import DataError, InterfaceError, NotFoundError, RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.postgres.arrow import load_arrow_async, load_arrow_sync
from vertebra.db.adapters.postgres.change_stream import (
    AsyncPostgresChangeStreamSource,
    PostgresChangeConfig,
    PostgresCheckpointStore,
)
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.core import PostgreSQLCore
from vertebra.db.adapters.postgres.events import EventSessionRegistry
from vertebra.db.adapters.postgres.notify import (
    AsyncPostgresNotificationSource,
    SyncPostgresNotificationSource,
)
from vertebra.db.adapters.postgres.options import build_native_client_options, is_postgres_auth_rejection
from vertebra.db.adapters.postgres.pipeline import AsyncPostgresPipeline, SyncPostgresPipeline
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._common import (
    POSTGRES_DIALECT_TAG,
    CommonDriverMixin,
    _release_lease,
    can_fetch_structs_schema,
)
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.db.rls import TenantScopeConfig
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_async, shield_cleanup
from vertebra.utils.schema import to_value_type

if TYPE_CHECKING:
    from collections.abc import Buffer
    from types import TracebackType

    from vertebra.db.adapters.postgres._native import (
        AsyncPostgresArrowStream,
        AsyncPostgresClient,
        AsyncPostgresCopyIn,
        AsyncPostgresCopyOut,
        AsyncPostgresCursor,
        AsyncPostgresListener,
        AsyncPostgresPool,
        AsyncPostgresReplication,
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
        PostgresReplicationIdentity,
        PostgresValue,
    )
    from vertebra.db.cdc import ChangeFeed
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "AsyncPostgreSQLDriver",
    "SyncPostgreSQLDriver",
)

_logger = logging.getLogger(__name__)
_BACKGROUND_CLOSE_TASKS: set[asyncio.Task[Any]] = set()

_FETCH_JSON_BYTES = attrgetter("fetch_json_bytes")
_FETCH_MSGPACK_BYTES = attrgetter("fetch_msgpack_bytes")
_FETCH_RAW_JSON_VALUE = attrgetter("fetch_raw_json_value")
_FETCH_STRUCTS = attrgetter("fetch_structs")
_FETCH_ROWS = attrgetter("fetch_rows")
_FETCH_DICTS = attrgetter("fetch_dicts")
_FETCH_VALUE = attrgetter("fetch_value")
_EXECUTE_DML = attrgetter("execute_dml")
_U32_MAX = 0xFFFF_FFFF


class _PGSessionState[ClientT](msgspec.Struct, frozen=True):
    """Per-context immutable PostgreSQL transaction, savepoint, and tenant session snapshot."""

    in_transaction: bool = False
    tx_conn: ClientT | None = None
    tx_owns_conn: bool = False
    tenant_conn: ClientT | None = None
    active_client: ClientT | None = None
    savepoint_tokens: tuple[int, ...] = ()
    next_savepoint_token: int = 0
    session_context: tuple[tuple[str, str], ...] = ()

    @property
    def is_idle(self) -> bool:
        """Return whether this snapshot holds no active transaction, client, or tenant state."""
        return (
            not self.in_transaction
            and self.tx_conn is None
            and not self.tx_owns_conn
            and self.tenant_conn is None
            and self.active_client is None
            and not self.savepoint_tokens
            and not self.session_context
        )


class _PostgresDriverBase[PoolT, ClientT](CommonDriverMixin[PostgreSQLConfig]):
    """Shared configuration, codecs, state bookkeeping, and direct async event helpers for PostgreSQL drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "postgres"
    dialect_tag: ClassVar[int] = POSTGRES_DIALECT_TAG

    _active_clients: dict[int, tuple[ClientT, int]]
    _client_factory: Callable[..., Any] | None
    _clients_lock: threading.Lock
    _dialer: Any
    _events: EventSessionRegistry
    _fast_pool: PoolT | None
    _lease_at_checkout: bool
    _owns_pool: bool
    _pinned_tenant_clients: dict[int, ClientT]
    _pinned_tx_clients: dict[int, tuple[ClientT, bool]]
    _pool: PoolT | None
    _pool_token: str | None
    _pool_validated: bool
    _state_var: ContextVar[_PGSessionState[ClientT] | None]

    def __init__(
        self,
        config: PostgreSQLConfig | None = None,
        *,
        pool: Any = None,
        dialer: Any = None,
        broker: Any = None,
        client_factory: Callable[..., Any] | None = None,
    ) -> None:
        """Initialize the PostgreSQL driver without performing network I/O."""
        resolved = config or PostgreSQLConfig()
        PostgreSQLCore.reject_memory_dsn(resolved.dsn)
        if resolved.direct_dsn is not None:
            PostgreSQLCore.reject_memory_dsn(resolved.direct_dsn)
        super().__init__(resolved, broker=broker)
        object.__setattr__(self, "_lease_at_checkout", self._broker is not None)
        object.__setattr__(self, "_pool", pool)
        object.__setattr__(self, "_fast_pool", None)
        object.__setattr__(self, "_pool_validated", False)
        object.__setattr__(self, "_owns_pool", pool is None)
        object.__setattr__(self, "_pool_token", None)
        object.__setattr__(self, "_dialer", dialer)
        object.__setattr__(self, "_client_factory", client_factory)
        object.__setattr__(self, "_events", EventSessionRegistry())
        object.__setattr__(self, "_clients_lock", threading.Lock())
        object.__setattr__(self, "_active_clients", {})
        object.__setattr__(self, "_pinned_tx_clients", {})
        object.__setattr__(self, "_pinned_tenant_clients", {})
        object.__setattr__(self, "_state_var", ContextVar(f"_pg_session_state_{id(self)}", default=None))

    @property
    def pool(self) -> PoolT | None:
        """Return the underlying connection pool if initialized."""
        return self._pool

    @property
    def dialer(self) -> Any:
        """Return the attached Cloud SQL or AlloyDB dialer if present."""
        return self._dialer

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently active."""
        return self._in_transaction

    @staticmethod
    def strip_jsonb_header(payload: "Buffer") -> memoryview:
        r"""Strip the 1-byte PostgreSQL binary JSONB version prefix (``\\x01``) with zero copy."""
        return PostgreSQLCore.strip_jsonb_header(payload)

    @staticmethod
    def encode_jsonb(value: Any) -> bytes:
        r"""Encode a Python value with the 1-byte PostgreSQL ``\\x01`` JSONB version header."""
        return PostgreSQLCore.encode_jsonb(value)

    @staticmethod
    def encode_pgcopy_binary_rows(
        rows: Sequence[Sequence[bytes | str | None]],
        flags: int = 0,
        ext_bytes: bytes = b"",
    ) -> bytes:
        """Encode rows into PostgreSQL binary COPY format."""
        return PostgreSQLCore.encode_pgcopy_rows(rows, flags=flags, ext_bytes=ext_bytes)

    @staticmethod
    def parse_pgcopy_binary_rows(payload: "Buffer") -> list[tuple[bytes | None, ...]]:
        """Parse PostgreSQL binary COPY format stream into row tuples of byte values."""
        return PostgreSQLCore.decode_pgcopy_rows(payload)

    def open_replication(
        self,
        config: PostgresChangeConfig,
        checkpoint_store: PostgresCheckpointStore | None = None,
        *,
        feed: "ChangeFeed | None" = None,
    ) -> AsyncPostgresChangeStreamSource:
        """Create an ``AsyncPostgresChangeStreamSource`` backed by dedicated non-pooled WAL replication streams."""
        self._ensure_open()
        PostgreSQLCore.validate_direct_session_config(self.config, feature="logical replication")
        return AsyncPostgresChangeStreamSource(self, config, checkpoint_store, feed=feed)

    @property
    def _in_transaction(self) -> bool:
        state = self._state_var.get()
        return state.in_transaction if state is not None else False

    @_in_transaction.setter
    def _in_transaction(self, value: bool) -> None:
        if not value and self._state_var.get() is None:
            return
        self._update_session_state(in_transaction=value)

    @property
    def _tx_conn(self) -> ClientT | None:
        state = self._state_var.get()
        return state.tx_conn if state is not None else None

    @_tx_conn.setter
    def _tx_conn(self, value: ClientT | None) -> None:
        if value is None and self._state_var.get() is None:
            return
        self._update_session_state(tx_conn=value)

    @property
    def _tx_owns_conn(self) -> bool:
        state = self._state_var.get()
        return state.tx_owns_conn if state is not None else False

    @_tx_owns_conn.setter
    def _tx_owns_conn(self, value: bool) -> None:
        if not value and self._state_var.get() is None:
            return
        self._update_session_state(tx_owns_conn=value)

    @property
    def _tenant_conn(self) -> ClientT | None:
        state = self._state_var.get()
        return state.tenant_conn if state is not None else None

    @_tenant_conn.setter
    def _tenant_conn(self, value: ClientT | None) -> None:
        if value is None and self._state_var.get() is None:
            return
        self._update_session_state(tenant_conn=value)

    @property
    def _active_client(self) -> ClientT | None:
        state = self._state_var.get()
        return state.active_client if state is not None else None

    @_active_client.setter
    def _active_client(self, value: ClientT | None) -> None:
        if value is None and self._state_var.get() is None:
            return
        self._update_session_state(active_client=value)

    @property
    def _savepoint_tokens(self) -> list[int]:
        state = self._state_var.get()
        return list(state.savepoint_tokens) if state is not None else []

    @_savepoint_tokens.setter
    def _savepoint_tokens(self, value: Sequence[int]) -> None:
        tokens = tuple(value)
        if not tokens and self._state_var.get() is None:
            return
        self._update_session_state(savepoint_tokens=tokens)

    @property
    def _next_savepoint_token(self) -> int:
        state = self._state_var.get()
        return state.next_savepoint_token if state is not None else 0

    @_next_savepoint_token.setter
    def _next_savepoint_token(self, value: int) -> None:
        if value == 0 and self._state_var.get() is None:
            return
        self._update_session_state(next_savepoint_token=value)

    @property
    def _session_context(self) -> dict[str, str]:
        state = self._state_var.get()
        return dict(state.session_context) if state is not None else {}

    @_session_context.setter
    def _session_context(self, value: Mapping[str, str]) -> None:
        items = tuple(value.items())
        if not items and self._state_var.get() is None:
            return
        self._update_session_state(session_context=items)

    def _set_session_state(
        self,
        prev: _PGSessionState[ClientT] | None,
        updated: _PGSessionState[ClientT] | None,
    ) -> tuple[bool, bool]:
        """Publish a copy-on-write session snapshot, reset to ``None`` when idle, and sync tracked clients."""
        stored = None if updated is None or updated.is_idle else updated
        prev_active = prev.active_client if prev is not None else None
        next_active = stored.active_client if stored is not None else None
        prev_tx = prev.tx_conn if prev is not None else None
        next_tx = stored.tx_conn if stored is not None else None
        prev_tx_owns = prev.tx_owns_conn if prev is not None else False
        next_tx_owns = stored.tx_owns_conn if stored is not None else False
        prev_tenant = prev.tenant_conn if prev is not None else None
        next_tenant = stored.tenant_conn if stored is not None else None
        if (
            prev_active is next_active
            and prev_tx is next_tx
            and prev_tx_owns == next_tx_owns
            and prev_tenant is next_tenant
        ):
            self._state_var.set(stored)
            return False, False
        tx_was_tracked = False
        tenant_was_tracked = False
        with self._clients_lock:
            if prev_tx is not next_tx and next_tx is not None and self._closed:
                msg = "PostgreSQL driver is closed"
                raise InterfaceError(msg)
            if prev_active is not next_active:
                if prev_active is not None:
                    prev_key = id(prev_active)
                    entry = self._active_clients.get(prev_key)
                    if entry is not None:
                        if entry[1] <= 1:
                            del self._active_clients[prev_key]
                        else:
                            self._active_clients[prev_key] = (prev_active, entry[1] - 1)
                if next_active is not None:
                    next_key = id(next_active)
                    entry = self._active_clients.get(next_key)
                    self._active_clients[next_key] = (next_active, 1 if entry is None else entry[1] + 1)
            if prev_tx is not next_tx:
                if prev_tx is not None:
                    tx_was_tracked = self._pinned_tx_clients.pop(id(prev_tx), None) is not None
                if next_tx is not None:
                    self._pinned_tx_clients[id(next_tx)] = (next_tx, next_tx_owns)
            elif next_tx is not None and prev_tx_owns != next_tx_owns and id(next_tx) in self._pinned_tx_clients:
                self._pinned_tx_clients[id(next_tx)] = (next_tx, next_tx_owns)
            if prev_tenant is not next_tenant:
                if prev_tenant is not None:
                    tenant_was_tracked = self._pinned_tenant_clients.pop(id(prev_tenant), None) is not None
                if next_tenant is not None:
                    self._pinned_tenant_clients[id(next_tenant)] = next_tenant
        self._state_var.set(stored)
        return tx_was_tracked, tenant_was_tracked

    def _update_session_state(self, **changes: Any) -> _PGSessionState[ClientT] | None:
        """Replace fields on the current context's immutable session snapshot."""
        prev = self._state_var.get()
        base: _PGSessionState[ClientT] = prev if prev is not None else _PGSessionState()
        updated = msgspec.structs.replace(base, **changes)
        self._set_session_state(prev, updated)
        return None if updated.is_idle else updated

    def _detach_tx_state(self) -> tuple[ClientT | None, bool, bool]:
        """Clear transaction fields in the current context and return ``(client, owns_conn, was_tracked)``."""
        state = self._state_var.get()
        if state is None:
            return None, False, False
        updated = msgspec.structs.replace(
            state,
            in_transaction=False,
            tx_conn=None,
            tx_owns_conn=False,
            savepoint_tokens=(),
            next_savepoint_token=0,
        )
        tx_tracked, _ = self._set_session_state(state, updated)
        return state.tx_conn, state.tx_owns_conn, tx_tracked

    def _detach_pinned_state(
        self,
        *,
        clear_context: bool = False,
    ) -> tuple[ClientT | None, bool, ClientT | None, bool]:
        """Clear pinned transaction and tenant connections in the current context."""
        state = self._state_var.get()
        if state is None:
            return None, False, None, False
        updated = msgspec.structs.replace(
            state,
            in_transaction=False,
            tx_conn=None,
            tx_owns_conn=False,
            tenant_conn=None,
            savepoint_tokens=(),
            next_savepoint_token=0,
            session_context=() if clear_context else state.session_context,
        )
        tx_tracked, tenant_tracked = self._set_session_state(state, updated)
        return state.tx_conn, tx_tracked, state.tenant_conn, tenant_tracked

    def _append_savepoint_token(self, token: int) -> None:
        state = self._state_var.get()
        existing = state.savepoint_tokens if state is not None else ()
        self._update_session_state(savepoint_tokens=(*existing, token))

    def _remove_savepoint_token(self, token: int) -> None:
        state = self._state_var.get()
        if state is None or token not in state.savepoint_tokens:
            return
        idx = state.savepoint_tokens.index(token)
        self._update_session_state(savepoint_tokens=state.savepoint_tokens[:idx] + state.savepoint_tokens[idx + 1 :])

    def _set_session_context_entry(self, key: str, value: str) -> None:
        state = self._state_var.get()
        existing = state.session_context if state is not None else ()
        updated = (*((k, v) for k, v in existing if k != key), (key, value))
        self._update_session_state(session_context=updated)

    def _pop_session_context_entry(self, key: str) -> None:
        state = self._state_var.get()
        if state is None or not state.session_context:
            return
        updated = tuple((k, v) for k, v in state.session_context if k != key)
        if len(updated) != len(state.session_context):
            self._update_session_state(session_context=updated)

    def _cancel_targets(self) -> tuple[ClientT, ...]:
        """Return the calling context's active client, or all tracked clients when called from another context."""
        state = self._state_var.get()
        if state is not None:
            local = state.active_client or state.tx_conn or state.tenant_conn
            if local is not None:
                return (local,)
        with self._clients_lock:
            seen: dict[int, ClientT] = {}
            for key, (client, _) in self._active_clients.items():
                seen[key] = client
            for key, (client, _) in self._pinned_tx_clients.items():
                seen.setdefault(key, client)
            for key, client in self._pinned_tenant_clients.items():
                seen.setdefault(key, client)
            return tuple(seen.values())

    def _drain_pinned_clients(self) -> tuple[list[tuple[ClientT, bool]], list[ClientT]]:
        """Atomically remove and return all pinned transaction and tenant clients across all contexts."""
        with self._clients_lock:
            tx_clients = list(self._pinned_tx_clients.values())
            tenant_clients = list(self._pinned_tenant_clients.values())
            self._pinned_tx_clients.clear()
            self._pinned_tenant_clients.clear()
            return tx_clients, tenant_clients

    def _publish_fast_pool(self) -> None:
        """Record the pool as the direct single-call target when no token check or lease is needed."""
        object.__setattr__(self, "_pool_validated", self._pool is not None)
        direct = self.config.token_provider is None and self._client_factory is None and not self._lease_at_checkout
        object.__setattr__(self, "_fast_pool", self._pool if direct else None)

    def _native_cursor_if_available(self) -> Any | None:
        """Return a native cursor from an already-bound session or pool without opening network connections."""
        state = self._state_var.get()
        target: Any = (state.tx_conn or state.tenant_conn) if state is not None else None
        if target is None:
            target = self._pool
        if target is None or type(target).__module__ != "vertebra.db.adapters.postgres._native":
            return None
        return target.cursor()

    def _ensure_open(self) -> None:
        """Raise ``InterfaceError`` when an operation targets a closed driver."""
        if self._closed:
            msg = "PostgreSQL driver is closed"
            raise InterfaceError(msg)

    def _next_token(self) -> int:
        """Return the next monotonic numeric savepoint identifier."""
        state = self._state_var.get()
        next_token = (state.next_savepoint_token if state is not None else 0) + 1
        self._update_session_state(next_savepoint_token=next_token)
        return next_token

    def _require_savepoint_client(self, token: int | None) -> tuple[ClientT, int]:
        """Validate an active transaction and return `(tx_conn, resolved_token)` for savepoint operations."""
        self._ensure_open()
        tx_conn = self._tx_conn
        if not self._in_transaction or tx_conn is None:
            msg = "Savepoints require an active PostgreSQL transaction"
            raise InterfaceError(msg)
        return tx_conn, PostgreSQLCore.validate_savepoint_token(token, self._next_token)

    async def _open_direct_async_client(self, *, feature: str) -> "AsyncPostgresClient":
        """Dial a dedicated non-pooled ``AsyncPostgresClient`` for event streaming."""
        self._ensure_open()
        direct_cfg = PostgreSQLCore.validate_direct_session_config(self.config, feature=feature)
        for attempt in range(2):
            token = (
                await direct_cfg.resolve_iam_password_async(force_refresh=attempt > 0)
                if direct_cfg.token_provider is not None
                else None
            )
            overrides: dict[str, Any] = {"password": token} if token is not None else {}
            client_kwargs = build_native_client_options(direct_cfg, **overrides).to_client_kwargs()
            if self._client_factory is not None:
                raw_client: Any = self._client_factory(**client_kwargs)
            else:
                pg_mod = PostgreSQLCore.resolve_native_module()
                raw_client = pg_mod.AsyncPostgresClient(**client_kwargs)
            client = cast("AsyncPostgresClient", raw_client)
            try:
                await client.connect()
            except Exception as exc:
                with contextlib.suppress(Exception):
                    await shield_cleanup(_maybe_await(client.close()))
                if attempt == 0 and direct_cfg.token_provider is not None and is_postgres_auth_rejection(exc):
                    invalidate_fn = getattr(direct_cfg.token_provider, "invalidate", None)
                    if callable(invalidate_fn):
                        invalidate_fn()
                    continue
                raise
            else:
                return client
        msg = "Failed to open direct asynchronous PostgreSQL client"
        raise InterfaceError(msg)

    async def _open_notification_listener(
        self,
        channels: Sequence[str],
        *,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> "AsyncPostgresListener":
        """Open a dedicated non-pooled listener and register it for deterministic driver cleanup."""
        client = await self._open_direct_async_client(feature="LISTEN/NOTIFY")
        try:
            listener: AsyncPostgresListener = await client.open_listener(
                channels,
                queue_capacity=queue_capacity,
                reconnect=reconnect,
            )
        except BaseException:
            with contextlib.suppress(Exception):
                await shield_cleanup(_maybe_await(client.close()))
            raise
        self._events.register(listener, client)
        return listener

    async def _replication_identity(
        self,
        slot: str,
        publication: str,
    ) -> "PostgresReplicationIdentity":
        """Query server/slot/publication identity over a dedicated non-pooled direct client."""
        client = await self._open_direct_async_client(feature="logical replication")
        try:
            identity: PostgresReplicationIdentity = await client.replication_identity(slot, publication)
            return identity
        finally:
            with contextlib.suppress(Exception):
                await shield_cleanup(_maybe_await(client.close()))

    async def _open_replication_stream(
        self,
        config: PostgresChangeConfig,
        *,
        start_lsn: int | None = None,
        reconnect: bool = False,
    ) -> "AsyncPostgresReplication":
        """Open a dedicated non-pooled logical replication stream and track its cleanup."""
        client = await self._open_direct_async_client(feature="logical replication")
        try:
            stream: AsyncPostgresReplication = await client.open_replication(
                config.slot,
                config.publication,
                start_lsn=start_lsn,
                queue_capacity=config.queue_capacity,
                reconnect=reconnect,
                proto_version=config.proto_version,
                streaming=config.streaming,
            )
        except BaseException:
            with contextlib.suppress(Exception):
                await shield_cleanup(_maybe_await(client.close()))
            raise
        self._events.register(stream, client)
        return stream


class SyncPostgreSQLDriver(
    _PostgresDriverBase["SyncPostgresPool", "SyncPostgresClient"],
    SyncDatabaseDriver[PostgreSQLConfig],
):
    """Synchronous PostgreSQL driver directly wrapping ``SyncPostgresPool`` and ``SyncPostgresClient``."""

    __slots__ = (
        "_active_clients",
        "_client_factory",
        "_clients_lock",
        "_dialer",
        "_events",
        "_fast_pool",
        "_lease_at_checkout",
        "_owns_pool",
        "_pinned_tenant_clients",
        "_pinned_tx_clients",
        "_pool",
        "_pool_token",
        "_pool_validated",
        "_state_var",
    )

    def connect(self) -> "SyncPostgreSQLDriver":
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
        try:
            self._update_session_state(tx_conn=client, tx_owns_conn=owns_conn, in_transaction=True)
        except BaseException:
            if owns_conn:
                with contextlib.suppress(Exception):
                    client.rollback()
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
            else:
                _, _, tenant_conn, tenant_tracked = self._detach_pinned_state()
                if tenant_conn is not None and tenant_tracked:
                    with contextlib.suppress(Exception):
                        tenant_conn.rollback()
                    with contextlib.suppress(Exception):
                        self._release_pooled_client(tenant_conn, evict=True)
            raise

    def commit(self) -> None:
        """Commit the active transaction and release its pinned pooled lease."""
        client, owns_conn, was_tracked = self._detach_tx_state()
        if client is None:
            return
        if not was_tracked:
            msg = "Cannot commit PostgreSQL transaction: connection was closed or detached"
            raise InterfaceError(msg)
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
        client, owns_conn, was_tracked = self._detach_tx_state()
        if client is None or not was_tracked:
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
        tx_conn, resolved = self._require_savepoint_client(token)
        tx_conn.savepoint(resolved)
        self._append_savepoint_token(resolved)
        return resolved

    def release_savepoint(self, token: int) -> None:
        """Release an active numeric savepoint inside the active transaction."""
        tx_conn, resolved = self._require_savepoint_client(token)
        tx_conn.release_savepoint(resolved)
        self._remove_savepoint_token(resolved)

    def rollback_to_savepoint(self, token: int) -> None:
        """Roll back the active transaction state to numeric savepoint ``token``."""
        tx_conn, resolved = self._require_savepoint_client(token)
        tx_conn.rollback_to_savepoint(resolved)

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
            self._set_session_context_entry(setting_name, tenant_str)
            return tenant_str
        if self._tenant_conn is None:
            self._tenant_conn = self._acquire_pool_client()
        try:
            self.execute(sql, params)
        except BaseException:
            self.evict_connection()
            raise
        self._set_session_context_entry(setting_name, tenant_str)
        return tenant_str

    def exit_tenant_scope(self, config: TenantScopeConfig = PostgreSQLCore.DEFAULT_TENANT_SCOPE) -> None:
        """Reset the tenant session setting, evicting the physical session on reset failure."""
        state = self._state_var.get()
        if state is None:
            return
        sql, params = PostgreSQLCore.build_session_guc_sql(
            "",
            config,
            is_local=state.tx_conn is not None,
        )
        self._pop_session_context_entry(params[0])
        if state.tx_conn is not None:
            try:
                self.execute(sql, params)
            except BaseException:
                self.evict_connection()
                raise
            return
        tenant_conn = state.tenant_conn
        if tenant_conn is None:
            return
        try:
            self.execute(sql, params)
        except BaseException:
            self.evict_connection()
            raise
        current = self._state_var.get()
        if current is not None and not current.session_context and current.tenant_conn is tenant_conn:
            _, tenant_tracked = self._set_session_state(current, msgspec.structs.replace(current, tenant_conn=None))
            if tenant_tracked:
                self._release_pooled_client(tenant_conn, evict=False)

    def evict_connection(self) -> None:
        """Clear session tenant context and discard any pinned physical connection."""
        self._evict_pinned_connections(clear_context=True)

    def cancel(self) -> None:
        """Interrupt active queries or pinned transaction clients idempotently."""
        for target in self._cancel_targets():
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
        self._evict_pinned_connections(clear_context=True)
        self._set_session_state(self._state_var.get(), None)
        other_tx, other_tenant = self._drain_pinned_clients()
        released_ids: set[int] = set()
        for client, owns_conn in other_tx:
            failed = False
            try:
                client.rollback()
            except BaseException as exc:
                failed = True
                _logger.debug("Sync PostgreSQL close rollback failed", exc_info=True)
                if tx_error is None:
                    tx_error = exc
            if owns_conn:
                released_ids.add(id(client))
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=failed)
        for client in other_tenant:
            if id(client) not in released_ids:
                released_ids.add(id(client))
                with contextlib.suppress(Exception):
                    self._release_pooled_client(client, evict=True)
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

    def cursor(self, *, lazy_begin: bool = False) -> "SyncPostgresCursor":
        """Return a synchronous cursor on the pinned session or pool, leasing when configured."""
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
        if not self._lease_at_checkout:
            pool_cursor: SyncPostgresCursor = self._ensure_pool().cursor()
            return pool_cursor
        lease = self._acquire_broker_lease()
        try:
            pool_cursor = self._ensure_pool().cursor()
        except BaseException:
            if lease is not None:
                self._release_pid_lease(lease)
            raise
        if lease is None:
            return pool_cursor
        return cast("SyncPostgresCursor", _LeasedSyncPostgresCursor(pool_cursor, self._broker, lease))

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

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Execute a query returning projected tuple rows and ordered column names."""
        options = {"json_decode_mode": json_decode_mode} if json_decode_mode != "decode" else None
        result: tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]] = self._single_call(
            _FETCH_ROWS, sql, parameters, kwargs, options, list_names=list_names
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
        if can_fetch_structs_schema(schema_type):
            json_decode_mode = kwargs.pop("json_decode_mode", "decode")
            result = self._single_call(
                _FETCH_STRUCTS,
                sql,
                parameters,
                kwargs,
                {
                    "schema_type": schema_type,
                    "json_decode_mode": json_decode_mode,
                    "return_raw_on_mismatch": True,
                },
            )
            if isinstance(result, tuple):
                rows, names = result
                return self.hydrate_rows(rows, names, schema_type)
            return cast("list[Any]", result)
        rows, names = self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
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
        if "json_decode_mode" in kwargs:
            return super().select_one(sql, parameters, schema_type=schema_type, **kwargs)
        if schema_type is None or schema_type is dict:
            dict_rows: list[Any] = self._single_call(_FETCH_DICTS, sql, parameters, kwargs)
            if dict_rows:
                return dict_rows[0]
        else:
            rows, names = self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
            if rows:
                return self.hydrate_rows((rows[0],), names, schema_type)[0]
        msg = "Query returned no rows"
        raise NotFoundError(msg)

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        if "json_decode_mode" in kwargs:
            return super().select_one_or_none(sql, parameters, schema_type=schema_type, **kwargs)
        if schema_type is None or schema_type is dict:
            dict_rows: list[Any] = self._single_call(_FETCH_DICTS, sql, parameters, kwargs)
            return dict_rows[0] if dict_rows else None
        rows, names = self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
        if not rows:
            return None
        return self.hydrate_rows((rows[0],), names, schema_type)[0]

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
        timeout = kwargs.pop("timeout", None)
        parameter_oids = kwargs.pop("parameter_oids", None)
        annotated_sql = self._annotate_sql(sql, **kwargs)
        exec_kwargs = _build_executemany_kwargs(parameter_oids=parameter_oids, timeout=timeout)
        if not parameter_sets:
            if exec_kwargs:
                native_cursor = self._native_cursor_if_available()
                if native_cursor is not None:
                    try:
                        native_cursor.executemany(annotated_sql, parameter_sets, **exec_kwargs)
                    finally:
                        native_cursor.close()
                else:
                    _validate_empty_execute_many_options(
                        annotated_sql,
                        timeout=timeout,
                        parameter_oids=parameter_oids,
                    )
            return 0
        client: SyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                cursor: SyncPostgresCursor = client.cursor()
                try:
                    cursor.executemany(annotated_sql, parameter_sets, **exec_kwargs)
                    rowcount = max(cursor.rowcount, 0)
                finally:
                    cursor.close()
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
            return rowcount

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
    def copy_to(self, sql: str) -> "Generator[SyncPostgresCopyOut]":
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
        rows: "Iterable[Sequence[PostgresValue]]",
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
        *,
        change_feed: "ChangeFeed | None" = None,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> SyncPostgresNotificationSource:
        """Create a SyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        self._ensure_open()
        PostgreSQLCore.validate_direct_session_config(self.config, feature="LISTEN/NOTIFY")
        return SyncPostgresNotificationSource(
            self,
            change_feed=change_feed,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def notification_source(
        self,
        *,
        change_feed: "ChangeFeed | None" = None,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> SyncPostgresNotificationSource:
        """Create a SyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        return self.listen_notifications(
            change_feed=change_feed,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def _ensure_pool(self, *, force_refresh: bool = False) -> "SyncPostgresPool":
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

    def _acquire_pool_client(self) -> "SyncPostgresClient":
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

    def _acquire_session_client(self) -> "tuple[SyncPostgresClient, bool]":
        """Return ``(client, owns_lease)`` pinning active transaction or tenant sessions."""
        self._ensure_open()
        if self._tx_conn is not None:
            return self._tx_conn, False
        if self._tenant_conn is not None:
            return self._tenant_conn, False
        return self._acquire_pool_client(), True

    def _release_pooled_client(self, client: "SyncPostgresClient", *, evict: bool = False) -> None:
        """Return ``client`` to the pool or evict it when state cannot be trusted."""
        with contextlib.suppress(Exception):
            client.release_lease()
        if evict and self._pool is not None:
            evict_fn = getattr(self._pool, "evict", None)
            if callable(evict_fn):
                evict_fn(client)
                return
        client.close()

    def _evict_pinned_connections(self, *, clear_context: bool = False) -> None:
        """Evict any pinned transaction or tenant-scoped session from the pool."""
        tx_conn, tx_tracked, tenant_conn, tenant_tracked = self._detach_pinned_state(clear_context=clear_context)
        released_tx = False
        if tx_conn is not None and tx_tracked:
            released_tx = True
            with contextlib.suppress(Exception):
                self._release_pooled_client(tx_conn, evict=True)
        if tenant_conn is not None and tenant_tracked and not (released_tx and tenant_conn is tx_conn):
            with contextlib.suppress(Exception):
                self._release_pooled_client(tenant_conn, evict=True)

    def _close_events(self) -> None:
        """Close all tracked event sessions synchronously without masking driver teardown."""
        if not len(self._events):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            run_async(self._events.close_all())
            return
        task = loop.create_task(self._events.close_all())
        _BACKGROUND_CLOSE_TASKS.add(task)
        task.add_done_callback(_BACKGROUND_CLOSE_TASKS.discard)

    def _single_call(
        self,
        pick: Callable[[Any], Callable[..., Any]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        kwargs: dict[str, Any],
        options: dict[str, Any] | None = None,
        *,
        list_names: bool = False,
    ) -> Any:
        """Run one statement through one native single-call method and return its result."""
        timeout = kwargs.pop("timeout", None)
        parameter_oids = kwargs.pop("parameter_oids", None)
        annotated_sql = self._annotate_sql(sql, **kwargs)
        params: Sequence[Any] | Mapping[str, Any] = parameters or ()
        state = self._state_var.get()
        target: Any = (state.tx_conn or state.tenant_conn) if state is not None and not self._closed else None
        if target is None:
            target = self._fast_pool
        if target is not None and options is None:
            if list_names:
                return pick(target)(
                    annotated_sql, params, parameter_oids=parameter_oids, timeout=timeout, list_names=True
                )
            return pick(target)(annotated_sql, params, parameter_oids=parameter_oids, timeout=timeout)
        if options is None:
            options = {}
        if list_names:
            options["list_names"] = True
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

    def _open_direct_sync_client(self, feature: str = "operation") -> "SyncPostgresClient":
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
    ) -> "SyncPostgresListener":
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


class _SyncPipelineLease:
    """Lazy pooled client adapter binding ``SyncPostgresPipeline`` to one released lease."""

    __slots__ = ("_acquire", "_client", "_release")

    def __init__(
        self,
        acquire: "Callable[[], SyncPostgresClient]",
        release: "Callable[[SyncPostgresClient, bool], None]",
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
        operations: "Sequence[PostgresPipelineOperation]",
    ) -> "tuple[PostgresPipelineOutcome, ...]":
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


class AsyncPostgreSQLDriver(
    _PostgresDriverBase["AsyncPostgresPool", "AsyncPostgresClient"],
    AsyncDatabaseDriver[PostgreSQLConfig],
):
    """Asynchronous PostgreSQL driver directly wrapping ``AsyncPostgresPool`` and ``AsyncPostgresClient``."""

    __slots__ = (
        "_active_clients",
        "_client_factory",
        "_clients_lock",
        "_dialer",
        "_events",
        "_fast_pool",
        "_lease_at_checkout",
        "_owns_pool",
        "_pinned_tenant_clients",
        "_pinned_tx_clients",
        "_pool",
        "_pool_token",
        "_pool_validated",
        "_state_var",
    )

    async def connect(self) -> "AsyncPostgreSQLDriver":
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
                with contextlib.suppress(Exception):
                    await shield_cleanup(self._release_pooled_client(client, evict=True))
            raise
        try:
            self._update_session_state(tx_conn=client, tx_owns_conn=owns_conn, in_transaction=True)
        except BaseException:

            async def _abort_rejected_begin() -> None:
                if owns_conn:
                    with contextlib.suppress(Exception):
                        await client.rollback()
                    with contextlib.suppress(Exception):
                        await self._release_pooled_client(client, evict=True)
                else:
                    _, _, tenant_conn, tenant_tracked = self._detach_pinned_state()
                    if tenant_conn is not None and tenant_tracked:
                        with contextlib.suppress(Exception):
                            await tenant_conn.rollback()
                        with contextlib.suppress(Exception):
                            await self._release_pooled_client(tenant_conn, evict=True)

            await shield_cleanup(_abort_rejected_begin())
            raise

    async def commit(self) -> None:
        """Commit the active async transaction and release its pinned pooled lease."""
        client, owns_conn, was_tracked = self._detach_tx_state()
        if client is None:
            return
        if not was_tracked:
            msg = "Cannot commit PostgreSQL transaction: connection was closed or detached"
            raise InterfaceError(msg)
        try:
            await client.commit()
        except BaseException:
            if owns_conn:
                with contextlib.suppress(Exception):
                    await shield_cleanup(self._release_pooled_client(client, evict=True))
            raise
        if owns_conn:
            await shield_cleanup(self._release_pooled_client(client, evict=False))

    async def rollback(self) -> None:
        """Roll back the active async transaction, shielding eviction if cancelled or reset fails."""
        client, owns_conn, was_tracked = self._detach_tx_state()
        if client is None or not was_tracked:
            return

        async def _rollback() -> None:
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

        await shield_cleanup(_rollback())

    async def savepoint(self, token: int | None = None) -> int:
        """Create a numeric savepoint inside the active async transaction."""
        tx_conn, resolved = self._require_savepoint_client(token)
        await tx_conn.savepoint(resolved)
        self._append_savepoint_token(resolved)
        return resolved

    async def release_savepoint(self, token: int) -> None:
        """Release an active numeric savepoint inside the active async transaction."""
        tx_conn, resolved = self._require_savepoint_client(token)
        await tx_conn.release_savepoint(resolved)
        self._remove_savepoint_token(resolved)

    async def rollback_to_savepoint(self, token: int) -> None:
        """Roll back the active async transaction state to numeric savepoint ``token``."""
        tx_conn, resolved = self._require_savepoint_client(token)
        await tx_conn.rollback_to_savepoint(resolved)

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
            self._set_session_context_entry(setting_name, tenant_str)
            return tenant_str
        if self._tenant_conn is None:
            self._tenant_conn = await self._acquire_pool_client()
        try:
            await self.execute(sql, params)
        except BaseException:
            await shield_cleanup(self.evict_connection())
            raise
        self._set_session_context_entry(setting_name, tenant_str)
        return tenant_str

    async def exit_tenant_scope(self, config: TenantScopeConfig = PostgreSQLCore.DEFAULT_TENANT_SCOPE) -> None:
        """Reset the tenant session setting asynchronously, evicting tainted connections on error."""
        state = self._state_var.get()
        if state is None:
            return
        sql, params = PostgreSQLCore.build_session_guc_sql(
            "",
            config,
            is_local=state.tx_conn is not None,
        )
        self._pop_session_context_entry(params[0])
        if state.tx_conn is not None:
            try:
                await self.execute(sql, params)
            except BaseException:
                await shield_cleanup(self.evict_connection())
                raise
            return
        tenant_conn = state.tenant_conn
        if tenant_conn is None:
            return
        try:
            await self.execute(sql, params)
        except BaseException:
            await shield_cleanup(self.evict_connection())
            raise
        current = self._state_var.get()
        if current is not None and not current.session_context and current.tenant_conn is tenant_conn:
            _, tenant_tracked = self._set_session_state(current, msgspec.structs.replace(current, tenant_conn=None))
            if tenant_tracked:
                await shield_cleanup(self._release_pooled_client(tenant_conn, evict=False))

    async def evict_connection(self) -> None:
        """Clear session tenant context and discard any pinned physical connection."""
        await shield_cleanup(self._evict_pinned_connections(clear_context=True))

    async def cancel(self) -> None:
        """Interrupt active async queries or pinned transaction clients idempotently."""
        for target in self._cancel_targets():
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

        async def _close() -> None:
            nonlocal tx_error, events_error, pool_error
            if was_in_tx:
                try:
                    await self.rollback()
                except BaseException as exc:
                    _logger.debug("Async PostgreSQL close rollback failed", exc_info=True)
                    tx_error = exc
            await self._evict_pinned_connections(clear_context=True)
            self._set_session_state(self._state_var.get(), None)
            other_tx, other_tenant = self._drain_pinned_clients()
            released_ids: set[int] = set()
            for client, owns_conn in other_tx:
                failed = False
                try:
                    await client.rollback()
                except BaseException as exc:
                    failed = True
                    _logger.debug("Async PostgreSQL close rollback failed", exc_info=True)
                    if tx_error is None:
                        tx_error = exc
                if owns_conn:
                    released_ids.add(id(client))
                    with contextlib.suppress(Exception):
                        await self._release_pooled_client(client, evict=failed)
            for client in other_tenant:
                if id(client) not in released_ids:
                    released_ids.add(id(client))
                    with contextlib.suppress(Exception):
                        await self._release_pooled_client(client, evict=True)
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

        await shield_cleanup(_close())
        first_error = tx_error or events_error or pool_error
        if first_error is not None:
            raise first_error

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncPostgresCursor":
        """Return an asynchronous cursor on the pinned session or pool, deferring leases when configured."""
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
        if not self._lease_at_checkout:
            return pool_cursor
        return cast("AsyncPostgresCursor", _LeasedAsyncPostgresCursor(pool_cursor, self))

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Asynchronously execute a DML or DDL statement and return affected row count."""
        rowcount, _ = await self._single_call(_EXECUTE_DML, sql, parameters, kwargs)
        return cast("int", rowcount)

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Execute a statement and return its row count and last row id."""
        outcome: tuple[int, Any] = await self._single_call(_EXECUTE_DML, sql, parameters, kwargs)
        return outcome

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Asynchronously execute a query returning projected tuple rows and ordered column names."""
        options = {"json_decode_mode": json_decode_mode} if json_decode_mode != "decode" else None
        result: tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]] = await self._single_call(
            _FETCH_ROWS, sql, parameters, kwargs, options, list_names=list_names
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
        rows, _ = await self._single_call(_FETCH_ROWS, sql, parameters, kwargs, options)
        return cast("list[tuple[Any, ...]]", rows)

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
        if can_fetch_structs_schema(schema_type):
            json_decode_mode = kwargs.pop("json_decode_mode", "decode")
            result = await self._single_call(
                _FETCH_STRUCTS,
                sql,
                parameters,
                kwargs,
                {
                    "schema_type": schema_type,
                    "json_decode_mode": json_decode_mode,
                    "return_raw_on_mismatch": True,
                },
            )
            if isinstance(result, tuple):
                rows, names = result
                return self.hydrate_rows(rows, names, schema_type)
            return cast("list[Any]", result)
        rows, names = await self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
        return self.hydrate_rows(rows, names, schema_type)

    async def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Asynchronously execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        if "json_decode_mode" in kwargs:
            return await super().select_one(sql, parameters, schema_type=schema_type, **kwargs)
        if schema_type is None or schema_type is dict:
            dict_rows: list[Any] = await self._single_call(_FETCH_DICTS, sql, parameters, kwargs)
            if dict_rows:
                return dict_rows[0]
        else:
            rows, names = await self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
            if rows:
                return self.hydrate_rows((rows[0],), names, schema_type)[0]
        msg = "Query returned no rows"
        raise NotFoundError(msg)

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Asynchronously execute a query and return the first row or `None` when empty."""
        if "json_decode_mode" in kwargs:
            return await super().select_one_or_none(sql, parameters, schema_type=schema_type, **kwargs)
        if schema_type is None or schema_type is dict:
            dict_rows: list[Any] = await self._single_call(_FETCH_DICTS, sql, parameters, kwargs)
            return dict_rows[0] if dict_rows else None
        rows, names = await self._single_call(_FETCH_ROWS, sql, parameters, kwargs)
        if not rows:
            return None
        return self.hydrate_rows((rows[0],), names, schema_type)[0]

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
        timeout = kwargs.pop("timeout", None)
        parameter_oids = kwargs.pop("parameter_oids", None)
        annotated_sql = self._annotate_sql(sql, **kwargs)
        exec_kwargs = _build_executemany_kwargs(parameter_oids=parameter_oids, timeout=timeout)
        if not parameter_sets:
            if exec_kwargs:
                native_cursor = self._native_cursor_if_available()
                if native_cursor is not None:
                    try:
                        await native_cursor.executemany(annotated_sql, parameter_sets, **exec_kwargs)
                    finally:
                        await shield_cleanup(native_cursor.close())
                else:
                    _validate_empty_execute_many_options(
                        annotated_sql,
                        timeout=timeout,
                        parameter_oids=parameter_oids,
                    )
            return 0
        client: AsyncPostgresClient | None = None
        owns_client = False
        try:
            client, owns_client = await self._acquire_session_client()
            prev_active = self._active_client
            self._active_client = client
            try:
                cursor: AsyncPostgresCursor = client.cursor()
                try:
                    await cursor.executemany(annotated_sql, parameter_sets, **exec_kwargs)
                    rowcount = max(cursor.rowcount, 0)
                finally:
                    await shield_cleanup(cursor.close())
            finally:
                self._active_client = prev_active
        except BaseException:
            if owns_client and client is not None:
                with contextlib.suppress(Exception):
                    await shield_cleanup(self._release_pooled_client(client, evict=True))
            raise
        else:
            if owns_client:
                await shield_cleanup(self._release_pooled_client(client, evict=False))
            return rowcount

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
                with contextlib.suppress(Exception):
                    await shield_cleanup(self._release_pooled_client(client, evict=True))
            raise
        else:
            if owns_client:
                await shield_cleanup(self._release_pooled_client(client, evict=False))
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

                async def _cleanup() -> None:
                    if stream is not None:
                        with contextlib.suppress(Exception):
                            await stream.aclose()
                    if owns_client and client is not None:
                        with contextlib.suppress(Exception):
                            await self._release_pooled_client(client, evict=not completed)

                await shield_cleanup(_cleanup())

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
                with contextlib.suppress(Exception):
                    await shield_cleanup(self._release_pooled_client(client, evict=True))
            raise
        else:
            if owns_client:
                await shield_cleanup(self._release_pooled_client(client, evict=False))
            return inserted

    @asynccontextmanager
    async def copy_to(self, sql: str) -> "AsyncGenerator[AsyncPostgresCopyOut]":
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

            async def _cleanup() -> None:
                if stream is not None:
                    with contextlib.suppress(Exception):
                        await stream.aclose()
                if owns_client:
                    with contextlib.suppress(Exception):
                        await self._release_pooled_client(client, evict=failed)

            await shield_cleanup(_cleanup())

    async def copy_from(
        self,
        sql: str,
        rows: "Iterable[Sequence[PostgresValue]] | AsyncIterable[Sequence[PostgresValue]]",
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
                with contextlib.suppress(Exception):
                    await shield_cleanup(copy_in.aclose())
            raise
        finally:
            if owns_client:
                with contextlib.suppress(Exception):
                    await shield_cleanup(self._release_pooled_client(client, evict=failed))

    def listen_notifications(
        self,
        *,
        change_feed: "ChangeFeed | None" = None,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> AsyncPostgresNotificationSource:
        """Create an AsyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        self._ensure_open()
        PostgreSQLCore.validate_direct_session_config(self.config, feature="LISTEN/NOTIFY")
        return AsyncPostgresNotificationSource(
            self,
            change_feed=change_feed,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def notification_source(
        self,
        *,
        change_feed: "ChangeFeed | None" = None,
        queue_capacity: int = 1024,
        reconnect: bool = False,
    ) -> AsyncPostgresNotificationSource:
        """Create an AsyncPostgresNotificationSource backed by dedicated non-pooled listener connections."""
        return self.listen_notifications(
            change_feed=change_feed,
            queue_capacity=queue_capacity,
            reconnect=reconnect,
        )

    def _ensure_pool_sync(self) -> "AsyncPostgresPool":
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

    async def _ensure_pool_async(self, *, force_refresh: bool = False) -> "AsyncPostgresPool":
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
                with contextlib.suppress(Exception):
                    await shield_cleanup(_maybe_await(stale_pool.close()))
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

    async def _acquire_pool_client(self) -> "AsyncPostgresClient":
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
                with contextlib.suppress(Exception):
                    await shield_cleanup(self._release_pooled_client(client, evict=False))
                raise
        return client

    async def _acquire_session_client(self) -> "tuple[AsyncPostgresClient, bool]":
        """Return ``(client, owns_lease)`` pinning active transaction or tenant sessions."""
        self._ensure_open()
        if self._tx_conn is not None:
            return self._tx_conn, False
        if self._tenant_conn is not None:
            return self._tenant_conn, False
        return await self._acquire_pool_client(), True

    async def _release_pooled_client(self, client: "AsyncPostgresClient", *, evict: bool = False) -> None:
        """Return ``client`` to the pool or evict it when state cannot be trusted."""
        with contextlib.suppress(Exception):
            client.release_lease()
        if evict and self._pool is not None:
            evict_fn = getattr(self._pool, "evict", None)
            if callable(evict_fn):
                await _maybe_await(evict_fn(client))
                return
        await client.close()

    async def _evict_pinned_connections(self, *, clear_context: bool = False) -> None:
        """Evict any pinned async transaction or tenant-scoped session from the pool."""
        tx_conn, tx_tracked, tenant_conn, tenant_tracked = self._detach_pinned_state(clear_context=clear_context)
        released_tx = False
        if tx_conn is not None and tx_tracked:
            released_tx = True
            with contextlib.suppress(Exception):
                await self._release_pooled_client(tx_conn, evict=True)
        if tenant_conn is not None and tenant_tracked and not (released_tx and tenant_conn is tx_conn):
            with contextlib.suppress(Exception):
                await self._release_pooled_client(tenant_conn, evict=True)

    def _single_call(
        self,
        pick: Callable[[Any], Callable[..., Awaitable[Any]]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        kwargs: dict[str, Any],
        options: dict[str, Any] | None = None,
        *,
        list_names: bool = False,
    ) -> Awaitable[Any]:
        """Return the awaitable of one native single-call method for one statement."""
        timeout = kwargs.pop("timeout", None)
        parameter_oids = kwargs.pop("parameter_oids", None)
        annotated_sql = self._annotate_sql(sql, **kwargs)
        params: Sequence[Any] | Mapping[str, Any] = parameters or ()
        state = self._state_var.get()
        target: Any = (state.tx_conn or state.tenant_conn) if state is not None and not self._closed else None
        if target is None:
            target = self._fast_pool
        if target is not None and options is None:
            if list_names:
                return pick(target)(
                    annotated_sql, params, parameter_oids=parameter_oids, timeout=timeout, list_names=True
                )
            return pick(target)(annotated_sql, params, parameter_oids=parameter_oids, timeout=timeout)
        if options is None:
            options = {}
        if list_names:
            options["list_names"] = True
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
                    if failed:
                        with contextlib.suppress(Exception):
                            await shield_cleanup(self._release_pooled_client(client, evict=True))
                    else:
                        await shield_cleanup(self._release_pooled_client(client, evict=False))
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


class _AsyncPipelineLease:
    """Lazy asynchronous pooled client adapter binding ``AsyncPostgresPipeline`` to one lease."""

    __slots__ = ("_acquire", "_client", "_release")

    def __init__(
        self,
        acquire: "Callable[[], Awaitable[AsyncPostgresClient]]",
        release: "Callable[[AsyncPostgresClient, bool], Awaitable[None]]",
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
            await shield_cleanup(self.release(evict=True))
            raise

    async def pipeline_results(
        self,
        scope_id: int,
        operations: "Sequence[PostgresPipelineOperation]",
    ) -> "tuple[PostgresPipelineOutcome, ...]":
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
            await shield_cleanup(self.release(evict=True))
            raise

    async def release(self, *, evict: bool = False) -> None:
        """Return or evict the leased pooled client at most once."""
        client = self._client
        self._client = None
        if client is not None:
            await _maybe_await(self._release(client, evict))


class _LeasedPostgresCursorBase[CursorT]:
    """Shared DB-API metadata forwarding for leased sync and async PostgreSQL cursors."""

    __slots__ = ()

    _cursor: CursorT

    @property
    def description(self) -> tuple[tuple[str, int, None, None, None, None, None], ...] | None:
        """Return column metadata from the underlying native cursor."""
        return cast(
            "tuple[tuple[str, int, None, None, None, None, None], ...] | None",
            cast("Any", self._cursor).description,
        )

    @property
    def rowcount(self) -> int:
        """Return affected or returned row count from the underlying native cursor."""
        return int(cast("Any", self._cursor).rowcount)

    @property
    def lastrowid(self) -> Any | None:
        """Return lastrowid from the underlying native cursor."""
        return cast("Any", self._cursor).lastrowid

    @property
    def arraysize(self) -> int:
        """Return the default fetch batch size from the underlying native cursor."""
        return int(cast("Any", self._cursor).arraysize)

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        """Set the default fetch batch size on the underlying native cursor."""
        cast("Any", self._cursor).arraysize = value


class _LeasedSyncPostgresCursor(_LeasedPostgresCursorBase["SyncPostgresCursor"]):
    """Synchronous cursor wrapper releasing a broker checkout lease on close, exit, or GC."""

    __slots__ = ("__weakref__", "_closed", "_cursor", "_finalizer")

    def __init__(
        self,
        cursor: "SyncPostgresCursor",
        broker: "DriverBroker | None",
        lease: Any,
    ) -> None:
        """Bind a pooled synchronous cursor to a broker lease released on close or GC."""
        self._cursor = cursor
        self._closed = False
        self._finalizer: weakref.finalize[Any, Any] | None = (
            weakref.finalize(self, _release_cursor_lease, broker, lease) if lease is not None else None
        )

    def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        parameter_oids: Sequence[int] | None = None,
        timeout: float | None = None,
    ) -> Self:
        """Execute a statement on the underlying cursor and return this wrapper."""
        self._cursor.execute(sql, params, **_build_executemany_kwargs(parameter_oids=parameter_oids, timeout=timeout))
        return self

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[Sequence[Any] | Mapping[str, Any]],
        *,
        parameter_oids: Sequence[int] | None = None,
        timeout: float | None = None,
    ) -> Self:
        """Execute a statement across parameter batches on the underlying cursor."""
        self._cursor.executemany(
            sql, seq_of_params, **_build_executemany_kwargs(parameter_oids=parameter_oids, timeout=timeout)
        )
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row tuple from the underlying cursor."""
        return self._cursor.fetchone()

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to ``size`` buffered row tuples from the underlying cursor."""
        return self._cursor.fetchmany(size)

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining buffered row tuples from the underlying cursor."""
        return self._cursor.fetchall()

    def close(self) -> None:
        """Close the underlying cursor and idempotently release the broker lease."""
        if not self._closed:
            self._closed = True
            try:
                self._cursor.close()
            finally:
                self._release_lease()
            return
        self._release_lease()

    def __enter__(self) -> Self:
        """Enter a synchronous context returning this leased cursor."""
        return self

    def __exit__(
        self,
        exc_type: "type[BaseException] | None" = None,
        exc_val: BaseException | None = None,
        exc_tb: "TracebackType | None" = None,
    ) -> None:
        """Close the cursor and release its broker lease on context exit."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()

    def __getattr__(self, name: str) -> Any:
        """Delegate additional cursor attributes to the underlying cursor."""
        return getattr(self._cursor, name)

    def _release_lease(self) -> None:
        """Invoke the weakref finalizer at most once to return the broker lease."""
        finalizer = self._finalizer
        if finalizer is not None:
            self._finalizer = None
            finalizer()


class _LeasedAsyncPostgresCursor(_LeasedPostgresCursorBase["AsyncPostgresCursor"]):
    """Asynchronous cursor wrapper acquiring broker checkout leases lazily on async operations."""

    __slots__ = (
        "__weakref__",
        "_closed",
        "_context_depth",
        "_cursor",
        "_driver",
        "_lease",
        "_lease_finalizer",
    )

    def __init__(
        self,
        cursor: "AsyncPostgresCursor",
        driver: AsyncPostgreSQLDriver,
    ) -> None:
        """Bind a pooled asynchronous cursor without performing synchronous broker I/O."""
        self._cursor = cursor
        self._driver = driver
        self._closed = False
        self._context_depth = 0
        self._lease: Any = None
        self._lease_finalizer: weakref.finalize[Any, Any] | None = None

    async def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        parameter_oids: Sequence[int] | None = None,
        timeout: float | None = None,
    ) -> Self:
        """Execute a statement asynchronously under a broker checkout lease and return this wrapper."""
        await self._run_leased(
            self._cursor.execute,
            sql,
            params,
            **_build_executemany_kwargs(parameter_oids=parameter_oids, timeout=timeout),
        )
        return self

    async def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[Sequence[Any] | Mapping[str, Any]],
        *,
        parameter_oids: Sequence[int] | None = None,
        timeout: float | None = None,
    ) -> Self:
        """Execute a statement across parameter batches asynchronously under a broker checkout lease."""
        await self._run_leased(
            self._cursor.executemany,
            sql,
            seq_of_params,
            **_build_executemany_kwargs(parameter_oids=parameter_oids, timeout=timeout),
        )
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row tuple from the underlying cursor."""
        return await self._cursor.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to ``size`` buffered row tuples from the underlying cursor."""
        return await self._cursor.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining buffered row tuples from the underlying cursor."""
        return await self._cursor.fetchall()

    async def close(self) -> None:
        """Close the underlying cursor and idempotently release any held broker lease."""
        if not self._closed:
            self._closed = True
            try:
                await self._cursor.close()
            finally:
                self._release_lease()
            return
        self._release_lease()

    async def aclose(self) -> None:
        """Alias for ``close()`` releasing any held broker lease."""
        await self.close()

    async def __aenter__(self) -> Self:
        """Acquire a broker lease asynchronously for the duration of the cursor context."""
        if self._closed:
            msg = "Cursor is closed"
            raise InterfaceError(msg)
        self._context_depth += 1
        try:
            await self._acquire_context_lease()
        except BaseException:
            self._context_depth = max(0, self._context_depth - 1)
            raise
        return self

    async def __aexit__(
        self,
        exc_type: "type[BaseException] | None" = None,
        exc_val: BaseException | None = None,
        exc_tb: "TracebackType | None" = None,
    ) -> None:
        """Close the cursor and release its context broker lease on exit."""
        _ = (exc_type, exc_val, exc_tb)
        self._context_depth = max(0, self._context_depth - 1)
        if self._context_depth == 0:
            await self.close()

    def __getattr__(self, name: str) -> Any:
        """Delegate attributes and wrap optional ``callproc`` methods with deferred lease management."""
        attr = getattr(self._cursor, name)
        if name == "callproc" and callable(attr):
            callproc_fn = cast("Callable[..., Awaitable[Any]]", attr)

            async def _leased_callproc(*args: Any, **kwargs: Any) -> Any:
                return await self._run_leased(callproc_fn, *args, **kwargs)

            return _leased_callproc
        return attr

    def _release_lease(self) -> None:
        """Release any context-held broker lease at most once."""
        self._lease = None
        finalizer = self._lease_finalizer
        if finalizer is not None:
            self._lease_finalizer = None
            finalizer()

    async def _acquire_context_lease(self) -> None:
        """Acquire and attach a context-scoped broker lease asynchronously."""
        if self._lease is not None:
            return
        self._driver._ensure_open()
        lease = await self._driver._acquire_broker_lease_async()
        if self._closed:
            if lease is not None:
                self._driver._release_pid_lease(lease)
            msg = "Cursor is closed"
            raise InterfaceError(msg)
        self._lease = lease
        if lease is not None:
            self._lease_finalizer = weakref.finalize(self, _release_cursor_lease, self._driver._broker, lease)

    async def _run_leased(self, fn: "Callable[..., Awaitable[Any]]", *args: Any, **kwargs: Any) -> Any:
        """Execute an async cursor operation under the context lease or a transient operation lease."""
        if self._closed or self._lease is not None:
            return await fn(*args, **kwargs)
        self._driver._ensure_open()
        lease = await self._driver._acquire_broker_lease_async()
        try:
            return await fn(*args, **kwargs)
        finally:
            if lease is not None:
                self._driver._release_pid_lease(lease)


def _build_executemany_kwargs(*, parameter_oids: Any, timeout: Any) -> dict[str, Any]:
    """Return optional keyword arguments for cursor ``executemany`` calls."""
    exec_kwargs: dict[str, Any] = {}
    if parameter_oids is not None:
        exec_kwargs["parameter_oids"] = parameter_oids
    if timeout is not None:
        exec_kwargs["timeout"] = timeout
    return exec_kwargs


def _validate_empty_execute_many_options(sql: str, *, timeout: Any, parameter_oids: Any) -> None:
    """Validate ``timeout`` and ``parameter_oids`` when ``execute_many`` receives an empty batch."""
    if timeout is not None:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            msg = "expected float or int"
            raise InterfaceError(msg)
        timeout_f = float(timeout)
        if not math.isfinite(timeout_f) or timeout_f <= 0.0:
            msg = f"timeout must be a finite positive float (> 0.0), got {timeout_f}"
            raise InterfaceError(msg)
        if int(timeout_f * 1_000_000_000) == 0:
            msg = f"timeout {timeout_f} rounded down to a zero Duration"
            raise InterfaceError(msg)
    if parameter_oids is not None:
        if isinstance(parameter_oids, (str, bytes, bytearray, Mapping)):
            msg = "parameter_oids must be a sequence of unsigned 32-bit integers"
            raise InterfaceError(msg)
        try:
            oid_items = list(parameter_oids)
        except TypeError as exc:
            msg = "parameter_oids must be a sequence of unsigned 32-bit integers"
            raise InterfaceError(msg) from exc
        for oid in oid_items:
            if isinstance(oid, bool) or not isinstance(oid, int):
                msg = "parameter_oid must be an integer (not bool)"
                raise DataError(msg)
            if oid < 0 or oid > _U32_MAX:
                msg = "parameter_oid is outside 0..=4294967295"
                raise DataError(msg)
        param_count = PostgreSQLCore.resolve_native_module().plan_param_count(sql)
        if len(oid_items) != param_count:
            msg = f"parameter_oids length {len(oid_items)} does not match SQL parameter count {param_count}"
            raise DataError(msg)


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` when awaitable, otherwise return it directly."""
    if inspect.isawaitable(value):
        return await value
    return value


def _release_cursor_lease(broker: "DriverBroker | None", lease: Any) -> None:
    """Release a cursor checkout lease without raising during teardown or garbage collection."""
    with contextlib.suppress(RuntimeError, OSError, InterfaceError):
        _release_lease(broker, lease)
