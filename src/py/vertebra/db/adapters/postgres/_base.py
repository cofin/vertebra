"""Shared no-I/O base class and direct async client helpers for PostgreSQL drivers."""

from __future__ import annotations

import contextlib
import inspect
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, ClassVar

from anyio import CancelScope

from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.postgres.change_stream import (
    AsyncPostgresChangeStreamSource,
    PostgresChangeConfig,
    PostgresCheckpointStore,
)
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.core import PostgreSQLCore
from vertebra.db.adapters.postgres.events import EventSessionRegistry
from vertebra.db.adapters.postgres.options import build_native_client_options, is_postgres_auth_rejection
from vertebra.db.driver._common import POSTGRES_DIALECT_TAG, CommonDriverMixin

if TYPE_CHECKING:
    from collections.abc import Buffer

    from vertebra._postgres import AsyncPostgresClient, AsyncPostgresListener, AsyncPostgresReplication
    from vertebra.db.adapters.postgres.types import PostgresReplicationIdentity
    from vertebra.db.cdc import ChangeFeed

__all__ = (
    "_PostgresDriverBase",
    "_maybe_await",
)


class _PostgresDriverBase[PoolT, ClientT](CommonDriverMixin[PostgreSQLConfig]):
    """Shared configuration, codecs, state bookkeeping, and direct async event helpers for PostgreSQL drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "postgres"
    dialect_tag: ClassVar[int] = POSTGRES_DIALECT_TAG

    _active_client: ClientT | None
    _client_factory: Callable[..., Any] | None
    _dialer: Any
    _events: EventSessionRegistry
    _fast_pool: PoolT | None
    _in_transaction: bool
    _lease_at_checkout: bool
    _next_savepoint_token: int
    _owns_pool: bool
    _pool: PoolT | None
    _pool_token: str | None
    _pool_validated: bool
    _savepoint_tokens: list[int]
    _session_context: dict[str, str]
    _tenant_conn: ClientT | None
    _tx_conn: ClientT | None
    _tx_owns_conn: bool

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
        object.__setattr__(self, "_in_transaction", False)
        object.__setattr__(self, "_tx_conn", None)
        object.__setattr__(self, "_tx_owns_conn", False)
        object.__setattr__(self, "_tenant_conn", None)
        object.__setattr__(self, "_active_client", None)
        object.__setattr__(self, "_savepoint_tokens", [])
        object.__setattr__(self, "_next_savepoint_token", 0)
        object.__setattr__(self, "_session_context", {})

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
    def strip_jsonb_header(payload: Buffer) -> memoryview:
        """Strip the 1-byte PostgreSQL binary JSONB version prefix (``\\x01``) with zero copy."""
        return PostgreSQLCore.strip_jsonb_header(payload)

    @staticmethod
    def encode_jsonb(value: Any) -> bytes:
        """Encode a Python value with the 1-byte PostgreSQL ``\\x01`` JSONB version header."""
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
    def parse_pgcopy_binary_rows(payload: Buffer) -> list[tuple[bytes | None, ...]]:
        """Parse PostgreSQL binary COPY format stream into row tuples of byte values."""
        return PostgreSQLCore.decode_pgcopy_rows(payload)

    def open_replication(
        self,
        config: PostgresChangeConfig,
        checkpoint_store: PostgresCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
    ) -> AsyncPostgresChangeStreamSource:
        """Create an ``AsyncPostgresChangeStreamSource`` backed by dedicated non-pooled WAL replication streams."""
        self._ensure_open()
        PostgreSQLCore.validate_direct_session_config(self.config, feature="logical replication")
        return AsyncPostgresChangeStreamSource(self, config, checkpoint_store, feed=feed)

    @property
    def _config(self) -> PostgreSQLConfig:
        """Return the active ``PostgreSQLConfig``."""
        return self.config

    def _publish_fast_pool(self) -> None:
        """Record the pool as the direct single-call target when no token check or lease is needed."""
        object.__setattr__(self, "_pool_validated", self._pool is not None)
        direct = self.config.token_provider is None and self._client_factory is None and not self._lease_at_checkout
        object.__setattr__(self, "_fast_pool", self._pool if direct else None)

    def _ensure_open(self) -> None:
        """Raise ``InterfaceError`` when an operation targets a closed driver."""
        if self._closed:
            msg = "PostgreSQL driver is closed"
            raise InterfaceError(msg)

    def _next_token(self) -> int:
        """Return the next monotonic numeric savepoint identifier."""
        next_token = self._next_savepoint_token + 1
        object.__setattr__(self, "_next_savepoint_token", next_token)
        return next_token

    async def _open_direct_async_client(self, *, feature: str) -> AsyncPostgresClient:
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
            client: AsyncPostgresClient
            if self._client_factory is not None:
                client = self._client_factory(**client_kwargs)
            else:
                pg_mod = PostgreSQLCore.resolve_native_module()
                client = pg_mod.AsyncPostgresClient(**client_kwargs)
            try:
                await client.connect()
            except Exception as exc:
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    await _maybe_await(client.close())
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
    ) -> AsyncPostgresListener:
        """Open a dedicated non-pooled listener and register it for deterministic driver cleanup."""
        client = await self._open_direct_async_client(feature="LISTEN/NOTIFY")
        try:
            listener: AsyncPostgresListener = await client.open_listener(
                channels,
                queue_capacity=queue_capacity,
                reconnect=reconnect,
            )
        except BaseException:
            with CancelScope(shield=True), contextlib.suppress(Exception):
                await _maybe_await(client.close())
            raise
        self._events.register(listener, client)
        return listener

    async def _replication_identity(
        self,
        slot: str,
        publication: str,
    ) -> PostgresReplicationIdentity:
        """Query server/slot/publication identity over a dedicated non-pooled direct client."""
        client = await self._open_direct_async_client(feature="logical replication")
        try:
            identity: PostgresReplicationIdentity = await client.replication_identity(slot, publication)
            return identity
        finally:
            with CancelScope(shield=True), contextlib.suppress(Exception):
                await _maybe_await(client.close())

    async def _open_replication_stream(
        self,
        config: PostgresChangeConfig,
        *,
        start_lsn: int | None = None,
        reconnect: bool = False,
    ) -> AsyncPostgresReplication:
        """Open a dedicated non-pooled logical replication stream and track its cleanup."""
        client = await self._open_direct_async_client(feature="logical replication")
        try:
            stream: AsyncPostgresReplication = await client.open_replication(
                config.slot,
                config.publication,
                start_lsn=start_lsn,
                queue_capacity=config.queue_capacity,
                reconnect=reconnect,
            )
        except BaseException:
            with CancelScope(shield=True), contextlib.suppress(Exception):
                await _maybe_await(client.close())
            raise
        self._events.register(stream, client)
        return stream


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` when awaitable, otherwise return it directly."""
    if inspect.isawaitable(value):
        return await value
    return value
