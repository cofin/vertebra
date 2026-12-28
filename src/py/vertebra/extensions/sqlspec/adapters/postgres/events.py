"""PostgreSQL event queue store and LISTEN/NOTIFY event backends over native notifications."""

import collections
import uuid
import weakref
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.extensions.events import (
    MAX_NOTIFY_BYTES,
    AsyncEventBackendProtocol,
    EventMessage,
    SyncEventBackendProtocol,
    decode_notify_payload,
    encode_notify_payload,
    fits_notify_payload,
    normalize_event_channel_name,
)

from vertebra.db.adapters.postgres.notify import AsyncPostgresNotificationSource, SyncPostgresNotificationSource
from vertebra.extensions.sqlspec.adapters.postgres.core import (
    is_pg_table_missing,
    pg_ensure_utc,
    pg_index_name,
    pg_json_dumps,
    pg_json_loads,
    pg_row_value,
    pg_table_ref,
    postgres_storage_params_sql,
    validate_pg_table_name,
)
from vertebra.extensions.sqlspec.events import (
    AdapterEventQueueStore,
    _AsyncNotifyPumpMixin,
    _SyncNotifyPumpMixin,
    build_event_message_from_row,
)
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.postgres.config import PostgresAsyncConfig, PostgresSyncConfig

__all__ = (
    "PostgresAsyncEventsBackend",
    "PostgresEventQueueStore",
    "PostgresSyncEventsBackend",
)


class PostgresEventQueueStore(AdapterEventQueueStore["PostgresSyncConfig | PostgresAsyncConfig"]):
    """PostgreSQL durable event queue store using JSONB and TIMESTAMPTZ columns."""

    __slots__ = ()

    dialect: ClassVar[str] = "postgres"
    extension_config_options = AdapterEventQueueStore.extension_config_options | frozenset(
        {"autovacuum_analyze_scale_factor", "autovacuum_vacuum_scale_factor", "fillfactor", "listener_queue_capacity"}
    )
    _column_types_spec: ClassVar[tuple[str, str, str]] = ("JSONB", "JSONB", "TIMESTAMPTZ")
    _check_index_existence: ClassVar[bool] = True
    _split_schema_target: ClassVar[bool] = True

    def create_statements(self) -> list[str]:
        """Build idempotent PostgreSQL DDL for the event queue table and partial pending index."""
        table_ref = pg_table_ref(self.table_name)
        table_sql = self._wrap_create_statement(
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "event_id VARCHAR(64) PRIMARY KEY, channel VARCHAR(128) NOT NULL, "
            "payload_json JSONB NOT NULL, metadata_json JSONB, "
            "status VARCHAR(32) NOT NULL DEFAULT 'pending', "
            "available_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "lease_expires_at TIMESTAMPTZ, attempts INTEGER NOT NULL DEFAULT 0, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP);",
            "table",
        )
        return [table_sql, self._index_ddl()]

    def drop_statements(self) -> list[str]:
        """Return PostgreSQL DROP statements for queue index and table."""
        table_ref = pg_table_ref(self.table_name)
        return [f"DROP INDEX IF EXISTS {self._index_name()};", f"DROP TABLE IF EXISTS {table_ref};"]

    def _split_table_name(self) -> tuple[str | None, str]:
        parts = validate_pg_table_name(self.table_name)
        return (parts[0], parts[1]) if len(parts) == 2 else (None, parts[0])

    def _index_name(self) -> str:
        return pg_index_name("idx", self.table_name, "channel_status")

    def _index_ddl(self) -> str:
        table_ref = pg_table_ref(self.table_name)
        return (
            f"CREATE INDEX IF NOT EXISTS {self._index_name()} ON {table_ref} (channel, status, available_at) "
            "WHERE status = 'pending';"
        )

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        if object_type != "table":
            return statement
        tuning = postgres_storage_params_sql(
            self.settings,
            default_fillfactor=80,
            default_vacuum_scale=0.05,
            default_analyze_scale=0.02,
            include_autovacuum=True,
        )
        return f"{statement.rstrip(';')}{tuning};" if tuning else statement


class _PostgresEventsBackendBase:
    """Shared state and pre-formatted SQL helpers for sync and async PostgreSQL event backends."""

    __slots__ = (
        "_ack_sql",
        "_closed",
        "_config",
        "_owns_source",
        "_queue",
        "_source",
        "_spill_insert_sql",
        "_spill_lease_sql",
        "_spill_select_sql",
        "_spilled_buffers",
        "_spilled_event_ids",
        "_subscribed",
        "_unacked",
    )

    backend_name: ClassVar[str] = "postgres_listen_notify"
    _source: Any

    def _init_pg_backend(self, config: Any, *, source: Any, queue: PostgresEventQueueStore | None) -> None:
        self._config = config
        self._source = source
        self._owns_source = False
        self._queue = queue or PostgresEventQueueStore(config)
        self._subscribed: set[str] = set()
        self._spilled_buffers: dict[str, collections.deque[EventMessage]] = collections.defaultdict(collections.deque)
        self._spilled_event_ids: set[str] = set()
        self._unacked: dict[str, tuple[str, EventMessage]] = {}
        self._closed = False
        table_ref = pg_table_ref(self._queue.table_name)
        self._ack_sql = f"UPDATE {table_ref} SET status = 'acked' WHERE event_id = $1"
        self._spill_insert_sql = (
            f"INSERT INTO {table_ref} (event_id, channel, payload_json, metadata_json, status, available_at) "
            "VALUES ($1, $2, $3::jsonb, $4::jsonb, 'pending', CURRENT_TIMESTAMP) ON CONFLICT (event_id) DO NOTHING"
        )
        self._spill_select_sql = (
            "SELECT event_id, channel, payload_json, metadata_json, attempts, available_at, created_at "
            f"FROM {table_ref} WHERE event_id = $1"
        )
        self._spill_lease_sql = f"UPDATE {table_ref} SET status = 'leased', attempts = attempts + 1 WHERE event_id = $1"

    def _extract_notify_item(self, event: Any) -> tuple[str, Any]:
        return (normalize_event_channel_name(event.channel) if event.channel else ""), event

    def _prepare_publish(
        self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None
    ) -> tuple[str, str, str | None]:
        if self._closed:
            msg = f"{type(self).__name__} has been shut down"
            raise RuntimeError(msg)
        norm_channel = normalize_event_channel_name(channel)
        event_id = uuid.uuid4().hex
        if fits_notify_payload(payload, metadata, event_id=event_id):
            encoded = encode_notify_payload(event_id, payload, metadata)
            if len(encoded) <= MAX_NOTIFY_BYTES:
                return norm_channel, event_id, encoded
        return norm_channel, event_id, None

    def _pop_buffered_spilled(self, norm_channel: str) -> EventMessage | None:
        buffered = self._spilled_buffers.get(norm_channel)
        if not buffered:
            return None
        msg = buffered.popleft()
        self._unacked[msg.event_id] = (norm_channel, msg)
        return msg

    def _record_dequeued(self, norm_channel: str, msg: EventMessage | None, *, spilled: bool) -> EventMessage | None:
        if msg is None:
            return None
        if spilled:
            self._spilled_event_ids.add(msg.event_id)
        self._unacked[msg.event_id] = (norm_channel, msg)
        return msg

    def _begin_ack(self, event_id: str) -> bool:
        was_unacked = self._unacked.pop(event_id, None) is not None
        was_spilled = event_id in self._spilled_event_ids
        self._spilled_event_ids.discard(event_id)
        return not (was_unacked and not was_spilled)

    def _finish_nack(self, event_id: str) -> None:
        entry = self._unacked.pop(event_id, None)
        if entry is None:
            return
        channel, msg = entry
        msg.attempts += 1
        self._spilled_buffers[channel].append(msg)

    def _is_closed(self) -> bool:
        return self._closed

    def _current_source(self) -> Any:
        return self._source

    def _clear_pg_state(self) -> None:
        self._unacked.clear()
        self._spilled_buffers.clear()
        self._spilled_event_ids.clear()

    def _ensure_pg_source[SourceT](self, source_cls: Callable[[Any], SourceT]) -> SourceT:
        if self._source is not None:
            return cast("SourceT", self._source)
        direct_cfg = self._config.derive_direct_config()
        source = source_cls(direct_cfg._driver_cls(direct_cfg.driver_config))
        self._source = source
        self._owns_source = True
        return source


class PostgresSyncEventsBackend(_PostgresEventsBackendBase, _SyncNotifyPumpMixin, SyncEventBackendProtocol):
    """Synchronous PostgreSQL event backend combining LISTEN/NOTIFY with `EventQueueStore` spill."""

    __slots__ = ("_cond", "_pump_done", "_pump_error", "_pump_stop", "_pump_thread", "_raw_queues")

    supports_sync: ClassVar[bool] = True
    _pump_log_label: ClassVar[str] = "PostgreSQL sync event pump"

    def __init__(
        self,
        config: "PostgresSyncConfig",
        *,
        source: SyncPostgresNotificationSource | None = None,
        queue: PostgresEventQueueStore | None = None,
    ) -> None:
        """Initialize the synchronous PostgreSQL LISTEN/NOTIFY + table-spill backend."""
        self._init_pg_backend(config, source=source, queue=queue)
        self._init_sync_pump()
        register_hook = getattr(config, "register_pool_destroy_hook", None)
        if callable(register_hook):
            backend_ref = weakref.ref(self)

            def _shutdown_on_pool_close() -> None:
                instance = backend_ref()
                if instance is not None:
                    instance.shutdown()

            register_hook(_shutdown_on_pool_close)

    def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Publish an event over `pg_notify`, spilling frames over `MAX_NOTIFY_BYTES` to `EventQueueStore`."""
        with self._cond:
            norm_channel, event_id, encoded = self._prepare_publish(channel, payload, metadata)
            source = self._source
        if encoded is None:
            self._persist_spilled_row(event_id, norm_channel, payload, metadata)
            encoded = _encode_spill_wakeup(event_id)
        with self._cond:
            if self._closed:
                msg = f"{type(self).__name__} has been shut down"
                raise RuntimeError(msg)
            source = self._source
        if source is not None:
            source.publish(norm_channel, encoded)
        else:
            with self._config.provide_session() as driver:
                driver.execute("SELECT pg_notify($1, $2)", norm_channel, encoded)
                driver.commit()
        return event_id

    def publish_many(self, events: Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]) -> list[str]:
        """Publish multiple channel payloads preserving input event order."""
        return [self.publish(channel, payload, metadata) for channel, payload, metadata in events]

    def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        """Listen for notifications on `channel`, hydrating any table-spilled payloads."""
        norm_channel = normalize_event_channel_name(channel)
        with self._cond:
            if self._is_closed():
                return None
            buffered = self._pop_buffered_spilled(norm_channel)
            if buffered is not None:
                return buffered
            need_subscribe = norm_channel not in self._subscribed
        source = self._ensure_source()
        if need_subscribe:
            source.subscribe([norm_channel])
            with self._cond:
                if self._is_closed():
                    return None
                self._subscribed.add(norm_channel)
        event = self._pop_or_wait_sync_pump(source, norm_channel, poll_interval)
        if event is None:
            return None
        spill_id = _decode_spill_marker(event.payload)
        if spill_id is not None:
            hydrated = self._hydrate_spilled_row(spill_id, norm_channel)
            with self._cond:
                if self._is_closed():
                    return None
                return self._record_dequeued(norm_channel, hydrated, spilled=True)
        decoded_msg = _decode_pg_notify_event(event.channel or norm_channel, event.payload)
        with self._cond:
            if self._is_closed():
                return None
            return self._record_dequeued(norm_channel, decoded_msg, spilled=False)

    def ack(self, event_id: str) -> None:
        """Acknowledge delivery of `event_id` and mark any spilled queue row acknowledged."""
        with self._cond:
            needs_db_ack = self._begin_ack(event_id)
        if not needs_db_ack:
            return
        try:
            with self._config.provide_session() as driver:
                driver.execute(self._ack_sql, event_id)
                driver.commit()
        except Exception as exc:
            if not is_pg_table_missing(exc):
                raise

    def nack(self, event_id: str) -> None:
        """Return an unacknowledged message to the channel queue for immediate redelivery."""
        with self._cond:
            self._finish_nack(event_id)

    def shutdown(self) -> None:
        """Close owned PostgreSQL notification listeners and clear buffered deliveries."""
        with self._cond:
            self._closed = True
            self._pump_stop = True
            source = self._source if self._owns_source else None
            self._cond.notify_all()
        try:
            if source is not None:
                source.close()
        finally:
            self._join_and_clear_sync_pump()
            with self._cond:
                self._clear_pg_state()
                self._subscribed.clear()

    def _ensure_source(self) -> SyncPostgresNotificationSource:
        with self._cond:
            if self._source is not None:
                return cast("SyncPostgresNotificationSource", self._source)
        direct_cfg = self._config.derive_direct_config()
        candidate = SyncPostgresNotificationSource(direct_cfg._driver_cls(direct_cfg.driver_config))
        close_candidate = False
        with self._cond:
            if self._is_closed():
                close_candidate = True
                active = candidate
            elif (existing := self._current_source()) is not None:
                close_candidate = True
                active = cast("SyncPostgresNotificationSource", existing)
            else:
                self._source = candidate
                self._owns_source = True
                active = candidate
        if close_candidate:
            candidate.close()
        return active

    def _persist_spilled_row(
        self, event_id: str, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None
    ) -> None:
        with self._config.provide_session() as driver:
            driver.execute(
                self._spill_insert_sql,
                event_id,
                channel,
                pg_json_dumps(payload),
                pg_json_dumps(metadata) if metadata is not None else None,
            )
            driver.commit()

    def _hydrate_spilled_row(self, event_id: str, channel: str) -> EventMessage | None:
        with self._config.provide_session() as driver:
            row = driver.select_one_or_none(self._spill_select_sql, event_id)
            if row is not None:
                driver.execute(self._spill_lease_sql, event_id)
                driver.commit()
        return _row_to_event_message(row, channel) if row is not None else None


class PostgresAsyncEventsBackend(_PostgresEventsBackendBase, _AsyncNotifyPumpMixin, AsyncEventBackendProtocol):
    """Asynchronous PostgreSQL event backend combining LISTEN/NOTIFY with `EventQueueStore` spill."""

    __slots__ = ("_channel_queues", "_pump_error", "_pump_stop", "_pump_task")

    supports_async: ClassVar[bool] = True
    _pump_log_label: ClassVar[str] = "PostgreSQL async event pump"

    def __init__(
        self,
        config: "PostgresAsyncConfig",
        *,
        source: AsyncPostgresNotificationSource | None = None,
        queue: PostgresEventQueueStore | None = None,
    ) -> None:
        """Initialize the asynchronous PostgreSQL LISTEN/NOTIFY + table-spill backend."""
        self._init_pg_backend(config, source=source, queue=queue)
        self._init_async_pump()
        register_hook = getattr(config, "register_pool_destroy_hook", None)
        if callable(register_hook):
            backend_ref = weakref.ref(self)

            async def _shutdown_on_pool_close() -> None:
                instance = backend_ref()
                if instance is not None:
                    await instance.shutdown()

            register_hook(_shutdown_on_pool_close)

    async def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Asynchronously publish an event via `pg_notify`, spilling oversized payloads."""
        norm_channel, event_id, encoded = self._prepare_publish(channel, payload, metadata)
        if encoded is None:
            await self._persist_spilled_row(event_id, norm_channel, payload, metadata)
            encoded = _encode_spill_wakeup(event_id)
        if self._source is not None:
            await self._source.publish(norm_channel, encoded)
        else:
            async with self._config.provide_session() as driver:
                await driver.execute("SELECT pg_notify($1, $2)", norm_channel, encoded)
                await driver.commit()
        return event_id

    async def publish_many(self, events: Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]) -> list[str]:
        """Asynchronously publish multiple events preserving input order."""
        return [await self.publish(channel, payload, metadata) for channel, payload, metadata in events]

    async def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        """Asynchronously dequeue a notification event on `channel`, hydrating spilled rows."""
        if self._closed:
            return None
        norm_channel = normalize_event_channel_name(channel)
        buffered = self._pop_buffered_spilled(norm_channel)
        if buffered is not None:
            return buffered
        source = self._ensure_source()
        if norm_channel not in self._subscribed:
            await source.subscribe([norm_channel])
            self._subscribed.add(norm_channel)
        event = await self._pop_or_wait_async_pump(source, norm_channel, poll_interval)
        if event is None:
            return None
        spill_id = _decode_spill_marker(event.payload)
        if spill_id is not None:
            return self._record_dequeued(
                norm_channel, await self._hydrate_spilled_row(spill_id, norm_channel), spilled=True
            )
        return self._record_dequeued(
            norm_channel, _decode_pg_notify_event(event.channel or norm_channel, event.payload), spilled=False
        )

    async def ack(self, event_id: str) -> None:
        """Asynchronously acknowledge event delivery."""
        if not self._begin_ack(event_id):
            return
        try:
            async with self._config.provide_session() as driver:
                await driver.execute(self._ack_sql, event_id)
                await driver.commit()
        except Exception as exc:
            if not is_pg_table_missing(exc):
                raise

    async def nack(self, event_id: str) -> None:
        """Asynchronously return an unacknowledged message for redelivery."""
        self._finish_nack(event_id)

    async def shutdown(self) -> None:
        """Close owned async PostgreSQL listeners and clear buffered events."""
        self._closed = True
        try:
            await self._cancel_and_clear_async_pump()
        finally:
            self._clear_pg_state()
            if self._source is not None and self._owns_source:
                await self._source.aclose()

    def _ensure_source(self) -> AsyncPostgresNotificationSource:
        return self._ensure_pg_source(AsyncPostgresNotificationSource)

    async def _persist_spilled_row(
        self, event_id: str, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None
    ) -> None:
        async with self._config.provide_session() as driver:
            await driver.execute(
                self._spill_insert_sql,
                event_id,
                channel,
                pg_json_dumps(payload),
                pg_json_dumps(metadata) if metadata is not None else None,
            )
            await driver.commit()

    async def _hydrate_spilled_row(self, event_id: str, channel: str) -> EventMessage | None:
        async with self._config.provide_session() as driver:
            row = await driver.select_one_or_none(self._spill_select_sql, event_id)
            if row is not None:
                await driver.execute(self._spill_lease_sql, event_id)
                await driver.commit()
        return _row_to_event_message(row, channel) if row is not None else None


_SPILL_KEY = "__vtb_spilled__"


def _encode_spill_wakeup(event_id: str) -> str:
    """Encode a compact LISTEN/NOTIFY wakeup pointer referencing a spilled queue row."""
    return encode_json({"event_id": event_id, _SPILL_KEY: True})


def _decode_spill_marker(raw_payload: Any) -> str | None:
    """Return spilled `event_id` if `raw_payload` is a compact wakeup marker."""
    decoded = raw_payload
    if isinstance(raw_payload, (str, bytes, bytearray)):
        try:
            decoded = decode_json(bytes(raw_payload) if isinstance(raw_payload, bytearray) else raw_payload)
        except (TypeError, ValueError):
            return None
    if isinstance(decoded, dict) and decoded.get(_SPILL_KEY):
        ev_id = decoded.get("event_id")
        return str(ev_id) if ev_id else None
    return None


def _row_to_event_message(row: Any, fallback_channel: str) -> EventMessage:
    """Convert a PostgreSQL event queue row into an `EventMessage`."""
    return build_event_message_from_row(
        row, fallback_channel, json_loads=pg_json_loads, row_value=pg_row_value, ensure_utc=pg_ensure_utc
    )


def _decode_pg_notify_event(event_channel: str, raw_payload: Any) -> EventMessage:
    """Decode an inline PostgreSQL LISTEN/NOTIFY payload into an `EventMessage`."""
    now = datetime.now(UTC)
    if isinstance(raw_payload, dict) and "event_id" in raw_payload and "payload" in raw_payload:
        ev_id = str(raw_payload["event_id"])
        body = raw_payload["payload"]
        meta = raw_payload.get("metadata")
    else:
        text = raw_payload if isinstance(raw_payload, str) else pg_json_dumps(raw_payload)
        decoded = decode_notify_payload(event_channel, text)
        ev_id, body, meta = decoded.event_id, decoded.payload, decoded.metadata
    return EventMessage(
        event_id=ev_id,
        channel=event_channel,
        payload=body if isinstance(body, dict) else {"value": body},
        metadata=meta if isinstance(meta, dict) else None,
        attempts=1,
        available_at=now,
        lease_expires_at=None,
        created_at=now,
    )
