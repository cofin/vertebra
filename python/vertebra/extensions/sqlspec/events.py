"""Change data capture (CDC) event backends and shared adapter event queue store for SQLSpec."""

import asyncio
import collections
import contextlib
import hashlib
import logging
import threading
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast
from uuid import uuid4

from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.extensions.sqlspec.driver.config import build_companion_index
from vertebra.storage import AsyncObjectStore, SyncObjectStore
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json

try:
    from sqlspec.config import DatabaseConfigProtocol
    from sqlspec.exceptions import EventChannelError
    from sqlspec.extensions.events import (
        MAX_NOTIFY_BYTES,
        AsyncTableEventQueue,
        BaseEventQueueStore,
        EventMessage,
        SyncTableEventQueue,
        build_queue_backend,
        encode_notify_payload,
        parse_event_timestamp,
    )
    from sqlspec.migrations.schema import SchemaTarget, ensure_schema_async, ensure_schema_sync
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from sqlspec.extensions.litestar.store import CompanionIndex

    from vertebra.db.driver.capabilities import AsyncNotificationSource, SyncNotificationSource

__all__ = (
    "AdapterEventQueueStore",
    "ChangeFeedAsyncEventsBackend",
    "ChangeFeedSyncEventsBackend",
)

_logger = logging.getLogger(__name__)


class AdapterEventQueueStore[ConfigT: DatabaseConfigProtocol[Any, Any, Any]](BaseEventQueueStore[ConfigT]):
    """Shared declarative base for Vertebra SQLSpec adapter event queue stores."""

    __slots__ = ()

    _column_types_spec: ClassVar[tuple[str, str, str]] = ("TEXT", "TEXT", "TIMESTAMP")
    _string_type_spec: ClassVar[str] = "VARCHAR({length})"
    _string_max_type: ClassVar[tuple[int, str] | None] = None
    _integer_type_spec: ClassVar[str] = "INTEGER"
    _timestamp_default_spec: ClassVar[str] = "CURRENT_TIMESTAMP"
    _supports_secondary_index: ClassVar[bool] = True
    _check_index_existence: ClassVar[bool] = False
    _split_schema_target: ClassVar[bool] = False
    _schema_target_dialect: ClassVar[str | None] = None

    def get_companion_indexes(self) -> "list[CompanionIndex]":
        """Return companion index descriptors when the dialect declares a secondary index."""
        statement = self.companion_index_statement()
        if statement is None:
            return []
        schema_name, bare_table = self._split_table_name()
        return [build_companion_index(name=self._index_name(), table=bare_table, schema=schema_name, ddl=statement)]

    def _column_types(self) -> tuple[str, str, str]:
        return self._column_types_spec

    def _string_type(self, length: int) -> str:
        max_type = self._string_max_type
        if max_type is not None and length >= max_type[0]:
            return max_type[1]
        return self._string_type_spec.format(length=length)

    def _integer_type(self) -> str:
        return self._integer_type_spec

    def _timestamp_default(self) -> str:
        return self._timestamp_default_spec

    def _index_ddl(self) -> str | None:
        return super()._index_ddl() if self._supports_secondary_index else None

    def _split_table_name(self) -> tuple[str | None, str]:
        if "." in self.table_name:
            schema_name, bare_table = self.table_name.split(".", 1)
            return schema_name.strip('"`'), bare_table.strip('"`')
        return None, self.table_name.strip('"`')

    def _index_existence_target(self) -> tuple[str | None, str] | None:
        return self._split_table_name() if self._check_index_existence else None

    def _schema_target_ddl(self) -> str:
        return self.create_statements()[0]

    def _schema_target(self) -> SchemaTarget:
        if not self._split_schema_target:
            return super()._schema_target()
        schema_name, bare_table = self._split_table_name()
        parse_dialect = self._schema_target_dialect or getattr(self, "dialect", None) or None
        return SchemaTarget.from_ddl(bare_table, self._schema_target_ddl(), schema=schema_name, dialect=parse_dialect)


class SyncNotifyPumpMixin:
    """Shared background-thread notification pump and wait loop for sync event backends."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _cond: threading.Condition
    _raw_queues: dict[str, collections.deque[Any]]
    _pump_thread: threading.Thread | None
    _pump_done: bool
    _pump_stop: bool
    _pump_error: BaseException | None
    _pump_log_label: ClassVar[str] = "Sync event pump"

    def _init_sync_pump(self) -> None:
        self._cond = threading.Condition()
        self._raw_queues = collections.defaultdict(collections.deque)
        self._pump_thread = None
        self._pump_done = False
        self._pump_stop = False
        self._pump_error = None

    def _extract_notify_item(self, event: Any) -> tuple[str, Any]:
        return str(event.channel), event

    def _raise_pending_pump_error(self) -> None:
        if self._pump_error is not None:
            err = self._pump_error
            self._pump_error = None
            raise err

    def _pop_or_wait_sync_pump(self, source: Any, channel: str, poll_interval: float) -> Any | None:
        with self._cond:
            if getattr(self, "_closed", False):
                return None
            raw_q = self._raw_queues[channel]
            if raw_q:
                return raw_q.popleft()
            self._raise_pending_pump_error()
            if self._pump_thread is None or self._pump_done or not self._pump_thread.is_alive():
                if getattr(self, "_closed", False):
                    return None
                self._pump_done = False
                self._pump_stop = False
                self._pump_error = None
                thread = threading.Thread(target=self._pump_sync_stream, args=(source,), daemon=True)
                self._pump_thread = thread
                thread.start()
            if poll_interval <= 0:
                if not raw_q and not self._pump_done and not self._pump_stop and not getattr(self, "_closed", False):
                    self._cond.wait(timeout=0.01)
            else:
                deadline = time.monotonic() + float(poll_interval)
                while not raw_q and not self._pump_done and not self._pump_stop and not getattr(self, "_closed", False):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._cond.wait(timeout=remaining)
            self._raise_pending_pump_error()
            return raw_q.popleft() if raw_q else None

    def _sync_pump_stopped_locked(self, current: threading.Thread) -> bool:
        return self._pump_stop or self._pump_thread is not current

    def _pump_sync_stream(self, source: Any) -> None:
        current = threading.current_thread()
        with self._cond:
            if self._sync_pump_stopped_locked(current):
                return
        try:
            for event in source.listen():
                ev_ch, item = self._extract_notify_item(event)
                with self._cond:
                    if self._sync_pump_stopped_locked(current):
                        break
                    self._raw_queues[ev_ch].append(item)
                    self._cond.notify_all()
        except BaseException as exc:
            _logger.debug("%s raised exception", self._pump_log_label, exc_info=True)
            with self._cond:
                if self._pump_thread is current:
                    self._pump_error = exc
                    self._cond.notify_all()
        finally:
            with self._cond:
                if self._pump_thread is current:
                    self._pump_done = True
                    self._cond.notify_all()

    def _join_and_clear_sync_pump(self) -> None:
        with self._cond:
            self._pump_stop = True
            thread = self._pump_thread
            self._cond.notify_all()
        if thread is not None and thread is not threading.current_thread() and thread.is_alive():
            thread.join(timeout=0.2)
        with self._cond:
            if self._pump_thread is thread:
                self._pump_thread = None
                self._pump_done = True
                self._raw_queues.clear()


class AsyncNotifyPumpMixin:
    """Shared asyncio task notification pump and wait loop for async event backends."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _channel_queues: dict[str, asyncio.Queue[Any]]
    _pump_task: asyncio.Task[None] | None
    _pump_stop: bool
    _pump_error: BaseException | None
    _pump_log_label: ClassVar[str] = "Async event pump"

    def _init_async_pump(self) -> None:
        self._channel_queues = {}
        self._pump_task = None
        self._pump_stop = False
        self._pump_error = None

    def _extract_notify_item(self, event: Any) -> tuple[str, Any]:
        return str(event.channel), event

    def _raise_pending_pump_error(self) -> None:
        if self._pump_error is not None:
            err = self._pump_error
            self._pump_error = None
            raise err

    async def _pop_or_wait_async_pump(self, source: Any, channel: str, poll_interval: float) -> Any | None:
        if getattr(self, "_closed", False):
            return None
        q = self._channel_queues.setdefault(channel, asyncio.Queue())
        if not q.empty():
            return q.get_nowait()
        if self._pump_task is None or self._pump_task.done():
            self._raise_pending_pump_error()
            if getattr(self, "_closed", False):
                return None
            self._pump_stop = False
            self._pump_task = asyncio.create_task(self._pump_async_stream(source))
        if poll_interval <= 0:
            await asyncio.sleep(0)
            self._raise_pending_pump_error()
            return q.get_nowait() if not q.empty() else None
        get_task = asyncio.create_task(q.get())
        done, _ = await asyncio.wait(
            {get_task, self._pump_task},
            timeout=poll_interval,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if get_task in done:
            return get_task.result()
        get_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await get_task
        self._raise_pending_pump_error()
        return q.get_nowait() if not q.empty() else None

    async def _pump_async_stream(self, source: Any) -> None:
        try:
            async for event in source.listen():
                if self._pump_stop:
                    break
                ev_ch, item = self._extract_notify_item(event)
                self._channel_queues.setdefault(ev_ch, asyncio.Queue()).put_nowait(item)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            _logger.debug("%s raised exception", self._pump_log_label, exc_info=True)
            self._pump_error = exc

    async def _cancel_and_clear_async_pump(self) -> None:
        self._pump_stop = True
        if self._pump_task is not None:
            self._pump_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._pump_task
            self._pump_task = None
        self._channel_queues.clear()


class _ChangeFeedEventsBase:
    """Shared state and checkpoint SQL helpers for sync and async ChangeFeed event backends."""

    __slots__ = (
        "_checkpoint_key",
        "_checkpoints",
        "_ckpt_delete_sql",
        "_ckpt_insert_sql",
        "_ckpt_select_sql",
        "_event_channels",
        "_feed",
        "_notify_ceiling_bytes",
        "_notify_source",
        "_queue_leased",
        "_queue_store",
        "_queues",
        "_schema_ready",
        "_store",
        "_subscribed_channels",
        "_table_queue",
        "_unacked",
    )

    backend_name: ClassVar[str] = "changefeed"

    @property
    def feed(self) -> ChangeFeed:
        """Return the underlying ChangeFeed instance."""
        return self._feed

    def _init_common(
        self,
        *,
        feed: ChangeFeed | None,
        config: CDCConfig | None,
        store: SyncObjectStore | None,
        queue_store: BaseEventQueueStore[Any] | None,
        notify_source: Any,
        checkpoint_key: str,
        notify_ceiling_bytes: int,
        expected_queue_cls: type[SyncTableEventQueue] | type[AsyncTableEventQueue],
        expected_mode_label: str,
    ) -> None:
        if notify_ceiling_bytes < 1:
            msg = "notify_ceiling_bytes must be positive"
            raise ValueError(msg)
        self._store = store
        self._feed = feed or ChangeFeed(config=config, store=store)
        self._queue_store = queue_store
        self._notify_source = notify_source
        self._checkpoint_key = checkpoint_key
        self._notify_ceiling_bytes = notify_ceiling_bytes
        table_queue: Any = None
        if queue_store is not None:
            resolved_queue = build_queue_backend(queue_store._config, queue_store.settings)
            if not isinstance(resolved_queue, expected_queue_cls):
                msg = f"{type(self).__name__} requires {expected_mode_label} BaseEventQueueStore configuration"
                raise ImproperConfigurationError(msg)
            table_queue = resolved_queue
            table = queue_store.table_name
            self._ckpt_delete_sql = f"DELETE FROM {table} WHERE event_id = :event_id"
            self._ckpt_insert_sql = (
                f"INSERT INTO {table} "
                "(event_id, channel, payload_json, metadata_json, status, "
                "available_at, lease_expires_at, attempts, created_at) "
                "VALUES (:event_id, :channel, :payload_json, :metadata_json, :status, "
                ":available_at, :lease_expires_at, :attempts, :created_at)"
            )
            self._ckpt_select_sql = f"SELECT payload_json FROM {table} WHERE event_id = :event_id"
        else:
            self._ckpt_delete_sql = ""
            self._ckpt_insert_sql = ""
            self._ckpt_select_sql = ""
        self._table_queue = table_queue
        self._schema_ready = False
        self._queues: dict[str, collections.deque[str]] = {}
        self._unacked: dict[str, tuple[str, str]] = {}
        self._queue_leased: set[str] = set()
        self._event_channels: dict[str, str] = {}
        self._checkpoints: dict[str, str] = {}
        self._subscribed_channels: set[str] = set()

    def _extract_notify_item(self, event: Any) -> tuple[str, Any]:
        return str(event.channel), event.payload

    def _encode_notify_or_require_spill(
        self, payload: dict[str, Any], metadata: dict[str, Any] | None
    ) -> tuple[str, str | None]:
        candidate_id = uuid4().hex
        frame = _try_encode_notify_payload(candidate_id, payload, metadata, self._notify_ceiling_bytes)
        if frame is None and self._table_queue is None:
            msg = (
                "Notification payload exceeds notify_ceiling_bytes and requires "
                "a configured BaseEventQueueStore for durable spill"
            )
            raise ImproperConfigurationError(msg)
        return candidate_id, frame

    def _parse_notify_or_require_spill(
        self, channel: str, raw_payload: str | bytes | bytearray | memoryview
    ) -> tuple[str | None, EventMessage | None]:
        spilled_id, message = _parse_notify_envelope(channel, raw_payload)
        if spilled_id is not None and self._table_queue is None:
            msg = "Received spilled wakeup frame without a configured BaseEventQueueStore"
            raise ImproperConfigurationError(msg)
        return spilled_id, message

    def _record_message(self, channel: str, message: EventMessage | None, *, leased: bool) -> EventMessage | None:
        if message is not None:
            if leased:
                self._queue_leased.add(message.event_id)
            self._event_channels[message.event_id] = channel
        return message

    def _record_batch_channels(
        self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]", event_ids: list[str]
    ) -> list[str]:
        for event_id, (ch, _, _) in zip(event_ids, events, strict=True):
            self._event_channels[event_id] = ch
        return event_ids

    def _hydrate_feed_event(self, channel: str, wire_envelope: str) -> tuple[str, EventMessage]:
        change_event: ChangeEvent = self._feed.hydrate_notification(wire_envelope)
        event_id_str = str(change_event.event_id)
        now = datetime.now(UTC)
        return event_id_str, EventMessage(
            event_id=event_id_str,
            channel=channel,
            payload=change_event.payload,
            metadata=None,
            attempts=1,
            available_at=now,
            lease_expires_at=None,
            created_at=now,
        )

    def _clear_common_state(self) -> None:
        self._queues.clear()
        self._unacked.clear()
        self._queue_leased.clear()
        self._event_channels.clear()
        self._subscribed_channels.clear()


class ChangeFeedSyncEventsBackend(_ChangeFeedEventsBase, SyncNotifyPumpMixin):
    """Synchronous SQLSpec event backend wrapping ``vertebra.db.cdc.ChangeFeed``."""

    __slots__ = ("_cond", "_pump_done", "_pump_error", "_pump_stop", "_pump_thread", "_raw_queues")

    supports_sync: ClassVar[bool] = True
    supports_async: ClassVar[bool] = False
    _pump_log_label: ClassVar[str] = "CDC sync notify pump"

    def __init__(
        self,
        feed: ChangeFeed | None = None,
        *,
        config: CDCConfig | None = None,
        store: SyncObjectStore | None = None,
        queue_store: BaseEventQueueStore[Any] | None = None,
        notify_source: "SyncNotificationSource | None" = None,
        checkpoint_key: str = "default",
        notify_ceiling_bytes: int = MAX_NOTIFY_BYTES,
    ) -> None:
        """Initialize backend with optional ChangeFeed, ObjectStore, queue store, and notify source."""
        self._init_common(
            feed=feed,
            config=config,
            store=store,
            queue_store=queue_store,
            notify_source=notify_source,
            checkpoint_key=checkpoint_key,
            notify_ceiling_bytes=notify_ceiling_bytes,
            expected_queue_cls=SyncTableEventQueue,
            expected_mode_label="a synchronous",
        )
        self._init_sync_pump()

    def save_checkpoint(self, channel: str, resume_token: str | int) -> str:
        """Persist a resume token for ``channel`` via the configured BaseEventQueueStore."""
        token = str(resume_token)
        self._checkpoints[channel] = token
        if self._queue_store is None:
            return token
        custom_saver = getattr(self._queue_store, "save_checkpoint", None)
        if callable(custom_saver):
            custom_saver(channel, token, checkpoint_key=self._checkpoint_key)
            return token
        self._ensure_queue_schema()
        event_id, params = _checkpoint_row_params(self._checkpoint_key, channel, token)
        with self._queue_store._config.provide_session() as driver:
            driver.execute(self._ckpt_delete_sql, {"event_id": event_id})
            driver.execute(self._ckpt_insert_sql, params)
            driver.commit()
        return token

    def load_checkpoint(self, channel: str) -> str | None:
        """Load the latest persisted resume token for ``channel``."""
        if self._queue_store is None:
            return self._checkpoints.get(channel)
        custom_loader = getattr(self._queue_store, "load_checkpoint", None)
        if callable(custom_loader):
            loaded = custom_loader(channel, checkpoint_key=self._checkpoint_key)
            if loaded is not None:
                self._checkpoints[channel] = str(loaded)
                return self._checkpoints[channel]
            return None
        self._ensure_queue_schema()
        with self._queue_store._config.provide_session() as driver:
            rows = driver.select(
                self._ckpt_select_sql, {"event_id": _checkpoint_event_id(self._checkpoint_key, channel)}
            )
        decoded = _decode_checkpoint_rows(rows)
        if decoded is not None:
            self._checkpoints[channel] = decoded
        return decoded

    def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Publish an event to ``channel``, spilling oversized notify payloads to EventQueueStore."""
        if self._notify_source is not None:
            candidate_id, frame = self._encode_notify_or_require_spill(payload, metadata)
            if frame is None:
                self._ensure_queue_schema()
                event_id = cast("str", self._table_queue.publish(channel, payload, metadata))
                self._notify_source.publish(channel, _encode_wakeup_frame(event_id, channel))
            else:
                event_id = candidate_id
                self._notify_source.publish(channel, frame)
            self._event_channels[event_id] = channel
            return event_id

        if self._table_queue is not None and self._store is None:
            self._ensure_queue_schema()
            event_id = cast("str", self._table_queue.publish(channel, payload, metadata))
            self._event_channels[event_id] = channel
            return event_id

        wire_envelope, event = self._feed.publish_event(operation="publish", payload=payload)
        event_id_str = str(event.event_id)
        with self._cond:
            self._queues.setdefault(channel, collections.deque()).append(wire_envelope)
            self._event_channels[event_id_str] = channel
            self._cond.notify_all()
        return event_id_str

    def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Publish multiple events in order, batching table-queue inserts and spills."""
        if not events:
            return []
        if self._notify_source is not None:
            event_ids, frames, spilled = _plan_notify_batch(
                events, self._notify_ceiling_bytes, has_table_queue=self._table_queue is not None
            )
            if spilled:
                if self._table_queue is None:
                    msg = (
                        "Notification payload exceeds notify_ceiling_bytes and requires "
                        "a configured BaseEventQueueStore for durable spill"
                    )
                    raise ImproperConfigurationError(msg)
                self._ensure_queue_schema()
                _apply_spilled_ids(
                    event_ids,
                    frames,
                    spilled,
                    self._table_queue.publish_many([(ch, p, meta) for _, ch, p, meta in spilled]),
                )
            for event_id, (ch, frame) in zip(event_ids, frames, strict=True):
                self._notify_source.publish(ch, frame)
                self._event_channels[event_id] = ch
            return event_ids

        if self._table_queue is not None and self._store is None:
            self._ensure_queue_schema()
            return self._record_batch_channels(events, list(self._table_queue.publish_many(events)))

        envelopes = [
            (ch, str(ev.event_id), wire)
            for ch, payload, _ in events
            for wire, ev in (self._feed.publish_event(operation="publish", payload=payload),)
        ]
        with self._cond:
            for ch, event_id_str, wire_envelope in envelopes:
                self._queues.setdefault(ch, collections.deque()).append(wire_envelope)
                self._event_channels[event_id_str] = ch
            self._cond.notify_all()
        return [eid for _, eid, _ in envelopes]

    def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        """Dequeue the next event for ``channel``, hydrating durable or ObjectStore spills."""
        if self._notify_source is not None:
            if channel not in self._subscribed_channels:
                self._notify_source.subscribe([channel])
                self._subscribed_channels.add(channel)
            raw_payload = self._pop_or_wait_sync_pump(self._notify_source, channel, poll_interval)
            if raw_payload is None:
                return None
            spilled_id, message = self._parse_notify_or_require_spill(channel, raw_payload)
            if spilled_id is not None:
                self._ensure_queue_schema()
                message = self._table_queue.dequeue_by_event_id(spilled_id, channel)
            return self._record_message(channel, message, leased=spilled_id is not None)

        if self._table_queue is not None and self._store is None:
            self._ensure_queue_schema()
            return self._record_message(
                channel, cast("EventMessage | None", self._table_queue.dequeue(channel, poll_interval)), leased=True
            )

        with self._cond:
            q = self._queues.get(channel)
            if not q and poll_interval > 0:
                deadline = time.monotonic() + float(poll_interval)
                while not self._queues.get(channel):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._cond.wait(timeout=remaining)
            q = self._queues.get(channel)
            if not q:
                return None
            wire_envelope = q.popleft()
        event_id_str, message = self._hydrate_feed_event(channel, wire_envelope)
        with self._cond:
            self._unacked[event_id_str] = (channel, wire_envelope)
            self._event_channels[event_id_str] = channel
        return message

    def ack(self, event_id: str) -> None:
        """Acknowledge successful event processing and persist checkpoint if configured."""
        if event_id in self._queue_leased and self._table_queue is not None:
            self._table_queue.ack(event_id)
            self._queue_leased.discard(event_id)
        else:
            with self._cond:
                self._unacked.pop(event_id, None)
        channel = self._event_channels.pop(event_id, None)
        if channel is not None and self._queue_store is not None:
            self.save_checkpoint(channel, event_id)

    def nack(self, event_id: str) -> None:
        """Return an unacknowledged event to the queue for redelivery."""
        if event_id in self._queue_leased and self._table_queue is not None:
            self._table_queue.nack(event_id)
            self._queue_leased.discard(event_id)
            return
        with self._cond:
            entry = self._unacked.pop(event_id, None)
            if entry is not None:
                channel, wire_envelope = entry
                self._queues.setdefault(channel, collections.deque()).appendleft(wire_envelope)
                self._cond.notify_all()

    def shutdown(self) -> None:
        """Release transient buffers while leaving durable checkpoints and queue rows intact."""
        with self._cond:
            self._pump_stop = True
            self._cond.notify_all()
        try:
            if self._notify_source is not None and self._subscribed_channels:
                self._notify_source.unsubscribe(sorted(self._subscribed_channels))
        finally:
            self._join_and_clear_sync_pump()
            with self._cond:
                self._clear_common_state()

    def _ensure_queue_schema(self) -> None:
        if self._schema_ready or self._queue_store is None:
            return
        manage_schema, create_schema = self._queue_store._schema_management_flags()
        if not manage_schema:
            self._schema_ready = True
            return
        with self._queue_store._config.provide_session() as driver:
            self._queue_store.prepare_schema_sync(driver)
            targets = self._queue_store.native_backend_targets(type(self).backend_name)
            ensure_schema_sync(
                driver,
                self._queue_store.get_schema_targets(),
                manage_schema=True,
                create_schema=create_schema,
                commit=False,
                strict=True,
            )
            self._queue_store.reconcile_companion_objects_sync(driver)
            self._queue_store.reconcile_native_backend_sync(
                driver, type(self).backend_name, targets, create_schema=create_schema
            )
            driver.commit()
        self._schema_ready = True


class ChangeFeedAsyncEventsBackend(_ChangeFeedEventsBase, AsyncNotifyPumpMixin):
    """Asynchronous SQLSpec event backend wrapping ``vertebra.db.cdc.ChangeFeed``."""

    __slots__ = ("_channel_queues", "_pump_error", "_pump_stop", "_pump_task", "_queue_events")

    supports_sync: ClassVar[bool] = False
    supports_async: ClassVar[bool] = True
    _pump_log_label: ClassVar[str] = "CDC async notify pump"

    def __init__(
        self,
        feed: ChangeFeed | None = None,
        *,
        config: CDCConfig | None = None,
        store: AsyncObjectStore | SyncObjectStore | None = None,
        queue_store: BaseEventQueueStore[Any] | None = None,
        notify_source: "AsyncNotificationSource | None" = None,
        checkpoint_key: str = "default",
        notify_ceiling_bytes: int = MAX_NOTIFY_BYTES,
    ) -> None:
        """Initialize async backend with optional ChangeFeed, ObjectStore, queue store, and notify source."""
        sync_store = store.to_sync() if isinstance(store, AsyncObjectStore) else store
        self._init_common(
            feed=feed,
            config=config,
            store=sync_store,
            queue_store=queue_store,
            notify_source=notify_source,
            checkpoint_key=checkpoint_key,
            notify_ceiling_bytes=notify_ceiling_bytes,
            expected_queue_cls=AsyncTableEventQueue,
            expected_mode_label="an asynchronous",
        )
        self._queue_events: dict[str, asyncio.Event] = {}
        self._init_async_pump()

    async def save_checkpoint(self, channel: str, resume_token: str | int) -> str:
        """Persist a resume token for ``channel`` via the configured BaseEventQueueStore."""
        token = str(resume_token)
        self._checkpoints[channel] = token
        if self._queue_store is None:
            return token
        custom_saver = cast(
            "Callable[..., Awaitable[Any]] | None", getattr(self._queue_store, "save_checkpoint_async", None)
        )
        if callable(custom_saver):
            await custom_saver(channel, token, checkpoint_key=self._checkpoint_key)
            return token
        await self._ensure_queue_schema()
        event_id, params = _checkpoint_row_params(self._checkpoint_key, channel, token)
        async with self._queue_store._config.provide_session() as driver:
            await driver.execute(self._ckpt_delete_sql, {"event_id": event_id})
            await driver.execute(self._ckpt_insert_sql, params)
            await driver.commit()
        return token

    async def load_checkpoint(self, channel: str) -> str | None:
        """Load the latest persisted resume token for ``channel``."""
        if self._queue_store is None:
            return self._checkpoints.get(channel)
        custom_loader = cast(
            "Callable[..., Awaitable[Any]] | None", getattr(self._queue_store, "load_checkpoint_async", None)
        )
        if callable(custom_loader):
            loaded = await custom_loader(channel, checkpoint_key=self._checkpoint_key)
            if loaded is not None:
                self._checkpoints[channel] = str(loaded)
                return self._checkpoints[channel]
            return None
        await self._ensure_queue_schema()
        async with self._queue_store._config.provide_session() as driver:
            rows = await driver.select(
                self._ckpt_select_sql, {"event_id": _checkpoint_event_id(self._checkpoint_key, channel)}
            )
        decoded = _decode_checkpoint_rows(rows)
        if decoded is not None:
            self._checkpoints[channel] = decoded
        return decoded

    async def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Publish an event asynchronously, spilling oversized notify payloads to EventQueueStore."""
        if self._notify_source is not None:
            candidate_id, frame = self._encode_notify_or_require_spill(payload, metadata)
            if frame is None:
                await self._ensure_queue_schema()
                event_id = cast("str", await self._table_queue.publish(channel, payload, metadata))
                await self._notify_source.publish(channel, _encode_wakeup_frame(event_id, channel))
            else:
                event_id = candidate_id
                await self._notify_source.publish(channel, frame)
            self._event_channels[event_id] = channel
            return event_id

        if self._table_queue is not None and self._store is None:
            await self._ensure_queue_schema()
            event_id = cast("str", await self._table_queue.publish(channel, payload, metadata))
            self._event_channels[event_id] = channel
            return event_id

        wire_envelope, event = self._feed.publish_event(operation="publish", payload=payload)
        self._queues.setdefault(channel, collections.deque()).append(wire_envelope)
        self._wake_channel(channel)
        event_id_str = str(event.event_id)
        self._event_channels[event_id_str] = channel
        return event_id_str

    async def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Publish multiple events asynchronously in order, batching queue inserts and spills."""
        if not events:
            return []
        if self._notify_source is not None:
            event_ids, frames, spilled = _plan_notify_batch(
                events, self._notify_ceiling_bytes, has_table_queue=self._table_queue is not None
            )
            if spilled:
                if self._table_queue is None:
                    msg = (
                        "Notification payload exceeds notify_ceiling_bytes and requires "
                        "a configured BaseEventQueueStore for durable spill"
                    )
                    raise ImproperConfigurationError(msg)
                await self._ensure_queue_schema()
                _apply_spilled_ids(
                    event_ids,
                    frames,
                    spilled,
                    await self._table_queue.publish_many([(ch, p, meta) for _, ch, p, meta in spilled]),
                )
            for event_id, (ch, frame) in zip(event_ids, frames, strict=True):
                await self._notify_source.publish(ch, frame)
                self._event_channels[event_id] = ch
            return event_ids

        if self._table_queue is not None and self._store is None:
            await self._ensure_queue_schema()
            return self._record_batch_channels(events, list(await self._table_queue.publish_many(events)))

        event_ids = []
        for ch, payload, _ in events:
            wire_envelope, event = self._feed.publish_event(operation="publish", payload=payload)
            self._queues.setdefault(ch, collections.deque()).append(wire_envelope)
            self._wake_channel(ch)
            event_id_str = str(event.event_id)
            self._event_channels[event_id_str] = ch
            event_ids.append(event_id_str)
        return event_ids

    async def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        """Dequeue the next event asynchronously, hydrating durable or ObjectStore spills."""
        if self._notify_source is not None:
            if channel not in self._subscribed_channels:
                await self._notify_source.subscribe([channel])
                self._subscribed_channels.add(channel)
            raw_payload = await self._pop_or_wait_async_pump(self._notify_source, channel, poll_interval)
            if raw_payload is None:
                return None
            spilled_id, message = self._parse_notify_or_require_spill(channel, raw_payload)
            if spilled_id is not None:
                await self._ensure_queue_schema()
                message = await self._table_queue.dequeue_by_event_id(spilled_id, channel)
            return self._record_message(channel, message, leased=spilled_id is not None)

        if self._table_queue is not None and self._store is None:
            await self._ensure_queue_schema()
            return self._record_message(
                channel,
                cast("EventMessage | None", await self._table_queue.dequeue(channel, poll_interval)),
                leased=True,
            )

        deadline = time.monotonic() + float(poll_interval) if poll_interval > 0 else 0.0
        while True:
            q_mem = self._queues.get(channel)
            if q_mem:
                wire_envelope = q_mem.popleft()
                event_id_str, message = self._hydrate_feed_event(channel, wire_envelope)
                self._unacked[event_id_str] = (channel, wire_envelope)
                self._event_channels[event_id_str] = channel
                return message
            if poll_interval <= 0:
                return None
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            ev = self._queue_events.setdefault(channel, asyncio.Event())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(ev.wait(), timeout=remaining)

    async def ack(self, event_id: str) -> None:
        """Acknowledge successful event processing and persist checkpoint if configured."""
        if event_id in self._queue_leased and self._table_queue is not None:
            await self._table_queue.ack(event_id)
            self._queue_leased.discard(event_id)
        else:
            self._unacked.pop(event_id, None)
        channel = self._event_channels.pop(event_id, None)
        if channel is not None and self._queue_store is not None:
            await self.save_checkpoint(channel, event_id)

    async def nack(self, event_id: str) -> None:
        """Return an unacknowledged event to the queue for redelivery."""
        if event_id in self._queue_leased and self._table_queue is not None:
            await self._table_queue.nack(event_id)
            self._queue_leased.discard(event_id)
            return
        entry = self._unacked.pop(event_id, None)
        if entry is not None:
            channel, wire_envelope = entry
            self._queues.setdefault(channel, collections.deque()).appendleft(wire_envelope)
            self._wake_channel(channel)

    def _wake_channel(self, channel: str) -> None:
        ev = self._queue_events.pop(channel, None)
        if ev is not None:
            ev.set()

    async def shutdown(self) -> None:
        """Release transient buffers while leaving durable checkpoints and queue rows intact."""
        await self._cancel_and_clear_async_pump()
        if self._notify_source is not None and self._subscribed_channels:
            await self._notify_source.unsubscribe(sorted(self._subscribed_channels))
        self._queue_events.clear()
        self._clear_common_state()

    async def _ensure_queue_schema(self) -> None:
        if self._schema_ready or self._queue_store is None:
            return
        manage_schema, create_schema = self._queue_store._schema_management_flags()
        if not manage_schema:
            self._schema_ready = True
            return
        async with self._queue_store._config.provide_session() as driver:
            await self._queue_store.prepare_schema_async(driver)
            targets = self._queue_store.native_backend_targets(type(self).backend_name)
            await ensure_schema_async(
                driver,
                self._queue_store.get_schema_targets(),
                manage_schema=True,
                create_schema=create_schema,
                commit=False,
                strict=True,
            )
            await self._queue_store.reconcile_companion_objects_async(driver)
            await self._queue_store.reconcile_native_backend_async(
                driver, type(self).backend_name, targets, create_schema=create_schema
            )
            await driver.commit()
        self._schema_ready = True


_CHECKPOINT_STATUS: Final[str] = "checkpoint"
_CHECKPOINT_CHANNEL_PREFIX: Final[str] = "__vtb_checkpoint__:"
_CHECKPOINT_EVENT_PREFIX: Final[str] = "ckpt:"


def build_event_message_from_row(
    row: Any,
    fallback_channel: str,
    *,
    json_loads: "Callable[[Any], Any]",
    row_value: "Callable[[Any, str, int], Any]",
    ensure_utc: "Callable[[Any], datetime]",
    event_id: str | None = None,
) -> EventMessage:
    """Convert a database event queue row into an `EventMessage`."""
    payload = json_loads(row_value(row, "payload_json", 2))
    metadata = json_loads(row_value(row, "metadata_json", 3))
    return EventMessage(
        event_id=event_id if event_id is not None else str(row_value(row, "event_id", 0)),
        channel=str(row_value(row, "channel", 1) or fallback_channel),
        payload=payload if isinstance(payload, dict) else {"value": payload},
        metadata=metadata if isinstance(metadata, dict) else None,
        attempts=int(row_value(row, "attempts", 4) or 0) + 1,
        available_at=ensure_utc(row_value(row, "available_at", 5)),
        lease_expires_at=None,
        created_at=ensure_utc(row_value(row, "created_at", 6)),
    )


def _checkpoint_event_id(checkpoint_key: str, channel: str) -> str:
    """Return a bounded primary-key identifier for a durable stream checkpoint."""
    digest = hashlib.sha256(f"{checkpoint_key}:{channel}".encode()).hexdigest()[:48]
    return f"{_CHECKPOINT_EVENT_PREFIX}{digest}"


def _checkpoint_channel(channel: str) -> str:
    """Return the internal queue channel marker isolating checkpoint rows."""
    return f"{_CHECKPOINT_CHANNEL_PREFIX}{channel}"[:128]


def _extract_row_field(row: Any, key: str, index: int = 0) -> Any:
    """Extract a scalar column value from a mapping or sequence driver row."""
    if isinstance(row, dict):
        return row.get(key)
    if isinstance(row, (list, tuple)) and len(row) > index:
        return row[index]
    return getattr(row, key, None)


def _try_encode_notify_payload(
    event_id: str,
    payload: dict[str, Any],
    metadata: dict[str, Any] | None,
    max_bytes: int,
) -> str | None:
    """Encode once, letting SQLSpec enforce the transport limit before any smaller local budget."""
    try:
        encoded = encode_notify_payload(event_id, payload, metadata)
    except EventChannelError:
        return None
    if max_bytes < MAX_NOTIFY_BYTES:
        size = len(encoded) if encoded.isascii() else len(encoded.encode("utf-8"))
        if size > max_bytes:
            return None
    return encoded


def _parse_notify_envelope(
    channel: str,
    raw_payload: str | bytes | bytearray | memoryview,
) -> tuple[str | None, EventMessage | None]:
    """Resolve a queue wakeup or inline SQLSpec message from one JSON decode."""
    try:
        decoded = decode_json(raw_payload)
    except (TypeError, ValueError) as exc:
        msg = "Malformed event notification payload"
        raise EventChannelError(msg) from exc
    data = decoded if isinstance(decoded, dict) else {"payload": decoded}
    if data.get("spilled_to_queue") is True and data.get("event_id") is not None:
        return str(data["event_id"]), None

    event_id = data["event_id"] if "event_id" in data else uuid4().hex
    if not isinstance(event_id, str) or not event_id:
        msg = "Malformed event notification payload: event_id must be a non-empty string"
        raise EventChannelError(msg)
    payload = data.get("payload")
    metadata = data.get("metadata")
    timestamp = parse_event_timestamp(data.get("published_at"))
    return None, EventMessage(
        event_id=event_id,
        channel=channel,
        payload=payload if isinstance(payload, dict) else {"value": payload},
        metadata=metadata if metadata is None or isinstance(metadata, dict) else {"value": metadata},
        attempts=0,
        available_at=timestamp,
        lease_expires_at=None,
        created_at=timestamp,
    )


def _encode_wakeup_frame(event_id: str, channel: str) -> str:
    """Encode a compact wakeup envelope referencing a spilled EventQueueStore row."""
    return encode_json({"event_id": event_id, "channel": channel, "wakeup": True, "spilled_to_queue": True})


def _checkpoint_row_params(checkpoint_key: str, channel: str, token: str) -> tuple[str, dict[str, Any]]:
    """Build the checkpoint event ID and parameter mapping for EventQueueStore persistence."""
    now = datetime.now(UTC)
    event_id = _checkpoint_event_id(checkpoint_key, channel)
    payload_json = encode_json(
        {"checkpoint_key": checkpoint_key, "channel": channel, "resume_token": token, "updated_at": now.isoformat()}
    )
    return event_id, {
        "event_id": event_id,
        "channel": _checkpoint_channel(channel),
        "payload_json": payload_json,
        "metadata_json": None,
        "status": _CHECKPOINT_STATUS,
        "available_at": now,
        "lease_expires_at": None,
        "attempts": 0,
        "created_at": now,
    }


def _decode_checkpoint_rows(rows: "Sequence[Any]") -> str | None:
    """Extract a persisted resume token from EventQueueStore query rows."""
    if not rows:
        return None
    raw = _extract_row_field(rows[0], "payload_json", 0)
    if raw is None:
        return None
    decoded = decode_json(raw) if isinstance(raw, (str, bytes, bytearray, memoryview)) else raw
    return (
        str(decoded["resume_token"]) if isinstance(decoded, dict) and decoded.get("resume_token") is not None else None
    )


def _plan_notify_batch(
    events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]",
    ceiling_bytes: int,
    *,
    has_table_queue: bool,
) -> tuple[list[str], list[tuple[str, str]], list[tuple[int, str, dict[str, Any], dict[str, Any] | None]]]:
    """Partition batch events into inline notification frames and durable queue spills."""
    event_ids: list[str] = [""] * len(events)
    frames: list[tuple[str, str]] = [("", "")] * len(events)
    spilled: list[tuple[int, str, dict[str, Any], dict[str, Any] | None]] = []
    for idx, (channel, payload, metadata) in enumerate(events):
        candidate_id = uuid4().hex
        frame = _try_encode_notify_payload(candidate_id, payload, metadata, ceiling_bytes)
        if frame is None:
            if not has_table_queue:
                msg = (
                    "Notification payload exceeds notify_ceiling_bytes and requires "
                    "a configured BaseEventQueueStore for durable spill"
                )
                raise ImproperConfigurationError(msg)
            spilled.append((idx, channel, payload, metadata))
        else:
            event_ids[idx] = candidate_id
            frames[idx] = (channel, frame)
    return event_ids, frames, spilled


def _apply_spilled_ids(
    event_ids: list[str],
    frames: list[tuple[str, str]],
    spilled: "Sequence[tuple[int, str, dict[str, Any], dict[str, Any] | None]]",
    spilled_ids: "Sequence[str]",
) -> None:
    """Patch spilled wakeup frames and event IDs into a planned notification batch."""
    for (idx, ch, _, _), spilled_id in zip(spilled, spilled_ids, strict=True):
        event_ids[idx] = spilled_id
        frames[idx] = (ch, _encode_wakeup_frame(spilled_id, ch))
